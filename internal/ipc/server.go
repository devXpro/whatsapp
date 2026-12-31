package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/devXpro/whatsapp/internal/account"
)

// The methods.
const (
	mStatus       = "status"
	mStartPairing = "start_pairing"
	mChats        = "chats"
	mChat         = "chat"
	mMessages     = "messages"
	mSearch       = "search"
	mMedia        = "media"
	mPreview      = "preview"
	mProbeURL     = "probe_url"
	mSend         = "send"
	mMarkRead     = "mark_read"
	mLogout       = "logout"
)

type pairingReq struct {
	Phone string `json:"phone"`
}

type refReq struct {
	Ref string `json:"ref"`
}

type mediaReq struct {
	Ref      string `json:"ref"`
	MaxBytes int64  `json:"max_bytes"`
}

type previewReq struct {
	Ref     string `json:"ref"`
	MaxSide int    `json:"max_side"`
}

type urlReq struct {
	URL string `json:"url"`
}

// maxInFlight caps the requests a worker runs at once; the reader waits for a free slot.
const maxInFlight = 64

var errUnknownMethod = errors.New("ipc: an unknown method")

// handlerGrace is how long Serve waits, once the socket is gone, for requests that ignore their canceled context.
const handlerGrace = 5 * time.Second

// Serve serves a on conn (the worker side) until the socket closes or ctx ends, then cancels the running requests,
// waits for them (at most handlerGrace) and returns. It first sends the ready frame. The error is nil when the
// main process closed the socket. A request that panics is answered as an internal error and the worker goes on;
// onPanic (may be nil) hears the method only, never the panic value (it may hold personal data).
func Serve(ctx context.Context, conn net.Conn, a account.Account, onPanic func(method string)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	s := &server{a: a, conn: conn, out: make(chan []byte), done: ctx.Done(), onPanic: onPanic,
		running: map[uint64]context.CancelFunc{}}
	var wg sync.WaitGroup
	defer func() {
		cancel()
		finished := make(chan struct{})
		go func() { wg.Wait(); close(finished) }()
		select {
		case <-finished:
		case <-time.After(handlerGrace):
		}
	}()
	wg.Go(func() {
		s.writeLoop()
		cancel() // the socket is broken
	})

	ready, _ := encodeEnvelope(frame{Kind: kindReady})
	if !s.send(ready) {
		return errors.New("ipc: the socket is closed")
	}
	sem := make(chan struct{}, maxInFlight)
	for {
		raw, err := readFrame(conn, MaxFrame)
		if err != nil {
			cancel()
			if ctx.Err() != nil && errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
				return nil
			}
			return errors.New("ipc: the socket broke")
		}
		f, err := decodeFrame(raw)
		if err != nil {
			cancel()
			return err
		}
		switch f.Kind {
		case kindCancel:
			s.cancel(f.ID)
		case kindRequest:
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return nil
			}
			var rctx context.Context
			var rcancel context.CancelFunc
			if f.Deadline.IsZero() {
				rctx, rcancel = context.WithCancel(ctx)
			} else {
				rctx, rcancel = context.WithDeadline(ctx, f.Deadline)
			}
			s.track(f.ID, rcancel)
			wg.Go(func() {
				defer func() { <-sem }()
				defer s.untrack(f.ID)
				s.send(s.handle(rctx, f))
			})
		default:
			cancel()
			return errors.New("ipc: an unexpected frame")
		}
	}
}

type server struct {
	a       account.Account
	conn    net.Conn
	out     chan []byte
	done    <-chan struct{}
	onPanic func(method string)

	mu      sync.Mutex
	running map[uint64]context.CancelFunc
}

func (s *server) track(id uint64, c context.CancelFunc) {
	s.mu.Lock()
	if old, ok := s.running[id]; ok {
		old() // a reused id: the old request loses its answer anyway
	}
	s.running[id] = c
	s.mu.Unlock()
}

func (s *server) untrack(id uint64) {
	s.mu.Lock()
	if c, ok := s.running[id]; ok {
		c()
		delete(s.running, id)
	}
	s.mu.Unlock()
}

func (s *server) cancel(id uint64) {
	s.mu.Lock()
	if c, ok := s.running[id]; ok {
		c()
	}
	s.mu.Unlock()
}

func (s *server) writeLoop() {
	for {
		select {
		case b := <-s.out:
			if _, err := s.conn.Write(b); err != nil {
				return
			}
		case <-s.done:
			return
		}
	}
}

func (s *server) send(b []byte) bool {
	select {
	case s.out <- b:
		return true
	case <-s.done:
		return false
	}
}

// handle runs one request and answers the encoded response frame.
func (s *server) handle(ctx context.Context, f frame) (out []byte) {
	defer func() {
		if r := recover(); r != nil {
			if s.onPanic != nil {
				s.onPanic(safeMethod(f.Method))
			}
			out = errorFrame(f.ID, ErrInternal)
		}
	}()
	res, err := s.dispatch(ctx, f.Method, f.Body)
	if err != nil {
		return errorFrame(f.ID, err)
	}
	var body json.RawMessage
	if res != nil {
		body, err = marshal(res)
		if err != nil {
			return errorFrame(f.ID, ErrInternal)
		}
	}
	b, err := encodeEnvelope(frame{Kind: kindResponse, ID: f.ID, Body: body})
	if errors.Is(err, ErrFrameTooLarge) {
		return errorFrame(f.ID, account.ErrTooLarge)
	}
	if err != nil {
		return errorFrame(f.ID, ErrInternal)
	}
	return b
}

func errorFrame(id uint64, err error) []byte {
	b, _ := encodeEnvelope(frame{Kind: kindResponse, ID: id, Err: errorCode(err)})
	return b
}

// dispatch decodes the body for method and calls the Account. A nil answer with no error means "no body".
func (s *server) dispatch(ctx context.Context, method string, body json.RawMessage) (any, error) {
	decode := func(v any) error {
		if err := json.Unmarshal(body, v); err != nil {
			return ErrInternal
		}
		return nil
	}
	switch method {
	case mStatus:
		return s.a.Status(ctx)
	case mStartPairing:
		var r pairingReq
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.StartPairing(ctx, r.Phone)
	case mChats:
		var r account.ChatFilter
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.Chats(ctx, r)
	case mChat:
		var r refReq
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.Chat(ctx, r.Ref)
	case mMessages:
		var r account.MessagesQuery
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.Messages(ctx, r)
	case mSearch:
		var r account.SearchQuery
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.Search(ctx, r)
	case mMedia:
		var r mediaReq
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.Media(ctx, r.Ref, min(r.MaxBytes, MaxMedia))
	case mPreview:
		var r previewReq
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.Preview(ctx, r.Ref, r.MaxSide)
	case mProbeURL:
		var r urlReq
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.ProbeURL(ctx, r.URL)
	case mSend:
		var r account.SendRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return s.a.Send(ctx, r)
	case mMarkRead:
		var r refReq
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, s.a.MarkRead(ctx, r.Ref)
	case mLogout:
		return nil, s.a.Logout(ctx)
	}
	return nil, errUnknownMethod
}

// safeMethod is method when it is one of ours, else "unknown" (the name came from the other side).
func safeMethod(method string) string {
	switch method {
	case mStatus, mStartPairing, mChats, mChat, mMessages, mSearch, mMedia, mPreview, mProbeURL, mSend, mMarkRead,
		mLogout:
		return method
	}
	return "unknown"
}
