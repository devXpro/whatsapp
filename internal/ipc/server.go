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

// maxInFlight caps the requests a link runs at once unless ServeOptions says otherwise; the reader waits for a free
// slot.
const maxInFlight = 64

var (
	errUnknownMethod = errors.New("ipc: an unknown method")
	errBroke         = errors.New("ipc: the socket broke")
)

// handlerGrace is how long Serve waits, once the socket is gone, for requests that ignore their canceled context.
const handlerGrace = 5 * time.Second

// byeTimeout bounds the goodbye to a side that does not read any more.
const byeTimeout = time.Second

// Serve serves a on conn (the worker side) until the socket closes or ctx ends, then cancels the running requests,
// waits for them (at most handlerGrace) and returns. It first sends the ready frame. The error is nil when the
// main process closed the socket. A request that panics is answered as an internal error and the worker goes on;
// onPanic (may be nil) hears the method only, never the panic value (it may hold personal data).
func Serve(ctx context.Context, conn net.Conn, a account.Account, onPanic func(method string)) error {
	return ServeCalls(ctx, conn, accountHandler{a: a}.dispatch, ServeOptions{OnPanic: func(method string) {
		if onPanic != nil {
			onPanic(safeMethod(method))
		}
	}})
}

// Handler answers one request of a link: the value whose JSON becomes the answer's body (nil: no body), or an error,
// which crosses as its code only (an account.Error's, a context error's, else "internal"), never as its text.
type Handler func(ctx context.Context, method string, body json.RawMessage) (any, error)

// ServeOptions tune ServeCalls.
type ServeOptions struct {
	// MaxFrame is the largest frame either way, the same as the caller's (NewCaller); 0 is the package's MaxFrame.
	MaxFrame int
	// MaxInFlight is how many requests run at once; 0 is 64.
	MaxInFlight int
	// Slots, when set, bounds the frames in memory over every link that shares it, to its capacity: a frame takes a
	// slot before its body is read, and a request keeps it until its answer is handed to the connection.
	Slots chan struct{}
	// Timeout, when set, is how long the rest of a frame that began, and the write of an answer, may take; then the
	// link is closed. It keeps a side that stops in the middle from holding slots.
	Timeout time.Duration
	// OnPanic (may be nil) hears the method of a request that panicked. The name came from the other side: log it
	// only when it is one of yours.
	OnPanic func(method string)
}

// ServeCalls is the answering side of a link: it sends the ready frame, then runs h for every request of a Caller
// until the connection closes or ctx ends; then it cancels the running requests, waits for them (at most
// handlerGrace) and returns, nil when the other side closed the connection or ctx ended. It closes conn, and when ctx
// ended it says goodbye first (Caller.SaidBye).
func ServeCalls(ctx context.Context, conn net.Conn, h Handler, o ServeOptions) error {
	said := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { // told to stop: say so, then close
		defer close(said)
		if b, err := encodeEnvelope(frame{Kind: kindBye}, MaxFrame); err == nil {
			_ = conn.SetWriteDeadline(time.Now().Add(byeTimeout))
			_, _ = conn.Write(b) // a frame is one Write, so it never splits another
		}
		_ = conn.Close()
	})
	told := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		if stop() { // not told to stop: nothing to say
			_ = conn.Close()
			return
		}
		<-said // a worker exits right after this: the goodbye must be out
	}()

	limit := frameLimit(o.MaxFrame)
	s := &server{h: h, max: limit, conn: conn, out: make(chan []byte), done: ctx.Done(), onPanic: o.OnPanic,
		timeout: o.Timeout,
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
		cancel()
		if told.Err() == nil { // the socket is broken: the reader must not wait on it
			_ = conn.Close()
		}
	})

	ready, _ := encodeEnvelope(frame{Kind: kindReady}, limit)
	if !s.send(ready) {
		return errors.New("ipc: the socket is closed")
	}
	inFlight := o.MaxInFlight
	if inFlight <= 0 {
		inFlight = maxInFlight
	}
	sem := make(chan struct{}, inFlight)
	for {
		f, release, err := s.next(ctx, o.Slots)
		if err != nil {
			cancel()
			if told.Err() != nil || errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		if f.Kind != kindRequest {
			release()
			if f.Kind == kindCancel {
				s.cancel(f.ID)
				continue
			}
			cancel()
			return errors.New("ipc: an unexpected frame")
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			release()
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
			defer release()
			defer s.untrack(f.ID)
			s.send(s.handle(rctx, f))
		})
	}
}

type server struct {
	h       Handler
	max     int
	conn    net.Conn
	out     chan []byte
	done    <-chan struct{}
	onPanic func(method string)
	timeout time.Duration

	mu      sync.Mutex
	running map[uint64]context.CancelFunc
}

// next reads one frame, holding one of slots (when set) from before its body until release is called.
func (s *server) next(ctx context.Context, slots chan struct{}) (f frame, release func(), err error) {
	n, err := readLength(s.conn, uint32(s.max)) //nolint:gosec // G115: at most MaxFrame
	if errors.Is(err, io.EOF) {
		return frame{}, nil, err
	}
	if err != nil {
		return frame{}, nil, errBroke
	}
	release = func() {}
	if slots != nil {
		select {
		case slots <- struct{}{}:
			release = func() { <-slots }
		case <-ctx.Done():
			return frame{}, nil, context.Canceled
		}
	}
	stop := s.watch()
	raw, err := readBody(s.conn, n)
	stop()
	if err != nil {
		release()
		return frame{}, nil, errBroke
	}
	if f, err = decodeFrame(raw); err != nil {
		release()
		return frame{}, nil, err
	}
	return f, release, nil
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

// watch closes the connection unless the answered func is called within ServeOptions.Timeout.
func (s *server) watch() (stop func()) {
	if s.timeout <= 0 {
		return func() {}
	}
	t := time.AfterFunc(s.timeout, func() { _ = s.conn.Close() })
	return func() { t.Stop() }
}

func (s *server) writeLoop() {
	for {
		select {
		case b := <-s.out:
			stop := s.watch()
			_, err := s.conn.Write(b)
			stop()
			if err != nil {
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
				s.onPanic(f.Method)
			}
			out = errorFrame(f.ID, ErrInternal)
		}
	}()
	res, err := s.h(ctx, f.Method, f.Body)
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
	b, err := encodeEnvelope(frame{Kind: kindResponse, ID: f.ID, Body: body}, min(s.max, answerLimit(f.Method)))
	if errors.Is(err, ErrFrameTooLarge) {
		return errorFrame(f.ID, account.ErrTooLarge)
	}
	if err != nil {
		return errorFrame(f.ID, ErrInternal)
	}
	return b
}

func errorFrame(id uint64, err error) []byte {
	b, _ := encodeEnvelope(frame{Kind: kindResponse, ID: id, Err: errorCode(err)}, MaxFrame)
	return b
}

// accountHandler serves an account.Account.
type accountHandler struct{ a account.Account }

// dispatch decodes the body for method and calls the Account. A nil answer with no error means "no body".
func (s accountHandler) dispatch(ctx context.Context, method string, body json.RawMessage) (any, error) {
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
