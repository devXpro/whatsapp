package ipc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/preview"
)

// Client is a person's account.Account on the main-process side of the worker's account link.
type Client struct{ *Caller }

// Caller is the asking side of a link: it sends requests and matches the answers by id. Client is one with
// account.Account's methods; a worker asks for its records through a plain one. The other side is ServeCalls.
//
// A call waits for the other side's ready frame, so calls made while a worker opens its Account queue up (bounded
// by their contexts). Once the link breaks, every call answers account.ErrUnavailable at once.
type Caller struct {
	conn net.Conn
	max  int // the largest frame it reads and writes

	ready     chan struct{}
	readyOnce sync.Once
	done      chan struct{}
	closeOnce sync.Once
	bye       atomic.Bool

	out chan []byte // frames for the writer

	mu     sync.Mutex
	nextID uint64
	// pending are the requests that were sent and not answered yet, those nobody waits for any more too: the other
	// side answers each once, and what answers none of them is not read on.
	pending map[uint64]*call
	large   int // how many of them may have an answer over maxAnswer
}

// call is a request on its way.
type call struct {
	answer chan frame // buffered: the reader never waits
	limit  int        // the largest frame its answer may be
}

var (
	_ account.Account = (*Client)(nil)
	_ account.Records = (*Caller)(nil)
)

// NewClient starts the client on conn, which already carried the params (WriteParams). The client owns conn.
func NewClient(conn net.Conn) *Client { return &Client{Caller: NewCaller(conn, MaxFrame)} }

// NewCaller starts a caller on conn and owns it. No frame either way may be larger than maxFrame bytes (at most
// MaxFrame; 0 is MaxFrame), and the other side must serve with the same limit.
func NewCaller(conn net.Conn, maxFrame int) *Caller {
	c := &Caller{
		conn:    conn,
		max:     frameLimit(maxFrame),
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
		out:     make(chan []byte),
		pending: map[uint64]*call{},
	}
	go c.readLoop()
	go c.writeLoop()
	return c
}

// Ready is closed when the other side is ready: a worker has opened its Account.
func (c *Caller) Ready() <-chan struct{} { return c.ready }

// Done is closed when the link is closed or broken.
func (c *Caller) Done() <-chan struct{} { return c.done }

// SaidBye tells, once Done is closed, whether the other side ended the link because it was told to stop (ServeCalls's
// ctx ended) rather than by a crash or a broken connection.
func (c *Caller) SaidBye() bool { return c.bye.Load() }

// Close closes the link; the other side sees it. A worker whose account link closes exits.
func (c *Caller) Close() error {
	c.shutdown()
	return nil
}

func (c *Caller) shutdown() {
	c.closeOnce.Do(func() {
		close(c.done)
		_ = c.conn.Close()
	})
}

func (c *Caller) readLoop() {
	defer c.shutdown()
	for {
		n, err := readLength(c.conn, uint32(c.max)) //nolint:gosec // G115: at most MaxFrame
		if err != nil || (n > maxAnswer && !c.expectsLarge()) {
			return
		}
		raw, err := readBody(c.conn, n)
		if err != nil {
			return
		}
		f, err := decodeFrame(raw)
		if err != nil {
			return // a worker that breaks the protocol is cut off (and restarted by the supervisor)
		}
		switch f.Kind {
		case kindReady:
			c.readyOnce.Do(func() { close(c.ready) })
		case kindResponse:
			p := c.take(f.ID)
			if p == nil || len(raw) > p.limit {
				return
			}
			p.answer <- f
		case kindBye:
			c.bye.Store(true)
			return
		default:
			return
		}
	}
}

// add notes a request to be sent and answers its id.
func (c *Caller) add(p *call) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	c.pending[c.nextID] = p
	if p.limit > maxAnswer {
		c.large++
	}
	return c.nextID
}

// take removes the request id, or answers nil when there is none.
func (c *Caller) take(id uint64) *call {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.pending[id]
	delete(c.pending, id)
	if p != nil && p.limit > maxAnswer {
		c.large--
	}
	return p
}

func (c *Caller) expectsLarge() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.large > 0
}

func (c *Caller) writeLoop() {
	for {
		select {
		case b := <-c.out:
			if _, err := c.conn.Write(b); err != nil {
				// The other side may have said goodbye just before it closed: the reader still finds that, then the end.
				_ = c.conn.SetReadDeadline(time.Now().Add(byeTimeout))
				return
			}
		case <-c.done:
			return
		}
	}
}

// send queues an encoded frame; false when the context ended or the socket is gone first.
func (c *Caller) send(ctx context.Context, b []byte) bool {
	select {
	case c.out <- b:
		return true
	case <-ctx.Done():
		return false
	case <-c.done:
		return false
	}
}

// Call runs method with in as the body and decodes the answer into out (nil: no body). A request over the frame
// limit is ErrFrameTooLarge, and the link goes on.
func (c *Caller) Call(ctx context.Context, method string, in, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-c.ready:
	case <-c.done:
		return account.ErrUnavailable
	case <-ctx.Done():
		return ctx.Err()
	}
	body, err := marshal(in)
	if err != nil {
		return errors.New("ipc: a request does not encode")
	}
	p := &call{answer: make(chan frame, 1), limit: min(c.max, answerLimit(method))}
	id := c.add(p)
	f := frame{Kind: kindRequest, ID: id, Method: method, Body: body}
	if dl, ok := ctx.Deadline(); ok {
		f.Deadline = dl
	}
	b, err := encodeEnvelope(f, c.max)
	if err != nil {
		c.take(id)
		return err
	}
	if !c.send(ctx, b) {
		c.take(id) // it never left: no answer comes
		if err := ctx.Err(); err != nil {
			return err
		}
		return account.ErrUnavailable
	}
	select {
	case r := <-p.answer:
		if r.Err != "" {
			return codeError(r.Err)
		}
		if out == nil {
			return nil
		}
		if err := json.Unmarshal(r.Body, out); err != nil {
			return ErrInternal
		}
		return nil
	case <-c.done:
		return account.ErrUnavailable
	case <-ctx.Done():
		if cb, err := encodeEnvelope(frame{Kind: kindCancel, ID: id}, c.max); err == nil {
			go c.send(context.WithoutCancel(ctx), cb) // ends with the socket at the latest
		}
		return ctx.Err()
	}
}

// encodeEnvelope is f as a frame of at most limit bytes.
func encodeEnvelope(f frame, limit int) ([]byte, error) {
	raw, err := marshal(f)
	if err != nil {
		return nil, errors.New("ipc: a frame does not encode")
	}
	if len(raw) > limit {
		return nil, ErrFrameTooLarge
	}
	return encodeFrame(raw)
}

// frameLimit is a link's frame limit: n, at most MaxFrame; 0 or less is MaxFrame.
func frameLimit(n int) int {
	if n <= 0 || n > MaxFrame {
		return MaxFrame
	}
	return n
}

// maxItems is how many items an answer may have when the request names no limit.
const maxItems = 1000

// list is an answer's list of at most max items (0: maxItems). It reads no further than that: a worker gone bad could
// send a frame of empty items, which would become a few hundred times its size.
type list[T any] struct {
	max   int
	items []T
}

// UnmarshalJSON implements json.Unmarshaler.
func (l *list[T]) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		return nil
	}
	n := l.max
	if n <= 0 {
		n = maxItems
	}
	d := json.NewDecoder(bytes.NewReader(b))
	if t, err := d.Token(); err != nil || t != json.Delim('[') {
		return ErrInternal
	}
	l.items = []T{}
	for len(l.items) < n && d.More() {
		var v T
		if err := d.Decode(&v); err != nil {
			return ErrInternal
		}
		l.items = append(l.items, v)
	}
	return nil
}

// Status implements account.Account.
func (c *Client) Status(ctx context.Context) (account.Status, error) {
	var s account.Status
	err := c.Call(ctx, mStatus, struct{}{}, &s)
	return s, err
}

// StartPairing implements account.Account.
func (c *Client) StartPairing(ctx context.Context, phone string) (account.Pairing, error) {
	var p account.Pairing
	err := c.Call(ctx, mStartPairing, pairingReq{Phone: phone}, &p)
	return p, err
}

// Chats implements account.Account.
func (c *Client) Chats(ctx context.Context, f account.ChatFilter) ([]account.Chat, error) {
	cs := list[account.Chat]{max: f.Limit}
	err := c.Call(ctx, mChats, f, &cs)
	return cs.items, err
}

// Chat implements account.Account.
func (c *Client) Chat(ctx context.Context, ref string) (account.Chat, error) {
	var ch account.Chat
	err := c.Call(ctx, mChat, refReq{Ref: ref}, &ch)
	return ch, err
}

// Messages implements account.Account.
func (c *Client) Messages(ctx context.Context, q account.MessagesQuery) ([]account.Message, error) {
	ms := list[account.Message]{max: q.Limit}
	err := c.Call(ctx, mMessages, q, &ms)
	return ms.items, err
}

// Search implements account.Account.
func (c *Client) Search(ctx context.Context, q account.SearchQuery) ([]account.Message, error) {
	ms := list[account.Message]{max: q.Limit}
	err := c.Call(ctx, mSearch, q, &ms)
	return ms.items, err
}

// Media implements account.Account. maxBytes is lowered to MaxMedia, so the answer fits a frame; an answer with more
// than maxBytes of data (a worker that ignored the limit) is refused with account.ErrTooLarge.
func (c *Client) Media(ctx context.Context, ref string, maxBytes int64) (account.Media, error) {
	maxBytes = min(maxBytes, MaxMedia)
	var m account.Media
	if err := c.Call(ctx, mMedia, mediaReq{Ref: ref, MaxBytes: maxBytes}, &m); err != nil {
		return account.Media{}, err
	}
	if int64(len(m.Data)) > maxBytes {
		clear(m.Data)
		return account.Media{}, account.ErrTooLarge
	}
	return m, nil
}

// Preview implements account.Account. An answer of more than preview.MaxImage bytes (a worker that ignored the
// limit) is refused with account.ErrTooLarge.
func (c *Client) Preview(ctx context.Context, ref string, maxSide int) (account.Media, error) {
	var m account.Media
	if err := c.Call(ctx, mPreview, previewReq{Ref: ref, MaxSide: maxSide}, &m); err != nil {
		return account.Media{}, err
	}
	if len(m.Data) > preview.MaxImage {
		clear(m.Data)
		return account.Media{}, account.ErrTooLarge
	}
	return m, nil
}

// ProbeURL implements account.Account.
func (c *Client) ProbeURL(ctx context.Context, url string) (account.URLInfo, error) {
	var u account.URLInfo
	err := c.Call(ctx, mProbeURL, urlReq{URL: url}, &u)
	return u, err
}

// Send implements account.Account.
func (c *Client) Send(ctx context.Context, r account.SendRequest) (account.Sent, error) {
	var s account.Sent
	err := c.Call(ctx, mSend, r, &s)
	return s, err
}

// MarkRead implements account.Account.
func (c *Client) MarkRead(ctx context.Context, ref string) error {
	return c.Call(ctx, mMarkRead, refReq{Ref: ref}, nil)
}

// Logout implements account.Account.
func (c *Client) Logout(ctx context.Context) error {
	return c.Call(ctx, mLogout, struct{}{}, nil)
}
