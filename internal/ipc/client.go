package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/preview"
)

// Client is a person's account.Account on the main-process side of the worker's socket.
//
// A call waits for the worker's ready frame, so calls made while the worker opens its Account queue up (bounded
// by their contexts). Once the socket breaks, every call answers account.ErrUnavailable at once.
type Client struct {
	conn net.Conn

	ready     chan struct{}
	readyOnce sync.Once
	done      chan struct{}
	closeOnce sync.Once

	out chan []byte // frames for the writer

	mu      sync.Mutex
	nextID  uint64
	pending map[uint64]chan frame
}

var _ account.Account = (*Client)(nil)

// NewClient starts the client on conn, which already carried the params (WriteParams). The client owns conn.
func NewClient(conn net.Conn) *Client {
	c := &Client{
		conn:    conn,
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
		out:     make(chan []byte),
		pending: map[uint64]chan frame{},
	}
	go c.readLoop()
	go c.writeLoop()
	return c
}

// Ready is closed when the worker has opened its Account.
func (c *Client) Ready() <-chan struct{} { return c.ready }

// Done is closed when the socket is closed or broken.
func (c *Client) Done() <-chan struct{} { return c.done }

// Close closes the socket; the worker sees it and exits.
func (c *Client) Close() error {
	c.shutdown()
	return nil
}

func (c *Client) shutdown() {
	c.closeOnce.Do(func() {
		close(c.done)
		_ = c.conn.Close()
	})
}

func (c *Client) readLoop() {
	defer c.shutdown()
	for {
		raw, err := readFrame(c.conn, MaxFrame)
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
			c.mu.Lock()
			ch, ok := c.pending[f.ID]
			delete(c.pending, f.ID)
			c.mu.Unlock()
			if ok {
				ch <- f // buffered: never blocks
			}
		default:
			return
		}
	}
}

func (c *Client) writeLoop() {
	for {
		select {
		case b := <-c.out:
			if _, err := c.conn.Write(b); err != nil {
				c.shutdown()
				return
			}
		case <-c.done:
			return
		}
	}
}

// send queues an encoded frame; false when the context ended or the socket is gone first.
func (c *Client) send(ctx context.Context, b []byte) bool {
	select {
	case c.out <- b:
		return true
	case <-ctx.Done():
		return false
	case <-c.done:
		return false
	}
}

// call runs method with in as the body and decodes the answer into out (nil: no body).
func (c *Client) call(ctx context.Context, method string, in, out any) error {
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
	ch := make(chan frame, 1)
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	c.pending[id] = ch
	c.mu.Unlock()
	drop := func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}

	f := frame{Kind: kindRequest, ID: id, Method: method, Body: body}
	if dl, ok := ctx.Deadline(); ok {
		f.Deadline = dl
	}
	b, err := encodeEnvelope(f)
	if err != nil {
		drop()
		return err
	}
	if !c.send(ctx, b) {
		drop()
		if err := ctx.Err(); err != nil {
			return err
		}
		return account.ErrUnavailable
	}
	select {
	case r := <-ch:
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
		drop()
		return account.ErrUnavailable
	case <-ctx.Done():
		drop()
		if cb, err := encodeEnvelope(frame{Kind: kindCancel, ID: id}); err == nil {
			go c.send(context.WithoutCancel(ctx), cb) // ends with the socket at the latest
		}
		return ctx.Err()
	}
}

func encodeEnvelope(f frame) ([]byte, error) {
	raw, err := marshal(f)
	if err != nil {
		return nil, errors.New("ipc: a frame does not encode")
	}
	return encodeFrame(raw)
}

// Status implements account.Account.
func (c *Client) Status(ctx context.Context) (account.Status, error) {
	var s account.Status
	err := c.call(ctx, mStatus, struct{}{}, &s)
	return s, err
}

// StartPairing implements account.Account.
func (c *Client) StartPairing(ctx context.Context, phone string) (account.Pairing, error) {
	var p account.Pairing
	err := c.call(ctx, mStartPairing, pairingReq{Phone: phone}, &p)
	return p, err
}

// Chats implements account.Account.
func (c *Client) Chats(ctx context.Context, f account.ChatFilter) ([]account.Chat, error) {
	var cs []account.Chat
	err := c.call(ctx, mChats, f, &cs)
	return cs, err
}

// Chat implements account.Account.
func (c *Client) Chat(ctx context.Context, ref string) (account.Chat, error) {
	var ch account.Chat
	err := c.call(ctx, mChat, refReq{Ref: ref}, &ch)
	return ch, err
}

// Messages implements account.Account.
func (c *Client) Messages(ctx context.Context, q account.MessagesQuery) ([]account.Message, error) {
	var ms []account.Message
	err := c.call(ctx, mMessages, q, &ms)
	return ms, err
}

// Search implements account.Account.
func (c *Client) Search(ctx context.Context, q account.SearchQuery) ([]account.Message, error) {
	var ms []account.Message
	err := c.call(ctx, mSearch, q, &ms)
	return ms, err
}

// Media implements account.Account. maxBytes is lowered to MaxMedia, so the answer fits a frame; an answer with more
// than maxBytes of data (a worker that ignored the limit) is refused with account.ErrTooLarge.
func (c *Client) Media(ctx context.Context, ref string, maxBytes int64) (account.Media, error) {
	maxBytes = min(maxBytes, MaxMedia)
	var m account.Media
	if err := c.call(ctx, mMedia, mediaReq{Ref: ref, MaxBytes: maxBytes}, &m); err != nil {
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
	if err := c.call(ctx, mPreview, previewReq{Ref: ref, MaxSide: maxSide}, &m); err != nil {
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
	err := c.call(ctx, mProbeURL, urlReq{URL: url}, &u)
	return u, err
}

// Send implements account.Account.
func (c *Client) Send(ctx context.Context, r account.SendRequest) (account.Sent, error) {
	var s account.Sent
	err := c.call(ctx, mSend, r, &s)
	return s, err
}

// MarkRead implements account.Account.
func (c *Client) MarkRead(ctx context.Context, ref string) error {
	return c.call(ctx, mMarkRead, refReq{Ref: ref}, nil)
}

// Logout implements account.Account.
func (c *Client) Logout(ctx context.Context) error {
	return c.call(ctx, mLogout, struct{}{}, nil)
}
