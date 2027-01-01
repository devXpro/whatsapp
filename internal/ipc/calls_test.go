package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
)

// calls connects a plain Caller to h over a pipe, both with the frame limit maxFrame.
func calls(t *testing.T, maxFrame int, h Handler, onPanic func(string)) (*Caller, <-chan error) {
	t.Helper()
	a, b := net.Pipe()
	served := make(chan error, 1)
	go func() {
		served <- ServeCalls(context.Background(), b, h, ServeOptions{MaxFrame: maxFrame, OnPanic: onPanic})
	}()
	c := NewCaller(a, maxFrame)
	t.Cleanup(func() { _ = c.Close() })
	return c, served
}

func TestPlainCalls(t *testing.T) {
	type body struct {
		S string `json:"s"`
	}
	panicked := make(chan string, 1)
	c, served := calls(t, 4096, func(_ context.Context, method string, raw json.RawMessage) (any, error) {
		var in body
		require.NoError(t, json.Unmarshal(raw, &in))
		switch method {
		case "echo":
			return in, nil
		case "big":
			return body{S: strings.Repeat("x", 8192)}, nil
		case "none":
			return nil, nil
		case "panic":
			panic("MARKER")
		}
		return nil, errors.New("MARKER: an inner error")
	}, func(m string) { panicked <- m })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var out body
	require.NoError(t, c.Call(ctx, "echo", body{S: "hi"}, &out))
	assert.Equal(t, "hi", out.S)
	require.NoError(t, c.Call(ctx, "none", body{}, nil))

	require.ErrorIs(t, c.Call(ctx, "echo", body{S: strings.Repeat("x", 8192)}, &out), ErrFrameTooLarge,
		"a request over the link's limit never leaves")
	require.ErrorIs(t, c.Call(ctx, "big", body{}, &out), account.ErrTooLarge, "an answer over it is an error")
	err := c.Call(ctx, "other", body{}, &out)
	require.ErrorIs(t, err, ErrInternal)
	assert.NotContains(t, err.Error(), "MARKER", "an error's text stays on its side")
	require.ErrorIs(t, c.Call(ctx, "panic", body{}, &out), ErrInternal)
	assert.Equal(t, "panic", <-panicked)
	require.NoError(t, c.Call(ctx, "echo", body{S: "still here"}, &out), "the link outlives all of them")

	require.NoError(t, c.Close())
	require.NoError(t, <-served, "the other side closed the link")
	require.ErrorIs(t, c.Call(ctx, "echo", body{}, &out), account.ErrUnavailable)
}

// TestFrameOverTheLimitEndsTheLink: a side that ignores the limit is cut off before its frame is read.
func TestFrameOverTheLimitEndsTheLink(t *testing.T) {
	a, b := net.Pipe()
	served := make(chan error, 1)
	go func() {
		served <- ServeCalls(context.Background(), b, func(context.Context, string, json.RawMessage) (any, error) {
			return nil, nil
		}, ServeOptions{MaxFrame: 1024})
	}()
	_, err := readFrame(a, MaxFrame) // ready
	require.NoError(t, err)
	_, err = a.Write([]byte{0, 0, 8, 0}) // a frame of 2048 bytes
	require.NoError(t, err)
	select {
	case err := <-served:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the link still runs")
	}
	_, err = a.Read(make([]byte, 1))
	require.Error(t, err, "the connection is closed")
}

// TestGoodbye: a side that is told to stop says so; one that breaks or is closed by the caller does not.
func TestGoodbye(t *testing.T) {
	serve := func(ctx context.Context) (*Caller, net.Conn, <-chan error) {
		a, b := net.Pipe()
		served := make(chan error, 1)
		go func() {
			served <- ServeCalls(ctx, b, func(context.Context, string, json.RawMessage) (any, error) { return nil, nil },
				ServeOptions{})
		}()
		c := NewCaller(a, 0)
		<-c.Ready()
		return c, b, served
	}
	ended := func(c *Caller) {
		t.Helper()
		select {
		case <-c.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("the caller did not see the end")
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	c, _, served := serve(ctx)
	assert.False(t, c.SaidBye())
	cancel()
	ended(c)
	assert.True(t, c.SaidBye(), "told to stop")
	require.NoError(t, <-served)

	c, b, served := serve(context.Background())
	_ = b.Close() // as a crash: the connection just goes
	ended(c)
	assert.False(t, c.SaidBye(), "a crash")
	require.Error(t, <-served)

	c, _, served = serve(context.Background())
	_ = c.Close()
	assert.False(t, c.SaidBye(), "the caller's own close")
	require.NoError(t, <-served)
}

// closedConn is a connection whose other side said goodbye and closed it: a write fails at once, and what was sent
// before is still there to read, a moment later.
type closedConn struct {
	net.Conn
	unread io.Reader
	failed chan struct{} // closed once a write failed
}

func (c *closedConn) Write([]byte) (int, error) {
	close(c.failed)
	return 0, io.ErrClosedPipe
}

func (c *closedConn) Read(b []byte) (int, error) {
	n, err := c.unread.Read(b)
	if errors.Is(err, io.EOF) {
		err = net.ErrClosed
	}
	return n, err
}

func (c *closedConn) SetReadDeadline(time.Time) error { return nil }
func (c *closedConn) Close() error                    { return nil }

// TestGoodbyeBeforeAFailedWrite: a request that meets a side which has just stopped does not hide its goodbye.
func TestGoodbyeBeforeAFailedWrite(t *testing.T) {
	ready, err := encodeEnvelope(frame{Kind: kindReady}, MaxFrame)
	require.NoError(t, err)
	bye, err := encodeEnvelope(frame{Kind: kindBye}, MaxFrame)
	require.NoError(t, err)
	pr, pw := io.Pipe()
	failed := make(chan struct{})
	c := NewCaller(&closedConn{unread: pr, failed: failed}, 0)
	go func() {
		_, _ = pw.Write(ready)
		<-failed // the write has failed, and only now the reader comes to the goodbye
		_, _ = pw.Write(bye)
	}()
	require.ErrorIs(t, c.Call(context.Background(), "x", nil, nil), account.ErrUnavailable)
	assert.True(t, c.SaidBye())
}
