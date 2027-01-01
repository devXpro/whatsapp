package ipc

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestSharedSlots: two links share one slot, so their requests run one at a time; a link that stops in the middle of
// a frame, or does not read its answer, loses its connection and gives the slot back.
func TestSharedSlots(t *testing.T) {
	slots := make(chan struct{}, 1)
	entered, leave := make(chan string, 2), make(chan struct{})
	h := func(_ context.Context, method string, _ json.RawMessage) (any, error) {
		if method == "wait" {
			entered <- method
			<-leave
		}
		return nil, nil
	}
	serve := func(timeout time.Duration) (net.Conn, <-chan error) {
		a, b := net.Pipe()
		served := make(chan error, 1)
		go func() { served <- ServeCalls(context.Background(), b, h, ServeOptions{Slots: slots, Timeout: timeout}) }()
		return a, served
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, _ := serve(time.Minute)
	b, _ := serve(time.Minute)
	first, second := NewCaller(a, 0), NewCaller(b, 0)
	defer func() { _ = first.Close(); _ = second.Close() }()

	done := make(chan error, 2)
	go func() { done <- first.Call(ctx, "wait", nil, nil) }()
	<-entered
	go func() { done <- second.Call(ctx, "wait", nil, nil) }()
	select {
	case <-entered:
		t.Fatal("the second link's request ran without a slot")
	case <-time.After(50 * time.Millisecond):
	}
	close(leave)
	require.NoError(t, <-done)
	require.NoError(t, <-done)

	// A frame that stops in the middle.
	c, served := serve(50 * time.Millisecond)
	_, err := readFrame(c, MaxFrame) // ready
	require.NoError(t, err)
	_, err = c.Write([]byte{0, 0, 1, 0, '{'})
	require.NoError(t, err)
	require.Error(t, <-served)
	require.NoError(t, second.Call(ctx, "other", nil, nil), "the slot is free again")

	// An answer nobody reads.
	c, served = serve(50 * time.Millisecond)
	_, err = readFrame(c, MaxFrame)
	require.NoError(t, err)
	req, err := encodeEnvelope(frame{Kind: kindRequest, ID: 1, Method: "other"}, MaxFrame)
	require.NoError(t, err)
	_, err = c.Write(req)
	require.NoError(t, err)
	require.Error(t, <-served)
	require.NoError(t, second.Call(ctx, "other", nil, nil), "the slot is free again")
}
