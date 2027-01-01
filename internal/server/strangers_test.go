package server

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// conn is a connection from an address, and whether it was closed.
type conn struct {
	net.Conn
	addr   string
	closed bool
}

func (c *conn) RemoteAddr() net.Addr { return &net.UnixAddr{Name: c.addr} }
func (c *conn) Close() error         { c.closed = true; return nil }

// TestStrangers: an address may hold maxStrangers connections that nobody vouched for; one that ends, becomes a link or
// carries the hub's identity makes room, once.
func TestStrangers(t *testing.T) {
	s := NewStrangers()
	open := func(addr string) *conn {
		c := &conn{addr: addr}
		s.Watch(c, http.StateNew)
		return c
	}
	var cs []*conn
	for range maxStrangers {
		cs = append(cs, open("172.20.0.130:40000"))
	}
	for _, c := range cs {
		require.False(t, c.closed)
	}
	over := open("172.20.0.130:40001")
	assert.True(t, over.closed)
	s.Watch(over, http.StateClosed) // it never counted
	assert.True(t, open("172.20.0.130:40002").closed)
	assert.False(t, open("172.20.0.131:40000").closed, "another address")

	request := func(c net.Conn) *http.Request {
		return httptest.NewRequestWithContext(s.Context(context.Background(), c), http.MethodGet, "/", nil)
	}
	for i, end := range []func(c *conn){
		func(c *conn) { s.Watch(c, http.StateClosed) },
		func(c *conn) { s.Watch(c, http.StateHijacked) },
		func(c *conn) { // before the handler, which may take minutes
			vouched(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				_, counts := s.conns[c]
				assert.False(t, counts)
			})).ServeHTTP(httptest.NewRecorder(), request(c))
		},
		func(c *conn) {
			vouchedByAnswer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})).ServeHTTP(httptest.NewRecorder(), request(c))
		},
	} {
		end(cs[i])
		s.Watch(cs[i], http.StateIdle)
		s.Watch(cs[i], http.StateClosed) // a second end changes nothing
		assert.False(t, open("172.20.0.130:1").closed, i)
		assert.True(t, open("172.20.0.130:1").closed, i)
	}

	// An answer that anybody gets vouches for nobody.
	for _, status := range []int{http.StatusUnauthorized, http.StatusMethodNotAllowed, http.StatusRequestEntityTooLarge} {
		vouchedByAnswer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, "no")
		})).ServeHTTP(httptest.NewRecorder(), request(cs[10]))
	}
	_, counts := s.conns[cs[10]]
	assert.True(t, counts)
}
