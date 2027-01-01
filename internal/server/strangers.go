package server

import (
	"context"
	"net"
	"net/http"
	"sync"
)

// maxStrangers is how many connections one address may hold that have not shown the hub's identity. Before that is
// checked, a connection can make the module hold a request's whole body (1 MiB, contract.MaxBodyBytes) and header.
const maxStrangers = 32

// Strangers counts, by address, the connections of an http.Server that nobody has vouched for, and closes those over
// maxStrangers: a worker reaches this port too, for its two links, and one that was taken over must not fill the
// module's memory with what it sends to the other doors. The hub opens as many connections as it has calls, so its own
// must not count for long: one is the hub's from the first request with a valid identity on, which a worker never has.
// A link does not count either, once it is open.
type Strangers struct {
	mu    sync.Mutex
	conns map[net.Conn]string // those that count, with their address
	held  map[string]int      // how many of an address
}

// NewStrangers returns a count for one server: set Watch as its ConnState and Context as its ConnContext.
func NewStrangers() *Strangers {
	return &Strangers{conns: map[net.Conn]string{}, held: map[string]int{}}
}

// Watch is an http.Server.ConnState.
func (s *Strangers) Watch(c net.Conn, state http.ConnState) {
	switch state {
	case http.StateNew:
		if !s.add(c) {
			_ = c.Close()
		}
	case http.StateHijacked, http.StateClosed:
		s.drop(c)
	}
}

type connKey struct{}

// Context is an http.Server.ConnContext: it lets a request end the count of its connection (vouch).
func (s *Strangers) Context(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, func() { s.drop(c) })
}

func (s *Strangers) add(c net.Conn) bool {
	addr := c.RemoteAddr().String()
	if host, _, err := net.SplitHostPort(addr); err == nil {
		addr = host
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held[addr] >= maxStrangers {
		return false
	}
	s.held[addr]++
	s.conns[c] = addr
	return true
}

func (s *Strangers) drop(c net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	addr, counts := s.conns[c]
	if !counts {
		return
	}
	delete(s.conns, c)
	if s.held[addr]--; s.held[addr] == 0 {
		delete(s.held, addr)
	}
}

// vouch says that r carried the hub's identity: its connection is the hub's.
func vouch(r *http.Request) {
	if drop, ok := r.Context().Value(connKey{}).(func()); ok {
		drop()
	}
}

// vouched is h behind a check of the identity: whatever gets here is the hub's.
func vouched(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vouch(r)
		h.ServeHTTP(w, r)
	})
}

// vouchedByAnswer is for a handler that checks the identity itself (requests.Client): it answers 2xx only after that.
func vouchedByAnswer(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(answerWriter{ResponseWriter: w, r: r}, r)
	})
}

type answerWriter struct {
	http.ResponseWriter
	r *http.Request
}

func (w answerWriter) WriteHeader(status int) {
	if status >= 200 && status <= 299 {
		vouch(w.r)
	}
	w.ResponseWriter.WriteHeader(status)
}
