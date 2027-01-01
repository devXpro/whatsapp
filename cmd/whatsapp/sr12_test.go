//go:build !e2e

package main

import (
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/devXpro/family-hub/pkg/contract"
	"github.com/devXpro/family-hub/pkg/contract/requests"

	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/server"
)

// H1 of the security review of 1.2.0: what a worker can make main hold over the doors that are not its links. No TCP:
// the connections are pipes with an address.

// pipeListener hands the server the ends of pipes, as connections from the addresses the test says.
type pipeListener struct {
	conns chan net.Conn
	once  sync.Once
	done  chan struct{}
	port  int
}

func newPipeListener() *pipeListener {
	return &pipeListener{conns: make(chan net.Conn), done: make(chan struct{})}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error { l.once.Do(func() { close(l.done) }); return nil }

func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(172, 20, 0, 2), Port: 8080} }

type addressed struct {
	net.Conn
	remote *net.TCPAddr
}

func (c addressed) RemoteAddr() net.Addr { return c.remote }

// dial connects from host 172.20.0.<host>.
func (l *pipeListener) dial(host byte) net.Conn {
	a, b := net.Pipe()
	l.port++
	l.conns <- addressed{Conn: b, remote: &net.TCPAddr{IP: net.IPv4(172, 20, 0, host), Port: 32768 + l.port}}
	return a
}

const theHub, aWorker, anotherWorker = 3, 130, 131

// mainProcess is main's own HTTP server over its real handler, and the hub's key.
func mainProcess(t *testing.T) (*pipeListener, *contract.Signer) {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	jwks := filepath.Join(t.TempDir(), "identity.jwks")
	signer := contract.NewSigner(key)
	require.NoError(t, os.WriteFile(jwks, signer.JWKS(), 0o600))
	v, err := contract.NewVerifier(contract.VerifierConfig{JWKSFile: jwks, Issuer: "https://hub.example.org",
		ModuleID: "whatsapp"})
	require.NoError(t, err)
	svc, err := core.New(core.Config{Manager: fake.NewManager(nil), Store: core.NewMemory()})
	require.NoError(t, err)
	srv := httpServer(":0", server.New(server.Config{Service: svc, Verifier: v, Log: zap.NewNop(), Version: "test",
		Requests: requests.New(), Links: hubworker.NewLinks(), Release: func(string, string) {}}), zap.NewNop())
	ln := newPipeListener()
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return ln, signer
}

// held is what the process holds now, after a collection.
func held() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc + m.StackInuse
}

// mainMemory is the limit of main's container (hub-module.yaml, limits.memory).
const mainMemory = 384 << 20

// A worker reaches main's port for its two links only. What it sends to the other doors, without any identity, must
// not add up in main's memory: main reads a request's whole body (1 MiB) before it looks at who sent it, and its
// header before it knows the path. Main killed for its memory takes everybody's worker with it, and the attacker's
// outlives it until the next main has swept: it can do it again at once.
func TestSR12AWorkerCannotFillMainWithUnsignedRequests(t *testing.T) {
	const conns = 200
	big := bytes.Repeat([]byte("a"), 1<<20)
	for name, send := range map[string]func(c net.Conn){
		"bodies": func(c net.Conn) {
			_, _ = fmt.Fprintf(c, "POST /mcp HTTP/1.1\r\nHost: m\r\nContent-Length: %d\r\n\r\n", len(big))
			_, _ = c.Write(big[:len(big)-1])
		},
		"headers": func(c net.Conn) {
			_, _ = c.Write([]byte("GET " + hubworker.LinkPath + " HTTP/1.1\r\nHost: m\r\nX-A: "))
			_, _ = c.Write(big[:len(big)-4096])
		},
	} {
		t.Run(name, func(t *testing.T) {
			ln, _ := mainProcess(t)
			before := held()
			var wg sync.WaitGroup
			cs := make([]net.Conn, conns)
			for i := range cs {
				cs[i] = ln.dial(aWorker)
				wg.Go(func() { _ = cs[i].SetWriteDeadline(time.Now().Add(500 * time.Millisecond)); send(cs[i]) })
			}
			wg.Wait()
			total := max(held(), before) - before
			t.Logf("%d stalled connections of one worker hold %d MiB of main's %d MiB", conns, total>>20, mainMemory>>20)
			for _, c := range cs {
				_ = c.Close()
			}
			assert.Less(t, total, uint64(mainMemory/8), "what one address may make main hold")
		})
	}
}

// M3, main's share: its soft memory limit is below its container's.
func TestSR12MainsMemoryLimit(t *testing.T) { assert.Less(t, memoryLimit, mainMemory) }

// A header with the hub's longest identity (8 KiB) passes, one that is there to fill memory does not.
func TestSR12HeaderLimit(t *testing.T) {
	ln, _ := mainProcess(t)
	for size, want := range map[int]int{12 << 10: http.StatusUnauthorized, 24 << 10: http.StatusRequestHeaderFieldsTooLarge} {
		c := ln.dial(aWorker)
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		go func() {
			_, _ = fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: m\r\nX-A: %s\r\n\r\n", contract.PathStatus, strings.Repeat("a", size))
		}()
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, want, resp.StatusCode, size)
		_ = c.Close()
	}
}

// signed sends one request of the hub's on c and answers the status.
func signed(t *testing.T, signer *contract.Signer, c net.Conn, scope, path string) int {
	t.Helper()
	now := time.Now().Unix()
	claims := contract.IdentityClaims{Issuer: "https://hub.example.org", Audience: "whatsapp", Client: contract.ClientHub,
		Scope: scope, IssuedAt: now, ExpiresAt: now + 60, ID: rand.Text(), Method: http.MethodGet, Target: path,
		BodyHash: contract.BodyHash(nil)}
	if scope != contract.ScopeRequests {
		claims.Account, claims.Subject, claims.Name, claims.Role = "acc_1", "per_1", "Test", "member"
	}
	tok, err := signer.Sign(claims)
	require.NoError(t, err)
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	_, err = fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: m\r\n%s: %s\r\n\r\n", path, contract.IdentityHeader, tok)
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// refused tells whether main closes c at once, before it is asked anything.
func refused(c net.Conn) bool {
	_ = c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	_, err := c.Read(make([]byte, 1))
	return errors.Is(err, io.EOF)
}

// The hub is never held to the count: it keeps a connection open for every call it has under way and some idle ones,
// all from one address. Neither do the connections of one address count against another's.
func TestSR12TheHubIsNotHeldToTheCount(t *testing.T) {
	ln, signer := mainProcess(t)
	for range 50 {
		assert.Equal(t, http.StatusOK, signed(t, signer, ln.dial(theHub), contract.ScopeStatus, contract.PathStatus))
		assert.Equal(t, http.StatusOK, signed(t, signer, ln.dial(theHub), contract.ScopeRequests, contract.PathRequests))
	}
	for range 32 {
		assert.False(t, refused(ln.dial(aWorker)))
	}
	assert.True(t, refused(ln.dial(aWorker)), "the 33rd that showed nothing")
	assert.False(t, refused(ln.dial(anotherWorker)))
	assert.Equal(t, http.StatusOK, signed(t, signer, ln.dial(theHub), contract.ScopeStatus, contract.PathStatus))
}
