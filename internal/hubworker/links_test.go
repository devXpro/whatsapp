package hubworker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newCreated is a worker as the hub makes its id and token.
func newCreated() Created {
	id, token := make([]byte, 8), make([]byte, tokenBytes)
	_, _ = rand.Read(id)
	_, _ = rand.Read(token)
	return Created{ID: "w-" + hex.EncodeToString(id), Token: base64.RawURLEncoding.EncodeToString(token)}
}

// serveLinks serves l on ln as the module's server does; its ReadTimeout is short so that a link that kept it would
// break.
func serveLinks(t *testing.T, l *Links, ln net.Listener) {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("GET "+LinkPath, l)
	srv := &http.Server{Handler: mux, ReadTimeout: 300 * time.Millisecond}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
}

// endpoint serves l on a unix socket (no ports of the machine's are used up) and answers the Env of a worker that
// dials it, still without an id and a token.
func endpoint(t *testing.T, l *Links) Env {
	t.Helper()
	dir, err := os.MkdirTemp("", "wa")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	require.NoError(t, err)
	serveLinks(t, l, ln)
	return Env{ModuleURL: "http://module:8080", Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
}

// tcpEndpoint is endpoint over TCP with the worker's own dialer, as in production.
func tcpEndpoint(t *testing.T, l *Links) Env {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	serveLinks(t, l, ln)
	return Env{ModuleURL: "http://" + ln.Addr().String()}
}

// as is e for a worker with id and token.
func (e Env) as(id, token string) Env {
	e.ID, e.Token = id, token
	return e
}

// open makes one try of a worker with env e for a link.
func open(t *testing.T, e Env, link string) (net.Conn, error) {
	t.Helper()
	base, err := url.Parse(e.ModuleURL)
	require.NoError(t, err)
	conn, err := e.try(context.Background(), base, link)
	if err == nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	return conn, err
}

func isOpen(p *Pair) bool {
	select {
	case <-p.Open():
		return true
	default:
		return false
	}
}

func waitOpen(t *testing.T, p *Pair) {
	t.Helper()
	select {
	case <-p.Open():
	case <-time.After(5 * time.Second):
		t.Fatal("the links are not open")
	}
}

// says checks that what from writes arrives at to.
func says(t *testing.T, from, to net.Conn, words string) {
	t.Helper()
	_, err := io.WriteString(from, words)
	require.NoError(t, err)
	got := make([]byte, len(words))
	_ = to.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err = io.ReadFull(to, got)
	require.NoError(t, err)
	assert.Equal(t, words, string(got))
}

// TestLinksCannotBeSwapped: of two workers that are expected at once, neither opens a link of the other's with what it
// knows: not with its own id and the other's token, not with the other's id and its own. Each Pair gets exactly the
// connections of its own worker.
func TestLinksCannotBeSwapped(t *testing.T) {
	l := NewLinks()
	base := endpoint(t, l)
	a, b := newCreated(), newCreated()
	pa, err := l.Expect(a)
	require.NoError(t, err)
	pb, err := l.Expect(b)
	require.NoError(t, err)

	for _, mixed := range []Created{{ID: a.ID, Token: b.Token}, {ID: b.ID, Token: a.Token}} {
		for _, link := range []string{LinkAccount, LinkRecords} {
			_, err := open(t, base.as(mixed.ID, mixed.Token), link)
			require.Error(t, err)
		}
	}
	assert.Empty(t, pa.conns, "a refused try takes nothing")
	assert.Empty(t, pb.conns)

	for _, w := range []struct {
		c Created
		p *Pair
	}{{a, pa}, {b, pb}} {
		env := base.as(w.c.ID, w.c.Token)
		acct, err := open(t, env, LinkAccount)
		require.NoError(t, err)
		recs, err := open(t, env, LinkRecords)
		require.NoError(t, err)
		waitOpen(t, w.p)
		mainAcct, mainRecs := w.p.Conns()
		says(t, acct, mainAcct, "account of "+w.c.ID)
		says(t, recs, mainRecs, "records of "+w.c.ID)
		says(t, mainAcct, acct, "params for "+w.c.ID)
	}
}

// TestLinksUnderAttack is the same with many workers at once, each of which also tries every other's id with its own
// token and the other way round, while the right ones open: whatever the order, a Pair holds its own worker's links.
func TestLinksUnderAttack(t *testing.T) {
	l := NewLinks()
	base := endpoint(t, l)
	const n = 8
	workers := make([]Created, n)
	pairs := make([]*Pair, n)
	for i := range workers {
		workers[i] = newCreated()
	}
	var wg sync.WaitGroup
	for i := range workers {
		for j := range workers {
			if i == j {
				continue
			}
			wg.Go(func() {
				e := base.as(workers[j].ID, workers[i].Token)
				for _, link := range []string{LinkRecords, LinkAccount} {
					u, _ := url.Parse(base.ModuleURL)
					if conn, err := e.try(context.Background(), u, link); err == nil {
						t.Errorf("worker %d opened a link of worker %d", i, j)
						_ = conn.Close()
					}
				}
			})
		}
		wg.Go(func() { // the worker itself, early too: it tries until it is expected
			e := base.as(workers[i].ID, workers[i].Token)
			acct, recs, err := e.dial(context.Background())
			if !assert.NoError(t, err) {
				return
			}
			t.Cleanup(func() { _ = acct.Close(); _ = recs.Close() })
			_, _ = io.WriteString(acct, "a"+e.ID)
			_, _ = io.WriteString(recs, "r"+e.ID)
		})
	}
	for i := range workers {
		p, err := l.Expect(workers[i])
		require.NoError(t, err)
		pairs[i] = p
	}
	wg.Wait()
	for i, p := range pairs {
		waitOpen(t, p)
		acct, recs := p.Conns()
		for conn, want := range map[net.Conn]string{acct: "a" + workers[i].ID, recs: "r" + workers[i].ID} {
			got := make([]byte, len(want))
			_, err := io.ReadFull(conn, got)
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		}
	}
	assert.Empty(t, l.pairs, "every id is spent")
}

// TestEachLinkOnce: a link opens once, also for its own worker, and once both are open the id is good for nothing.
func TestEachLinkOnce(t *testing.T) {
	l := NewLinks()
	c := newCreated()
	p, err := l.Expect(c)
	require.NoError(t, err)
	env := endpoint(t, l).as(c.ID, c.Token)
	first, err := open(t, env, LinkAccount)
	require.NoError(t, err)
	_, err = open(t, env, LinkAccount)
	require.Error(t, err, "the link is open")
	assert.False(t, isOpen(p), "one link is no pair")
	_, err = open(t, env, LinkRecords)
	require.NoError(t, err)
	waitOpen(t, p)
	for _, link := range []string{LinkAccount, LinkRecords} {
		_, err = open(t, env, link)
		require.Error(t, err)
	}
	acct, _ := p.Conns()
	says(t, first, acct, "still the first one")
}

// TestConcurrentDialsOfOneLink: of many tries for one link at once, one wins.
func TestConcurrentDialsOfOneLink(t *testing.T) {
	l := NewLinks()
	c := newCreated()
	_, err := l.Expect(c)
	require.NoError(t, err)
	env := endpoint(t, l).as(c.ID, c.Token)
	base, err := url.Parse(env.ModuleURL)
	require.NoError(t, err)
	won := make(chan net.Conn, 20)
	var wg sync.WaitGroup
	for range cap(won) {
		wg.Go(func() {
			if conn, err := env.try(context.Background(), base, LinkAccount); err == nil {
				won <- conn
			}
		})
	}
	wg.Wait()
	require.Len(t, won, 1)
	_ = (<-won).Close()
}

// raw sends one request as it is and answers all that comes back.
func raw(t *testing.T, base Env, request string) string {
	t.Helper()
	conn, err := base.Dial(context.Background(), "", "")
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_, err = io.WriteString(conn, request)
	require.NoError(t, err)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return fmt.Sprintf("%d %q", resp.StatusCode, body)
}

// TestRefusalsLookAlike: whatever is wrong, the answer is an empty 401, and the worker can still open its links after.
func TestRefusalsLookAlike(t *testing.T) {
	l := NewLinks()
	c := newCreated()
	p, err := l.Expect(c)
	require.NoError(t, err)
	base := endpoint(t, l)
	stranger := newCreated()
	head := func(link, id, auth, upgrade string) string {
		var b strings.Builder
		b.WriteString("GET " + LinkPath + "?link=" + link + " HTTP/1.1\r\nHost: module\r\nConnection: Upgrade\r\n")
		for k, v := range map[string]string{"Upgrade": upgrade, HeaderID: id, "Authorization": auth} {
			if v != "" {
				b.WriteString(k + ": " + v + "\r\n")
			}
		}
		return b.String() + "\r\n"
	}
	bearer := "Bearer " + c.Token
	for name, request := range map[string]string{
		"an unknown id":          head(LinkAccount, stranger.ID, bearer, LinkProtocol),
		"a wrong token":          head(LinkAccount, c.ID, "Bearer "+stranger.Token, LinkProtocol),
		"a shorter token":        head(LinkAccount, c.ID, bearer[:len(bearer)-1], LinkProtocol),
		"a longer token":         head(LinkAccount, c.ID, bearer+"A", LinkProtocol),
		"an empty token":         head(LinkAccount, c.ID, "Bearer ", LinkProtocol),
		"no token":               head(LinkAccount, c.ID, "", LinkProtocol),
		"another scheme":         head(LinkAccount, c.ID, "Basic "+c.Token, LinkProtocol),
		"no id":                  head(LinkAccount, "", bearer, LinkProtocol),
		"an unknown link":        head("both", c.ID, bearer, LinkProtocol),
		"no link":                head("", c.ID, bearer, LinkProtocol),
		"another protocol":       head(LinkAccount, c.ID, bearer, "websocket"),
		"no upgrade":             head(LinkAccount, c.ID, bearer, ""),
		"the hash for the token": head(LinkAccount, c.ID, "Bearer "+hex.EncodeToString(p.token[:]), LinkProtocol),
	} {
		assert.Equal(t, `401 ""`, raw(t, base, request), name)
	}
	assert.Empty(t, p.conns)
	_, err = open(t, base.as(c.ID, c.Token), LinkAccount)
	require.NoError(t, err)
}

// TestALinkOutlivesTheServersDeadlines: the HTTP server's read deadline does not end a link (serveLinks sets 300 ms).
func TestALinkOutlivesTheServersDeadlines(t *testing.T) {
	l := NewLinks()
	c := newCreated()
	p, err := l.Expect(c)
	require.NoError(t, err)
	acct, recs, err := tcpEndpoint(t, l).as(c.ID, c.Token).dial(context.Background())
	require.NoError(t, err)
	defer func() { _ = acct.Close(); _ = recs.Close() }()
	waitOpen(t, p)
	mainAcct, _ := p.Conns()
	time.AfterFunc(600*time.Millisecond, func() { _, _ = io.WriteString(acct, "x") })
	_, err = mainAcct.Read(make([]byte, 1)) // waits past the server's deadline
	require.NoError(t, err)
}

// TestBytesBeforeTheLinkAreRefused: a side that talks before the 101 is cut off, and its Pair with it.
func TestBytesBeforeTheLinkAreRefused(t *testing.T) {
	l := NewLinks()
	c := newCreated()
	p, err := l.Expect(c)
	require.NoError(t, err)
	conn, err := endpoint(t, l).Dial(context.Background(), "", "")
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_, err = io.WriteString(conn, "GET "+LinkPath+"?link=account HTTP/1.1\r\nHost: m\r\nConnection: Upgrade\r\nUpgrade: "+
		LinkProtocol+"\r\n"+HeaderID+": "+c.ID+"\r\nAuthorization: Bearer "+c.Token+"\r\n\r\nEARLY")
	require.NoError(t, err)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.Copy(io.Discard, conn) // until the other side closes it
	require.Eventually(t, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return p.closed && len(l.pairs) == 0
	}, 5*time.Second, time.Millisecond, "the id is spent")
}

// TestClosedPair: nothing opens after Close, what was open is closed, also a connection that was just being taken over.
func TestClosedPair(t *testing.T) {
	l := NewLinks()
	c := newCreated()
	p, err := l.Expect(c)
	require.NoError(t, err)
	env := endpoint(t, l).as(c.ID, c.Token)
	acct, err := open(t, env, LinkAccount)
	require.NoError(t, err)
	require.Eventually(t, func() bool { a, _ := p.Conns(); return a != nil }, 5*time.Second, time.Millisecond)
	p.Close()
	_ = acct.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err = acct.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	_, err = open(t, env, LinkRecords)
	require.Error(t, err)

	here, there := net.Pipe()
	p.put(LinkRecords, here)
	_, err = there.Write([]byte("x"))
	require.ErrorIs(t, err, io.ErrClosedPipe)
	assert.False(t, isOpen(p))

	// A later Pair of the same id (the hub never makes one) is not undone by the first one's Close.
	again, err := l.Expect(c)
	require.NoError(t, err)
	p.Close()
	assert.Same(t, again, l.pairs[c.ID])
}

// TestExpectRefuses: no Pair is made for an id or a token the hub does not make, above all none for an empty token.
func TestExpectRefuses(t *testing.T) {
	l := NewLinks()
	good := newCreated()
	for name, c := range map[string]Created{
		"no token":      {ID: good.ID},
		"a short token": {ID: good.ID, Token: good.Token[:20]},
		"a long token":  {ID: good.ID, Token: good.Token + good.Token},
		"no base64url":  {ID: good.ID, Token: strings.Repeat("=", len(good.Token))},
		"no id":         {Token: good.Token},
		"another id":    {ID: "w-1", Token: good.Token},
	} {
		_, err := l.Expect(c)
		require.Error(t, err, name)
		if c.Token != "" {
			assert.NotContains(t, err.Error(), c.Token)
		}
	}
	_, err := l.Expect(good)
	require.NoError(t, err)
	_, err = l.Expect(good)
	require.Error(t, err, "twice")
}

// TestTheTokenIsNotKept: what the endpoint keeps of a token does not open a link.
func TestTheTokenIsNotKept(t *testing.T) {
	l := NewLinks()
	c := newCreated()
	p, err := l.Expect(c)
	require.NoError(t, err)
	assert.False(t, bytes.Contains([]byte(fmt.Sprintf("%+v", *p)), []byte(c.Token)))
}
