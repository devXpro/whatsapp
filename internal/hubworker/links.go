package hubworker

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// takeOverTimeout bounds the 101 to a worker that does not read.
const takeOverTimeout = 10 * time.Second

// Links is the endpoint the workers' links come in at (GET LinkPath). It knows only the workers the main process
// expects: Expect makes the Pair of one worker, and only a request with that worker's id and its token puts a
// connection into that Pair, each link once. Whoever holds the Pair asked the hub for the worker, and for whom; the
// endpoint does not know the person, so nothing that comes in over it can name one.
type Links struct {
	mu    sync.Mutex
	pairs map[string]*Pair // by worker id: the workers with a link still to open
}

// NewLinks returns an endpoint that expects nobody yet.
func NewLinks() *Links { return &Links{pairs: map[string]*Pair{}} }

// Pair is the two links of one worker.
type Pair struct {
	links *Links
	id    string
	token [sha256.Size]byte // the token's hash: the token itself is not kept
	open  chan struct{}

	// Guarded by links.mu. A link has its key from the moment a request takes it, and its connection once that is the
	// main process's.
	conns  map[string]net.Conn
	closed bool
}

// Expect lets worker c open its links, until both are taken or the Pair is closed. An id is good for one Pair.
func (l *Links) Expect(c Created) (*Pair, error) {
	if !c.valid() {
		return nil, errors.New("hubworker: not a worker's id and token")
	}
	p := &Pair{links: l, id: c.ID, token: sha256.Sum256([]byte(c.Token)), open: make(chan struct{}),
		conns: map[string]net.Conn{}}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pairs[c.ID] != nil {
		return nil, errors.New("hubworker: the worker is expected already")
	}
	l.pairs[c.ID] = p
	return p, nil
}

// Open is closed once both links are open.
func (p *Pair) Open() <-chan struct{} { return p.open }

// Conns answers the links once Open is closed; the caller owns them.
func (p *Pair) Conns() (account, records net.Conn) {
	p.links.mu.Lock()
	defer p.links.mu.Unlock()
	return p.conns[LinkAccount], p.conns[LinkRecords]
}

// Close closes what is open of the links and lets no other open: the worker's id is spent.
func (p *Pair) Close() {
	p.links.mu.Lock()
	defer p.links.mu.Unlock()
	p.closed = true
	if p.links.pairs[p.id] == p {
		delete(p.links.pairs, p.id)
	}
	for _, c := range p.conns {
		if c != nil {
			_ = c.Close()
		}
	}
}

// ServeHTTP opens a link, or answers an empty 401 whatever is wrong: an unknown worker, a wrong token, a link that is
// open, not a link at all. It logs nothing: a worker that is early asks again and again.
func (l *Links) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p, link := l.take(r)
	if p == nil {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	conn, err := takeOver(w)
	if err != nil {
		p.Close()
		return
	}
	p.put(link, conn)
}

// take marks the link r asks for as taken and answers its Pair, or nil when r may not have it.
func (l *Links) take(r *http.Request) (*Pair, string) {
	link := r.URL.Query().Get(LinkParam)
	token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !bearer || (link != LinkAccount && link != LinkRecords) || r.ProtoMajor != 1 ||
		r.Header.Get("Upgrade") != LinkProtocol {
		return nil, ""
	}
	sum := sha256.Sum256([]byte(token))
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.pairs[r.Header.Get(HeaderID)]
	if p == nil || subtle.ConstantTimeCompare(p.token[:], sum[:]) != 1 {
		return nil, ""
	}
	if _, taken := p.conns[link]; taken {
		return nil, ""
	}
	p.conns[link] = nil
	if len(p.conns) == 2 { // both are taken: the id and the token are good for nothing any more
		delete(l.pairs, p.id)
	}
	return p, link
}

// put hands over the connection of a link that was taken.
func (p *Pair) put(link string, conn net.Conn) {
	p.links.mu.Lock()
	defer p.links.mu.Unlock()
	if p.closed {
		_ = conn.Close()
		return
	}
	p.conns[link] = conn
	if p.conns[LinkAccount] != nil && p.conns[LinkRecords] != nil {
		close(p.open)
	}
}

// takeOver makes the connection of w a link: it answers 101, and from then on the connection is no longer the HTTP
// server's.
func takeOver(w http.ResponseWriter) (net.Conn, error) {
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return nil, err
	}
	// The server's read deadline (http.Server.ReadTimeout) stays on a connection it gives away; a link has none.
	_ = conn.SetDeadline(time.Time{})
	_ = conn.SetWriteDeadline(time.Now().Add(takeOverTimeout))
	_, err = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: "+
		LinkProtocol+"\r\n\r\n")
	if err == nil && rw.Reader.Buffered() > 0 { // the worker speaks only after the 101
		err = errors.New("hubworker: bytes before the link was open")
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetWriteDeadline(time.Time{})
	keepAlive(conn)
	return conn, nil
}

// keepAlive makes the kernel notice within about 30 s that the other side of a silent link is gone without a word
// (its host died, its network was taken away), so that neither side outlives the other for long.
func keepAlive(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true, Idle: 15 * time.Second, Interval: 5 * time.Second,
			Count: 3})
	}
}
