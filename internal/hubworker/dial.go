package hubworker

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/devXpro/family-hub/pkg/contract"
)

// dialTimeout is how long a worker tries to open its links before it gives up. The main process waits as long
// (supervisor's linkTimeout), so a worker nobody expects is gone soon after.
const dialTimeout = 90 * time.Second

// attemptTimeout bounds one try to open a link.
const attemptTimeout = 5 * time.Second

// The delay between two tries: the main process knows the worker's token only once the hub has told it that the
// container runs, which is usually a moment after the worker's first try.
const (
	minRetry = 100 * time.Millisecond
	maxRetry = time.Second
)

// Env is what the hub gives a worker's container: where the main process is, and what the worker shows there.
type Env struct {
	ModuleURL, ID, Token string
	// Dial is for tests, whose main process is not at ModuleURL; nil dials it.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
}

// ReadEnv takes Env from the environment and removes the token from it, so that nothing that prints or passes on the
// environment later can hold it.
func ReadEnv() (Env, error) {
	e := Env{ModuleURL: os.Getenv(contract.EnvModuleURL), ID: os.Getenv(contract.EnvWorkerID),
		Token: os.Getenv(contract.EnvWorkerToken)}
	_ = os.Unsetenv(contract.EnvWorkerToken)
	if os.Getenv(contract.EnvWorkerName) != Kind || e.ModuleURL == "" || e.ID == "" || e.Token == "" {
		return Env{}, errors.New("hubworker: not started by the hub as a worker of this module")
	}
	return e, nil
}

// dial opens both links, the account link first, and tries again until it has them, dialTimeout passed or ctx ended.
func (e Env) dial(ctx context.Context) (account, records net.Conn, err error) {
	base, err := url.Parse(e.ModuleURL)
	if err != nil || base.Scheme != "http" || base.Host == "" {
		return nil, nil, errors.New("hubworker: the main process's address is not usable")
	}
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	if account, err = e.open(ctx, base, LinkAccount); err != nil {
		return nil, nil, err
	}
	if records, err = e.open(ctx, base, LinkRecords); err != nil {
		_ = account.Close()
		return nil, nil, err
	}
	return account, records, nil
}

// open tries to open one link until it is open or ctx ends. Why a try failed does not matter: the main process may be
// restarting, its name not known yet, or the worker early.
func (e Env) open(ctx context.Context, base *url.URL, link string) (net.Conn, error) {
	for wait := minRetry; ; wait = min(2*wait, maxRetry) {
		conn, err := e.try(ctx, base, link)
		if err == nil {
			return conn, nil
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, errors.New("hubworker: the main process opened no link")
		}
	}
}

func (e Env) try(ctx context.Context, base *url.URL, link string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	target := url.URL{Scheme: base.Scheme, Host: base.Host, Path: LinkPath,
		RawQuery: url.Values{LinkParam: {link}}.Encode()}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, errors.New("hubworker: the main process's address is not usable")
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", LinkProtocol)
	req.Header.Set(HeaderID, e.ID)
	req.Header.Set("Authorization", "Bearer "+e.Token)
	// A plain dialer, for this one address only: everything a worker sends into the internet goes through netguard,
	// which refuses private addresses, and the main process has one.
	dial := e.Dial
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	conn, err := dial(ctx, "tcp", hostPort(base))
	if err != nil {
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)
	br := bufio.NewReader(conn)
	err = req.Write(conn)
	if err == nil {
		var resp *http.Response
		if resp, err = http.ReadResponse(br, req); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Upgrade") != LinkProtocol {
				err = errors.New("hubworker: the link is refused")
			}
		}
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	keepAlive(conn)
	return linkConn{Conn: conn, r: br}, nil
}

func hostPort(u *url.URL) string {
	if u.Port() == "" {
		return net.JoinHostPort(u.Hostname(), "80")
	}
	return u.Host
}

// linkConn reads through the buffer that read the 101: the main process's first frame may be in it already.
type linkConn struct {
	net.Conn
	r *bufio.Reader
}

func (c linkConn) Read(b []byte) (int, error) { return c.r.Read(b) }
