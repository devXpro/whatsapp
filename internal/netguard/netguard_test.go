package netguard

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestAddrAllowed(t *testing.T) {
	cases := map[string]bool{
		"157.240.0.53":             true,
		"2a03:2880:f12f:83:face::": true,
		"127.0.0.1":                false,
		"10.1.2.3":                 false,
		"172.16.0.1":               false,
		"172.31.255.255":           false,
		"192.168.68.64":            false,
		"169.254.169.254":          false,
		"100.64.0.1":               false,
		"100.127.255.255":          false,
		"0.0.0.0":                  false,
		"0.1.2.3":                  false,
		"224.0.0.1":                false,
		"239.255.255.250":          false,
		"255.255.255.255":          false,
		"240.0.0.1":                false,
		"198.18.0.1":               false,
		"192.0.2.1":                false,
		"::":                       false,
		"::1":                      false,
		"fe80::1":                  false,
		"fd00::1":                  false,
		"fc00::1":                  false,
		"ff02::1":                  false,
		"::ffff:127.0.0.1":         false,
		"::ffff:10.0.0.1":          false,
		"::ffff:157.240.0.53":      true,
		"64:ff9b::7f00:1":          false, // NAT64 of 127.0.0.1
		"64:ff9b::9df0:35":         true,  // NAT64 of 157.240.0.53
		"2002:7f00:1::":            false, // 6to4 of 127.0.0.1
		"2001:0:4136:e378::":       false, // Teredo
		"2001:db8::1":              false,
		"::7f00:1":                 false, // deprecated IPv4-compatible form of 127.0.0.1 (found by FuzzAddrAllowed)
		"::a00:1":                  false,
	}
	for s, want := range cases {
		if got := AddrAllowed(netip.MustParseAddr(s)); got != want {
			t.Errorf("AddrAllowed(%s) = %v, want %v", s, got, want)
		}
	}
	if AddrAllowed(netip.Addr{}) {
		t.Error("the zero address is allowed")
	}
	if AddrAllowed(netip.MustParseAddr("fe80::1%eth0")) {
		t.Error("a zoned address is allowed")
	}
}

func TestHostAllowed(t *testing.T) {
	cases := map[string]bool{
		"web.whatsapp.com":               true,
		"WEB.WhatsApp.com.":              true,
		"mmg.whatsapp.net":               true,
		"media.fwaw1-1.fna.whatsapp.net": true,
		"scontent.xx.fbcdn.net":          true,
		"whatsapp.net":                   true,
		"evilwhatsapp.net":               false,
		"whatsapp.net.evil.com":          false,
		"rupload.facebook.com":           false,
		"localhost":                      false,
		"127.0.0.1":                      false,
		"[::1]":                          false,
		"":                               false,
		"mmg.whatsapp.net.":              true,
		"metadata.google.internal":       false,
		"169.254.169.254":                false,
		"whatsapp.com@evil.com":          false,
		"static.whatsapp.net:443":        false, // a host, never host:port
	}
	for h, want := range cases {
		if got := HostAllowed(h); got != want {
			t.Errorf("HostAllowed(%q) = %v, want %v", h, got, want)
		}
	}
}

// fakeResolver answers from a table and counts lookups; next answers replace the table after the first call to
// simulate a rebinding DNS server.
type fakeResolver struct {
	mu    sync.Mutex
	calls int
	first []netip.Addr
	next  []netip.Addr
}

func (r *fakeResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.calls > 1 && r.next != nil {
		return r.next, nil
	}
	if r.first == nil {
		return nil, errors.New("no such host")
	}
	return r.first, nil
}

func addrs(ss ...string) []netip.Addr {
	out := make([]netip.Addr, 0, len(ss))
	for _, s := range ss {
		out = append(out, netip.MustParseAddr(s))
	}
	return out
}

type recordingDial struct {
	mu    sync.Mutex
	addrs []string
	conn  func() (net.Conn, error)
}

func (d *recordingDial) dial(_ context.Context, _, address string) (net.Conn, error) {
	d.mu.Lock()
	d.addrs = append(d.addrs, address)
	d.mu.Unlock()
	if d.conn != nil {
		return d.conn()
	}
	c1, c2 := net.Pipe()
	_ = c2.Close()
	return c1, nil
}

func TestDialRefusesPrivateResolution(t *testing.T) {
	for _, tc := range [][]netip.Addr{
		addrs("127.0.0.1"),
		addrs("157.240.0.53", "10.0.0.1"), // one bad address poisons the answer
		addrs("169.254.169.254"),
		addrs("::1"),
		addrs("100.64.1.1"),
	} {
		rd := &recordingDial{}
		d := &Dialer{Resolver: &fakeResolver{first: tc}, DialContext: rd.dial}
		_, err := d.Dial(context.Background(), "tcp", "mmg.whatsapp.net:443")
		if !errors.Is(err, ErrBlocked) {
			t.Errorf("%v: err = %v, want ErrBlocked", tc, err)
		}
		if len(rd.addrs) != 0 {
			t.Errorf("%v: dialled %v", tc, rd.addrs)
		}
	}
}

func TestDialIPLiteralAndNetworks(t *testing.T) {
	rd := &recordingDial{}
	d := &Dialer{Resolver: &fakeResolver{}, DialContext: rd.dial}
	if _, err := d.Dial(context.Background(), "tcp", "127.0.0.1:443"); !errors.Is(err, ErrBlocked) {
		t.Errorf("loopback literal: %v", err)
	}
	if _, err := d.Dial(context.Background(), "udp", "157.240.0.53:443"); !errors.Is(err, ErrBlocked) {
		t.Errorf("udp: %v", err)
	}
	if _, err := d.Dial(context.Background(), "tcp", "no-port"); !errors.Is(err, ErrHost) {
		t.Errorf("no port: %v", err)
	}
	if _, err := d.Dial(context.Background(), "tcp", "a.whatsapp.net:99999"); !errors.Is(err, ErrHost) {
		t.Errorf("bad port: %v", err)
	}
	if _, err := d.Dial(context.Background(), "tcp", "a.whatsapp.net:443"); !errors.Is(err, ErrResolve) {
		t.Errorf("unresolvable: %v", err)
	}
	c, err := d.Dial(context.Background(), "tcp", "157.240.0.53:443")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if len(rd.addrs) != 1 || rd.addrs[0] != "157.240.0.53:443" {
		t.Errorf("dialled %v", rd.addrs)
	}
}

func TestDialAllowHost(t *testing.T) {
	rd := &recordingDial{}
	r := &fakeResolver{first: addrs("157.240.0.53")}
	d := &Dialer{Resolver: r, AllowHost: HostAllowed, DialContext: rd.dial}
	for _, a := range []string{"evil.example.com:443", "157.240.0.53:443", "[2a03:2880::1]:443"} {
		if _, err := d.Dial(context.Background(), "tcp", a); !errors.Is(err, ErrHost) {
			t.Errorf("%s: %v", a, err)
		}
	}
	if r.calls != 0 || len(rd.addrs) != 0 {
		t.Errorf("resolved %d times, dialled %v", r.calls, rd.addrs)
	}
}

// TestDialNoRebinding: the name is resolved once and the connection goes to the checked address, even when a
// second lookup would answer a private one.
func TestDialNoRebinding(t *testing.T) {
	r := &fakeResolver{first: addrs("157.240.0.53"), next: addrs("127.0.0.1")}
	rd := &recordingDial{}
	d := &Dialer{Resolver: r, DialContext: rd.dial}
	c, err := d.Dial(context.Background(), "tcp", "web.whatsapp.com:443")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if r.calls != 1 {
		t.Errorf("resolved %d times", r.calls)
	}
	if len(rd.addrs) != 1 || rd.addrs[0] != "157.240.0.53:443" {
		t.Errorf("dialled %v, want the checked literal", rd.addrs)
	}
}

func TestDialFallsBackToNextAddress(t *testing.T) {
	n := 0
	rd := &recordingDial{conn: func() (net.Conn, error) {
		n++
		if n == 1 {
			return nil, errors.New("refused")
		}
		c1, c2 := net.Pipe()
		_ = c2.Close()
		return c1, nil
	}}
	d := &Dialer{Resolver: &fakeResolver{first: addrs("157.240.0.53", "157.240.0.54")}, DialContext: rd.dial}
	c, err := d.Dial(context.Background(), "tcp", "web.whatsapp.com:443")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if len(rd.addrs) != 2 {
		t.Errorf("dialled %v", rd.addrs)
	}
}

func TestControl(t *testing.T) {
	if err := control("tcp", "127.0.0.1:443", nil); !errors.Is(err, ErrBlocked) {
		t.Errorf("loopback: %v", err)
	}
	if err := control("tcp", "[fe80::1]:443", nil); !errors.Is(err, ErrBlocked) {
		t.Errorf("link-local: %v", err)
	}
	if err := control("tcp", "garbage", nil); !errors.Is(err, ErrBlocked) {
		t.Errorf("garbage: %v", err)
	}
	if err := control("tcp", "157.240.0.53:443", nil); err != nil {
		t.Errorf("public: %v", err)
	}
}

// testClient returns a guarded client whose every connection goes to srv, with srv's certificate trusted, and a
// resolver answering a public address for any name.
func testClient(t *testing.T, srv *httptest.Server) (*http.Client, *recordingDial) {
	t.Helper()
	target := srv.Listener.Addr().String()
	rd := &recordingDial{}
	rd.conn = func() (net.Conn, error) { return net.Dial("tcp", target) }
	c := newHTTPClient(&Dialer{Resolver: &fakeResolver{first: addrs("157.240.0.53")}, AllowHost: HostAllowed,
		DialContext: rd.dial})
	tr := c.Transport.(guard).next.(*http.Transport)
	tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12} //nolint:gosec // test server
	return c, rd
}

func TestRedirects(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/off":
			http.Redirect(w, r, "https://evil.example.com/x", http.StatusFound)
		case "/plain":
			http.Redirect(w, r, "http://mmg.whatsapp.net/ok", http.StatusFound)
		case "/literal":
			http.Redirect(w, r, "https://127.0.0.1/ok", http.StatusFound)
		case "/on":
			http.Redirect(w, r, "https://mmg-fallback.whatsapp.net/ok", http.StatusFound)
		case "/loop":
			http.Redirect(w, r, "https://mmg.whatsapp.net/loop", http.StatusFound)
		case "/ok":
			_, _ = io.WriteString(w, "fine")
		}
	}))
	defer srv.Close()
	c, _ := testClient(t, srv)

	for path, want := range map[string]error{"/off": ErrHost, "/plain": ErrHost, "/literal": ErrHost,
		"/loop": ErrRedirect} {
		resp, err := c.Get("https://mmg.whatsapp.net" + path)
		if err == nil {
			_ = resp.Body.Close()
		}
		if !errors.Is(err, want) {
			t.Errorf("%s: err = %v, want %v", path, err, want)
		}
	}
	resp, err := c.Get("https://mmg.whatsapp.net/on")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(b) != "fine" {
		t.Errorf("body %q", b)
	}
}

func TestRequestGuard(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "reached")
	}))
	defer srv.Close()
	c, rd := testClient(t, srv)
	for _, u := range []string{"https://evil.example.com/", "http://web.whatsapp.com/", "https://127.0.0.1/",
		"https://[::1]/", "https://169.254.169.254/latest/meta-data"} {
		resp, err := c.Get(u)
		if err == nil {
			_ = resp.Body.Close()
		}
		if !errors.Is(err, ErrHost) {
			t.Errorf("%s: err = %v", u, err)
		}
	}
	if len(rd.addrs) != 0 {
		t.Errorf("dialled %v", rd.addrs)
	}
	body := io.NopCloser(strings.NewReader("x"))
	req, _ := http.NewRequest(http.MethodPost, "https://evil.example.com/", body)
	resp, err := c.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, ErrHost) {
		t.Errorf("post: %v", err)
	}
}

// TestEnvProxyIgnored: HTTPS_PROXY in the environment changes nothing; the request goes to the checked address.
func TestEnvProxyIgnored(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")
	if NewTransport(&Dialer{}).Proxy != nil {
		t.Fatal("the transport has a proxy")
	}
	if NewHTTPClient().Transport.(guard).next.(*http.Transport).Proxy != nil {
		t.Fatal("the client has a proxy")
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "direct")
	}))
	defer srv.Close()
	c, rd := testClient(t, srv)
	resp, err := c.Get("https://web.whatsapp.com/")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(b) != "direct" || len(rd.addrs) != 1 || rd.addrs[0] != "157.240.0.53:443" {
		t.Errorf("body %q, dialled %v", b, rd.addrs)
	}
}

// TestRealDialerRefusesLoopback: the default dialer (no fakes) never connects to a local listener.
func TestRealDialerRefusesLoopback(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	d := &Dialer{}
	if _, err := d.Dial(context.Background(), "tcp", ln.Addr().String()); !errors.Is(err, ErrBlocked) {
		t.Errorf("err = %v", err)
	}
	c := NewHTTPClient()
	resp, err := c.Get("https://" + ln.Addr().String() + "/")
	if err == nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, ErrHost) {
		t.Errorf("client: %v", err)
	}
}

func TestPublicClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			_, _ = io.WriteString(w, "public")
		case "/private":
			http.Redirect(w, r, "http://10.0.0.1/x", http.StatusFound)
		case "/loopback":
			http.Redirect(w, r, "http://127.0.0.1:1/x", http.StatusFound)
		case "/ftp":
			http.Redirect(w, r, "ftp://files.example.com/x", http.StatusFound)
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusFound)
		}
	}))
	defer srv.Close()
	target := srv.Listener.Addr().String()
	d := &Dialer{Resolver: &fakeResolver{first: addrs("93.184.216.34")}, DialContext: func(_ context.Context, _, a string) (net.Conn, error) {
		if a != "93.184.216.34:80" {
			return nil, errors.New("unexpected address " + a)
		}
		return net.Dial("tcp", target)
	}}
	c := PublicClient(d, 5*time.Second)
	resp, err := c.Get("http://files.example.com/ok")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(b) != "public" {
		t.Errorf("body %q", b)
	}
	for path, want := range map[string]error{"/private": ErrBlocked, "/loopback": ErrBlocked, "/ftp": ErrHost,
		"/loop": ErrRedirect} {
		resp, err := c.Get("http://files.example.com" + path)
		if err == nil {
			_ = resp.Body.Close()
		}
		if !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", path, err, want)
		}
	}
	for _, u := range []string{"http://127.0.0.1/", "http://169.254.169.254/latest", "file:///etc/passwd"} {
		resp, err := PublicClient(nil, time.Second).Get(u)
		if err == nil {
			_ = resp.Body.Close()
		}
		if !errors.Is(err, ErrBlocked) && !errors.Is(err, ErrHost) {
			t.Errorf("%s: %v", u, err)
		}
	}
	if PublicClient(nil, time.Second).Transport.(schemeGuard).next.(*http.Transport).Proxy != nil {
		t.Error("the public client has a proxy")
	}
}
