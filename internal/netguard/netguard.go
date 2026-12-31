// Package netguard is the only way the worker reaches the network: a dialer that refuses every non-public address
// and an HTTP client that talks only to WhatsApp's and Meta's hosts (PLAN §7.5, SEC1 §1 "SSRF" and "Proxy support").
//
// whatsmeow builds three HTTP clients of its own, cloned from http.DefaultTransport (vendor/go.mau.fi/whatsmeow/
// client.go:275-282): they honour HTTPS_PROXY from the environment and follow a redirect to any host, private
// addresses included. The worker replaces all three with NewHTTPClient through SetMediaHTTPClient (client.go:438),
// SetWebsocketHTTPClient (client.go:444) and SetPreLoginHTTPClient (client.go:450), and passes the same client to
// GetLatestVersion (update.go:32), which would otherwise use http.DefaultClient (update.go:45).
//
// The media hosts come from the server's media_conn answer (mediaconn.go:62-94); the vendored code names only
// mmg.whatsapp.net and mmg-fallback.whatsapp.net (binary/token/token.go:9), the websocket is web.whatsapp.com
// (socket/constants.go:21) and the sticker host static.whatsapp.net (download.go:197). The allowlist is therefore
// *.whatsapp.net, *.whatsapp.com and Meta's CDN *.fbcdn.net; rupload.facebook.com (upload.go:268) is Messenger
// mode only, which the module never uses.
package netguard

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// The errors of the guard. They never name the host or the address.
var (
	ErrBlocked  = errors.New("netguard: the destination address is not public")
	ErrHost     = errors.New("netguard: the destination host is not allowed")
	ErrResolve  = errors.New("netguard: the host does not resolve")
	ErrRedirect = errors.New("netguard: too many redirects")
)

// allowedSuffixes are the registrable domains the worker may talk to; a host is allowed when it is one of them or
// a subdomain of one.
var allowedSuffixes = []string{"whatsapp.net", "whatsapp.com", "fbcdn.net"}

// HostAllowed tells whether host (without a port) is on the allowlist. An IP literal is never allowed.
func HostAllowed(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	if h == "" {
		return false
	}
	if _, err := netip.ParseAddr(strings.Trim(h, "[]")); err == nil {
		return false
	}
	for _, s := range allowedSuffixes {
		if h == s || strings.HasSuffix(h, "."+s) {
			return true
		}
	}
	return false
}

// blocked are the ranges beyond what netip.Addr's own predicates cover: shared (CGNAT), "this network",
// documentation, benchmarking, reserved and the IPv6 transition ranges that can carry an IPv4 address (::/96 is
// the deprecated IPv4-compatible range: ::7f00:1 would otherwise pass as public).
var blocked = func() []netip.Prefix {
	ps := []string{
		"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4",
		"::/96", "100::/64", "2001::/32", "2001:db8::/32", "2002::/16", "64:ff9b:1::/48", "fec0::/10",
	}
	out := make([]netip.Prefix, 0, len(ps))
	for _, p := range ps {
		out = append(out, netip.MustParsePrefix(p))
	}
	return out
}()

// nat64 is the well-known NAT64 prefix: the address is allowed only when the IPv4 address it carries is.
var nat64 = netip.MustParsePrefix("64:ff9b::/96")

// AddrAllowed tells whether a is a public unicast address: not loopback, private (RFC 1918, ULA), link-local,
// CGNAT, multicast, unspecified, broadcast or reserved. An IPv4-mapped IPv6 address is judged as its IPv4 address.
func AddrAllowed(a netip.Addr) bool {
	if !a.IsValid() || a.Zone() != "" {
		return false
	}
	a = a.Unmap()
	if a.IsLoopback() || a.IsPrivate() || a.IsLinkLocalUnicast() || a.IsLinkLocalMulticast() ||
		a.IsInterfaceLocalMulticast() || a.IsMulticast() || a.IsUnspecified() {
		return false
	}
	for _, p := range blocked {
		if p.Contains(a) {
			return false
		}
	}
	if nat64.Contains(a) {
		b := a.As16()
		return AddrAllowed(netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]}))
	}
	return true
}

// Resolver resolves a host name; net.DefaultResolver is one.
type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// Dialer dials TCP only to public addresses. A host name is resolved once, every address it resolves to is
// checked, and the connection goes to a checked address, so there is no window for DNS rebinding between the check
// and the dial. The net.Dialer's Control hook checks the address once more right before connect.
type Dialer struct {
	// Resolver resolves names; nil uses net.DefaultResolver.
	Resolver Resolver
	// AllowHost, when set, must accept the host name before anything is resolved.
	AllowHost func(host string) bool
	// DialContext dials a checked "ip:port"; nil uses a net.Dialer with Control.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
}

// Dial implements the DialContext of an http.Transport.
func (d *Dialer) Dial(ctx context.Context, network, address string) (net.Conn, error) {
	switch network {
	case "tcp", "tcp4", "tcp6":
	default:
		return nil, ErrBlocked
	}
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return nil, ErrHost
	}
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return nil, ErrHost
	}
	if d.AllowHost != nil && !d.AllowHost(host) {
		return nil, ErrHost
	}
	var addrs []netip.Addr
	if ip, err := netip.ParseAddr(host); err == nil {
		addrs = []netip.Addr{ip}
	} else {
		r := d.Resolver
		if r == nil {
			r = net.DefaultResolver
		}
		ipNet := "ip"
		switch network {
		case "tcp4":
			ipNet = "ip4"
		case "tcp6":
			ipNet = "ip6"
		}
		addrs, err = r.LookupNetIP(ctx, ipNet, host)
		if err != nil || len(addrs) == 0 {
			return nil, ErrResolve
		}
	}
	for _, a := range addrs {
		if !AddrAllowed(a) {
			return nil, ErrBlocked
		}
	}
	dial := d.DialContext
	if dial == nil {
		nd := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: control}
		dial = nd.DialContext
	}
	var lastErr error
	for _, a := range addrs {
		c, err := dial(ctx, network, netip.AddrPortFrom(a.Unmap(), uint16(port)).String())
		if err == nil {
			return c, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
	}
	return nil, lastErr
}

// control refuses a non-public address right before the socket connects.
func control(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil || !AddrAllowed(ap.Addr()) {
		return ErrBlocked
	}
	return nil
}

// maxRedirects bounds a redirect chain.
const maxRedirects = 5

// CheckRedirect follows a redirect only over https to an allowed host, at most maxRedirects times.
func CheckRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return ErrRedirect
	}
	if req.URL.Scheme != "https" || !HostAllowed(req.URL.Hostname()) {
		return ErrHost
	}
	return nil
}

// guard refuses a request to a host off the allowlist before the transport sees it.
type guard struct{ next http.RoundTripper }

func (g guard) RoundTrip(req *http.Request) (*http.Response, error) {
	if (req.URL.Scheme != "https" && req.URL.Scheme != "wss") || !HostAllowed(req.URL.Hostname()) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrHost
	}
	return g.next.RoundTrip(req)
}

// NewTransport returns http.DefaultTransport's settings with the guarded dialer and no proxy: HTTPS_PROXY,
// HTTP_PROXY and NO_PROXY in the environment are ignored.
func NewTransport(d *Dialer) *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DialContext = d.Dial
	t.DialTLSContext = nil
	t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	return t
}

// NewHTTPClient returns the client for every whatsmeow HTTP and websocket path: allowlisted hosts over https only,
// public addresses only, guarded redirects, no proxy.
func NewHTTPClient() *http.Client {
	return newHTTPClient(&Dialer{AllowHost: HostAllowed})
}

func newHTTPClient(d *Dialer) *http.Client {
	return &http.Client{Transport: guard{NewTransport(d)}, CheckRedirect: CheckRedirect}
}

// maxPublicRedirects bounds a redirect chain of a public fetch.
const maxPublicRedirects = 5

// publicRedirect follows a redirect only over http or https; the dialer checks every address it connects to.
func publicRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxPublicRedirects {
		return ErrRedirect
	}
	if req.URL.Scheme != "https" && req.URL.Scheme != "http" {
		return ErrHost
	}
	return nil
}

// schemeGuard refuses a request that is not http or https before the transport sees it.
type schemeGuard struct{ next http.RoundTripper }

func (g schemeGuard) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" && req.URL.Scheme != "http" {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrHost
	}
	return g.next.RoundTrip(req)
}

// PublicClient returns the client of a fetch of a link a person gave (an attachment URL): any host, but public
// addresses only (checked after resolution, on every connection and every redirect hop), http or https only, no
// proxy from the environment, at most timeout for the whole exchange. A nil d uses the default Dialer.
func PublicClient(d *Dialer, timeout time.Duration) *http.Client {
	if d == nil {
		d = &Dialer{}
	}
	return &http.Client{Transport: schemeGuard{NewTransport(d)}, CheckRedirect: publicRedirect, Timeout: timeout}
}
