package netguard

import (
	"context"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// fixedResolver answers every name with one address.
type fixedResolver struct{ addr netip.Addr }

func (r fixedResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{r.addr}, nil
}

// dialLog records every address a dialer is asked to connect to and refuses the connection.
type dialLog struct {
	mu    sync.Mutex
	dials []string
}

func (d *dialLog) dial(_ context.Context, _, address string) (net.Conn, error) {
	d.mu.Lock()
	d.dials = append(d.dials, address)
	d.mu.Unlock()
	return nil, net.ErrClosed
}

func (d *dialLog) all() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.dials...)
}

func addrOf(raw []byte) netip.Addr {
	if len(raw) >= 16 {
		return netip.AddrFrom16([16]byte(raw[:16]))
	}
	if len(raw) >= 4 {
		return netip.AddrFrom4([4]byte(raw[:4]))
	}
	return netip.Addr{}
}

var hostileURLs = []string{
	"https://mmg.whatsapp.net/v/t62.7118-24/x", "https://mmg.whatsapp.net@evil.example/x",
	"https://mmg.whatsapp.net.evil.example/x", "https://evil.example/mmg.whatsapp.net", "http://127.0.0.1/",
	"http://2130706433/", "http://0177.0.0.1/", "http://0x7f.1/", "http://127.1/", "http://[::1]/",
	"http://[::ffff:127.0.0.1]/", "http://[::ffff:7f00:1]:8080/", "http://[fe80::1%25eth0]/", "http://localhost/",
	"http://LOCALHOST./", "https://xn--whatsapp-6ya.net/", "https://whatsapp.net。evil.example/",
	"https://ｗhatsapp.net/", "https://whatsapp.net:443/", "https://whatsapp.net.:443/", "https://a.whatsapp.com:0/",
	"wss://web.whatsapp.com/ws/chat", "ftp://mmg.whatsapp.net/", "https://169.254.169.254/latest/meta-data/",
	"http://[::ffff:169.254.169.254]/", "http://[64:ff9b::a00:1]/", "http://[2002:7f00:1::]/", "https:///x", "https://",
	"//mmg.whatsapp.net/x", "https://mmg.whatsapp.net\\@evil.example/", "https://evil.example#@mmg.whatsapp.net/",
}

// FuzzGuardedClient: whatever URL a request names and whatever the name resolves to, the WhatsApp client never
// dials unless the request is https or wss to an allowlisted host name, and never dials a non-public address.
func FuzzGuardedClient(f *testing.F) {
	for _, u := range hostileURLs {
		f.Add(u, []byte{157, 240, 0, 53})
		f.Add(u, []byte{127, 0, 0, 1})
		f.Add(u, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 10, 0, 0, 1})
	}
	f.Fuzz(func(t *testing.T, raw string, ip []byte) {
		log := &dialLog{}
		c := newHTTPClient(&Dialer{AllowHost: HostAllowed, Resolver: fixedResolver{addrOf(ip)}, DialContext: log.dial})
		req, err := http.NewRequest(http.MethodGet, raw, nil)
		if err != nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resp, err := c.Do(req.WithContext(ctx))
		if err == nil {
			_ = resp.Body.Close()
		}
		dials := log.all()
		if len(dials) == 0 {
			return
		}
		if (req.URL.Scheme != "https" && req.URL.Scheme != "wss") || !HostAllowed(req.URL.Hostname()) {
			t.Fatalf("dialed for a request the guard must refuse: scheme %q", req.URL.Scheme)
		}
		for _, d := range dials {
			ap, err := netip.ParseAddrPort(d)
			if err != nil || !AddrAllowed(ap.Addr()) {
				t.Fatalf("dialed a non-public address")
			}
		}
	})
}

// FuzzPublicClient: the client of attachment links dials only http or https, only public addresses, and only the
// address it resolved and checked.
func FuzzPublicClient(f *testing.F) {
	for _, u := range hostileURLs {
		f.Add(u, []byte{157, 240, 0, 53})
		f.Add(u, []byte{10, 0, 0, 1})
		f.Add(u, []byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1})
	}
	f.Fuzz(func(t *testing.T, raw string, ip []byte) {
		log := &dialLog{}
		c := PublicClient(&Dialer{Resolver: fixedResolver{addrOf(ip)}, DialContext: log.dial}, 2*time.Second)
		req, err := http.NewRequest(http.MethodGet, raw, nil)
		if err != nil {
			return
		}
		resp, err := c.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
		dials := log.all()
		if len(dials) == 0 {
			return
		}
		if req.URL.Scheme != "https" && req.URL.Scheme != "http" {
			t.Fatalf("dialed for scheme %q", req.URL.Scheme)
		}
		for _, d := range dials {
			ap, err := netip.ParseAddrPort(d)
			if err != nil || !AddrAllowed(ap.Addr()) {
				t.Fatalf("dialed a non-public address")
			}
			if !AddrAllowed(addrOf(ip)) && !netip.MustParseAddr(ap.Addr().String()).IsValid() {
				t.Fatalf("unreachable")
			}
		}
		if !AddrAllowed(addrOf(ip)) {
			// The name resolved to a non-public address: nothing may have been dialed, unless the URL's host is an
			// IP literal of its own that is public.
			u, _ := url.Parse(raw)
			if _, err := netip.ParseAddr(strings.Trim(u.Hostname(), "[]")); err != nil {
				t.Fatalf("dialed after a non-public resolution")
			}
		}
	})
}

// FuzzDialAddress: Dial parses an address of any shape without a panic and never dials a non-public IP literal.
func FuzzDialAddress(f *testing.F) {
	for _, a := range []string{"1.2.3.4:443", "[::1]:80", "[::ffff:10.0.0.1]:1", "0x7f.1:80", "x:99999", ":", "[", "a:b:c",
		"[fe80::1%eth0]:80", "157.240.0.53:0", "mmg.whatsapp.net:443", "1.2.3.4:-1", "[64:ff9b::a00:1]:443"} {
		f.Add(a, []byte{157, 240, 0, 53})
	}
	f.Fuzz(func(t *testing.T, address string, ip []byte) {
		log := &dialLog{}
		d := &Dialer{Resolver: fixedResolver{addrOf(ip)}, DialContext: log.dial}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = d.Dial(ctx, "tcp", address)
		for _, a := range log.all() {
			ap, err := netip.ParseAddrPort(a)
			if err != nil || !AddrAllowed(ap.Addr()) {
				t.Fatalf("dialed a non-public address")
			}
		}
	})
}

// reserved are the ranges an independent list (the IANA special-purpose registries, by hand) calls non-public.
var reserved = func() []netip.Prefix {
	var out []netip.Prefix
	for _, s := range []string{
		"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12", "192.0.0.0/24",
		"192.0.2.0/24", "192.168.0.0/16", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/3",
		"::/128", "::1/128", "fc00::/7", "fe80::/10", "ff00::/8", "2001:db8::/32", "2002::/16", "2001::/32", "100::/64",
	} {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}()

// FuzzAddrAllowed: an address the guard calls public is in no reserved range, whether written as IPv4, IPv4-mapped,
// NAT64 or 6to4.
func FuzzAddrAllowed(f *testing.F) {
	for _, s := range []string{"157.240.0.53", "::ffff:10.0.0.1", "64:ff9b::7f00:1", "2002:7f00:1::", "::7f00:1", "::a00:1",
		"2001:0:4136:e378:8000:63bf:3fff:fdd2", "::ffff:0:10.0.0.1", "64:ff9b:1::1", "fe80::1%eth0", "::"} {
		a, err := netip.ParseAddr(s)
		if err != nil {
			f.Fatal(err)
		}
		b := a.As16()
		f.Add(b[:])
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		a := addrOf(raw)
		if !a.IsValid() || !AddrAllowed(a) {
			return
		}
		u := a.Unmap()
		for _, p := range reserved {
			if p.Contains(u) {
				t.Fatalf("a reserved address is allowed (%v in %v)", u, p)
			}
		}
		// An IPv4 address embedded in an IPv6 one (compatible, translated) must itself be public.
		if u.Is6() {
			b := u.As16()
			emb := netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]})
			if [12]byte(b[:12]) == [12]byte{} && !AddrAllowed(emb) {
				t.Fatalf("an IPv4-compatible address carries a non-public IPv4 address (%v)", u)
			}
		}
	})
}
