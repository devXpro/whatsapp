package server_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
	"github.com/devXpro/whatsapp/internal/server"
)

// hubRig is the module's handler as the hub calls it, without a socket: fuzzing posts into the handler directly.
type hubRig struct {
	h      http.Handler
	signer *contract.Signer
}

func newHubRig(tb testing.TB) *hubRig {
	tb.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(tb, err)
	signer := contract.NewSigner(key)
	jwks := filepath.Join(tb.TempDir(), "identity.jwks")
	require.NoError(tb, os.WriteFile(jwks, signer.JWKS(), 0o600))
	v, err := contract.NewVerifier(contract.VerifierConfig{JWKSFile: jwks, Issuer: issuer, ModuleID: module})
	require.NoError(tb, err)
	mgr := fake.NewManager(nil)
	mgr.Account(acc, "per_a").Connect(time.Now().Add(-48 * time.Hour))
	svc, err := core.New(core.Config{Manager: mgr, Store: core.NewMemory(), Log: zap.NewNop(), Issuer: issuer})
	require.NoError(tb, err)
	return &hubRig{h: server.New(server.Config{Service: svc, Verifier: v, Log: zap.NewNop(), Version: "test"}), signer: signer}
}

// token signs the identity of one request, as the hub does.
func (r *hubRig) token(tb testing.TB, sub, scope, method, target string, body []byte) string {
	tb.Helper()
	now := time.Now().Unix()
	tok, err := r.signer.Sign(contract.IdentityClaims{Issuer: issuer, Audience: module, Subject: sub, Account: acc,
		Name: "Test", Role: "member", Client: contract.ClientHub, Scope: scope, IssuedAt: now, ExpiresAt: now + 60,
		ID: rand.Text(), Method: method, Target: target, BodyHash: contract.BodyHash(body)})
	require.NoError(tb, err)
	return tok
}

func (r *hubRig) serve(method, target string, body []byte, header http.Header) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "http://module.test/", bytes.NewReader(body))
	req.RequestURI = target
	if u, err := url.ParseRequestURI(target); err == nil {
		req.URL = u
	}
	for k, vs := range header {
		req.Header[k] = vs
	}
	rec := httptest.NewRecorder()
	r.h.ServeHTTP(rec, req)
	return rec
}

// hubRoutes are the doors of the module with the scope each wants.
var hubRoutes = []struct{ method, path, scope string }{
	{http.MethodGet, contract.PathStatus, contract.ScopeStatus},
	{http.MethodGet, contract.PathSetup, contract.ScopeSetup},
	{http.MethodPut, contract.PathSetup, contract.ScopeSetup},
	{http.MethodDelete, "/hub/v1/account", contract.ScopeDelete},
	{http.MethodDelete, "/hub/v1/person/per_a", contract.ScopeDelete},
	{http.MethodGet, contract.PathUsage, contract.ScopeUsage},
	{http.MethodGet, contract.PathTab, contract.ScopeTab},
	{http.MethodGet, contract.PathTabPage, contract.ScopeTab},
	{http.MethodPost, contract.PathTabAction, contract.ScopeTab},
	{http.MethodGet, contract.FormPath(core.FormPair), contract.ScopeForm},
	{http.MethodPost, contract.FormPath(core.FormPair), contract.ScopeForm},
	{http.MethodPost, "/mcp", contract.ScopeMCP},
}

// FuzzIdentityHeader: nothing but a token signed for exactly this method, target, body and scope opens a door. Every
// other header, however mutated, and every request that changes what was signed gets 401 (or 413 for a big body).
func FuzzIdentityHeader(f *testing.F) {
	r := newHubRig(f)
	valid := map[string]int{} // token -> route
	for i, rt := range hubRoutes {
		tok := r.token(f, "per_a", rt.scope, rt.method, rt.path, nil)
		valid[tok] = i
		f.Add(tok, uint8(i), rt.path, []byte(nil))
		f.Add(tok, uint8((i+1)%len(hubRoutes)), rt.path+"?x=1", []byte("{}")) //nolint:gosec // G115: a handful of routes
	}
	f.Add("", uint8(0), contract.PathStatus, []byte(nil))
	f.Add("Bearer x.y.z", uint8(0), contract.PathStatus, []byte(nil))
	f.Add("eyJhbGciOiJub25lIn0.eyJzdWIiOiJwZXJfYSJ9.", uint8(0), contract.PathStatus, []byte(nil)) // alg none
	f.Fuzz(func(t *testing.T, token string, route uint8, target string, body []byte) {
		rt := hubRoutes[int(route)%len(hubRoutes)]
		if target == "" || target[0] != '/' {
			target = rt.path
		}
		hdr := http.Header{}
		if token != "" {
			hdr.Set(contract.IdentityHeader, token)
		}
		rec := r.serve(rt.method, target, body, hdr)
		signedFor := valid[token] == int(route)%len(hubRoutes) && token != "" && len(body) == 0 && target == rt.path
		if rec.Code < 300 && !signedFor {
			// A 2xx is allowed only for the very request a token was signed for (or a replay refusal would be 401).
			t.Fatalf("a request was let through (%d) %s %s", rec.Code, rt.method, target)
		}
		if rec.Code >= 500 {
			t.Fatalf("a server error %d", rec.Code)
		}
	})
}

// FuzzSignedRequests: a correctly signed call to any door with any body, query, person and language never panics, never
// answers 5xx and never answers more than a bounded body.
func FuzzSignedRequests(f *testing.F) {
	r := newHubRig(f)
	for i := range hubRoutes {
		f.Add(uint8(i), "per_a", "?section=whatsapp&row=account", []byte(`{}`), "en")
	}
	f.Add(uint8(8), "per_a", "", []byte(`{"section":"whatsapp","row":"account","action":"disconnect"}`), "ru")
	f.Add(uint8(10), "per_a", "", []byte(`{"values":{"phone":"+44 7700 900 000"},"section":"whatsapp","row":"account","action":"connect"}`), "en")
	f.Add(uint8(2), "per_a", "", []byte(`{"values":{"x":1}}`), "")
	f.Add(uint8(11), "per_a", "", []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`), "")
	f.Fuzz(func(t *testing.T, route uint8, sub, query string, body []byte, lang string) {
		rt := hubRoutes[int(route)%len(hubRoutes)]
		if sub == "" {
			sub = "per_a"
		}
		target := rt.path
		if rt.path == "/hub/v1/person/per_a" {
			target = "/hub/v1/person/" + url.PathEscape(sub)
		}
		if query != "" && query[0] == '?' {
			target += query
		}
		if _, err := url.ParseRequestURI(target); err != nil {
			return
		}
		if rt.method == http.MethodGet || rt.method == http.MethodDelete {
			body = nil
		}
		hdr := http.Header{"Accept-Language": {lang}}
		hdr.Set(contract.IdentityHeader, r.token(t, sub, rt.scope, rt.method, target, body))
		if rt.path == "/mcp" {
			hdr.Set("Content-Type", "application/json")
			hdr.Set("Accept", "application/json, text/event-stream")
		}
		rec := r.serve(rt.method, target, body, hdr)
		if rec.Code >= 500 {
			t.Fatalf("%s %s: %d", rt.method, target, rec.Code)
		}
		if n, _ := io.Copy(io.Discard, rec.Body); n > 4<<20 {
			t.Fatalf("an answer of %d bytes", n)
		}
	})
}

// FuzzMCPCall: a signed tools/call with any tool name and arguments is answered (a result, a refusal or a JSON-RPC
// error) without a panic or a 5xx.
func FuzzMCPCall(f *testing.F) {
	r := newHubRig(f)
	for _, c := range []struct{ name, args string }{
		{"whatsapp_chats", `{}`}, {"whatsapp_chats", `{"limit":-1,"kind":"x"}`},
		{"whatsapp_read", `{"chat":"447700900222@s.whatsapp.net","before":"x","limit":1e99}`},
		{"whatsapp_search", `{"query":"a"}`}, {"whatsapp_media", `{"ref":"r"}`},
		{"whatsapp_prepare_message", `{"chat":"c","text":"t","attach":{"file":{"name":"a","base64":"!!"}}}`},
		{"whatsapp_prepare_message", `{"chat":"c","attach":{"photo_url":"http://127.0.0.1/","file_url":"x"}}`},
		{"whatsapp_send_prepared", `{"draft":"d_x","chat":"c","to":"t","text":"x"}`},
		{"whatsapp_mark_read", `{"chat":"c"}`}, {"nope", `{}`}, {"whatsapp_chats", `[1]`}, {"whatsapp_chats", `null`},
	} {
		f.Add(c.name, []byte(c.args))
	}
	f.Fuzz(func(t *testing.T, name string, args []byte) {
		body := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":` + quote(name) + `,"arguments":` +
			string(args) + `}}`)
		hdr := http.Header{"Content-Type": {"application/json"}, "Accept": {"application/json, text/event-stream"}}
		hdr.Set(contract.IdentityHeader, r.token(t, "per_a", contract.ScopeMCP, http.MethodPost, "/mcp", body))
		rec := r.serve(http.MethodPost, "/mcp", body, hdr)
		if rec.Code >= 500 {
			t.Fatalf("tools/call %q: %d", name, rec.Code)
		}
	})
}

func quote(s string) string {
	b := new(bytes.Buffer)
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case r < 0x20 || r == 0x7f || r == 0xfffd:
			b.WriteString(`\u00`)
			b.WriteString(string("0123456789abcdef"[r>>4&0xf]))
			b.WriteString(string("0123456789abcdef"[r&0xf]))
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// TestHubRigAnswers guards the fuzz rig itself: a signed call is let through, an unsigned one is not.
func TestHubRigAnswers(t *testing.T) {
	r := newHubRig(t)
	hdr := http.Header{}
	hdr.Set(contract.IdentityHeader, r.token(t, "per_a", contract.ScopeStatus, http.MethodGet, contract.PathStatus, nil))
	if rec := r.serve(http.MethodGet, contract.PathStatus, nil, hdr); rec.Code != http.StatusOK {
		t.Fatalf("a signed status call: %d", rec.Code)
	}
	if rec := r.serve(http.MethodGet, contract.PathStatus, nil, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("an unsigned status call: %d", rec.Code)
	}
	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	hdr = http.Header{"Content-Type": {"application/json"}, "Accept": {"application/json, text/event-stream"}}
	hdr.Set(contract.IdentityHeader, r.token(t, "per_a", contract.ScopeMCP, http.MethodPost, "/mcp", body))
	rec := r.serve(http.MethodPost, "/mcp", body, hdr)
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte("whatsapp_chats")) {
		t.Fatalf("a signed tools/list: %d %s", rec.Code, rec.Body.String())
	}
}
