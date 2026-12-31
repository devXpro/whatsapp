//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/core"
	"github.com/devXpro/whatsapp/internal/e2efake"
	"github.com/devXpro/whatsapp/internal/testmongo"
	"github.com/devXpro/whatsapp/internal/vault"
)

func TestMain(m *testing.M) { os.Exit(testmongo.Main(m)) }

const (
	e2eIssuer = "https://hub.example.org"
	e2eAcc    = "acc_e2e"
	// ownPhone is the number the person types at the setup's first step: a marker too.
	ownPhone = "+447700900333"
)

// syncBuffer is a goroutine-safe sink.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// stack is the real binary (built with the e2e tag) as the hub runs it, its Mongo database and the hub's keys.
type stack struct {
	t       *testing.T
	base    string
	signer  *contract.Signer
	kek     []byte
	db      *mongo.Database
	cmd     *exec.Cmd
	exited  chan struct{}
	logs    *syncBuffer // the stdout and stderr of the module: its own lines and every worker's
	answers *syncBuffer // every HTTP answer body
	setups  *syncBuffer // the bodies of the setup's answers among them
	workers map[int]bool
}

// buildE2E builds the binary with the e2e tag (the workers serve internal/e2efake).
func buildE2E(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "whatsapp")
	out, err := exec.Command("go", "build", "-tags", "e2e", "-o", bin, ".").CombinedOutput() //nolint:gosec // G204: a temp path
	require.NoError(t, err, string(out))
	return bin
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	return port
}

func startStack(t *testing.T, bin string) *stack {
	t.Helper()
	dir := t.TempDir()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	s := &stack{t: t, signer: contract.NewSigner(key), kek: vault.NewDataKey(), logs: &syncBuffer{},
		answers: &syncBuffer{}, setups: &syncBuffer{}, workers: map[int]bool{}, exited: make(chan struct{})}

	u, err := url.Parse(testmongo.URL())
	require.NoError(t, err)
	dbName := "wa_e2e_" + strings.ToLower(rand.Text()[:10])
	u.Path = "/" + dbName
	mc, err := mongo.Connect(options.Client().ApplyURI(testmongo.URL()))
	require.NoError(t, err)
	s.db = mc.Database(dbName)
	t.Cleanup(func() {
		_ = s.db.Drop(context.Background())
		_ = mc.Disconnect(context.Background())
	})

	files := map[string][]byte{
		"kek":           []byte(base64.StdEncoding.EncodeToString(s.kek)),
		"db_url":        []byte(u.String()),
		"identity.jwks": s.signer.JWKS(),
	}
	for name, data := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0o600))
	}
	port := freePort(t)
	s.base = "http://127.0.0.1:" + strconv.Itoa(port)
	s.cmd = exec.Command(bin, "serve")
	s.cmd.Env = []string{
		"HUB_KEK_FILE=" + filepath.Join(dir, "kek"),
		"HUB_DB_URL_FILE=" + filepath.Join(dir, "db_url"),
		"HUB_JWKS_FILE=" + filepath.Join(dir, "identity.jwks"),
		"HUB_ISSUER=" + e2eIssuer,
		"HUB_MODULE_ID=" + core.ModuleID,
		"WHATSAPP_E2E_LISTEN=127.0.0.1:" + strconv.Itoa(port),
		"TZ=Europe/Warsaw",
	}
	s.cmd.Stdout, s.cmd.Stderr = s.logs, s.logs
	require.NoError(t, s.cmd.Start())
	go func() {
		_ = s.cmd.Wait()
		close(s.exited)
	}()
	t.Cleanup(s.kill)
	s.eventually(30*time.Second, "the module is up", func() bool {
		resp, err := http.Get(s.base + "/healthz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	return s
}

// kill stops whatever is left of the stack (a failed test): the module and every worker it ever had.
func (s *stack) kill() {
	select {
	case <-s.exited:
	default:
		_ = s.cmd.Process.Kill()
		<-s.exited
	}
	s.collectWorkers()
	for pid := range s.workers {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
}

// collectWorkers remembers the module's current child processes.
func (s *stack) collectWorkers() []int {
	out, _ := exec.Command("pgrep", "-P", strconv.Itoa(s.cmd.Process.Pid)).Output() //nolint:gosec // a pid
	var pids []int
	for _, f := range strings.Fields(string(out)) {
		if pid, err := strconv.Atoi(f); err == nil {
			pids = append(pids, pid)
			s.workers[pid] = true
		}
	}
	return pids
}

func alive(pid int) bool { return syscall.Kill(pid, 0) == nil }

func (s *stack) eventually(d time.Duration, what string, cond func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			s.t.Fatalf("%s: not reached in %s; logs:\n%s", what, d, s.logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (s *stack) claims(sub, client, scope, method, target string, body []byte) contract.IdentityClaims {
	now := time.Now().Unix()
	c := contract.IdentityClaims{Issuer: e2eIssuer, Audience: core.ModuleID, Subject: sub, Account: e2eAcc,
		Name: "Test", Role: "member", Client: client, Scope: scope, IssuedAt: now, ExpiresAt: now + 60,
		ID: rand.Text(), Method: method, Target: target, BodyHash: contract.BodyHash(body)}
	if scope == contract.ScopeUsage { // about the module as a whole: it names nobody
		c.Subject, c.Account, c.Name, c.Role = "", "", "", ""
	}
	return c
}

// do is a call of the hub to the module for person sub with scope.
func (s *stack) do(sub, scope, method, path string, body any) (int, []byte) {
	s.t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		require.NoError(s.t, err)
	}
	req, err := http.NewRequest(method, s.base+path, bytes.NewReader(raw))
	require.NoError(s.t, err)
	req.Header.Set("Accept-Language", "en")
	tok, err := s.signer.Sign(s.claims(sub, contract.ClientHub, scope, method, req.URL.RequestURI(), raw))
	require.NoError(s.t, err)
	req.Header.Set(contract.IdentityHeader, tok)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(s.t, err)
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	require.NoError(s.t, err)
	_, _ = s.answers.Write(append(out, '\n'))
	return resp.StatusCode, out
}

// mcpSigning plays the hub's MCP gateway for person sub.
type mcpSigning struct {
	s   *stack
	sub string
}

func (m mcpSigning) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		var err error
		if body, err = io.ReadAll(req.Body); err != nil {
			return nil, err
		}
		req.Body = io.NopCloser(bytes.NewReader(body))
	}
	tok, err := m.s.signer.Sign(m.s.claims(m.sub, contract.ClientClaude, contract.ScopeMCP, req.Method,
		req.URL.RequestURI(), body))
	if err != nil {
		return nil, err
	}
	req.Header.Set(contract.IdentityHeader, tok)
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	out, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	_, _ = m.s.answers.Write(append(out, '\n'))
	resp.Body = io.NopCloser(bytes.NewReader(out))
	return resp, nil
}

func (s *stack) mcp(sub string) *mcp.ClientSession {
	s.t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "e2e", Version: "1"}, nil)
	cs, err := client.Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: s.base + "/mcp",
		HTTPClient: &http.Client{Transport: mcpSigning{s, sub}}, DisableStandaloneSSE: true}, nil)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { _ = cs.Close() })
	return cs
}

// tool runs a tool; it answers the result and its first text.
func tool(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any) (*mcp.CallToolResult, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
	require.NoError(t, err)
	require.NotEmpty(t, res.Content)
	text := ""
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			text = tc.Text
			break
		}
	}
	return res, text
}

func okTool(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any) string {
	t.Helper()
	res, text := tool(t, cs, name, args)
	require.False(t, res.IsError, "%s: %s", name, text)
	return text
}

// sendDraft prepares a message and sends it with the arguments the draft gives.
func sendDraft(t *testing.T, cs *mcp.ClientSession, args map[string]any) string {
	t.Helper()
	draft := okTool(t, cs, "whatsapp_prepare_message", args)
	var send map[string]any
	require.NoError(t, json.Unmarshal([]byte(draft[strings.LastIndex(draft, "\n")+1:]), &send), draft)
	return okTool(t, cs, "whatsapp_send_prepared", send)
}

func (s *stack) status(sub string) contract.Status {
	s.t.Helper()
	code, out := s.do(sub, contract.ScopeStatus, http.MethodGet, contract.PathStatus, nil)
	require.Equal(s.t, http.StatusOK, code, string(out))
	var st contract.Status
	require.NoError(s.t, json.Unmarshal(out, &st))
	return st
}

// setup is a setup call of person sub (a PUT when values is not nil), which must answer 200.
func (s *stack) setup(sub string, values map[string]string) contract.SetupState {
	s.t.Helper()
	method, body := http.MethodGet, any(nil)
	if values != nil {
		method, body = http.MethodPut, contract.SetupRequest{Values: values}
	}
	code, out := s.do(sub, contract.ScopeSetup, method, contract.PathSetup, body)
	require.Equal(s.t, http.StatusOK, code, string(out))
	_, _ = s.setups.Write(append(out, '\n'))
	var st contract.SetupState
	require.NoError(s.t, json.Unmarshal(out, &st))
	return st
}

// pair links person sub through the hub's Setup, as the apps do: the number, the code shown at the step "code",
// read again until the phone accepts it. It answers the code the module showed.
func (s *stack) pair(sub string) string {
	s.t.Helper()
	st := s.setup(sub, map[string]string{core.FieldPhone: ownPhone})
	require.Equal(s.t, core.StepCode, st.Step, st.Error)
	pairCode := st.Codes[core.FieldCode]
	require.True(s.t, contract.ValidSetupCode(pairCode), "a code the hub shows")
	// The apps' re-read and their "Check" are both a GET.
	s.eventually(30*time.Second, sub+" linked", func() bool { return s.setup(sub, nil).Configured })
	st = s.setup(sub, nil)
	require.True(s.t, st.Configured)
	require.Empty(s.t, st.Codes)
	s.connected(sub)
	return pairCode
}

// connected waits until person sub's WhatsApp answers its chats.
func (s *stack) connected(sub string) {
	s.t.Helper()
	cs := s.mcp(sub)
	s.eventually(30*time.Second, sub+" connected", func() bool {
		res, _ := tool(s.t, cs, "whatsapp_chats", nil)
		return !res.IsError
	})
}

// rawDocs is every document of the database as raw BSON, by collection.
func (s *stack) rawDocs() map[string][]bson.Raw {
	s.t.Helper()
	ctx := context.Background()
	names, err := s.db.ListCollectionNames(ctx, bson.M{})
	require.NoError(s.t, err)
	out := map[string][]bson.Raw{}
	for _, n := range names {
		cur, err := s.db.Collection(n).Find(ctx, bson.M{})
		require.NoError(s.t, err)
		for cur.Next(ctx) {
			out[n] = append(out[n], bytes.Clone(cur.Current))
		}
		require.NoError(s.t, cur.Close(ctx))
	}
	return out
}

// docsOf counts the documents of the test's account (and of person sub, when not empty) in every collection.
func (s *stack) docsOf(sub string) int {
	s.t.Helper()
	n := 0
	for _, docs := range s.rawDocs() {
		for _, d := range docs {
			a, _ := d.Lookup("acc").StringValueOK()
			p, _ := d.Lookup("sub").StringValueOK()
			if a == e2eAcc && (sub == "" || p == sub) {
				n++
			}
		}
	}
	return n
}

// countsOf is the number of documents of person sub in the caps' collections (sends, pairing codes), which a
// sign-out keeps on purpose: neither cap restarts with a new link.
func (s *stack) countsOf(sub string) int {
	s.t.Helper()
	n := 0
	for _, coll := range []string{core.SendCountCollection, core.PairingCountCollection} {
		c, err := s.db.Collection(coll).CountDocuments(context.Background(), bson.M{"acc": e2eAcc, "sub": sub})
		require.NoError(s.t, err)
		n += int(c)
	}
	return n
}

// dataKey unwraps person sub's data key from wa_people with the KEK, as only the module can.
func (s *stack) dataKey(sub string) []byte {
	s.t.Helper()
	var rec struct {
		Key []byte `bson:"key"`
	}
	require.NoError(s.t, s.db.Collection(vault.PeopleCollection).FindOne(context.Background(),
		bson.M{"_id": e2eAcc + "/" + sub}).Decode(&rec))
	k, err := vault.Unwrap(s.kek, rec.Key, e2eAcc, sub)
	require.NoError(s.t, err)
	return k
}

// TestProductionBuildHasNoFake: the untagged binary does not even link the e2e fake.
func TestProductionBuildHasNoFake(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	require.NoError(t, err)
	assert.NotContains(t, string(out), "internal/e2efake")
	assert.NotContains(t, string(out), "internal/account/fake")
	assert.Contains(t, string(out), "internal/worker")
	out, err = exec.Command("go", "list", "-tags", "e2e", "-deps", ".").Output()
	require.NoError(t, err)
	assert.Contains(t, string(out), "internal/e2efake", "the e2e build does")
}

// TestEndToEnd drives the real binary as the hub would: real worker processes (serving internal/e2efake), the real
// core, server, supervisor, IPC, vault and Mongo. Every tool, attachments, linking in the setup, status, a worker
// crash, usage, person and account delete, a graceful stop, and the marker check over all of it.
func TestEndToEnd(t *testing.T) {
	s := startStack(t, buildE2E(t))

	// Looking makes nothing for a person who never connected: no key, no worker.
	st := s.status("per_a")
	assert.False(t, st.Configured)
	first := s.setup("per_a", nil)
	assert.Equal(t, core.StepPhone, first.Step)
	assert.False(t, first.Configured)
	assert.Equal(t, core.StepPhone, s.setup("per_a", map[string]string{}).Step)
	assert.Equal(t, core.SetupInvalidPhone, s.setup("per_a", map[string]string{core.FieldPhone: "12"}).Error)
	res, text := tool(t, s.mcp("per_a"), "whatsapp_chats", nil)
	require.True(t, res.IsError)
	assert.Contains(t, text, "not connected")
	assert.Zero(t, s.docsOf(""), "no key was made by looking")
	assert.Empty(t, s.collectWorkers())

	// Linking in the setup starts the person's worker; the phone accepts the code.
	pairCode := s.pair("per_a")
	assert.True(t, s.status("per_a").Configured)
	workers := s.collectWorkers()
	require.Len(t, workers, 1, "one worker for the person")

	cs := s.mcp("per_a")
	assert.Contains(t, okTool(t, cs, "whatsapp_chats", nil), e2efake.Name)
	assert.Contains(t, okTool(t, cs, "whatsapp_read", map[string]any{"chat": e2efake.Chat}), e2efake.Text)
	assert.Contains(t, okTool(t, cs, "whatsapp_search", map[string]any{"query": "marker-text"}), e2efake.ImageID)

	// Media: the photo as an image, the document's file over the worker's socket.
	res, _ = tool(t, cs, "whatsapp_media", map[string]any{"ref": e2efake.ImageRef})
	require.False(t, res.IsError)
	var img *mcp.ImageContent
	for _, c := range res.Content {
		if ic, ok := c.(*mcp.ImageContent); ok {
			img = ic
		}
	}
	require.NotNil(t, img, "the photo comes back as an image")
	res, text = tool(t, cs, "whatsapp_media", map[string]any{"ref": e2efake.DocRef})
	require.False(t, res.IsError, text)
	res, _ = tool(t, cs, "whatsapp_media", map[string]any{"ref": "m:nothing"})
	assert.True(t, res.IsError)

	// Sends: text with a reply, then each kind of attachment, into the person chat and the group.
	assert.Contains(t, sendDraft(t, cs, map[string]any{"chat": e2efake.Chat, "text": e2efake.Text + " reply",
		"reply_to": "MTXT1"}), "Sent to")
	for _, attach := range []map[string]any{
		{"text_file": map[string]any{"name": e2efake.FileName + ".txt", "text": e2efake.Text}},
		{"file": map[string]any{"name": e2efake.FileName, "base64": base64.StdEncoding.EncodeToString(e2efake.PDF)}},
		{"file": map[string]any{"name": "p.png", "photo": true, "base64": base64.StdEncoding.EncodeToString(e2efake.PNG)}},
		{"photo_url": e2efake.PhotoURL},
		{"file_url": e2efake.FileURL},
		{"media_ref": e2efake.ImageRef},
	} {
		assert.Contains(t, sendDraft(t, cs, map[string]any{"chat": e2efake.Group, "text": "caption",
			"attach": attach}), "Sent to", attach)
	}
	okTool(t, cs, "whatsapp_mark_read", map[string]any{"chat": e2efake.Chat})

	// Another person of the family sees none of it.
	res, text = tool(t, s.mcp("per_b"), "whatsapp_read", map[string]any{"chat": e2efake.Chat})
	assert.True(t, res.IsError)
	assert.NotContains(t, text, e2efake.Text)

	// A worker crash: the supervisor starts a new one, which comes back paired (the pairing time is stored).
	require.NoError(t, syscall.Kill(workers[0], syscall.SIGKILL))
	s.eventually(30*time.Second, "a new worker", func() bool {
		pids := s.collectWorkers()
		return len(pids) == 1 && pids[0] != workers[0]
	})
	s.connected("per_a")
	assert.Contains(t, okTool(t, cs, "whatsapp_read", map[string]any{"chat": e2efake.Chat}), e2efake.Text)

	// A second person, for the account delete later.
	s.pair("per_b")
	require.Len(t, s.collectWorkers(), 2)

	// Signing out in the setup (the disconnect): the device is unlinked, the worker stops, nothing of the person stays.
	s.pair("per_d")
	require.Len(t, s.collectWorkers(), 3)
	signedOut := s.setup("per_d", map[string]string{core.FieldPhone: ""})
	assert.False(t, signedOut.Configured)
	assert.Equal(t, core.StepPhone, signedOut.Step)
	s.eventually(10*time.Second, "the signed-out worker exits", func() bool { return len(s.collectWorkers()) == 2 })
	assert.Equal(t, s.countsOf("per_d"), s.docsOf("per_d"), "nothing of the signed-out person is left but the caps' counts")
	assert.False(t, s.status("per_d").Configured)

	// Usage: every document carries a plain acc, and the account's bytes are reported.
	for coll, docs := range s.rawDocs() {
		for _, d := range docs {
			a, ok := d.Lookup("acc").StringValueOK()
			assert.True(t, ok && a != "", "a document of %s without a plain acc", coll)
		}
	}
	code, out := s.do("per_b", contract.ScopeUsage, http.MethodGet, contract.PathUsage, nil)
	require.Equal(t, http.StatusOK, code, string(out))
	var usage contract.Usage
	require.NoError(t, json.Unmarshal(out, &usage))
	require.NotEmpty(t, usage.Accounts)
	var accBytes int64
	for _, a := range usage.Accounts {
		if a.Account == e2eAcc {
			accBytes = a.Bytes
		}
	}
	assert.Positive(t, accBytes)

	// The markers: nowhere in the logs of the module and its workers, nowhere in a raw document; the data key
	// nowhere at all.
	key := s.dataKey("per_a")
	markers := []string{e2efake.Phone, strings.TrimPrefix(e2efake.Phone, "+"), e2efake.Chat, e2efake.Group,
		e2efake.Name, e2efake.Subject, e2efake.Text, e2efake.FileName, ownPhone, strings.TrimPrefix(ownPhone, "+"),
		pairCode}
	keyForms := []string{string(key), base64.StdEncoding.EncodeToString(key), base64.RawURLEncoding.EncodeToString(key),
		hex.EncodeToString(key)}
	counts := map[string]int{}
	for coll, docs := range s.rawDocs() {
		counts[coll] = len(docs)
	}
	t.Logf("documents checked: %v", counts)
	for _, coll := range []string{vault.PeopleCollection, core.SendCountCollection, core.PairingCountCollection,
		"wa_messages", "wa_chats", "wa_state", "wa_identities", "wa_sessions"} {
		assert.Positive(t, counts[coll], coll)
	}
	logs := s.logs.String()
	require.Contains(t, logs, "whatsapp listening")
	require.Contains(t, logs, "a worker is up", "the supervisor's lines are there")
	for _, m := range append(append([]string{}, markers...), keyForms...) {
		assert.NotContains(t, logs, m, "in the logs")
	}
	for coll, docs := range s.rawDocs() {
		for _, d := range docs {
			for _, m := range append(append([]string{}, markers...), keyForms...) {
				assert.NotContains(t, string(d), m, "in a document of %s", coll)
			}
		}
	}
	assert.NotContains(t, s.answers.String(), string(key))
	assert.NotContains(t, s.answers.String(), base64.StdEncoding.EncodeToString(key))
	// The code is shown in the setup's answers and in no other.
	require.Contains(t, s.setups.String(), pairCode)
	assert.Equal(t, strings.Count(s.setups.String(), pairCode), strings.Count(s.answers.String(), pairCode))
	assert.NotContains(t, s.setups.String(), ownPhone, "the number is never echoed")
	// The answers that are not about the chats carry none of their content.
	for _, c := range []struct{ scope, path string }{{contract.ScopeStatus, contract.PathStatus},
		{contract.ScopeSetup, contract.PathSetup}, {contract.ScopeUsage, contract.PathUsage}} {
		_, out := s.do("per_a", c.scope, http.MethodGet, c.path, nil)
		for _, m := range []string{e2efake.Phone, e2efake.Chat, e2efake.Name, e2efake.Text, e2efake.FileName} {
			assert.NotContains(t, string(out), m, c.path)
		}
	}

	// Person delete: the worker stops, and the main process leaves no document of the person (the e2e worker's
	// Logout keeps its stores, so this is the main process's wipe).
	require.Positive(t, s.docsOf("per_a"))
	oldA := s.collectWorkers()
	code, _ = s.do("per_a", contract.ScopeDelete, http.MethodDelete, contract.PersonPath("per_a"), nil)
	require.Equal(t, http.StatusNoContent, code)
	assert.Zero(t, s.docsOf("per_a"), "nothing of the person is left")
	assert.Positive(t, s.docsOf("per_b"), "the other person keeps theirs")
	s.eventually(10*time.Second, "the person's worker exits", func() bool { return len(s.collectWorkers()) == 1 })
	gone := 0
	for _, pid := range oldA {
		if !alive(pid) {
			gone++
		}
	}
	assert.Equal(t, 1, gone)
	assert.False(t, s.status("per_a").Configured)
	code, _ = s.do("per_a", contract.ScopeDelete, http.MethodDelete, contract.PersonPath("per_a"), nil)
	assert.Equal(t, http.StatusNoContent, code, "twice")

	// Account delete: every person of the family, every document.
	code, _ = s.do("per_b", contract.ScopeDelete, http.MethodDelete, contract.PathAccount, nil)
	require.Equal(t, http.StatusNoContent, code)
	assert.Zero(t, s.docsOf(""), "nothing of the family is left")
	s.eventually(10*time.Second, "every worker exits", func() bool { return len(s.collectWorkers()) == 0 })

	// A graceful stop: SIGTERM, exit 0, no worker left behind.
	s.pair("per_c")
	last := s.collectWorkers()
	require.Len(t, last, 1)
	require.NoError(t, s.cmd.Process.Signal(syscall.SIGTERM))
	select {
	case <-s.exited:
	case <-time.After(45 * time.Second):
		t.Fatal("the module did not stop")
	}
	assert.Equal(t, 0, s.cmd.ProcessState.ExitCode(), s.logs.String())
	s.eventually(10*time.Second, "the worker is gone", func() bool { return !alive(last[0]) })
	assert.Contains(t, s.logs.String(), "whatsapp stopping")
}
