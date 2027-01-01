package hubsim

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/family-hub/pkg/contract"
)

const (
	issuer   = "https://hub.example.org"
	moduleID = "whatsapp"
	// helperEnv makes the test binary a worker: it lives until SIGTERM.
	helperEnv = "HUBSIM_TEST_WORKER=1"
)

func TestMain(m *testing.M) {
	if slices.Contains(os.Environ(), helperEnv) {
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGTERM)
		_, _ = os.Stdout.WriteString("up\n")
		<-c
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// module is the module's side of the channel: what it asks goes out with the next poll, and the results come in.
type module struct {
	t     *testing.T
	hub   *Hub
	queue chan contract.Request

	mu       sync.Mutex
	results  map[string][]contract.RequestResult
	releases []string // "<id> <account> <person> <reason>"
	out      bytes.Buffer
}

func (m *module) Write(p []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.out.Write(p)
}

func newModule(t *testing.T) *module {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer := contract.NewSigner(key)
	jwks := filepath.Join(t.TempDir(), "jwks")
	require.NoError(t, os.WriteFile(jwks, signer.JWKS(), 0o600))
	v, err := contract.NewVerifier(contract.VerifierConfig{JWKSFile: jwks, Issuer: issuer, ModuleID: moduleID})
	require.NoError(t, err)
	m := &module{t: t, queue: make(chan contract.Request, 64), results: map[string][]contract.RequestResult{}}
	mux := http.NewServeMux()
	guard := v.Middleware(contract.ScopeRequests)
	mux.Handle("GET "+contract.PathRequests, guard(http.HandlerFunc(m.poll)))
	mux.Handle("POST "+contract.PathRequestResult, guard(http.HandlerFunc(m.result)))
	mux.Handle("POST "+contract.PathWorkerRelease, v.Middleware(contract.ScopeWorkers)(http.HandlerFunc(m.release)))
	srv := httptest.NewServer(mux)
	m.hub = Start(Config{ModuleURL: srv.URL, ModuleID: moduleID, Issuer: issuer, Signer: signer,
		Workers: map[string]contract.Worker{"person": {Command: []string{"/whatsapp", "worker"}, Max: 16}},
		Binary:  os.Args[0], Env: []string{helperEnv}, Output: m})
	t.Cleanup(srv.Close)
	t.Cleanup(m.hub.Close) // first: it ends the open poll
	return m
}

func (m *module) poll(w http.ResponseWriter, r *http.Request) {
	out := contract.Requests{Requests: []contract.Request{}}
	select {
	case q := <-m.queue:
		out.Requests = append(out.Requests, q)
	case <-r.Context().Done():
		return
	}
	for len(m.queue) > 0 {
		out.Requests = append(out.Requests, <-m.queue)
	}
	_ = json.NewEncoder(w).Encode(out)
}

func (m *module) result(w http.ResponseWriter, r *http.Request) {
	var res contract.RequestResult
	raw, _ := io.ReadAll(r.Body)
	if !assert.NoError(m.t, json.Unmarshal(raw, &res)) {
		return
	}
	m.mu.Lock()
	m.results[r.PathValue("id")] = append(m.results[r.PathValue("id")], res)
	m.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (m *module) release(w http.ResponseWriter, r *http.Request) {
	c, _ := contract.ClaimsFromContext(r.Context())
	var rel contract.WorkerRelease
	assert.NoError(m.t, json.NewDecoder(r.Body).Decode(&rel))
	m.mu.Lock()
	m.releases = append(m.releases, strings.Join([]string{r.PathValue("id"), c.Account, c.Subject, rel.Reason}, " "))
	m.mu.Unlock()
	w.WriteHeader(http.StatusAccepted)
}

func (m *module) got(id string) []contract.RequestResult {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.results[id])
}

func request(t *testing.T, op string, args any) contract.Request {
	t.Helper()
	raw, err := json.Marshal(args)
	require.NoError(t, err)
	id := make([]byte, 8)
	_, _ = rand.Read(id)
	return contract.Request{ID: "r-" + hex.EncodeToString(id), Op: op, Args: raw}
}

func (m *module) ask(op string, args any) contract.RequestResult {
	m.t.Helper()
	r := request(m.t, op, args)
	m.queue <- r
	require.Eventually(m.t, func() bool { return len(m.got(r.ID)) > 0 }, 10*time.Second, 5*time.Millisecond)
	return m.got(r.ID)[0]
}

func person(p string) contract.WorkerCreate {
	return contract.WorkerCreate{Worker: "person", Account: "acc_a", Person: p}
}

func (m *module) create(p string) contract.WorkerCreated {
	m.t.Helper()
	res := m.ask(contract.OpWorkersCreate, person(p))
	require.Equal(m.t, http.StatusCreated, res.Status, res.Error)
	var out contract.WorkerCreated
	require.NoError(m.t, json.Unmarshal(res.Result, &out))
	return out
}

func alive(pid int) bool { return syscall.Kill(pid, 0) == nil }

func TestCreateListDelete(t *testing.T) {
	m := newModule(t)
	made := m.create("per_a")
	assert.Regexp(t, `^w-[0-9a-f]{16}$`, made.ID)
	ws := m.hub.Workers()
	require.Len(t, ws, 1)
	w := ws[0]
	assert.Equal(t, []string{os.Args[0], "worker"}, w.Args)
	assert.Equal(t, []string{"HUB_MODULE_URL=" + m.hub.cfg.ModuleURL, "HUB_MODULE_ID=whatsapp", "HUB_WORKER_NAME=person",
		"HUB_WORKER_ID=" + made.ID, "HUB_WORKER_TOKEN=" + made.Token, helperEnv}, w.Env)
	assert.True(t, alive(w.PID))

	res := m.ask(contract.OpWorkersList, nil)
	assert.Equal(t, http.StatusOK, res.Status)
	var list contract.WorkerList
	require.NoError(t, json.Unmarshal(res.Result, &list))
	assert.Equal(t, 2, list.Limit, "the hub's default")
	require.Len(t, list.Workers, 1)
	assert.Equal(t, []string{made.ID, "person", "acc_a", "per_a", contract.WorkerRunning}, []string{list.Workers[0].ID,
		list.Workers[0].Worker, list.Workers[0].Account, list.Workers[0].Person, list.Workers[0].State})

	for range 2 { // the second time it is gone already
		res = m.ask(contract.OpWorkersDelete, contract.WorkerDelete{ID: made.ID})
		assert.Equal(t, contract.RequestResult{Status: http.StatusNoContent}, res)
		assert.Empty(t, m.hub.Workers())
		assert.False(t, alive(w.PID))
	}
}

func TestRefusals(t *testing.T) {
	m := newModule(t)
	for name, tc := range map[string]struct {
		op     string
		args   any
		status int
		code   string
	}{
		"kind":          {contract.OpWorkersCreate, contract.WorkerCreate{Worker: "x", Account: "acc_a", Person: "per_a"}, 400, "unknown_worker"},
		"no person":     {contract.OpWorkersCreate, contract.WorkerCreate{Worker: "person", Account: "acc_a"}, 400, "invalid"},
		"unknown field": {contract.OpWorkersCreate, map[string]string{"worker": "person", "acc": "acc_a"}, 400, "invalid"},
		"no object":     {contract.OpWorkersDelete, []string{"w"}, 400, "invalid"},
		"bad id":        {contract.OpWorkersDelete, contract.WorkerDelete{ID: "1"}, 400, "invalid"},
		"op":            {"workers.burn", nil, 400, "unknown_op"},
	} {
		res := m.ask(tc.op, tc.args)
		assert.Equal(t, contract.RequestResult{Status: tc.status, Error: tc.code}, res, name)
	}

	m.hub.SetLimit("person", 1)
	m.create("per_a")
	res := m.ask(contract.OpWorkersCreate, person("per_b"))
	assert.Equal(t, 429, res.Status)
	assert.Equal(t, "busy", res.Error)
	assert.JSONEq(t, `{"running":1,"limit":1}`, string(res.Result))
	m.hub.SetLimit("person", 2)
	m.create("per_b")

	require.NoError(t, m.hub.TakeAccess("acc_a", "per_c"))
	assert.Equal(t, contract.RequestResult{Status: 403, Error: "no_access"}, m.ask(contract.OpWorkersCreate, person("per_c")))
	m.hub.SetUnavailable("the module is updating")
	res = m.ask(contract.OpWorkersCreate, person("per_c"))
	assert.Equal(t, 503, res.Status)
	assert.Equal(t, "unavailable", res.Error)
	assert.JSONEq(t, `{"reason":"the module is updating"}`, string(res.Result))
	m.hub.SetUnavailable("")
	m.hub.GiveAccess("acc_a", "per_c")
	m.hub.SetLimit("person", 3)
	m.create("per_c")
}

// TestAnIDRunsOnce: the same request again, and another op under its id, start nothing and get nothing while the
// first result is fresh.
func TestAnIDRunsOnce(t *testing.T) {
	m := newModule(t)
	r := request(t, contract.OpWorkersCreate, person("per_a"))
	m.queue <- r
	m.queue <- r
	m.queue <- contract.Request{ID: r.ID, Op: contract.OpWorkersList}
	m.ask(contract.OpWorkersList, nil)
	require.Eventually(t, func() bool { return len(m.got(r.ID)) == 1 }, 5*time.Second, 5*time.Millisecond)
	m.queue <- r
	m.ask(contract.OpWorkersList, nil)
	assert.Len(t, m.got(r.ID), 1)
	assert.Len(t, m.hub.Workers(), 1)
}

// TestBatch: what is past the 16 requests of one answer is not taken.
func TestBatch(t *testing.T) {
	m := newModule(t)
	m.hub.mu.Lock() // no poll is taken until all of them wait, so they go out in one answer
	m.queue <- request(t, contract.OpWorkersList, nil)
	require.Eventually(t, func() bool { return len(m.queue) == 0 }, 5*time.Second, time.Millisecond)
	var ids []string
	for range contract.RequestsMaxBatch + 2 {
		r := request(t, contract.OpWorkersList, nil)
		ids = append(ids, r.ID)
		m.queue <- r
	}
	m.hub.mu.Unlock()
	require.Eventually(t, func() bool { return len(m.got(ids[contract.RequestsMaxBatch-1])) == 1 }, 5*time.Second,
		5*time.Millisecond)
	m.ask(contract.OpWorkersList, nil)
	assert.Empty(t, m.got(ids[contract.RequestsMaxBatch]))
	assert.Empty(t, m.got(ids[contract.RequestsMaxBatch+1]))
}

func TestDelayedAndLostAnswers(t *testing.T) {
	m := newModule(t)
	m.hub.DelayCreates(300 * time.Millisecond)
	r := request(t, contract.OpWorkersCreate, person("per_a"))
	m.queue <- r
	require.Eventually(t, func() bool { return len(m.hub.Workers()) == 1 }, 5*time.Second, time.Millisecond)
	assert.Empty(t, m.got(r.ID), "the worker runs before the module hears of it")
	require.Eventually(t, func() bool { return len(m.got(r.ID)) == 1 }, 5*time.Second, 5*time.Millisecond)

	m.hub.DelayCreates(0)
	m.hub.LoseAnswers(1)
	r = request(t, contract.OpWorkersCreate, person("per_b"))
	m.queue <- r
	require.Eventually(t, func() bool {
		m.hub.mu.Lock()
		defer m.hub.mu.Unlock()
		a := m.hub.seen[r.ID]
		return a != nil && a.done
	}, 5*time.Second, 5*time.Millisecond)
	assert.Empty(t, m.got(r.ID))
	m.hub.mu.Lock()
	m.hub.seen[r.ID].posted = time.Now().Add(-repostEvery)
	m.hub.mu.Unlock()
	m.queue <- r
	require.Eventually(t, func() bool { return len(m.got(r.ID)) == 1 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, http.StatusCreated, m.got(r.ID)[0].Status)
	assert.Len(t, m.hub.Workers(), 2)
}

func TestReleaseAndSignals(t *testing.T) {
	m := newModule(t)
	m.hub.SetLimit("person", 3)
	a, b, c := m.create("per_a"), m.create("per_b"), m.create("per_c")
	require.NoError(t, m.hub.Release(a.ID, contract.ReleaseRoute))
	assert.Equal(t, contract.WorkerStopping, m.hub.Workers()[0].State, "the module has to delete it")
	require.NoError(t, m.hub.TakeAccess("acc_a", "per_b"))
	m.mu.Lock()
	assert.Equal(t, []string{a.ID + " acc_a per_a route", b.ID + " acc_a per_b access"}, m.releases)
	m.mu.Unlock()
	// A process that ends is forgotten.
	require.NoError(t, m.hub.Signal(c.ID, syscall.SIGKILL))
	require.Eventually(t, func() bool { return len(m.hub.Workers()) == 2 }, 5*time.Second, 5*time.Millisecond)
	require.Error(t, m.hub.Signal(c.ID, syscall.SIGKILL))
	require.Error(t, m.hub.Release(c.ID, contract.ReleaseAdmin))
}
