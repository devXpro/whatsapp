package supervisor

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/devXpro/family-hub/pkg/contract"
	"github.com/devXpro/family-hub/pkg/contract/requests"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/records"
	"github.com/devXpro/whatsapp/internal/vault"
)

// The tests run the supervisor against a hub that starts real workers (hubworker.Run) in this process. Each dials the
// supervisor's links over a unix socket (no ports of the machine's are used up), and a test can cut its connections:
// that is a crash.

// --- the people's keys ---

type fakeKeys struct {
	mu      sync.Mutex
	keys    map[vault.Person][]byte
	created int
	fail    atomic.Bool
	deleted []vault.Person
	onHas   func() // runs after Has has looked, when set
}

func newFakeKeys(people ...vault.Person) *fakeKeys {
	k := &fakeKeys{keys: map[vault.Person][]byte{}}
	for _, p := range people {
		k.keys[p] = vault.NewDataKey()
	}
	return k
}

func (k *fakeKeys) DataKey(_ context.Context, acc, sub string) ([]byte, error) {
	if k.fail.Load() {
		return nil, errors.New("keys: down")
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	p := vault.Person{Account: acc, Person: sub}
	if _, ok := k.keys[p]; !ok {
		k.keys[p] = vault.NewDataKey()
		k.created++
	}
	return bytes.Clone(k.keys[p]), nil
}

func (k *fakeKeys) Has(_ context.Context, acc, sub string) (bool, error) {
	if k.fail.Load() {
		return false, errors.New("keys: down")
	}
	has := k.has(vault.Person{Account: acc, Person: sub})
	if k.onHas != nil {
		k.onHas()
	}
	return has, nil
}

func (k *fakeKeys) People(context.Context) ([]vault.Person, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []vault.Person
	for p := range k.keys {
		out = append(out, p)
	}
	return out, nil
}

func (k *fakeKeys) Delete(_ context.Context, acc, sub string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	p := vault.Person{Account: acc, Person: sub}
	delete(k.keys, p)
	k.deleted = append(k.deleted, p)
	return nil
}

func (k *fakeKeys) has(p vault.Person) bool { return k.key(p) != nil }

func (k *fakeKeys) key(p vault.Person) []byte {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.keys[p]
}

// --- the clock ---

// fakeClock fires After only on Advance; every wait before a start is reported on waits.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []fakeWaiter
	waits   chan time.Duration
}

type fakeWaiter struct {
	at time.Time
	ch chan time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 30, 22, 0, 0, 0, time.UTC), waits: make(chan time.Duration, 100)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	ch := make(chan time.Time, 1)
	c.waiters = append(c.waiters, fakeWaiter{at: c.now.Add(d), ch: ch})
	c.mu.Unlock()
	if d != linkTimeout && d != lateWrites {
		c.waits <- d
	}
	return ch
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	kept := c.waiters[:0]
	for _, w := range c.waiters {
		if !w.at.After(c.now) {
			w.ch <- c.now
		} else {
			kept = append(kept, w)
		}
	}
	c.waiters = kept
}

// wait answers the next wait before a start.
func (c *fakeClock) wait(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-c.waits:
		return d
	case <-time.After(5 * time.Second):
		t.Fatal("no wait before a start")
		return 0
	}
}

// --- the hub and its workers ---

// fakeHub starts a worker in this process for every create it grants, and answers the three ops as the hub does. A
// worker holds its place until it is deleted, also when it has ended.
type fakeHub struct {
	t       *testing.T
	socket  string // the links' endpoint
	started chan *fakeWorker

	logouts     atomic.Int32
	logoutBlock chan struct{} // the accounts' Logout waits for it, when set
	stuck       chan struct{} // the accounts' Close waits for it, when set
	noOpen      atomic.Bool   // the accounts do not open: a crash before the worker is ready

	mu          sync.Mutex
	limit       int
	refusal     contract.RequestResult // the answer to every create, when it has a status
	silent      bool                   // the hub does not poll: nothing is answered
	lose        int                    // so many creates start a worker and lose the answer
	hold        chan struct{}          // the answers to creates wait for it, when set
	unreachable bool                   // new workers cannot reach the links' endpoint
	noDeletes   bool                   // deletes are refused
	workers     map[string]*fakeWorker
	launches    int
	running     int // creates without an answer
	maxRunning  int
	ops         []string
	unpaired    map[vault.Person]bool // these people's accounts are not paired
}

type fakeWorker struct {
	hub    *fakeHub
	who    vault.Person // as the create named them
	id     string
	term   context.CancelFunc // SIGTERM
	ended  chan struct{}
	params account.WorkerParams // as they arrived; the key is a copy
	opened chan struct{}        // closed when params is set

	mu    sync.Mutex
	conns []net.Conn
	cut   bool
}

func (h *fakeHub) set(f func(h *fakeHub)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f(h)
}

// setUnpaired makes p's account not paired (or paired again).
func (h *fakeHub) setUnpaired(p vault.Person, v bool) { h.set(func(h *fakeHub) { h.unpaired[p] = v }) }

func (h *fakeHub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.launches
}

// ids are the workers that hold a place.
func (h *fakeHub) ids() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := []string{}
	for id := range h.workers {
		out = append(out, id)
	}
	return out
}

func (h *fakeHub) asked(op string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, o := range h.ops {
		if o == op {
			n++
		}
	}
	return n
}

func (h *fakeHub) next(t *testing.T) *fakeWorker {
	t.Helper()
	select {
	case w := <-h.started:
		return w
	case <-time.After(5 * time.Second):
		t.Fatal("no worker started")
		return nil
	}
}

func refuse(status int, code string) contract.RequestResult {
	return contract.RequestResult{Status: status, Error: code}
}

// Do implements hubworker.Asker.
func (h *fakeHub) Do(ctx context.Context, op string, args any) (contract.RequestResult, error) {
	raw, err := json.Marshal(args)
	if err != nil {
		return contract.RequestResult{}, err
	}
	h.mu.Lock()
	h.ops = append(h.ops, op)
	silent := h.silent
	h.mu.Unlock()
	if silent {
		return contract.RequestResult{}, requests.ErrUnavailable
	}
	switch op {
	case contract.OpWorkersCreate:
		var a contract.WorkerCreate
		require.NoError(h.t, json.Unmarshal(raw, &a))
		return h.create(ctx, a)
	case contract.OpWorkersDelete:
		var a contract.WorkerDelete
		require.NoError(h.t, json.Unmarshal(raw, &a))
		return h.remove(a.ID), nil
	case contract.OpWorkersList:
		h.mu.Lock()
		defer h.mu.Unlock()
		out := contract.WorkerList{Limit: h.limit, Workers: []contract.WorkerInfo{}}
		for _, w := range h.workers {
			out.Workers = append(out.Workers, contract.WorkerInfo{ID: w.id, Worker: hubworker.Kind,
				Account: w.who.Account, Person: w.who.Person, State: contract.WorkerRunning})
		}
		body, _ := json.Marshal(out)
		return contract.RequestResult{Status: http.StatusOK, Result: body}, nil
	}
	return refuse(http.StatusBadRequest, contract.RequestUnknownOp), nil
}

func (h *fakeHub) create(ctx context.Context, a contract.WorkerCreate) (contract.RequestResult, error) {
	h.mu.Lock()
	h.running++
	h.maxRunning = max(h.maxRunning, h.running)
	h.mu.Unlock()
	defer h.set(func(h *fakeHub) { h.running-- })

	h.mu.Lock()
	switch {
	case a.Worker != hubworker.Kind:
		h.mu.Unlock()
		return refuse(http.StatusBadRequest, contract.WorkerErrUnknownWorker), nil
	case h.refusal.Status != 0:
		defer h.mu.Unlock()
		return h.refusal, nil
	case len(h.workers) >= h.limit:
		h.mu.Unlock()
		return refuse(http.StatusTooManyRequests, contract.WorkerErrBusy), nil
	}
	w, token := h.launch(vault.Person{Account: a.Account, Person: a.Person})
	hold, lost := h.hold, h.lose > 0
	if lost {
		h.lose--
	}
	h.mu.Unlock()
	h.started <- w
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return contract.RequestResult{}, ctx.Err()
		}
	}
	if lost {
		return contract.RequestResult{}, requests.ErrUnavailable
	}
	body, _ := json.Marshal(contract.WorkerCreated{ID: w.id, Token: token})
	return contract.RequestResult{Status: http.StatusCreated, Result: body}, nil
}

// launch starts a worker for who; h.mu is held.
func (h *fakeHub) launch(who vault.Person) (*fakeWorker, string) {
	id, secret := make([]byte, 8), make([]byte, 32)
	_, _ = rand.Read(id)
	_, _ = rand.Read(secret)
	token := base64.RawURLEncoding.EncodeToString(secret)
	ctx, term := context.WithCancel(context.Background())
	w := &fakeWorker{hub: h, who: who, id: "w-" + hex.EncodeToString(id), term: term, cut: h.unreachable,
		ended: make(chan struct{}), opened: make(chan struct{})}
	h.launches++
	h.workers[w.id] = w
	env := hubworker.Env{ModuleURL: "http://module:8080", ID: w.id, Token: token, Dial: w.dial}
	go func() {
		defer close(w.ended)
		_ = hubworker.Run(ctx, env, w.open, func(account.Records) {}, zap.NewNop())
	}()
	return w, token
}

// remove ends worker id, with a grace as Docker does, and frees its place.
func (h *fakeHub) remove(id string) contract.RequestResult {
	h.mu.Lock()
	w, refused := h.workers[id], h.noDeletes
	h.mu.Unlock()
	if refused {
		return refuse(http.StatusServiceUnavailable, contract.WorkerErrUnavailable)
	}
	if w != nil {
		w.term()
		select {
		case <-w.ended:
		case <-time.After(time.Second):
			w.crash()
		}
		h.set(func(h *fakeHub) { delete(h.workers, id) })
	}
	return contract.RequestResult{Status: http.StatusNoContent}
}

// dial connects the worker to the links' endpoint.
func (w *fakeWorker) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", w.hub.socket)
	if err != nil {
		return nil, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cut {
		_ = conn.Close()
		return nil, errors.New("unreachable")
	}
	w.conns = append(w.conns, conn)
	return conn, nil
}

// crash cuts the worker off without a word, as if its process died.
func (w *fakeWorker) crash() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.cut = true
	for _, c := range w.conns {
		_ = c.Close()
	}
}

// open is the worker's account.Opener.
func (w *fakeWorker) open(_ context.Context, p account.WorkerParams, rec account.Records) (account.Account, error) {
	w.params = p
	w.params.DataKey = bytes.Clone(p.DataKey)
	close(w.opened)
	if w.hub.noOpen.Load() {
		return nil, errors.New("no account")
	}
	return &testAccount{w: w, rec: rec}, nil
}

// testAccount is a trivial Account: connected, or not paired when the hub says so. Chat keeps the ref as a record of
// its person and answers whose Account it is; Close keeps "closed".
type testAccount struct {
	account.Account // not called: anything else panics (and is answered as an internal error)
	w               *fakeWorker
	rec             account.Records
}

func (a *testAccount) Status(context.Context) (account.Status, error) {
	h := a.w.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.unpaired[a.w.who] {
		return account.Status{State: account.StateNotPaired}, nil
	}
	return account.Status{State: account.StateConnected}, nil
}

func (a *testAccount) Chat(ctx context.Context, ref string) (account.Chat, error) {
	if err := a.rec.Call(ctx, "put", ref, nil); err != nil {
		return account.Chat{}, err
	}
	return account.Chat{Ref: ref, Name: a.w.params.Account + "/" + a.w.params.Person}, nil
}

func (a *testAccount) Logout(ctx context.Context) error {
	a.w.hub.logouts.Add(1)
	if block := a.w.hub.logoutBlock; block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (a *testAccount) Close() error {
	if stuck := a.w.hub.stuck; stuck != nil {
		<-stuck
	}
	return a.rec.Call(context.Background(), "put", "closed", nil)
}

// fakeRecords keeps what each person's worker puts.
type fakeRecords struct {
	mu      sync.Mutex
	kept    map[vault.Person][]string
	live    map[vault.Person]int // links that are served now
	maxLive int
}

// most is the most links of one person that were ever served at once.
func (f *fakeRecords) most() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxLive
}

func (f *fakeRecords) Serve(ctx context.Context, conn net.Conn, acc, sub string) error {
	who := vault.Person{Account: acc, Person: sub}
	f.mu.Lock()
	f.live[who]++
	f.maxLive = max(f.maxLive, f.live[who])
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.live[who]--
		f.mu.Unlock()
	}()
	return ipc.ServeCalls(ctx, conn, func(_ context.Context, _ string, body json.RawMessage) (any, error) {
		var s string
		if err := json.Unmarshal(body, &s); err != nil {
			return nil, err
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.kept[who] = append(f.kept[who], s)
		return nil, nil
	}, ipc.ServeOptions{MaxFrame: records.MaxFrame})
}

func (f *fakeRecords) of(who vault.Person) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.kept[who]...)
}

func (f *fakeRecords) serving(who vault.Person) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.live[who]
}

// --- the rig ---

type rig struct {
	sup     *Supervisor
	keys    *fakeKeys
	hub     *fakeHub
	records *fakeRecords
	clock   *fakeClock
	log     *lockedWriter
}

func newRig(t *testing.T, mod func(*Config), people ...vault.Person) *rig {
	t.Helper()
	links := hubworker.NewLinks()
	dir, err := os.MkdirTemp("", "wa")
	require.NoError(t, err)
	socket := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", socket)
	require.NoError(t, err)
	srv := &http.Server{Handler: links} //nolint:gosec // G112: a test
	go func() { _ = srv.Serve(ln) }()
	r := &rig{keys: newFakeKeys(people...), clock: newFakeClock(), log: &lockedWriter{},
		records: &fakeRecords{kept: map[vault.Person][]string{}, live: map[vault.Person]int{}},
		hub: &fakeHub{t: t, socket: socket, limit: 16, started: make(chan *fakeWorker, 1000),
			workers: map[string]*fakeWorker{}, unpaired: map[vault.Person]bool{}}}
	cfg := Config{Keys: r.keys, Hub: r.hub, Links: links, Records: r.records, Log: logx.New(r.log, zapcore.DebugLevel),
		clock: r.clock, jitter: func() float64 { return 0.5 }, StopTimeout: 3 * time.Second}
	if mod != nil {
		mod(&cfg)
	}
	s, err := New(cfg)
	require.NoError(t, err)
	r.sup = s
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Close(ctx)
		for _, id := range r.hub.ids() { // what a test left behind on purpose
			r.hub.set(func(h *fakeHub) { h.noDeletes = false })
			r.hub.remove(id)
		}
		_ = srv.Close()
		_ = os.RemoveAll(dir)
	})
	return r
}

// get is the person's Account; up waits until their worker is up.
func (r *rig) get(t *testing.T, who vault.Person) account.Account {
	t.Helper()
	a, err := r.sup.Get(bg(), who.Account, who.Person)
	require.NoError(t, err)
	return a
}

func up(t *testing.T, a account.Account) {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg(), 5*time.Second)
	defer cancel()
	_, err := a.Status(ctx)
	require.NoError(t, err)
}

// slotOf is who's slot, nil when there is none.
func (r *rig) slotOf(who vault.Person) *slot {
	r.sup.mu.Lock()
	defer r.sup.mu.Unlock()
	return r.sup.slots[who]
}

type lockedWriter struct {
	mu sync.Mutex
	w  bytes.Buffer
}

func (l *lockedWriter) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(b)
}

func (l *lockedWriter) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.String()
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	require.Eventually(t, cond, 5*time.Second, 2*time.Millisecond)
}

func bg() context.Context { return context.Background() }

// her is the person of most tests.
var her = vault.Person{Account: "acc_1", Person: "per_1"}
