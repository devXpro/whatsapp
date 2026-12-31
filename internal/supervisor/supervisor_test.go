package supervisor

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/vault"
)

// --- fakes ---

// testAccount is a trivial Account: connected (not paired when unpaired says so), Chat echoes the ref, Logout
// counts (and may block).
type testAccount struct {
	account.Account // not called: anything else panics (and is answered as an internal error)
	logouts         *atomic.Int32
	logoutBlock     chan struct{}
	unpaired        func() bool
}

func (a *testAccount) Status(context.Context) (account.Status, error) {
	if a.unpaired != nil && a.unpaired() {
		return account.Status{State: account.StateNotPaired}, nil
	}
	return account.Status{State: account.StateConnected}, nil
}

func (a *testAccount) Chat(_ context.Context, ref string) (account.Chat, error) {
	return account.Chat{Ref: ref}, nil
}

func (a *testAccount) Logout(ctx context.Context) error {
	if a.logouts != nil {
		a.logouts.Add(1)
	}
	if a.logoutBlock != nil {
		select {
		case <-a.logoutBlock:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type fakeKeys struct {
	mu      sync.Mutex
	keys    map[vault.Person][]byte
	created int
	fail    atomic.Bool
	deleted []vault.Person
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
	return k.has(vault.Person{Account: acc, Person: sub}), nil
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

func (k *fakeKeys) has(p vault.Person) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	_, ok := k.keys[p]
	return ok
}

// fakeClock fires After only on Advance; every After is reported on waits.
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
	c.waits <- d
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

// wait answers the next backoff the supervisor waits for.
func (c *fakeClock) wait(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-c.waits:
		return d
	case <-time.After(5 * time.Second):
		t.Fatal("no backoff wait")
		return 0
	}
}

// fakeWorld launches in-process workers over pipes.
type fakeWorld struct {
	mu       sync.Mutex
	launches int
	live     map[vault.Person]int
	maxLive  int
	params   []account.WorkerParams
	procs    chan *fakeProc
	logouts  atomic.Int32
	block    chan struct{} // the accounts' Logout blocks on it, when set
	noReady  atomic.Bool   // workers crash before they are ready
	ignoreTE atomic.Bool   // workers ignore Terminate (only Kill stops them)

	unpaired map[vault.Person]bool // these people's accounts are not paired
}

// setUnpaired makes p's account not paired (or paired again).
func (w *fakeWorld) setUnpaired(p vault.Person, v bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.unpaired[p] = v
}

func (w *fakeWorld) isUnpaired(p vault.Person) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.unpaired[p]
}

func newFakeWorld() *fakeWorld {
	return &fakeWorld{live: map[vault.Person]int{}, procs: make(chan *fakeProc, 100), unpaired: map[vault.Person]bool{}}
}

type fakeProc struct {
	world  *fakeWorld
	who    vault.Person
	client *ipc.Client
	server net.Conn
	exited chan struct{}
	once   sync.Once
}

func (p *fakeProc) Client() *ipc.Client     { return p.client }
func (p *fakeProc) Exited() <-chan struct{} { return p.exited }
func (p *fakeProc) ExitInfo() string        { return "exit status 2" }
func (p *fakeProc) Terminate() {
	if !p.world.ignoreTE.Load() {
		p.crash()
	}
}
func (p *fakeProc) Kill() { p.crash() }

// crash ends the worker as if the process died.
func (p *fakeProc) crash() {
	p.once.Do(func() {
		_ = p.server.Close()
		p.world.mu.Lock()
		p.world.live[p.who]--
		p.world.mu.Unlock()
		close(p.exited)
	})
}

func (w *fakeWorld) launch(params *account.WorkerParams) (process, error) {
	who := vault.Person{Account: params.Account, Person: params.Person}
	w.mu.Lock()
	w.launches++
	w.live[who]++
	w.maxLive = max(w.maxLive, w.live[who])
	cp := *params
	cp.DataKey = bytes.Clone(params.DataKey)
	w.params = append(w.params, cp)
	w.mu.Unlock()

	parent, child := net.Pipe()
	p := &fakeProc{world: w, who: who, server: child, exited: make(chan struct{})}
	go func() {
		got, err := ipc.ReadParams(child)
		if err != nil || w.noReady.Load() {
			p.crash()
			return
		}
		_ = got
		_ = ipc.Serve(context.Background(), child, &testAccount{logouts: &w.logouts, logoutBlock: w.block,
			unpaired: func() bool { return w.isUnpaired(who) }}, nil)
		if !w.ignoreTE.Load() {
			p.crash()
		}
	}()
	if err := ipc.WriteParams(parent, params); err != nil {
		return nil, err
	}
	p.client = ipc.NewClient(parent)
	w.procs <- p
	return p, nil
}

func (w *fakeWorld) next(t *testing.T) *fakeProc {
	t.Helper()
	select {
	case p := <-w.procs:
		return p
	case <-time.After(5 * time.Second):
		t.Fatal("no worker launched")
		return nil
	}
}

func (w *fakeWorld) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.launches
}

type rig struct {
	sup   *Supervisor
	keys  *fakeKeys
	world *fakeWorld
	clock *fakeClock
	log   *lockedWriter
}

func newRig(t *testing.T, mod func(*Config), people ...vault.Person) *rig {
	t.Helper()
	r := &rig{keys: newFakeKeys(people...), world: newFakeWorld(), clock: newFakeClock(), log: &lockedWriter{}}
	cfg := Config{Keys: r.keys, Log: logx.New(r.log, zapcore.DebugLevel), clock: r.clock,
		launch: r.world.launch, jitter: func() float64 { return 0.5 }, StopTimeout: 200 * time.Millisecond}
	if mod != nil {
		mod(&cfg)
	}
	s, err := New(cfg)
	require.NoError(t, err)
	r.sup = s
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return r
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
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func bg() context.Context { return context.Background() }

// --- tests ---

func TestGetStartsLazilyOnce(t *testing.T) {
	r := newRig(t, nil)
	assert.Equal(t, 0, r.world.count())
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	st, err := a.Status(bg())
	require.NoError(t, err, "the call waits for the starting worker")
	assert.Equal(t, account.StateConnected, st.State)
	ch, err := a.Chat(bg(), "x@s.whatsapp.net")
	require.NoError(t, err)
	assert.Equal(t, "x@s.whatsapp.net", ch.Ref)

	b, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	_, err = b.Status(bg())
	require.NoError(t, err)
	assert.Equal(t, 1, r.world.count(), "one worker per person")
	assert.Equal(t, 1, r.keys.created, "a new person gets a key")

	r.world.mu.Lock()
	p := r.world.params[0]
	r.world.mu.Unlock()
	assert.Equal(t, "acc", p.Account)
	assert.Equal(t, "sub", p.Person)
	assert.Len(t, p.DataKey, vault.KeySize)

	_, err = r.sup.Get(bg(), "", "sub")
	require.Error(t, err)
}

func TestConcurrentGetsOneWorker(t *testing.T) {
	r := newRig(t, nil)
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			a, err := r.sup.Get(bg(), "acc", "sub")
			if assert.NoError(t, err) {
				_, err = a.Status(bg())
				assert.NoError(t, err)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, 1, r.world.count())
}

func TestStartAll(t *testing.T) {
	people := []vault.Person{{Account: "a", Person: "1"}, {Account: "a", Person: "2"}, {Account: "b", Person: "1"}}
	r := newRig(t, nil, people...)
	require.NoError(t, r.sup.StartAll(bg()))
	for range people {
		r.world.next(t)
	}
	assert.Equal(t, 3, r.world.count())
	assert.Zero(t, r.keys.created)
}

func TestMaxWorkers(t *testing.T) {
	r := newRig(t, func(c *Config) { c.MaxWorkers = 2 })
	_, err := r.sup.Get(bg(), "a", "1")
	require.NoError(t, err)
	_, err = r.sup.Get(bg(), "a", "2")
	require.NoError(t, err)
	_, err = r.sup.Get(bg(), "a", "3")
	require.ErrorIs(t, err, ErrTooManyWorkers)
	_, err = r.sup.Get(bg(), "a", "1")
	require.NoError(t, err, "a person with a worker is no new one")
}

func TestRestartWithBackoff(t *testing.T) {
	r := newRig(t, nil)
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	p := r.world.next(t)
	_, err = a.Status(bg())
	require.NoError(t, err)

	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}
	for i, d := range want {
		p.crash()
		assert.Equal(t, d, r.clock.wait(t), "backoff %d", i+1)
		start := time.Now()
		_, err = a.Status(bg())
		require.ErrorIs(t, err, account.ErrUnavailable, "down: answered at once")
		assert.Less(t, time.Since(start), time.Second)
		r.clock.Advance(d)
		p = r.world.next(t)
		_, err = a.Status(bg())
		require.NoError(t, err, "restarted")
	}
	r.world.mu.Lock()
	assert.Equal(t, 1, r.world.maxLive, "never two workers of one person at once")
	r.world.mu.Unlock()
	assert.NotContains(t, r.log.String(), "acc")
	assert.Contains(t, r.log.String(), "a worker exited")
}

func TestBackoffCapAndJitter(t *testing.T) {
	s := &Supervisor{cfg: Config{jitter: func() float64 { return 0.5 }}}
	assert.Equal(t, time.Second, s.backoff(1))
	assert.Equal(t, 256*time.Second, s.backoff(9))
	assert.Equal(t, maxBackoff, s.backoff(10))
	assert.Equal(t, maxBackoff, s.backoff(1000))
	s.cfg.jitter = func() float64 { return 0 }
	assert.Equal(t, 800*time.Millisecond, s.backoff(1))
	s.cfg.jitter = func() float64 { return 0.999 }
	assert.InDelta(t, float64(1200*time.Millisecond), float64(s.backoff(1)), float64(time.Millisecond))
	assert.Equal(t, maxBackoff, s.backoff(10), "jitter never passes the cap")
}

func TestCrashLoop(t *testing.T) {
	r := newRig(t, nil)
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	p := r.world.next(t)
	for range maxCrashes {
		p.crash()
		d := r.clock.wait(t)
		r.clock.Advance(d)
		p = r.world.next(t)
	}
	launches := r.world.count()
	p.crash() // crash number 6 within the hour
	waitFor(t, func() bool {
		st, err := a.Status(bg())
		return err == nil && st.State == account.StateError
	})
	st, err := a.Status(bg())
	require.NoError(t, err)
	assert.Equal(t, DetailCrashLoop, st.Detail)
	_, err = a.Chat(bg(), "x")
	require.ErrorIs(t, err, account.ErrUnavailable)
	waitFor(t, func() bool { return bytes.Contains([]byte(r.log.String()), []byte("keeps crashing")) })

	// No restarts: not by time, not by a Get within the hour.
	r.clock.Advance(30 * time.Minute)
	_, err = r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, launches, r.world.count())

	// A Get an hour after the crash loop began starts the worker again.
	r.clock.Advance(30 * time.Minute)
	a, err = r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	r.world.next(t)
	st, err = a.Status(bg())
	require.NoError(t, err)
	assert.Equal(t, account.StateConnected, st.State)
}

func TestCrashesOutsideTheHourDoNotCount(t *testing.T) {
	r := newRig(t, nil)
	_, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	p := r.world.next(t)
	for range 3 * maxCrashes {
		r.clock.Advance(15 * time.Minute) // a stable run: four crashes an hour at most
		p.crash()
		d := r.clock.wait(t)
		assert.Equal(t, time.Second, d, "a crash after a stable run backs off from the start")
		r.clock.Advance(d)
		p = r.world.next(t)
	}
}

func TestCrashBeforeReady(t *testing.T) {
	r := newRig(t, nil)
	r.world.noReady.Store(true)
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	r.world.next(t)
	assert.Equal(t, time.Second, r.clock.wait(t))
	_, err = a.Status(bg())
	require.ErrorIs(t, err, account.ErrUnavailable)
	r.world.noReady.Store(false)
	r.clock.Advance(time.Second)
	r.world.next(t)
	_, err = a.Status(bg())
	require.NoError(t, err)
}

func TestKeyFailureBacksOffWithoutCrashLoop(t *testing.T) {
	r := newRig(t, nil)
	r.keys.fail.Store(true)
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	for range 2 * maxCrashes {
		d := r.clock.wait(t)
		_, err = a.Status(bg())
		require.ErrorIs(t, err, account.ErrUnavailable)
		r.clock.Advance(d)
	}
	d := r.clock.wait(t)
	assert.Zero(t, r.world.count())
	r.keys.fail.Store(false)
	r.clock.Advance(d)
	r.world.next(t)
	st, err := a.Status(bg())
	require.NoError(t, err)
	assert.Equal(t, account.StateConnected, st.State, "start failures are no crash loop")
}

func TestForget(t *testing.T) {
	who := vault.Person{Account: "acc", Person: "sub"}
	r := newRig(t, nil, who)
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	p := r.world.next(t)
	_, err = a.Status(bg())
	require.NoError(t, err)

	require.NoError(t, r.sup.Forget(bg(), "acc", "sub"))
	assert.Equal(t, int32(1), r.world.logouts.Load(), "the worker logged out")
	select {
	case <-p.Exited():
	default:
		t.Fatal("the worker still runs")
	}
	assert.False(t, r.keys.has(who), "the key is dropped")
	_, err = a.Status(bg())
	require.ErrorIs(t, err, account.ErrUnavailable, "an old Account is dead")

	// The person comes back as a new one.
	a, err = r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	r.world.next(t)
	_, err = a.Status(bg())
	require.NoError(t, err)
	assert.Equal(t, 1, r.keys.created)

	// A person with no worker is still forgotten.
	require.NoError(t, r.sup.Forget(bg(), "other", "x"))
}

func TestLogoutIsForget(t *testing.T) {
	who := vault.Person{Account: "acc", Person: "sub"}
	r := newRig(t, nil, who)
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	require.NoError(t, a.Logout(bg()))
	assert.Equal(t, int32(1), r.world.logouts.Load())
	assert.False(t, r.keys.has(who))
}

func TestForgetBoundsLogout(t *testing.T) {
	who := vault.Person{Account: "acc", Person: "sub"}
	r := newRig(t, func(c *Config) { c.LogoutTimeout = 50 * time.Millisecond }, who)
	r.world.block = make(chan struct{})
	defer close(r.world.block)
	_, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	start := time.Now()
	require.NoError(t, r.sup.Forget(bg(), "acc", "sub"))
	assert.Less(t, time.Since(start), 3*time.Second)
	assert.False(t, r.keys.has(who))
	assert.Contains(t, r.log.String(), "did not log out")
}

func TestForgetDuringCrashLoop(t *testing.T) {
	who := vault.Person{Account: "acc", Person: "sub"}
	r := newRig(t, nil, who)
	r.world.noReady.Store(true)
	_, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	for range maxCrashes {
		r.clock.Advance(r.clock.wait(t))
	}
	waitFor(t, func() bool { return r.world.count() == maxCrashes+1 })
	require.NoError(t, r.sup.Forget(bg(), "acc", "sub"))
	assert.False(t, r.keys.has(who))
	assert.Zero(t, r.world.logouts.Load())
}

func TestCloseStopsEveryWorker(t *testing.T) {
	r := newRig(t, nil)
	var procs []*fakeProc
	for _, sub := range []string{"1", "2", "3"} {
		a, err := r.sup.Get(bg(), "acc", sub)
		require.NoError(t, err)
		_, err = a.Status(bg())
		require.NoError(t, err)
		procs = append(procs, r.world.next(t))
	}
	require.NoError(t, r.sup.Close(bg()))
	for _, p := range procs {
		select {
		case <-p.Exited():
		default:
			t.Fatal("a worker still runs")
		}
	}
	_, err := r.sup.Get(bg(), "acc", "1")
	require.ErrorIs(t, err, ErrClosed)
	require.ErrorIs(t, r.sup.Forget(bg(), "acc", "1"), ErrClosed)
	assert.Equal(t, 3, r.world.count(), "nothing restarts while closing")
}

func TestCloseKillsAStuckWorker(t *testing.T) {
	r := newRig(t, nil)
	r.world.ignoreTE.Store(true)
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	_, err = a.Status(bg())
	require.NoError(t, err)
	p := r.world.next(t)
	require.NoError(t, r.sup.Close(bg()))
	<-p.Exited()
	waitFor(t, func() bool { return bytes.Contains([]byte(r.log.String()), []byte("killed")) })
}

func TestCallWaitsBoundedByContext(t *testing.T) {
	r := newRig(t, nil)
	r.keys.mu.Lock() // the key fetch hangs: the worker stays starting
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(bg(), 30*time.Millisecond)
	defer cancel()
	_, err = a.Status(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	r.keys.mu.Unlock()
	_, err = a.Status(bg())
	require.NoError(t, err)
}

func TestNewNeedsKeys(t *testing.T) {
	_, err := New(Config{})
	require.Error(t, err)
}

func TestLogPump(t *testing.T) {
	var out, log bytes.Buffer
	s := &Supervisor{cfg: Config{WorkerLog: &out}, log: logx.New(&log, zapcore.DebugLevel)}
	long := `{"msg":"` + string(bytes.Repeat([]byte("x"), maxLogLine)) + `"}`
	in := `{"level":"info","msg":"ok"}` + "\n" +
		"panic: +447700900800\n" +
		long + "\n" +
		`{"level":"info","msg":"after"}` + "\r\n" +
		`[1,2]` + "\n" +
		"\n" +
		`{"broken":` + "\n" +
		`{"level":"info","msg":"last"}`
	s.pumpLog(readCloser{bytes.NewBufferString(in)})
	assert.Equal(t, `{"level":"info","msg":"ok"}`+"\n"+`{"level":"info","msg":"after"}`+"\n"+
		`{"level":"info","msg":"last"}`+"\n", out.String())
	assert.Contains(t, log.String(), `"lines":4`)
	assert.NotContains(t, log.String(), "7700900800")
}

type readCloser struct{ *bytes.Buffer }

func (readCloser) Close() error { return nil }

func TestCodeOfAndTag(t *testing.T) {
	assert.Equal(t, "not_paired", codeOf(account.ErrNotPaired))
	assert.Equal(t, "deadline_exceeded", codeOf(context.DeadlineExceeded))
	assert.Equal(t, "canceled", codeOf(context.Canceled))
	assert.Equal(t, "other", codeOf(errors.New("+447700900800")))
	tg := tag(vault.Person{Account: "acc", Person: "sub"})
	assert.Len(t, tg, 8)
	assert.NotContains(t, tg, "acc")
}

// TestClientRightAfterExit: between a worker's exit and the loop's next step a call answers ErrUnavailable; it
// once dereferenced the gone process with the slot's lock held, and every later call and Close hung on that lock.
func TestClientRightAfterExit(t *testing.T) {
	r := newRig(t, nil)
	sl := newSlot(r.sup, vault.Person{Account: "acc", Person: "sub"})
	sl.mu.Lock()
	sl.state = stateUp // up, but proc is already nil
	sl.mu.Unlock()
	_, err := sl.client(bg())
	require.ErrorIs(t, err, account.ErrUnavailable)
	sl.mu.Lock()   // the lock is free again
	sl.mu.Unlock() //nolint:staticcheck // SA2001: only that it can be taken
}

// TestPeek: a person with no key gets nothing made; a person with a key gets their worker (started if need be).
func TestPeek(t *testing.T) {
	who := vault.Person{Account: "acc", Person: "sub"}
	r := newRig(t, nil, who)
	a, found, err := r.sup.Peek(bg(), "acc", "stranger")
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, a)
	assert.False(t, r.keys.has(vault.Person{Account: "acc", Person: "stranger"}), "no key made")
	_, found, _ = r.sup.Peek(bg(), "", "")
	assert.False(t, found)
	assert.Equal(t, 0, r.world.count(), "no worker started")

	a, found, err = r.sup.Peek(bg(), "acc", "sub")
	require.NoError(t, err)
	require.True(t, found)
	st, err := a.Status(bg())
	require.NoError(t, err)
	assert.Equal(t, account.StateConnected, st.State)
	_, found, _ = r.sup.Peek(bg(), "acc", "sub")
	assert.True(t, found)
	assert.Equal(t, 1, r.world.count(), "the running worker is reused")

	r.keys.fail.Store(true)
	_, _, err = r.sup.Peek(bg(), "acc", "nobody")
	require.Error(t, err, "a key store failure is an error, not 'not connected'")
	r.keys.fail.Store(false)

	require.NoError(t, r.sup.Close(bg()))
	_, _, err = r.sup.Peek(bg(), "acc", "sub")
	require.ErrorIs(t, err, ErrClosed)
}

func TestPeople(t *testing.T) {
	r := newRig(t, nil, vault.Person{Account: "acc", Person: "a"}, vault.Person{Account: "acc", Person: "b"},
		vault.Person{Account: "other", Person: "c"})
	got, err := r.sup.People(bg(), "acc")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"a", "b"}, got, "with a key, running or not")
	got, err = r.sup.People(bg(), "none")
	require.NoError(t, err)
	assert.Empty(t, got)
}

// TestForgetWipes: Forget wipes the person's records from the main process after the worker stopped, whether the
// worker ran, was crash-looping or never started; a failed wipe keeps the key for the retry.
func TestForgetWipes(t *testing.T) {
	who := vault.Person{Account: "acc", Person: "sub"}
	var mu sync.Mutex
	var wiped []vault.Person
	var wipeErr error
	var r *rig
	r = newRig(t, func(c *Config) {
		c.Wipe = func(_ context.Context, acc, sub string) error {
			mu.Lock()
			defer mu.Unlock()
			if r != nil && r.world.count() > 0 {
				r.world.mu.Lock()
				live := r.world.live[who]
				r.world.mu.Unlock()
				assert.Zero(t, live, "the worker is stopped before the wipe")
			}
			wiped = append(wiped, vault.Person{Account: acc, Person: sub})
			return wipeErr
		}
	}, who)

	// Never started (no worker): wiped all the same.
	require.NoError(t, r.sup.Forget(bg(), "acc", "sub"))
	assert.Equal(t, []vault.Person{who}, wiped)
	assert.False(t, r.keys.has(who))

	// Running.
	a, err := r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	_, err = a.Status(bg())
	require.NoError(t, err)
	require.NoError(t, r.sup.Forget(bg(), "acc", "sub"))
	assert.Len(t, wiped, 2)

	// A failing wipe: the error comes back and the key stays.
	_, err = r.sup.Get(bg(), "acc", "sub")
	require.NoError(t, err)
	mu.Lock()
	wipeErr = errors.New("mongo down")
	mu.Unlock()
	require.Error(t, r.sup.Forget(bg(), "acc", "sub"))
	assert.True(t, r.keys.has(who), "the key stays for the retry")
	mu.Lock()
	wipeErr = nil
	mu.Unlock()
	require.NoError(t, r.sup.Forget(bg(), "acc", "sub"))
	assert.False(t, r.keys.has(who))
}
