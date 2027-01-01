// Package supervisor runs one worker per person and hands out each person's account.Account (PLAN D2, D3): a panic in
// whatsmeow's node handlers kills a process, and with one per person it kills only that person's worker, which the
// supervisor starts again.
//
// A worker is a container of this module's image that the Family Hub starts when the supervisor asks for it
// (internal/hubworker, family-hub docs/CONTRACT.md "Workers"). It dials back and opens two links. The supervisor asked
// for the worker for one person, so the links are that person's: on the account link goes their data key, as the first
// frame, and then the questions; on the records link the worker reads and keeps their sealed records. The worker ends
// when either link does, so a dead main process leaves no worker behind, and the next one deletes what is left at the
// hub before it asks for workers of its own.
package supervisor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/vault"
)

// Keys gives the supervisor the people's data keys; *vault.Keys in production.
type Keys interface {
	// DataKey answers the person's data key, creating one for a new person. The supervisor zeroes it after use.
	DataKey(ctx context.Context, account, person string) ([]byte, error)
	// Has tells whether the person has a key, without making one.
	Has(ctx context.Context, account, person string) (bool, error)
	// People lists every person with a key.
	People(ctx context.Context) ([]vault.Person, error)
	// Delete drops the person's key.
	Delete(ctx context.Context, account, person string) error
}

// Records answers a worker's records link; *records.Server in production.
type Records interface {
	// Serve answers the requests that come in on conn for the person acc/sub until conn closes or ctx ends. It owns
	// conn, and once it has returned nothing of that worker reads or writes a record.
	Serve(ctx context.Context, conn net.Conn, acc, sub string) error
}

// Restart policy.
const (
	minBackoff = time.Second
	// maxCrashBackoff is the longest wait after a crash, maxStartBackoff after a start the hub could not do now.
	maxCrashBackoff = 5 * time.Minute
	maxStartBackoff = time.Minute
	// refusedRetry is the wait after the hub refused a worker (full, no access): that ends when somebody changes it.
	refusedRetry = 5 * time.Minute
	// adminPause is the wait after the hub's admin stopped a worker.
	adminPause = time.Minute
	// lateWrites is when the database has finished, or given up, whatever a worker asked for before its links were cut:
	// one call takes at most 30 s (internal/records).
	lateWrites = 35 * time.Second
	// minRetry is the least time between two tries when somebody asks for a person who waits.
	minRetry = 5 * time.Second
	// stableRun is how long a worker must run for its next crash, or its next start that fails, to count as the first
	// again (for the backoff).
	stableRun = 10 * time.Minute
	// maxCrashes in crashWindow puts a person in the crash loop: no restarts until a Get after crashWindow.
	maxCrashes  = 5
	crashWindow = time.Hour
)

// DetailCrashLoop is the Status.Detail of a person whose worker keeps crashing.
const DetailCrashLoop = "crash_loop"

// ErrClosed is returned after Close.
var ErrClosed = errors.New("supervisor: closed")

// Config configures a Supervisor.
type Config struct {
	Keys Keys
	// Hub is the requests channel to the hub, which starts and deletes the workers; *requests.Client in production.
	Hub hubworker.Asker
	// Links is where the workers' links come in.
	Links *hubworker.Links
	// Records answers the workers' records links.
	Records Records
	// Wipe deletes every stored record of a person without their key (wastore and msgstore by acc/sub). Forget runs
	// it after the worker stopped, so a person whose worker is down or crash-looping leaves nothing behind either.
	// Nil: nothing is wiped by the main process.
	Wipe func(ctx context.Context, account, person string) error
	// Log gets the supervisor's own lines (never personal data; a person shows as a short hash). Nil: none.
	Log *zap.Logger

	// The params every worker gets (account.WorkerParams).
	Retention time.Duration
	Debug     bool

	// StopTimeout is how long a worker gets to end once its account link is closed, before it is cut off; 0: 10 s.
	StopTimeout time.Duration
	// LogoutTimeout bounds the worker's Logout in Forget; 0: 15 s.
	LogoutTimeout time.Duration
	// ForgetTimeout bounds a whole Forget, which runs to its end even when the context it was called with ends
	// first (a sign-out the person left, the hub's timeout); 0: 100 s.
	ForgetTimeout time.Duration
	// IdleUnlinked is how long a worker may run with nothing linked (not paired) and no Get before Reap lets the
	// person go; 0: 1 minute.
	IdleUnlinked time.Duration

	// Tests only.
	clock  clock
	jitter func() float64 // in [0, 1); 0.5 is no jitter
}

// Supervisor implements account.Manager over the hub's workers.
type Supervisor struct {
	cfg   Config
	log   *zap.Logger
	fleet *fleet

	mu      sync.Mutex
	slots   map[vault.Person]*slot
	closed  bool
	closing chan struct{} // closed with closed
	loops   sync.WaitGroup
}

var _ account.Manager = (*Supervisor)(nil)

// Peek answers the person's Account only when they have a key: the one of the worker that is up, or of one that starts
// for them (Get). A person who never connected gets false, and no key or worker is made for them (core.Peeker).
func (s *Supervisor) Peek(ctx context.Context, acc, sub string) (account.Account, bool, error) {
	if acc == "" || sub == "" {
		return nil, false, nil
	}
	s.mu.Lock()
	sl, closed := s.slots[vault.Person{Account: acc, Person: sub}], s.closed
	up := sl != nil && !sl.forgetting && sl.up()
	s.mu.Unlock()
	if closed {
		return nil, false, ErrClosed
	}
	if up {
		return personAccount{sl: sl}, true, nil
	}
	has, err := s.cfg.Keys.Has(ctx, acc, sub)
	if err != nil || !has {
		return nil, false, err
	}
	a, err := s.get(vault.Person{Account: acc, Person: sub}, false)
	if err != nil {
		return nil, false, err
	}
	return a, true, nil
}

// People answers the persons of account acc with a key, running or not, and those whose worker is on its way: they
// get their key only when it has come (core.Lister).
func (s *Supervisor) People(ctx context.Context, acc string) ([]string, error) {
	all, err := s.cfg.Keys.People(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, p := range all {
		if p.Account == acc {
			out = append(out, p.Person)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for who := range s.slots {
		if who.Account == acc && !slices.Contains(out, who.Person) {
			out = append(out, who.Person)
		}
	}
	return out, nil
}

// New returns a supervisor; it starts nothing yet (StartAll, Get).
func New(cfg Config) (*Supervisor, error) {
	if cfg.Keys == nil || cfg.Hub == nil || cfg.Links == nil || cfg.Records == nil {
		return nil, errors.New("supervisor: a key store, the hub, the links and the records are required")
	}
	if cfg.Log == nil {
		cfg.Log = zap.NewNop()
	}
	if cfg.StopTimeout <= 0 {
		cfg.StopTimeout = 10 * time.Second
	}
	if cfg.LogoutTimeout <= 0 {
		cfg.LogoutTimeout = 15 * time.Second
	}
	if cfg.ForgetTimeout <= 0 {
		cfg.ForgetTimeout = 100 * time.Second
	}
	if cfg.IdleUnlinked <= 0 {
		cfg.IdleUnlinked = time.Minute
	}
	if cfg.clock == nil {
		cfg.clock = realClock{}
	}
	if cfg.jitter == nil {
		cfg.jitter = rand.Float64
	}
	return &Supervisor{cfg: cfg, log: cfg.Log, fleet: newFleet(cfg.Hub, cfg.Log), slots: map[vault.Person]*slot{},
		closing: make(chan struct{})}, nil
}

// StartAll starts the worker of every person with a key (the configured people, PLAN D3). It waits for none of them.
func (s *Supervisor) StartAll(ctx context.Context) error {
	people, err := s.cfg.Keys.People(ctx)
	if err != nil {
		return err
	}
	for _, p := range people {
		if _, err := s.get(p, false); err != nil {
			return err
		}
	}
	return nil
}

// Get implements account.Manager. It starts the person's worker when there is none, or at once when it waits for the
// hub, and answers without waiting; the Account's calls wait for a starting worker (bounded by their contexts) and
// answer account.ErrFull or account.ErrUnavailable while there is none.
func (s *Supervisor) Get(_ context.Context, acc, sub string) (account.Account, error) {
	return s.get(vault.Person{Account: acc, Person: sub}, true)
}

// get is Get. Only with newKey may the worker of who get a data key made: everybody else who starts one (Peek, a
// start of the module) saw a key, and when that is gone meanwhile, the person was deleted and stays so.
func (s *Supervisor) get(who vault.Person, newKey bool) (account.Account, error) {
	if who.Account == "" || who.Person == "" {
		return nil, errors.New("supervisor: a person needs an account and a person id")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	sl := s.slots[who]
	switch {
	case sl == nil:
		sl = newSlot(s, who)
		s.slots[who] = sl
		s.startLoop(sl)
	case sl.revivable():
		s.log.Info("a worker restarts after its crash loop", zap.String("worker", sl.tag))
		s.startLoop(sl)
	case !sl.forgetting:
		sl.nudge()
	}
	sl.newKey = sl.newKey || newKey
	sl.used = s.cfg.clock.Now()
	return personAccount{sl: sl}, nil
}

// startLoop runs sl's loop; s.mu is held.
func (s *Supervisor) startLoop(sl *slot) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	sl.mu.Lock()
	sl.crashes = nil
	sl.cancel, sl.loopDone = cancel, done
	sl.set(stateStarting)
	sl.mu.Unlock()
	s.loops.Go(func() {
		defer close(done)
		defer cancel()
		sl.loop(ctx)
	})
}

// letGo drops the slot of a person without a data key, who has nothing here to keep a worker for; false when they have
// one (or that cannot be told).
func (s *Supervisor) letGo(ctx context.Context, sl *slot) bool {
	ctx, cancel := context.WithTimeout(ctx, keyTimeout)
	defer cancel()
	has, err := s.cfg.Keys.Has(ctx, sl.who.Account, sl.who.Person)
	if err != nil || has {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.slots[sl.who] == sl && !sl.forgetting {
		delete(s.slots, sl.who)
	}
	return true
}

// Release takes the hub's word that it wants worker id gone, for reason (contract.Release...), and answers at once:
// the worker's own loop stops it, deletes it and decides what follows. An id that is not one of ours changes nothing.
func (s *Supervisor) Release(id, reason string) {
	switch reason {
	case contract.ReleaseAdmin, contract.ReleaseAccess, contract.ReleaseRoute:
	default: // also one this module does not know yet
		reason = contract.ReleaseModule
	}
	s.fleet.release(id, reason)
}

// Forget implements account.Manager: the worker logs out (bounded by Config.LogoutTimeout) and stops, the main
// process wipes the person's records (Config.Wipe, and once more after lateWrites), and the person's key is dropped. A
// person whose worker is down
// is not logged out of WhatsApp, but their records go all the same. When the wipe fails the key stays, so the
// hub's retry of the delete finds the person again. It runs on its own bound (Config.ForgetTimeout), not ctx's
// end: a sign-out whose request went away still happens.
func (s *Supervisor) Forget(ctx context.Context, acc, sub string) error {
	who := vault.Person{Account: acc, Person: sub}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	sl := s.slots[who]
	if sl == nil { // none runs
		sl = s.holdPlace(who)
	}
	if sl.forgetting {
		s.mu.Unlock()
		return account.ErrUnavailable
	}
	sl.forgetting = true
	s.mu.Unlock()
	return s.forget(ctx, who, sl)
}

// holdPlace gives who, who has no slot, one that runs nothing, so that nobody starts a worker for them meanwhile.
// s.mu is held.
func (s *Supervisor) holdPlace(who vault.Person) *slot {
	sl := newSlot(s, who)
	sl.state = stateStopped
	s.slots[who] = sl
	return sl
}

// forget is Forget of who once their slot sl is claimed (sl.forgetting is set).
func (s *Supervisor) forget(ctx context.Context, who vault.Person, sl *slot) error {
	ctx, cancelAll := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.ForgetTimeout)
	defer cancelAll()
	acc, sub := who.Account, who.Person
	// The slot stays until the key is gone, so a Get meanwhile starts no worker with the old key.
	defer func() {
		s.mu.Lock()
		delete(s.slots, who)
		s.mu.Unlock()
	}()
	if sl.started() {
		lctx, cancel := context.WithTimeout(ctx, s.cfg.LogoutTimeout)
		c, err := sl.client(lctx)
		if err == nil {
			err = c.Logout(lctx)
		}
		cancel()
		if err != nil {
			s.log.Warn("a worker did not log out", zap.String("worker", sl.tag), zap.String("error_code", codeOf(err)))
		}
		sl.halt()
	}
	if s.cfg.Wipe != nil {
		if err := s.cfg.Wipe(ctx, acc, sub); err != nil {
			return err
		}
	}
	if err := s.cfg.Keys.Delete(ctx, acc, sub); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cfg.Wipe != nil && !s.closed {
		s.loops.Go(func() { s.wipeAgain(who) })
	}
	return nil
}

// wipeAgain wipes what the database still wrote for who after their Forget: a write that it took before the worker was
// cut off may end after the wipe has passed. A person who is back (they have a key again) is left alone.
func (s *Supervisor) wipeAgain(who vault.Person) {
	for {
		select {
		case <-s.cfg.clock.After(lateWrites):
		case <-s.closing:
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		if s.slots[who] != nil { // perhaps they link again, perhaps nothing comes of it: look later
			s.mu.Unlock()
			if has, err := s.cfg.Keys.Has(context.Background(), who.Account, who.Person); err == nil && has {
				return
			}
			continue
		}
		s.holdPlace(who).forgetting = true
		s.mu.Unlock()
		s.wipeKeyless(who)
		return
	}
}

// wipeKeyless wipes who's records unless they have a key, and gives back the place that was held for it.
func (s *Supervisor) wipeKeyless(who vault.Person) {
	defer func() {
		s.mu.Lock()
		delete(s.slots, who)
		s.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.ForgetTimeout)
	defer cancel()
	stop := context.AfterFunc(s.fleet.ctx, cancel) // not longer than Close
	defer stop()
	has, err := s.cfg.Keys.Has(ctx, who.Account, who.Person)
	if err == nil && !has {
		err = s.cfg.Wipe(ctx, who.Account, who.Person)
	}
	if err != nil {
		s.log.Warn("a person's records were not wiped a second time", zap.String("worker", tag(who)))
	}
}

const (
	reapEvery  = time.Minute
	sweepEvery = 10 * time.Minute
)

// Run reaps (Reap) every minute and deletes the workers at the hub that this process does not know, at once and every
// ten minutes, until ctx ends.
func (s *Supervisor) Run(ctx context.Context) {
	reap, sweep := time.NewTicker(reapEvery), time.NewTicker(sweepEvery)
	defer reap.Stop()
	defer sweep.Stop()
	for {
		if err := s.fleet.settle(ctx); err != nil && ctx.Err() == nil {
			s.log.Warn("the workers at the hub were not looked through", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-reap.C:
			s.Reap(ctx)
		case <-sweep.C:
			s.fleet.owe()
		}
	}
}

// Reap lets go of every person whose worker has had nothing linked for Config.IdleUnlinked: it is up, not paired
// (a pairing code that expired or was never typed, a pairing WhatsApp refused, a worker started for nothing) and
// nobody asked for it (Get) in that time. Such a person holds no device and no chats (a link the phone ended is
// logged out, not this), so Forget takes their key and frees their worker slot for others.
func (s *Supervisor) Reap(ctx context.Context) {
	type idle struct {
		who  vault.Person
		sl   *slot
		used time.Time
	}
	now := s.cfg.clock.Now()
	var found []idle
	s.mu.Lock()
	for who, sl := range s.slots {
		if !s.closed && !sl.forgetting && now.Sub(sl.used) >= s.cfg.IdleUnlinked {
			found = append(found, idle{who: who, sl: sl, used: sl.used})
		}
	}
	s.mu.Unlock()
	for _, f := range found {
		if !s.unlinked(ctx, f.sl) {
			continue
		}
		s.mu.Lock()
		claim := !s.closed && s.slots[f.who] == f.sl && !f.sl.forgetting && f.sl.used.Equal(f.used)
		if claim {
			f.sl.forgetting = true
		}
		s.mu.Unlock()
		if !claim { // a Get came meanwhile: perhaps a pairing starts now
			continue
		}
		if err := s.forget(ctx, f.who, f.sl); err != nil {
			s.log.Warn("an unlinked worker was not let go", zap.String("worker", f.sl.tag),
				zap.String("error_code", codeOf(err)))
			continue
		}
		s.log.Info("an unlinked worker was let go", zap.String("worker", f.sl.tag))
	}
}

// unlinked tells whether sl's worker is up and not paired.
func (s *Supervisor) unlinked(ctx context.Context, sl *slot) bool {
	if !sl.up() {
		return false
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c, err := sl.client(cctx)
	if err != nil {
		return false
	}
	st, err := c.Status(cctx)
	return err == nil && st.State == account.StateNotPaired
}

// Close implements account.Manager: every worker ends, or is cut off after Config.StopTimeout, and is deleted at the
// hub. The hub must still be able to poll for the deletes meanwhile.
func (s *Supervisor) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.closing)
	}
	slots := make([]*slot, 0, len(s.slots))
	for _, sl := range s.slots {
		slots = append(slots, sl)
	}
	s.mu.Unlock()
	defer s.fleet.cancel() // what still waits for the hub then gives up
	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for _, sl := range slots {
			wg.Go(sl.halt)
		}
		wg.Wait()
		s.loops.Wait()
		s.fleet.bg.Wait()
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// backoff is the delay before try number n (1, 2, ...): 1 s doubling up to most, ±20 % jitter.
func (s *Supervisor) backoff(n int, most time.Duration) time.Duration {
	d := most
	if n <= 20 {
		d = min(minBackoff<<max(n-1, 0), most)
	}
	d = time.Duration(float64(d) * (0.8 + 0.4*s.cfg.jitter()))
	return min(d, most)
}

// tag names a person in logs without their ids.
func tag(p vault.Person) string {
	h := sha256.Sum256([]byte(p.Account + "/" + p.Person))
	return hex.EncodeToString(h[:4])
}

// codeOf is an error's account code, or "other".
func codeOf(err error) string {
	var ae *account.Error
	switch {
	case errors.As(err, &ae):
		return ae.Code
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "other"
}

// Clock is the time source (a fake in tests).
type clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
