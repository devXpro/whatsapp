// Package supervisor runs one worker process per person and hands out each person's account.Account (PLAN D2,
// D3): a panic in whatsmeow's node handlers kills a process, and with a process per person it kills only that
// person's worker, which the supervisor restarts.
//
// A worker is this same binary with the worker subcommand (RunWorker). Its socket is one end of a socketpair,
// inherited as fd 3; its environment is minimal; its argv carries nothing of the person. The person's data key
// reaches it only as the first frame on the socket (ipc.WriteParams). The worker exits when the socket closes, so a
// dead main process leaves no worker behind.
package supervisor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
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

// Restart policy.
const (
	minBackoff = time.Second
	maxBackoff = 5 * time.Minute
	// stableRun is how long a worker must run for its next crash to count as the first again (for the backoff).
	stableRun = 10 * time.Minute
	// maxCrashes in crashWindow puts a person in the crash loop: no restarts until a Get after crashWindow.
	maxCrashes  = 5
	crashWindow = time.Hour
)

// DetailCrashLoop is the Status.Detail of a person whose worker keeps crashing.
const DetailCrashLoop = "crash_loop"

// ErrTooManyWorkers is returned by Get when a new person would exceed Config.MaxWorkers.
var ErrTooManyWorkers = errors.New("supervisor: the worker limit is reached")

// ErrClosed is returned after Close.
var ErrClosed = errors.New("supervisor: closed")

// Config configures a Supervisor.
type Config struct {
	Keys Keys
	// Wipe deletes every stored record of a person without their key (wastore and msgstore by acc/sub). Forget runs
	// it after the worker stopped, so a person whose worker is down or crash-looping leaves nothing behind either.
	// Nil: nothing is wiped by the main process.
	Wipe func(ctx context.Context, account, person string) error
	// Log gets the supervisor's own lines (never personal data; a person shows as a short hash). Nil: none.
	Log *zap.Logger
	// WorkerLog gets the workers' log lines verbatim, only those that are JSON objects of at most 8 KiB.
	// Nil: os.Stdout.
	WorkerLog io.Writer
	// Executable is the worker binary; empty: this binary (os.Executable).
	Executable string
	// Args are the worker's arguments; nil: {"worker"}.
	Args []string
	// Env is added to the worker's environment, which is otherwise only TZ (when set). Never put a secret here.
	Env []string

	// The params every worker gets (account.WorkerParams).
	DBURLFile string
	DBName    string
	Retention time.Duration
	Debug     bool

	// MaxWorkers caps the people with a worker; 0: DefaultMaxWorkers.
	MaxWorkers int
	// StopTimeout is how long a stopped worker gets after SIGTERM before it is killed; 0: 10 s.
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
	launch launcher
	jitter func() float64 // in [0, 1); 0.5 is no jitter
}

// Supervisor implements account.Manager over worker processes.
type Supervisor struct {
	cfg Config
	log *zap.Logger

	mu     sync.Mutex
	slots  map[vault.Person]*slot
	closed bool
	loops  sync.WaitGroup
}

var _ account.Manager = (*Supervisor)(nil)

// Peek answers the person's Account only when they have a key: the running slot's, or a worker started for them.
// A person who never connected gets false, and no key or worker is made for them (core.Peeker).
func (s *Supervisor) Peek(ctx context.Context, acc, sub string) (account.Account, bool, error) {
	if acc == "" || sub == "" {
		return nil, false, nil
	}
	s.mu.Lock()
	sl, closed := s.slots[vault.Person{Account: acc, Person: sub}], s.closed
	if sl != nil && !sl.forgetting && !closed && !sl.revivable() {
		s.mu.Unlock()
		return personAccount{sl: sl}, true, nil
	}
	s.mu.Unlock()
	if closed {
		return nil, false, ErrClosed
	}
	has, err := s.cfg.Keys.Has(ctx, acc, sub)
	if err != nil || !has {
		return nil, false, err
	}
	a, err := s.Get(ctx, acc, sub)
	if err != nil {
		return nil, false, err
	}
	return a, true, nil
}

// People answers the persons of account acc with a key, running or not (core.Lister).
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
	return out, nil
}

// New returns a supervisor; it starts nothing yet (StartAll, Get).
func New(cfg Config) (*Supervisor, error) {
	if cfg.Keys == nil {
		return nil, errors.New("supervisor: no key store")
	}
	if cfg.Log == nil {
		cfg.Log = zap.NewNop()
	}
	if cfg.WorkerLog == nil {
		cfg.WorkerLog = os.Stdout
	}
	if cfg.Args == nil {
		cfg.Args = []string{"worker"}
	}
	if cfg.MaxWorkers <= 0 {
		cfg.MaxWorkers = DefaultMaxWorkers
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
	s := &Supervisor{cfg: cfg, log: cfg.Log, slots: map[vault.Person]*slot{}}
	if s.cfg.launch == nil {
		if s.cfg.Executable == "" {
			exe, err := os.Executable()
			if err != nil {
				return nil, errors.New("supervisor: this binary's path is unknown")
			}
			s.cfg.Executable = exe
		}
		s.cfg.launch = s.launchProcess
	}
	return s, nil
}

// StartAll starts the worker of every person with a key (the configured people, PLAN D3). A person over the
// worker limit is logged and skipped.
func (s *Supervisor) StartAll(ctx context.Context) error {
	people, err := s.cfg.Keys.People(ctx)
	if err != nil {
		return err
	}
	for _, p := range people {
		if _, err := s.Get(ctx, p.Account, p.Person); err != nil {
			s.log.Warn("a worker was not started", zap.String("worker", tag(p)), zap.Error(err))
		}
	}
	return nil
}

// Get implements account.Manager. It starts the person's worker when there is none and answers at once; the
// Account's calls wait for a starting worker (bounded by their contexts) and answer account.ErrUnavailable while
// it is down between restarts.
func (s *Supervisor) Get(_ context.Context, acc, sub string) (account.Account, error) {
	if acc == "" || sub == "" {
		return nil, errors.New("supervisor: a person needs an account and a person id")
	}
	who := vault.Person{Account: acc, Person: sub}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	sl := s.slots[who]
	if sl == nil {
		if len(s.slots) >= s.cfg.MaxWorkers {
			return nil, ErrTooManyWorkers
		}
		sl = newSlot(s, who)
		s.slots[who] = sl
		s.startLoop(sl)
	} else if sl.revivable() {
		s.log.Info("a worker restarts after its crash loop", zap.String("worker", sl.tag))
		s.startLoop(sl)
	}
	sl.used = s.cfg.clock.Now()
	return personAccount{sl: sl}, nil
}

// startLoop runs sl's loop; s.mu is held.
func (s *Supervisor) startLoop(sl *slot) {
	sl.mu.Lock()
	sl.state = stateStarting
	sl.since = s.cfg.clock.Now()
	sl.crashes = nil
	sl.stop = make(chan struct{})
	sl.loopDone = make(chan struct{})
	sl.notify()
	stop, done := sl.stop, sl.loopDone
	sl.mu.Unlock()
	s.loops.Add(1)
	go func() {
		defer s.loops.Done()
		defer close(done)
		sl.loop(stop)
	}()
}

// Forget implements account.Manager: the worker logs out (bounded by Config.LogoutTimeout) and stops, the main
// process wipes the person's records (Config.Wipe), and the person's key is dropped. A person whose worker is down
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
	if sl != nil {
		if sl.forgetting {
			s.mu.Unlock()
			return account.ErrUnavailable
		}
		sl.forgetting = true
	}
	s.mu.Unlock()
	return s.forget(ctx, who, sl)
}

// forget is Forget of who once their slot sl (nil: none runs) is claimed (sl.forgetting is set).
func (s *Supervisor) forget(ctx context.Context, who vault.Person, sl *slot) error {
	ctx, cancelAll := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.ForgetTimeout)
	defer cancelAll()
	acc, sub := who.Account, who.Person
	if sl != nil {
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
		// The halted slot stays until the key is gone, so a Get meanwhile starts no worker with the old key.
		defer func() {
			s.mu.Lock()
			delete(s.slots, who)
			s.mu.Unlock()
		}()
	}
	if s.cfg.Wipe != nil {
		if err := s.cfg.Wipe(ctx, acc, sub); err != nil {
			return err
		}
	}
	return s.cfg.Keys.Delete(ctx, acc, sub)
}

// reapEvery is how often Run reaps.
const reapEvery = time.Minute

// Run reaps (Reap) every minute until ctx ends.
func (s *Supervisor) Run(ctx context.Context) {
	t := time.NewTicker(reapEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.Reap(ctx)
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
	sl.mu.Lock()
	up := sl.state == stateUp && sl.proc != nil
	sl.mu.Unlock()
	if !up {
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

// Close implements account.Manager: every worker gets SIGTERM and, after Config.StopTimeout, SIGKILL.
func (s *Supervisor) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	slots := make([]*slot, 0, len(s.slots))
	for _, sl := range s.slots {
		slots = append(slots, sl)
	}
	s.mu.Unlock()
	var wg sync.WaitGroup
	for _, sl := range slots {
		wg.Go(sl.halt)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		s.loops.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// backoff is the delay before restart number n (1, 2, ...): 1 s doubling up to 5 min, ±20 % jitter.
func (s *Supervisor) backoff(n int) time.Duration {
	d := maxBackoff
	if n <= 20 {
		d = min(minBackoff<<max(n-1, 0), maxBackoff)
	}
	d = time.Duration(float64(d) * (0.8 + 0.4*s.cfg.jitter()))
	return min(d, maxBackoff)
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
