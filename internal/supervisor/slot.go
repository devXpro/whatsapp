package supervisor

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/vault"
)

type slotState int

const (
	stateStarting  slotState = iota // a worker is being started or opens its Account
	stateUp                         // the worker is ready
	stateDown                       // waiting to restart
	stateCrashLoop                  // too many crashes: no restarts until revived
	stateStopped                    // halted (Forget, Close)
)

// process is a running worker.
type process interface {
	// Client is the worker's Account over its socket.
	Client() *ipc.Client
	// Exited is closed once the process has exited.
	Exited() <-chan struct{}
	// ExitInfo says how it exited ("exit status 2"), once Exited is closed.
	ExitInfo() string
	// Terminate asks the worker to stop: SIGTERM, and its socket is closed.
	Terminate()
	// Kill kills it.
	Kill()
}

// launcher starts a worker with p. It zeroes p.DataKey whatever happens.
type launcher func(p *account.WorkerParams) (process, error)

// slot is one person's place: at most one worker process at a time, run by one loop at a time.
type slot struct {
	sup *Supervisor
	who vault.Person
	tag string

	// forgetting and used (the last Get) are guarded by sup.mu.
	forgetting bool
	used       time.Time

	mu       sync.Mutex
	state    slotState
	since    time.Time
	proc     process
	crashes  []time.Time
	changed  chan struct{} // closed and replaced on every state change
	stop     chan struct{} // closed to stop the current loop
	loopDone chan struct{} // closed when the current loop returned
	halted   bool
}

func newSlot(s *Supervisor, who vault.Person) *slot {
	return &slot{sup: s, who: who, tag: tag(who), changed: make(chan struct{})}
}

// notify wakes the calls waiting for a state change; sl.mu is held.
func (sl *slot) notify() {
	close(sl.changed)
	sl.changed = make(chan struct{})
}

// set moves to state; sl.mu is held.
func (sl *slot) set(st slotState) {
	sl.state = st
	sl.since = sl.sup.cfg.clock.Now()
	sl.notify()
}

// revivable tells whether a Get may restart a crash-looped worker; sup.mu is held.
func (sl *slot) revivable() bool {
	if sl.forgetting {
		return false
	}
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.state == stateCrashLoop && !sl.halted && sl.sup.cfg.clock.Now().Sub(sl.since) >= crashWindow
}

var errCrashLoop = errors.New("supervisor: crash loop")

// client answers the worker's client: at once when it is up, after waiting while it starts, ErrUnavailable while
// it is down or stopped, errCrashLoop in the crash loop.
func (sl *slot) client(ctx context.Context) (*ipc.Client, error) {
	for {
		sl.mu.Lock()
		st, changed := sl.state, sl.changed
		var c *ipc.Client
		if st == stateUp {
			if sl.proc == nil { // the worker just exited and the loop has not moved on yet
				st = stateDown
			} else {
				c = sl.proc.Client()
			}
		}
		sl.mu.Unlock()
		switch st {
		case stateUp:
			return c, nil
		case stateCrashLoop:
			return nil, errCrashLoop
		case stateStarting:
			select {
			case <-changed:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		default:
			return nil, account.ErrUnavailable
		}
	}
}

// crashLoopStatus is the Status of a crash-looped person.
func (sl *slot) crashLoopStatus() account.Status {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return account.Status{State: account.StateError, Since: sl.since, Detail: DetailCrashLoop}
}

// halt stops the loop and its worker and waits for both; the slot stays stopped.
func (sl *slot) halt() {
	sl.mu.Lock()
	if !sl.halted {
		sl.halted = true
		close(sl.stop)
	}
	done := sl.loopDone
	sl.mu.Unlock()
	<-done
	sl.mu.Lock()
	sl.set(stateStopped)
	sl.mu.Unlock()
}

// loop starts the worker and restarts it after a crash, until stop or the crash loop.
func (sl *slot) loop(stop <-chan struct{}) {
	s := sl.sup
	clk := s.cfg.clock
	failures := 0 // consecutive starts that failed or crashed, for the backoff
	for {
		select {
		case <-stop:
			return
		default:
		}
		started := clk.Now()
		p, err := sl.start()
		if err != nil {
			failures++
			s.log.Warn("a worker did not start", zap.String("worker", sl.tag), zap.Error(err))
			if !sl.down(stop, s.backoff(failures)) {
				return
			}
			continue
		}
		sl.mu.Lock()
		sl.proc = p
		sl.mu.Unlock()
		select {
		case <-p.Client().Ready():
			sl.mu.Lock()
			sl.set(stateUp)
			sl.mu.Unlock()
			s.log.Info("a worker is up", zap.String("worker", sl.tag))
		case <-p.Exited():
		case <-stop:
			sl.terminate(p)
			return
		}
		select {
		case <-p.Exited():
		case <-stop:
			sl.terminate(p)
			return
		}
		_ = p.Client().Close()

		now := clk.Now()
		ran := now.Sub(started)
		if ran >= stableRun {
			failures = 0
		}
		failures++
		sl.mu.Lock()
		sl.proc = nil
		sl.set(stateDown)
		kept := sl.crashes[:0]
		for _, t := range sl.crashes {
			if now.Sub(t) < crashWindow {
				kept = append(kept, t)
			}
		}
		kept = append(kept, now)
		sl.crashes = kept
		n := len(sl.crashes)
		if n > maxCrashes {
			sl.set(stateCrashLoop)
			sl.mu.Unlock()
			s.log.Error("a worker keeps crashing: stopped for an hour", zap.String("worker", sl.tag),
				zap.Int("crashes", n), zap.String("exit", p.ExitInfo()))
			return
		}
		sl.mu.Unlock()
		s.log.Warn("a worker exited", zap.String("worker", sl.tag), zap.String("exit", p.ExitInfo()),
			zap.Duration("ran", ran), zap.Int("crashes_last_hour", n))
		if !sl.down(stop, s.backoff(failures)) {
			return
		}
	}
}

// start fetches the person's key and launches a worker with it; the key is zeroed after the hand-off.
func (sl *slot) start() (process, error) {
	s := sl.sup
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	key, err := s.cfg.Keys.DataKey(ctx, sl.who.Account, sl.who.Person)
	if err != nil {
		return nil, err
	}
	p := account.WorkerParams{Account: sl.who.Account, Person: sl.who.Person, DataKey: key,
		DBURLFile: s.cfg.DBURLFile, DBName: s.cfg.DBName, Retention: s.cfg.Retention, Debug: s.cfg.Debug}
	defer clear(key)
	return s.cfg.launch(&p)
}

// down waits d in stateDown; false when stopped meanwhile.
func (sl *slot) down(stop <-chan struct{}, d time.Duration) bool {
	sl.mu.Lock()
	sl.set(stateDown)
	sl.mu.Unlock()
	select {
	case <-sl.sup.cfg.clock.After(d):
	case <-stop:
		return false
	}
	sl.mu.Lock()
	sl.set(stateStarting)
	sl.mu.Unlock()
	return true
}

// terminate stops a worker: SIGTERM and its socket closed, SIGKILL after StopTimeout.
func (sl *slot) terminate(p process) {
	p.Terminate()
	select {
	case <-p.Exited():
	case <-time.After(sl.sup.cfg.StopTimeout):
		sl.sup.log.Warn("a worker did not stop: killed", zap.String("worker", sl.tag))
		p.Kill()
		<-p.Exited()
	}
	_ = p.Client().Close()
	sl.mu.Lock()
	sl.proc = nil
	sl.mu.Unlock()
}
