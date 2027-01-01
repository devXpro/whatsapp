package supervisor

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/vault"
)

type slotState int

const (
	stateStarting  slotState = iota // a worker is asked for, or opens its Account
	stateUp                         // the worker is ready
	stateDown                       // waiting to start again
	stateFull                       // waiting: the hub runs as many workers as it may
	stateCrashLoop                  // too many crashes: no restarts until revived
	stateStopped                    // halted (Forget, Close)
)

// slot is one person's place: at most one worker at a time, run by one loop at a time.
type slot struct {
	sup *Supervisor
	who vault.Person
	tag string

	// forgetting, used (the last Get) and newKey (the person may get a data key made) are guarded by sup.mu.
	forgetting bool
	used       time.Time
	newKey     bool

	mu       sync.Mutex
	state    slotState
	since    time.Time
	worker   *worker
	crashes  []time.Time
	changed  chan struct{} // closed and replaced on every state change
	wake     chan struct{} // closed to end a wait that a Get may cut short; nil when there is none
	cancel   context.CancelFunc
	loopDone chan struct{} // closed when the current loop returned
	halted   bool
}

func newSlot(s *Supervisor, who vault.Person) *slot {
	return &slot{sup: s, who: who, tag: tag(who), changed: make(chan struct{})}
}

// set moves to state and wakes the calls that wait for a change; sl.mu is held.
func (sl *slot) set(st slotState) {
	sl.state = st
	sl.since = sl.sup.cfg.clock.Now()
	close(sl.changed)
	sl.changed = make(chan struct{})
}

// started tells whether a loop ever ran: a slot that only holds the person's place for a Forget has none.
func (sl *slot) started() bool {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.loopDone != nil
}

// up tells whether the worker is ready.
func (sl *slot) up() bool {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.state == stateUp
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

// nudge starts a try at once when the slot waits for the hub: somebody asks for this person now, perhaps because the
// hub's admin has just made room. Never sooner than minRetry after the last try.
func (sl *slot) nudge() {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	if sl.wake == nil || sl.sup.cfg.clock.Now().Sub(sl.since) < minRetry {
		return
	}
	close(sl.wake)
	sl.wake = nil
	sl.set(stateStarting) // the caller waits for this try's outcome
}

var errCrashLoop = errors.New("supervisor: crash loop")

// client answers the worker's client: at once when it is up, after waiting while it starts, account.ErrFull while the
// hub has no room for it, account.ErrUnavailable while it is down or stopped, errCrashLoop in the crash loop.
func (sl *slot) client(ctx context.Context) (*ipc.Client, error) {
	for {
		sl.mu.Lock()
		st, changed, w := sl.state, sl.changed, sl.worker
		sl.mu.Unlock()
		switch st {
		case stateUp:
			return w.client, nil
		case stateFull:
			return nil, account.ErrFull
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
	sl.halted = true
	cancel, done := sl.cancel, sl.loopDone
	sl.mu.Unlock()
	if done != nil { // else no loop ever ran (started)
		cancel()
		<-done
	}
	sl.mu.Lock()
	sl.set(stateStopped)
	sl.mu.Unlock()
}

// The ends of a worker that are no start failure and no release.
var (
	errCrashed = errors.New("supervisor: the worker broke")
	errToldOff = errors.New("supervisor: the worker was told to stop from outside")
)

// loop runs the person's worker, one after the other, until ctx ends, the crash loop, or a refusal to a person who
// has nothing yet.
func (sl *slot) loop(ctx context.Context) {
	s := sl.sup
	tries := 0    // starts that failed in a row, for the backoff
	failures := 0 // crashes in a row, for the backoff
	for ctx.Err() == nil {
		began := s.cfg.clock.Now()
		ready, err := sl.run(ctx)
		if ctx.Err() != nil {
			return
		}
		ran := s.cfg.clock.Now().Sub(began)
		if ready && ran >= stableRun { // not sooner: a worker may leave, and say goodbye, as soon as it is up
			tries, failures = 0, 0
		}
		if errors.Is(err, errCrashed) {
			failures++
			if !sl.crashed(ran) || !sl.pause(ctx, stateDown, s.backoff(failures, maxCrashBackoff), false) {
				return
			}
			continue
		}

		// The hub did not give a worker, or wanted it gone: never a crash.
		state, wait, early := stateDown, time.Duration(0), true
		var rel *releasedError
		released := errors.As(err, &rel)
		switch {
		case released && rel.reason == contract.ReleaseRoute: // the next one takes the new way out
			s.log.Info("a worker ended for a new way out", zap.String("worker", sl.tag))
			sl.restart()
			continue
		case released && rel.reason == contract.ReleaseAdmin: // stopped on purpose: nobody cuts this short
			wait, early = adminPause, false
		case errors.Is(err, hubworker.ErrFull):
			state, wait = stateFull, refusedRetry
		case errors.Is(err, hubworker.ErrNoAccess), released && rel.reason == contract.ReleaseAccess:
			wait = refusedRetry
		default:
			tries++
			wait = s.backoff(tries, maxStartBackoff)
		}
		s.log.Warn("a worker waits to start", zap.String("worker", sl.tag), zap.Error(err), zap.Duration("wait", wait))
		if !ready && s.letGo(ctx, sl) {
			// Nobody has a device here: nothing to keep trying for. Who waits for the start still hears why it failed.
			sl.mu.Lock()
			sl.set(state)
			sl.mu.Unlock()
			return
		}
		if !sl.pause(ctx, state, wait, early) {
			return
		}
	}
}

// run is the life of one worker, from asking the hub for it until its container is deleted. It tells whether the
// worker was ever ready, and why it ended or never came.
func (sl *slot) run(ctx context.Context) (ready bool, err error) {
	s := sl.sup
	w, err := s.start(ctx, sl)
	if err != nil {
		return false, err
	}
	defer s.fleet.remove(w.ID)
	for isReady := w.client.Ready(); ; {
		select {
		case <-isReady:
			isReady, ready = nil, true
			sl.mu.Lock()
			sl.worker = w
			sl.set(stateUp)
			sl.mu.Unlock()
			s.log.Info("a worker is up", zap.String("worker", sl.tag))
		case reason := <-w.released:
			w.stop()
			return ready, &releasedError{reason: reason}
		case <-w.exited:
			select {
			case reason := <-w.released:
				return ready, &releasedError{reason: reason}
			default:
			}
			if w.client.SaidBye() {
				return ready, errToldOff
			}
			return ready, errCrashed
		case <-ctx.Done():
			w.stop()
			return ready, ctx.Err()
		}
	}
}

// crashed counts a crash after ran; false when it was one too many, and the person is in the crash loop.
func (sl *slot) crashed(ran time.Duration) bool {
	s := sl.sup
	now := s.cfg.clock.Now()
	sl.mu.Lock()
	sl.crashes = slices.DeleteFunc(sl.crashes, func(t time.Time) bool { return now.Sub(t) >= crashWindow })
	sl.crashes = append(sl.crashes, now)
	n := len(sl.crashes)
	if n > maxCrashes {
		sl.set(stateCrashLoop)
	}
	sl.mu.Unlock()
	if n > maxCrashes {
		s.log.Error("a worker keeps crashing: stopped for an hour", zap.String("worker", sl.tag), zap.Int("crashes", n))
		return false
	}
	s.log.Warn("a worker crashed", zap.String("worker", sl.tag), zap.Duration("ran", ran),
		zap.Int("crashes_last_hour", n))
	return true
}

// pause waits d in state; early lets a Get end it sooner (nudge). It answers false when ctx ended first.
func (sl *slot) pause(ctx context.Context, state slotState, d time.Duration, early bool) bool {
	wake := make(chan struct{})
	sl.mu.Lock()
	sl.set(state)
	if early {
		sl.wake = wake
	}
	sl.mu.Unlock()
	select {
	case <-sl.sup.cfg.clock.After(d):
	case <-wake:
	case <-ctx.Done():
		return false
	}
	sl.restart()
	return true
}

// restart moves to stateStarting before a new try.
func (sl *slot) restart() {
	sl.mu.Lock()
	sl.wake = nil
	sl.set(stateStarting)
	sl.mu.Unlock()
}
