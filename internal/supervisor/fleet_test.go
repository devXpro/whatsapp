package supervisor

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/vault"
)

var (
	him   = vault.Person{Account: "acc_1", Person: "per_2"}
	other = vault.Person{Account: "acc_2", Person: "per_3"}
)

// waitUp waits until who's worker is up.
func (r *rig) waitUp(t *testing.T, who vault.Person) {
	t.Helper()
	waitFor(t, func() bool {
		sl := r.slotOf(who)
		return sl != nil && sl.up()
	})
}

// --- what the hub refuses ---

// A linked person whom the hub has no room for waits: their calls say so, a try goes out every 5 minutes, and at once
// when somebody asks for them again.
func TestFullForALinkedPerson(t *testing.T) {
	r := newRig(t, nil, her)
	r.hub.set(func(h *fakeHub) { h.limit = 0 })
	a := r.get(t, her)
	_, err := a.Status(bg())
	require.ErrorIs(t, err, account.ErrFull)
	assert.Equal(t, 5*time.Minute, r.clock.wait(t))
	_, err = a.Chat(bg(), "x")
	require.ErrorIs(t, err, account.ErrFull)
	assert.True(t, r.keys.has(her))

	r.clock.Advance(5 * time.Minute)
	assert.Equal(t, 5*time.Minute, r.clock.wait(t), "asked again, full again, no longer wait")
	assert.Equal(t, 2, r.hub.asked(contract.OpWorkersCreate))

	r.hub.set(func(h *fakeHub) { h.limit = 1 })
	r.clock.Advance(4 * time.Second)
	_, err = r.get(t, her).Status(bg())
	require.ErrorIs(t, err, account.ErrFull, "no second try within 5 seconds")
	assert.Equal(t, 2, r.hub.asked(contract.OpWorkersCreate))
	r.clock.Advance(time.Second)
	up(t, r.get(t, her)) // the admin made room: the person who comes back does not wait
	assert.Equal(t, 3, r.hub.asked(contract.OpWorkersCreate))
	assert.NotContains(t, r.log.String(), "crash")
}

// A person who never linked anything and is refused leaves nothing behind: no key, no slot, no more tries.
func TestFullForANewPerson(t *testing.T) {
	r := newRig(t, nil)
	r.hub.set(func(h *fakeHub) { h.limit = 0 })
	_, err := r.get(t, her).Status(bg())
	require.ErrorIs(t, err, account.ErrFull)
	assert.Nil(t, r.slotOf(her))
	assert.False(t, r.keys.has(her))
	_, found, err := r.sup.Peek(bg(), her.Account, her.Person)
	require.NoError(t, err)
	assert.False(t, found)
	r.clock.Advance(time.Hour)
	assert.Equal(t, 1, r.hub.asked(contract.OpWorkersCreate))
	assert.Empty(t, r.clock.waits)

	r.hub.set(func(h *fakeHub) { h.limit = 1 })
	up(t, r.get(t, her))
}

func TestNoAccess(t *testing.T) {
	r := newRig(t, nil, her)
	r.hub.set(func(h *fakeHub) { h.refusal = refuse(http.StatusForbidden, contract.WorkerErrNoAccess) })
	_, err := r.get(t, her).Status(bg())
	require.ErrorIs(t, err, account.ErrUnavailable)
	assert.Equal(t, 5*time.Minute, r.clock.wait(t))
	r.hub.set(func(h *fakeHub) { h.refusal = contract.RequestResult{} })
	r.clock.Advance(minRetry)
	up(t, r.get(t, her))
}

// While the hub starts nothing, or does not poll at all, the tries go on from 1 s to 1 minute apart.
func TestUnavailable(t *testing.T) {
	for name, down := range map[string]func(h *fakeHub, on bool){
		"refused": func(h *fakeHub, on bool) {
			h.refusal = contract.RequestResult{}
			if on {
				h.refusal = refuse(http.StatusServiceUnavailable, contract.WorkerErrUnavailable)
			}
		},
		"rate limited": func(h *fakeHub, on bool) {
			h.refusal = contract.RequestResult{}
			if on {
				h.refusal = refuse(http.StatusTooManyRequests, contract.RequestRateLimited)
			}
		},
		"silent": func(h *fakeHub, on bool) { h.silent = on },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil, her)
			r.hub.set(func(h *fakeHub) { down(h, true) })
			a := r.get(t, her)
			for _, want := range []time.Duration{1, 2, 4, 8, 16, 32, 60, 60} {
				assert.Equal(t, want*time.Second, r.clock.wait(t))
				_, err := a.Status(bg())
				require.ErrorIs(t, err, account.ErrUnavailable)
				r.clock.Advance(want * time.Second)
			}
			r.clock.wait(t)
			r.hub.set(func(h *fakeHub) { down(h, false) })
			r.clock.Advance(minRetry)
			up(t, r.get(t, her)) // asked for again: at once
			w := r.hub.next(t)
			r.clock.Advance(stableRun)
			w.term()
			assert.Equal(t, time.Second, r.clock.wait(t), "a worker that ran for long starts the backoff over")
			assert.NotContains(t, r.log.String(), "crash")
		})
	}
}

// The hub is asked for at most four workers at once; the others wait their turn.
func TestCreatesAtOnce(t *testing.T) {
	var people []vault.Person
	for _, sub := range []string{"1", "2", "3", "4", "5", "6", "7"} {
		people = append(people, vault.Person{Account: "acc", Person: sub})
	}
	r := newRig(t, nil, people...)
	hold := make(chan struct{})
	r.hub.set(func(h *fakeHub) { h.hold = hold })
	require.NoError(t, r.sup.StartAll(bg()))
	waitFor(t, func() bool { return r.hub.count() == 4 })
	close(hold)
	for _, p := range people {
		r.waitUp(t, p)
	}
	assert.Equal(t, 4, r.hub.maxRunning)
}

// --- answers that come late or never ---

// The answer to a create is lost, but its worker runs and holds the only place: it is deleted before the next try.
func TestLostAnswer(t *testing.T) {
	r := newRig(t, nil, her)
	r.hub.set(func(h *fakeHub) { h.limit, h.lose = 1, 1 })
	r.get(t, her)
	lost := r.hub.next(t)
	assert.Equal(t, time.Second, r.clock.wait(t))
	assert.Equal(t, []string{lost.id}, r.hub.ids())
	r.clock.Advance(time.Second)
	w := r.hub.next(t)
	assert.Equal(t, []string{w.id}, r.hub.ids())
	r.waitUp(t, her)
	select {
	case <-lost.opened:
		t.Fatal("the worker nobody knows got a key")
	default:
	}
}

// A worker whose create answer is late dials before its token is known, and is refused until then. Neither a sweep
// that somebody else owes meanwhile nor the one of every ten minutes deletes it, and no second one is asked for.
func TestLateAnswer(t *testing.T) {
	r := newRig(t, nil, her, other)
	hold := make(chan struct{})
	r.hub.set(func(h *fakeHub) { h.hold = hold })
	a := r.get(t, her)
	w := r.hub.next(t)
	r.hub.set(func(h *fakeHub) { h.hold, h.lose = nil, 1 })
	r.get(t, other) // its answer is lost: a sweep is owed
	lost := r.hub.next(t)
	r.clock.Advance(r.clock.wait(t))
	assert.Equal(t, other, r.hub.next(t).who)
	r.waitUp(t, other)
	r.sup.fleet.owe()
	require.NoError(t, r.sup.fleet.settle(bg()))
	assert.Contains(t, r.hub.ids(), w.id, "left alone while its answer is on the way")
	assert.NotContains(t, r.hub.ids(), lost.id)
	select {
	case <-w.opened:
		t.Fatal("linked without a known token")
	default:
	}

	close(hold)
	up(t, a)
	assert.Equal(t, her, vault.Person{Account: w.params.Account, Person: w.params.Person})
	assert.Equal(t, 3, r.hub.count())
}

func TestNoLinksInTime(t *testing.T) {
	r := newRig(t, nil, her)
	r.hub.set(func(h *fakeHub) { h.unreachable = true })
	r.get(t, her)
	w := r.hub.next(t)
	waitFor(t, func() bool { // it waits for the links
		r.clock.mu.Lock()
		defer r.clock.mu.Unlock()
		return len(r.clock.waiters) == 1
	})
	r.clock.Advance(linkTimeout - time.Second)
	assert.Equal(t, []string{w.id}, r.hub.ids())
	r.hub.set(func(h *fakeHub) { h.unreachable = false })
	r.clock.Advance(time.Second)
	assert.Equal(t, time.Second, r.clock.wait(t), "a failed start")
	assert.Empty(t, r.hub.ids(), "it is deleted")
	r.clock.Advance(time.Second)
	r.hub.next(t)
	r.waitUp(t, her)
	assert.NotContains(t, r.log.String(), "crash")
}

// --- sweeps ---

// The workers of the process before this one are deleted before the first worker is asked for: they hold its place.
func TestBootSweep(t *testing.T) {
	r := newRig(t, nil, her)
	r.hub.mu.Lock()
	r.hub.limit = 2
	old, _ := r.hub.launch(her)
	stranger, _ := r.hub.launch(him)
	r.hub.mu.Unlock()
	require.NoError(t, r.sup.StartAll(bg()))
	w := r.hub.next(t)
	assert.Equal(t, []string{w.id}, r.hub.ids())
	r.waitUp(t, her)
	assert.NotContains(t, []string{old.id, stranger.id}, w.id)
	assert.Equal(t, 1, r.hub.asked(contract.OpWorkersList))

	// Without anybody to start, Run sweeps.
	r = newRig(t, nil)
	r.hub.mu.Lock()
	r.hub.launch(him)
	r.hub.mu.Unlock()
	ctx, cancel := context.WithCancel(bg())
	done := make(chan struct{})
	go func() { r.sup.Run(ctx); close(done) }()
	waitFor(t, func() bool { return len(r.hub.ids()) == 0 })
	cancel()
	<-done
}

// A later sweep leaves the workers in use alone.
func TestSweepKeepsOurs(t *testing.T) {
	r := newRig(t, nil)
	a := r.get(t, her)
	up(t, a)
	r.hub.mu.Lock()
	stray, _ := r.hub.launch(her) // of the same person, and not ours
	r.hub.mu.Unlock()
	r.sup.fleet.owe()
	require.NoError(t, r.sup.fleet.settle(bg()))
	assert.NotContains(t, r.hub.ids(), stray.id)
	assert.Len(t, r.hub.ids(), 1)
	up(t, a)
	assert.Equal(t, 1, r.records.most())
}

// A worker that cannot be deleted blocks nobody, and it is tried again before the next start.
func TestADeleteThatFails(t *testing.T) {
	r := newRig(t, nil)
	up(t, r.get(t, her))
	w := r.hub.next(t)
	r.hub.set(func(h *fakeHub) { h.noDeletes = true })
	w.crash()
	r.clock.Advance(r.clock.wait(t))
	next := r.hub.next(t)
	r.waitUp(t, her)
	assert.ElementsMatch(t, []string{w.id, next.id}, r.hub.ids())
	r.hub.set(func(h *fakeHub) { h.noDeletes = false })
	up(t, r.get(t, him))
	assert.NotContains(t, r.hub.ids(), w.id)
	assert.Len(t, r.hub.ids(), 2)
}

// --- releases ---

func TestReleases(t *testing.T) {
	for reason, want := range map[string]struct {
		wait    time.Duration // before the next start; 0: at once
		doubles bool          // the next time, as long as no worker ran for long
		early   bool          // a Get cuts it short
	}{
		contract.ReleaseRoute:  {},
		contract.ReleaseModule: {wait: time.Second, doubles: true, early: true},
		contract.ReleaseAdmin:  {wait: time.Minute},
		contract.ReleaseAccess: {wait: 5 * time.Minute, early: true},
		"of a later hub":       {wait: time.Second, doubles: true, early: true},
	} {
		t.Run(reason, func(t *testing.T) {
			r := newRig(t, nil)
			a := r.get(t, her)
			w := r.hub.next(t)
			for i := range maxCrashes + 2 { // never a crash, however often
				wait := want.wait
				if want.doubles {
					wait = min(want.wait<<i, maxStartBackoff)
				}
				up(t, a)
				r.sup.Release(w.id, reason)
				r.sup.Release(w.id, contract.ReleaseAdmin) // the first reason counts
				if wait > 0 {
					require.Equal(t, wait, r.clock.wait(t))
					require.Empty(t, r.hub.ids(), "the worker is deleted")
					_, err := a.Status(bg())
					require.ErrorIs(t, err, account.ErrUnavailable)
					if want.early {
						r.clock.Advance(minRetry)
						r.get(t, her)
					} else {
						r.clock.Advance(wait - time.Second)
						r.get(t, her)
						_, err = a.Status(bg())
						require.ErrorIs(t, err, account.ErrUnavailable, "nobody cuts it short")
						r.clock.Advance(time.Second)
					}
				}
				next := r.hub.next(t)
				require.NotEqual(t, w.id, next.id)
				select {
				case <-w.ended:
				default:
					t.Fatal("two workers of one person")
				}
				w = next
				r.waitUp(t, her)
			}
			assert.Equal(t, 1, r.records.most())
			assert.NotContains(t, r.log.String(), "crash")
			assert.Equal(t, maxCrashes+2, len(r.records.of(her)), "each saved what it held before it went")
		})
	}
}

// A release may overtake the answer to the create of its worker, or come before the worker has opened its links.
func TestReleaseDuringAStart(t *testing.T) {
	r := newRig(t, nil)
	hold := make(chan struct{})
	r.hub.set(func(h *fakeHub) { h.hold = hold })
	a := r.get(t, her)
	w := r.hub.next(t)
	r.sup.Release(w.id, contract.ReleaseRoute)
	r.sup.Release("w-0000000000000000", contract.ReleaseAdmin) // nobody's
	r.hub.set(func(h *fakeHub) { h.hold, h.unreachable = nil, true })
	close(hold)
	second := r.hub.next(t)
	assert.NotEqual(t, w.id, second.id, "the released worker was not used")
	waitFor(t, func() bool { return len(r.hub.ids()) == 1 })
	r.hub.set(func(h *fakeHub) { h.unreachable = false })
	waitFor(t, func() bool {
		r.sup.fleet.mu.Lock()
		defer r.sup.fleet.mu.Unlock()
		return r.sup.fleet.known[second.id] != nil
	})
	r.sup.Release(second.id, contract.ReleaseRoute)
	third := r.hub.next(t)
	waitFor(t, func() bool { _, err := a.Status(bg()); return err == nil })
	assert.Equal(t, []string{third.id}, r.hub.ids())
	r.sup.fleet.mu.Lock()
	defer r.sup.fleet.mu.Unlock()
	assert.Empty(t, r.sup.fleet.early)
	assert.Empty(t, r.sup.fleet.creating)
}

// A release of an id that is not ours stops nobody, and is not kept when no create waits for its answer.
func TestReleaseOfAnUnknownWorker(t *testing.T) {
	f := newFleet(nil, zap.NewNop())
	ours := &container{Created: hubworker.Created{ID: "w-1111111111111111"}, released: make(chan string, 1)}
	f.known[ours.ID] = ours
	f.release("w-0000000000000000", contract.ReleaseAdmin)
	assert.Empty(t, ours.released)
	assert.Empty(t, f.early)
	f.release(ours.ID, contract.ReleaseRoute)
	assert.Equal(t, contract.ReleaseRoute, <-ours.released)
}

// A worker that the deployer stops (SIGTERM) says goodbye: it starts again soon and is never a crash. One that says
// goodbye as soon as it is up, again and again, waits longer each time (L1 of the security review of 1.2.0: each start
// is a login at WhatsApp).
func TestToldToStopFromOutside(t *testing.T) {
	r := newRig(t, nil)
	a := r.get(t, her)
	for _, wait := range []time.Duration{1, 2, 4, 8, 16, 32, 60, 60} {
		w := r.hub.next(t)
		r.waitUp(t, her)
		w.term()
		assert.Equal(t, wait*time.Second, r.clock.wait(t))
		_, err := a.Status(bg())
		require.ErrorIs(t, err, account.ErrUnavailable)
		r.clock.Advance(wait * time.Second)
	}
	w := r.hub.next(t)
	r.waitUp(t, her)
	r.clock.Advance(stableRun)
	w.term()
	assert.Equal(t, time.Second, r.clock.wait(t), "it ran for long: this is the first time again")
	assert.NotContains(t, r.log.String(), "crash")
}

// --- Close and Forget during a start ---

func TestCloseDuringAStart(t *testing.T) {
	r := newRig(t, nil)
	hold := make(chan struct{})
	r.hub.set(func(h *fakeHub) { h.hold = hold })
	r.get(t, her)
	w := r.hub.next(t)
	closed := make(chan error, 1)
	go func() { closed <- r.sup.Close(bg()) }()
	<-r.slotOf(her).loopDone // the person waits for nothing any more
	assert.Empty(t, closed, "but the worker is still to be deleted")
	close(hold)
	require.NoError(t, <-closed)
	assert.Empty(t, r.hub.ids())
	select {
	case <-w.opened:
		t.Fatal("it got a key")
	default:
	}
	assert.False(t, r.keys.has(her))

	// An answer that does not come holds nobody longer than Close's own bound.
	r = newRig(t, nil)
	r.hub.set(func(h *fakeHub) { h.hold = make(chan struct{}) })
	r.get(t, her)
	r.hub.next(t)
	ctx, cancel := context.WithTimeout(bg(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, r.sup.Close(ctx), context.DeadlineExceeded)
}

// Forget while the worker is on its way: it does not wait for the worker, which is deleted when the hub has answered
// and never gets a key; nothing starts again.
func TestForgetDuringAStart(t *testing.T) {
	r := newRig(t, func(c *Config) { c.LogoutTimeout = 50 * time.Millisecond }, her)
	hold := make(chan struct{})
	r.hub.set(func(h *fakeHub) { h.hold = hold })
	r.get(t, her)
	w := r.hub.next(t)
	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.False(t, r.keys.has(her))
	assert.Nil(t, r.slotOf(her))

	// The person comes back at once, and their new worker is not mistaken for the old one.
	r.hub.set(func(h *fakeHub) { h.hold = nil })
	up(t, r.get(t, her))
	next := r.hub.next(t)
	close(hold)
	waitFor(t, func() bool { return len(r.hub.ids()) == 1 })
	assert.Equal(t, []string{next.id}, r.hub.ids())
	select {
	case <-w.opened:
		t.Fatal("the forgotten person's worker got a key")
	default:
	}
}

func TestForgetWhileWaiting(t *testing.T) {
	r := newRig(t, nil, her)
	r.hub.set(func(h *fakeHub) { h.limit = 0 })
	_, err := r.get(t, her).Status(bg())
	require.ErrorIs(t, err, account.ErrFull)
	r.clock.wait(t)
	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.False(t, r.keys.has(her))
	r.hub.set(func(h *fakeHub) { h.limit = 1 })
	r.clock.Advance(time.Hour)
	assert.Equal(t, 1, r.hub.asked(contract.OpWorkersCreate), "no try brings them back")
	assert.Zero(t, r.hub.count())
}

// goneRecords is a records link that is over at once.
type goneRecords struct{ over chan struct{} }

func (g goneRecords) Serve(context.Context, net.Conn, string, string) error {
	close(g.over)
	return nil
}

// A worker that is told to stop says goodbye and closes both links. Main may see the end of the records link first, and
// still takes the stop for what it is; a worker that only drops its records link is cut off all the same.
func TestGoodbyeAfterTheRecordsLink(t *testing.T) {
	for _, polite := range []bool{true, false} {
		acct, theirs := net.Pipe()
		over := make(chan struct{})
		s := &Supervisor{cfg: Config{Records: goneRecords{over: over}, StopTimeout: time.Second}, log: zap.NewNop()}
		w := &worker{client: ipc.NewClient(acct), exited: make(chan struct{})}
		ctx, stop := context.WithCancel(bg())
		go func() { _ = ipc.Serve(ctx, theirs, &testAccount{}, nil) }()
		<-w.client.Ready()
		go s.attend(w, her, nil)
		<-over
		if polite {
			time.Sleep(20 * time.Millisecond) // main has seen the one end, and not the other yet
			stop()
		}
		select {
		case <-w.exited:
		case <-time.After(5 * time.Second):
			t.Fatal("the worker was not cut off")
		}
		assert.Equal(t, polite, w.client.SaidBye())
		stop()
	}
}
