package supervisor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/vault"
)

func TestGetStartsLazilyOnce(t *testing.T) {
	r := newRig(t, nil)
	assert.Equal(t, 0, r.hub.count())
	a := r.get(t, her)
	st, err := a.Status(bg())
	require.NoError(t, err, "the call waits for the starting worker")
	assert.Equal(t, account.StateConnected, st.State)
	ch, err := a.Chat(bg(), "x@s.whatsapp.net")
	require.NoError(t, err)
	assert.Equal(t, "x@s.whatsapp.net", ch.Ref)
	assert.Equal(t, []string{"x@s.whatsapp.net"}, r.records.of(her))

	up(t, r.get(t, her))
	assert.Equal(t, 1, r.hub.count(), "one worker per person")
	assert.Equal(t, 1, r.keys.created, "a new person gets a key")
	w := r.hub.next(t)
	assert.Equal(t, her, vault.Person{Account: w.params.Account, Person: w.params.Person})
	assert.Equal(t, r.keys.key(her), w.params.DataKey)
	assert.Contains(t, r.log.String(), "a worker is up")

	_, err = r.sup.Get(bg(), "", "sub")
	require.Error(t, err)
}

func TestConcurrentGetsOneWorker(t *testing.T) {
	r := newRig(t, nil)
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			a, err := r.sup.Get(bg(), her.Account, her.Person)
			if assert.NoError(t, err) {
				_, err = a.Status(bg())
				assert.NoError(t, err)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, 1, r.hub.count())
}

func TestStartAll(t *testing.T) {
	people := []vault.Person{{Account: "a", Person: "1"}, {Account: "a", Person: "2"}, {Account: "b", Person: "1"}}
	r := newRig(t, nil, people...)
	require.NoError(t, r.sup.StartAll(bg()))
	for range people {
		r.hub.next(t)
	}
	assert.Equal(t, 3, r.hub.count())
	assert.Zero(t, r.keys.created)
}

// TestEachPersonTheirOwn: with many people starting at once, every worker gets the key of the person it was asked for,
// and what it keeps is kept as that person's, whatever the order of the answers and of the links.
func TestEachPersonTheirOwn(t *testing.T) {
	var people []vault.Person
	for _, acc := range []string{"a", "b", "c"} {
		for _, sub := range []string{"1", "2", "3", "4"} {
			people = append(people, vault.Person{Account: acc, Person: sub})
		}
	}
	r := newRig(t, nil, people...)
	require.NoError(t, r.sup.StartAll(bg()))
	var wg sync.WaitGroup
	for _, p := range people {
		wg.Go(func() {
			a, err := r.sup.Get(bg(), p.Account, p.Person)
			if !assert.NoError(t, err) {
				return
			}
			ch, err := a.Chat(bg(), "chat of "+p.Account+p.Person)
			assert.NoError(t, err)
			assert.Equal(t, p.Account+"/"+p.Person, ch.Name)
		})
	}
	wg.Wait()
	for range people {
		w := r.hub.next(t)
		assert.Equal(t, w.who, vault.Person{Account: w.params.Account, Person: w.params.Person})
		assert.Equal(t, r.keys.key(w.who), w.params.DataKey, "the key of whom the hub was asked for")
		assert.Equal(t, []string{"chat of " + w.who.Account + w.who.Person}, r.records.of(w.who))
	}
}

func TestRestartWithBackoff(t *testing.T) {
	r := newRig(t, nil)
	a := r.get(t, her)
	w := r.hub.next(t)
	up(t, a)

	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}
	for i, d := range want {
		w.crash()
		assert.Equal(t, d, r.clock.wait(t), "backoff %d", i+1)
		assert.Empty(t, r.hub.ids(), "a dead worker holds no place")
		_, err := a.Status(bg())
		require.ErrorIs(t, err, account.ErrUnavailable, "down: answered at once")
		r.get(t, her)
		_, err = a.Status(bg())
		require.ErrorIs(t, err, account.ErrUnavailable, "a Get does not cut the wait after a crash short")
		r.clock.Advance(d)
		w = r.hub.next(t)
		up(t, a)
	}
	assert.Equal(t, 1, r.records.most(), "never two workers of one person at once")
	assert.NotContains(t, r.log.String(), her.Account)
	assert.Contains(t, r.log.String(), "a worker crashed")
}

func TestBackoffCapAndJitter(t *testing.T) {
	s := &Supervisor{cfg: Config{jitter: func() float64 { return 0.5 }}}
	assert.Equal(t, time.Second, s.backoff(1, maxCrashBackoff))
	assert.Equal(t, 256*time.Second, s.backoff(9, maxCrashBackoff))
	assert.Equal(t, maxCrashBackoff, s.backoff(10, maxCrashBackoff))
	assert.Equal(t, maxStartBackoff, s.backoff(7, maxStartBackoff))
	assert.Equal(t, maxCrashBackoff, s.backoff(1000, maxCrashBackoff))
	s.cfg.jitter = func() float64 { return 0 }
	assert.Equal(t, 800*time.Millisecond, s.backoff(1, maxCrashBackoff))
	s.cfg.jitter = func() float64 { return 0.999 }
	assert.InDelta(t, float64(1200*time.Millisecond), float64(s.backoff(1, maxCrashBackoff)), float64(time.Millisecond))
	assert.Equal(t, maxCrashBackoff, s.backoff(10, maxCrashBackoff), "jitter never passes the cap")
}

func TestCrashLoop(t *testing.T) {
	r := newRig(t, nil)
	a := r.get(t, her)
	w := r.hub.next(t)
	up(t, a)
	for range maxCrashes {
		w.crash()
		r.clock.Advance(r.clock.wait(t))
		w = r.hub.next(t)
		up(t, a)
	}
	launches := r.hub.count()
	w.crash() // crash number 6 within the hour
	waitFor(t, func() bool {
		st, err := a.Status(bg())
		return err == nil && st.State == account.StateError
	})
	st, err := a.Status(bg())
	require.NoError(t, err)
	assert.Equal(t, DetailCrashLoop, st.Detail)
	_, err = a.Chat(bg(), "x")
	require.ErrorIs(t, err, account.ErrUnavailable)
	waitFor(t, func() bool { return len(r.hub.ids()) == 0 })

	// No restarts: not by time, not by a Get within the hour.
	r.clock.Advance(30 * time.Minute)
	r.get(t, her)
	assert.Equal(t, launches, r.hub.count())

	// A Get an hour after the crash loop began starts the worker again.
	r.clock.Advance(30 * time.Minute)
	a = r.get(t, her)
	r.hub.next(t)
	up(t, a)
	assert.Contains(t, r.log.String(), "keeps crashing")
}

func TestCrashesOutsideTheHourDoNotCount(t *testing.T) {
	r := newRig(t, nil)
	a := r.get(t, her)
	w := r.hub.next(t)
	for range 3 * maxCrashes {
		up(t, a)
		r.clock.Advance(15 * time.Minute) // a stable run: four crashes an hour at most
		w.crash()
		d := r.clock.wait(t)
		assert.Equal(t, time.Second, d, "a crash after a stable run backs off from the start")
		r.clock.Advance(d)
		w = r.hub.next(t)
	}
}

func TestCrashBeforeReady(t *testing.T) {
	r := newRig(t, nil)
	r.hub.noOpen.Store(true)
	a := r.get(t, her)
	r.hub.next(t)
	assert.Equal(t, time.Second, r.clock.wait(t))
	_, err := a.Status(bg())
	require.ErrorIs(t, err, account.ErrUnavailable)
	assert.Contains(t, r.log.String(), "a worker crashed")
	r.hub.noOpen.Store(false)
	r.clock.Advance(time.Second)
	r.hub.next(t)
	up(t, a)
}

func TestKeyFailureBacksOffWithoutCrashLoop(t *testing.T) {
	r := newRig(t, nil)
	r.keys.fail.Store(true)
	a := r.get(t, her)
	for range 2 * maxCrashes {
		d := r.clock.wait(t)
		assert.Empty(t, r.hub.ids(), "the worker that gets no key is deleted")
		_, err := a.Status(bg())
		require.ErrorIs(t, err, account.ErrUnavailable)
		r.clock.Advance(d)
	}
	d := r.clock.wait(t)
	assert.Equal(t, maxStartBackoff, d)
	r.keys.fail.Store(false)
	r.clock.Advance(d)
	waitFor(t, func() bool { _, err := a.Status(bg()); return err == nil }) // start failures are no crash loop
}

func TestForget(t *testing.T) {
	r := newRig(t, nil, her)
	a := r.get(t, her)
	w := r.hub.next(t)
	up(t, a)

	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.Equal(t, int32(1), r.hub.logouts.Load(), "the worker logged out")
	select {
	case <-w.ended:
	default:
		t.Fatal("the worker still runs")
	}
	assert.Empty(t, r.hub.ids(), "nothing is left at the hub")
	assert.Zero(t, r.records.serving(her))
	assert.False(t, r.keys.has(her), "the key is dropped")
	_, err := a.Status(bg())
	require.ErrorIs(t, err, account.ErrUnavailable, "an old Account is dead")

	// The person comes back as a new one.
	a = r.get(t, her)
	r.hub.next(t)
	up(t, a)
	assert.Equal(t, 1, r.keys.created)

	// A person with no worker is still forgotten.
	require.NoError(t, r.sup.Forget(bg(), "other", "x"))
}

func TestLogoutIsForget(t *testing.T) {
	r := newRig(t, nil, her)
	require.NoError(t, r.get(t, her).Logout(bg()))
	assert.Equal(t, int32(1), r.hub.logouts.Load())
	assert.False(t, r.keys.has(her))
}

func TestForgetBoundsLogout(t *testing.T) {
	r := newRig(t, func(c *Config) { c.LogoutTimeout = 300 * time.Millisecond }, her)
	r.hub.logoutBlock = make(chan struct{})
	defer close(r.hub.logoutBlock)
	up(t, r.get(t, her))
	start := time.Now()
	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.Less(t, time.Since(start), 3*time.Second)
	assert.False(t, r.keys.has(her))
	assert.Contains(t, r.log.String(), "did not log out")
}

func TestForgetBetweenCrashes(t *testing.T) {
	r := newRig(t, nil, her)
	r.hub.noOpen.Store(true)
	r.get(t, her)
	for range maxCrashes - 1 {
		r.clock.Advance(r.clock.wait(t))
	}
	r.clock.wait(t)
	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.False(t, r.keys.has(her))
	assert.Zero(t, r.hub.logouts.Load())
	assert.Empty(t, r.hub.ids())
}

func TestCloseStopsEveryWorker(t *testing.T) {
	r := newRig(t, nil)
	var workers []*fakeWorker
	for _, sub := range []string{"1", "2", "3"} {
		up(t, r.get(t, vault.Person{Account: "acc", Person: sub}))
		workers = append(workers, r.hub.next(t))
	}
	require.NoError(t, r.sup.Close(bg()))
	for _, w := range workers {
		select {
		case <-w.ended:
		default:
			t.Fatal("a worker still runs")
		}
		assert.Equal(t, []string{"closed"}, r.records.of(w.who), "it saved what it held before it went")
	}
	assert.Empty(t, r.hub.ids(), "nothing is left at the hub")
	_, err := r.sup.Get(bg(), "acc", "1")
	require.ErrorIs(t, err, ErrClosed)
	require.ErrorIs(t, r.sup.Forget(bg(), "acc", "1"), ErrClosed)
	assert.Equal(t, 3, r.hub.count(), "nothing restarts while closing")
}

// TestAStuckWorkerIsCutOff: a worker that does not end in StopTimeout loses its records link, and its container goes.
func TestAStuckWorkerIsCutOff(t *testing.T) {
	r := newRig(t, func(c *Config) { c.StopTimeout = 100 * time.Millisecond })
	r.hub.stuck = make(chan struct{})
	up(t, r.get(t, her))
	w := r.hub.next(t)
	began := time.Now()
	require.NoError(t, r.sup.Close(bg()))
	assert.Less(t, time.Since(began), 4*time.Second)
	assert.Zero(t, r.records.serving(her))
	assert.Empty(t, r.hub.ids())
	close(r.hub.stuck)
	<-w.ended
	assert.Empty(t, r.records.of(her), "what it says after that is not kept")
	assert.Contains(t, r.log.String(), "cut off")
}

func TestCallWaitsBoundedByContext(t *testing.T) {
	r := newRig(t, nil)
	hold := make(chan struct{})
	r.hub.set(func(h *fakeHub) { h.hold = hold })
	a := r.get(t, her)
	ctx, cancel := context.WithTimeout(bg(), 30*time.Millisecond)
	defer cancel()
	_, err := a.Status(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	close(hold)
	up(t, a)
}

func TestNewNeedsItsParts(t *testing.T) {
	_, err := New(Config{Keys: newFakeKeys()})
	require.Error(t, err)
}

func TestCodeOfAndTag(t *testing.T) {
	assert.Equal(t, "not_paired", codeOf(account.ErrNotPaired))
	assert.Equal(t, "deadline_exceeded", codeOf(context.DeadlineExceeded))
	assert.Equal(t, "canceled", codeOf(context.Canceled))
	assert.Equal(t, "other", codeOf(errors.New("+447700900800")))
	tg := tag(vault.Person{Account: "acc", Person: "sub"})
	assert.Len(t, tg, 8)
	assert.NotContains(t, tg, "acc")
}

// TestPeek: a person with no key gets nothing made; a person with a key gets their worker (started if need be).
func TestPeek(t *testing.T) {
	r := newRig(t, nil, her)
	a, found, err := r.sup.Peek(bg(), "acc", "stranger")
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, a)
	assert.False(t, r.keys.has(vault.Person{Account: "acc", Person: "stranger"}), "no key made")
	_, found, _ = r.sup.Peek(bg(), "", "")
	assert.False(t, found)
	assert.Equal(t, 0, r.hub.count(), "no worker started")

	a, found, err = r.sup.Peek(bg(), her.Account, her.Person)
	require.NoError(t, err)
	require.True(t, found)
	up(t, a)
	r.keys.fail.Store(true)
	_, found, err = r.sup.Peek(bg(), her.Account, her.Person)
	require.NoError(t, err, "a worker that is up is answered without the key store")
	assert.True(t, found)
	assert.Equal(t, 1, r.hub.count(), "the running worker is reused")
	_, _, err = r.sup.Peek(bg(), "acc", "nobody")
	require.Error(t, err, "a key store failure is an error, not 'not connected'")
	r.keys.fail.Store(false)

	require.NoError(t, r.sup.Close(bg()))
	_, _, err = r.sup.Peek(bg(), her.Account, her.Person)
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
// worker ran or never started; a failed wipe keeps the key for the retry.
func TestForgetWipes(t *testing.T) {
	var mu sync.Mutex
	wiped := 0
	var wipeErr error
	var r *rig
	r = newRig(t, func(c *Config) {
		c.Wipe = func(_ context.Context, acc, sub string) error {
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, her, vault.Person{Account: acc, Person: sub})
			assert.Zero(t, r.records.serving(her), "the worker's records link is closed before the wipe")
			wiped++
			return wipeErr
		}
	}, her)

	// Never started (no worker): wiped all the same.
	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.Equal(t, 1, wiped)
	assert.False(t, r.keys.has(her))

	// Running.
	up(t, r.get(t, her))
	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.Equal(t, 2, wiped)

	// A failing wipe: the error comes back and the key stays.
	up(t, r.get(t, her))
	mu.Lock()
	wipeErr = errors.New("mongo down")
	mu.Unlock()
	require.Error(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.True(t, r.keys.has(her), "the key stays for the retry")
	mu.Lock()
	wipeErr = nil
	mu.Unlock()
	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.False(t, r.keys.has(her))
}
