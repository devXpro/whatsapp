package core_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

// getCounter counts the Gets: each may start a worker.
type getCounter struct {
	*fake.Manager
	gets int
}

func (m *getCounter) Get(ctx context.Context, acc, sub string) (account.Account, error) {
	m.gets++
	return m.Manager.Get(ctx, acc, sub)
}

// slowCount is a Store that runs during, once, while a pairing code is being counted.
type slowCount struct {
	*core.Memory
	during func()
}

func (s *slowCount) TakePairing(ctx context.Context, acc, sub string, at time.Time, perHour int) (bool, error) {
	if f := s.during; f != nil {
		s.during = nil
		f()
	}
	return s.Memory.TakePairing(ctx, acc, sub, at, perHour)
}

// M1 of the security review of 1.2.0: a setup call is on its way while its person, or their family, is deleted. It
// starts nothing for them and leaves no count; a person who comes back later starts anew.
func TestSR12ADeleteEndsTheSetupOnItsWay(t *testing.T) {
	for name, erase := range map[string]func(w *world) error{
		"the person": func(w *world) error { return w.svc.DeletePerson(w.ctx(), acc, sub) },
		"the family": func(w *world) error { return w.svc.DeleteAccount(w.ctx(), acc) },
	} {
		t.Run(name, func(t *testing.T) {
			st := &slowCount{Memory: core.NewMemory()}
			var mgr *getCounter
			w := newWorldWith(t, st, func(c *core.Config) {
				mgr = &getCounter{Manager: c.Manager.(*fake.Manager)}
				c.Manager = mgr
			})
			st.during = func() { require.NoError(t, erase(w)) }
			assert.Equal(t, unlinked(core.SetupUnavailable), w.put(map[string]string{core.FieldPhone: ownPhone}))
			assert.Zero(t, mgr.gets, "nothing was started")
			n, err := st.Memory.TakePairing(w.ctx(), acc, sub, w.clock.now(), 1)
			require.NoError(t, err)
			assert.True(t, n, "no count is left")

			w.clock.add(time.Second)
			assert.Equal(t, core.StepCode, w.put(map[string]string{core.FieldPhone: ownPhone}).Step)
			w.clock.add(time.Hour)
			w.svc.Sweep() // what is remembered of the delete goes too
		})
	}
}

// mute is the supervisor of a person whose worker answers no media call until the call gives up.
type mute struct {
	*fake.Manager
	sub   string
	calls chan struct{} // gets a value per call that waits
}

func (m mute) Peek(ctx context.Context, acc, sub string) (account.Account, bool, error) {
	a, found, err := m.Manager.Peek(ctx, acc, sub)
	if sub == m.sub && found {
		return muteAccount{Account: a, calls: m.calls}, true, nil
	}
	return a, found, err
}

type muteAccount struct {
	account.Account
	calls chan struct{}
}

func (a muteAccount) Preview(ctx context.Context, _ string, _ int) (account.Media, error) {
	a.calls <- struct{}{}
	<-ctx.Done()
	return account.Media{}, ctx.Err()
}

// L3: a worker that does not answer holds two of the module's four media slots at most, however often its person
// calls, also over a sweep; the others still open theirs at once.
func TestSR12OnePersonsMediaLeavesRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := make(chan struct{}, 10)
		w := newWorldWith(t, core.NewMemory(), func(c *core.Config) {
			c.Manager = mute{Manager: c.Manager.(*fake.Manager), sub: sub, calls: calls}
		})
		w.account()
		b := w.mgr.Account(acc, "per_b")
		b.Connect(w.clock.now().Add(-48 * time.Hour))
		b.AddMedia("m:B1", account.Media{Mime: "text/plain", Data: []byte("hello")})

		ctx, cancel := context.WithCancel(w.ctx())
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				_, err := w.svc.Media(ctx, w.c, "m:B1")
				assert.Error(t, err)
			})
		}
		synctest.Wait()
		assert.Len(t, calls, 2)
		w.clock.add(2 * time.Hour)
		w.svc.Sweep()
		wg.Go(func() { _, _ = w.svc.Media(ctx, w.c, "m:B1") })
		synctest.Wait()
		assert.Len(t, calls, 2, "a sweep does not forget what is held")

		began := time.Now()
		ans, err := w.svc.Media(w.ctx(), core.Caller{Acc: acc, Sub: "per_b"}, "m:B1")
		require.NoError(t, err)
		assert.Contains(t, ans.Text, "hello")
		assert.Zero(t, time.Since(began), "without waiting")
		cancel()
		wg.Wait()
	})
}
