package supervisor

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/core"
)

// The security review of 1.2.0: what is left of a deleted person. The first test is the review's proof.

// M1: a family is deleted while one of its people is being linked for the first time: their worker is on its way, and
// they have no data key before its links are open. Nobody of the family may be left when the delete has answered: no
// worker that comes up later, no key, no try that goes on.
func TestSR12AccountDeletedDuringAFirstLink(t *testing.T) {
	r := newRig(t, func(c *Config) { c.LogoutTimeout = 50 * time.Millisecond })
	svc, err := core.New(core.Config{Manager: r.sup, Store: core.NewMemory()})
	require.NoError(t, err)
	hold := make(chan struct{})
	r.hub.set(func(h *fakeHub) { h.hold = hold })
	a := r.get(t, her) // core.PutSetup: the person asked for a pairing code
	w := r.hub.next(t)

	require.NoError(t, svc.DeleteAccount(bg(), her.Account))
	close(hold) // the container has started
	_, err = a.Status(bg())
	require.ErrorIs(t, err, account.ErrUnavailable)
	waitFor(t, func() bool { return len(r.hub.ids()) == 0 })
	select {
	case <-w.opened:
		t.Fatal("their worker got a key")
	default:
	}
	assert.False(t, r.keys.has(her))
	assert.Nil(t, r.slotOf(her))
	r.clock.Advance(time.Hour)
	assert.Equal(t, 1, r.hub.asked(contract.OpWorkersCreate), "no try goes on")
}

// A look at a person (the status, a tool) sees their key, and then the person is deleted: the worker that the look
// starts gets no new key made, and is let go.
func TestSR12ALookDuringADeleteBringsNobodyBack(t *testing.T) {
	r := newRig(t, nil, her)
	r.keys.onHas = func() { // once: the delete comes between the look at the key and the start
		r.keys.onHas = nil
		require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	}
	a, found, err := r.sup.Peek(bg(), her.Account, her.Person)
	require.NoError(t, err)
	require.True(t, found)
	_, err = a.Status(bg())
	require.ErrorIs(t, err, account.ErrUnavailable)
	assert.False(t, r.keys.has(her))
	assert.Zero(t, r.keys.created)
	assert.Nil(t, r.slotOf(her))
	waitFor(t, func() bool { return len(r.hub.ids()) == 0 })
}

// While a person without a worker is being deleted, nobody starts one for them with the key that is about to go.
func TestSR12NoStartDuringADelete(t *testing.T) {
	var r *rig
	r = newRig(t, func(c *Config) {
		c.Wipe = func(context.Context, string, string) error {
			_, err := r.get(t, her).Status(bg())
			assert.ErrorIs(t, err, account.ErrUnavailable)
			return nil
		}
	}, her)
	require.NoError(t, r.sup.Forget(bg(), her.Account, her.Person))
	assert.Zero(t, r.hub.asked(contract.OpWorkersCreate))
	assert.False(t, r.keys.has(her))
	assert.Nil(t, r.slotOf(her))
	require.NoError(t, r.sup.Close(bg()))
}

// wipes counts Config.Wipe and holds the clock's waiters for it.
type wipes struct {
	r *rig
	n atomic.Int32
}

func newWipes(t *testing.T) *wipes {
	w := &wipes{}
	w.r = newRig(t, func(c *Config) {
		c.Wipe = func(context.Context, string, string) error { w.n.Add(1); return nil }
	}, her)
	return w
}

// late moves the clock to where the second wipe is due, once somebody waits for that.
func (w *wipes) late(t *testing.T) {
	t.Helper()
	c := w.r.clock
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, x := range c.waiters {
			if x.at.Equal(c.now.Add(lateWrites)) {
				return true
			}
		}
		return false
	})
	c.Advance(lateWrites)
}

// L2: a write that the database took before the worker was cut off may end after the wipe: there is a second one, when
// every such write is over.
func TestSR12SecondWipe(t *testing.T) {
	w := newWipes(t)
	up(t, w.r.get(t, her))
	require.NoError(t, w.r.sup.Forget(bg(), her.Account, her.Person))
	assert.EqualValues(t, 1, w.n.Load())
	w.late(t)
	waitFor(t, func() bool { return w.n.Load() == 2 && w.r.slotOf(her) == nil })
	up(t, w.r.get(t, her)) // their place is free again
	w.r.clock.Advance(time.Hour)
	assert.EqualValues(t, 2, w.n.Load(), "once")
}

// The second wipe leaves a person alone who linked again, and waits while it is open whether they do.
func TestSR12SecondWipeAndANewLink(t *testing.T) {
	w := newWipes(t)
	require.NoError(t, w.r.sup.Forget(bg(), her.Account, her.Person))
	up(t, w.r.get(t, her))
	looked := make(chan struct{})
	w.r.keys.onHas = func() { close(looked) }
	w.late(t)
	<-looked
	require.NoError(t, w.r.sup.Close(bg())) // waits for whatever it does then
	assert.EqualValues(t, 1, w.n.Load())

	w = newWipes(t)
	require.NoError(t, w.r.sup.Forget(bg(), her.Account, her.Person))
	hold := make(chan struct{})
	w.r.hub.set(func(h *fakeHub) { h.hold, h.lose = hold, 1 })
	a := w.r.get(t, her) // a link begins, and its worker is slow to come
	w.r.hub.next(t)
	seen := make(chan struct{}, 1)
	w.r.keys.onHas = func() {
		select {
		case seen <- struct{}{}:
		default:
		}
	}
	w.late(t)
	<-seen      // it looked while the link was still open, and looks again later
	close(hold) // nothing comes of it
	_, err := a.Status(bg())
	require.ErrorIs(t, err, account.ErrUnavailable)
	assert.EqualValues(t, 1, w.n.Load())
	w.late(t)
	waitFor(t, func() bool { return w.n.Load() == 2 })
}

// Somebody with a key is not wiped, also when no worker of theirs runs.
func TestSR12NoSecondWipeWithAKey(t *testing.T) {
	w := newWipes(t)
	require.NoError(t, w.r.sup.Forget(bg(), her.Account, her.Person))
	_, err := w.r.keys.DataKey(bg(), her.Account, her.Person)
	require.NoError(t, err)
	looked := make(chan struct{})
	w.r.keys.onHas = func() { close(looked) }
	w.late(t)
	<-looked
	require.NoError(t, w.r.sup.Close(bg()))
	assert.EqualValues(t, 1, w.n.Load())
}

// The second wipe does not outlive Close.
func TestSR12NoSecondWipeAfterClose(t *testing.T) {
	w := newWipes(t)
	require.NoError(t, w.r.sup.Forget(bg(), her.Account, her.Person))
	require.NoError(t, w.r.sup.Close(bg()))
	w.r.clock.Advance(time.Hour)
	assert.EqualValues(t, 1, w.n.Load())
}
