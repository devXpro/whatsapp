package core_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

func TestWarmUp(t *testing.T) {
	w := newWorld(t)
	a := w.mgr.Account(acc, sub)
	linked := w.clock.now().Add(-23 * time.Hour)
	a.Connect(linked)
	w.family(a)
	_, err := w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: alice, Text: "hi"})
	words := refused(t, err, "warming_up")
	assert.Contains(t, words, "24 hours")
	assert.Contains(t, words, "2026-12-30 13:00", "when sending opens, in Warsaw")

	// A draft made after the warm-up is refused again when the link is new (a reconnect resets it).
	w.clock.add(time.Hour)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "hi"})
	a.Connect(w.clock.now().Add(-time.Minute))
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "warming_up")
	assert.Empty(t, a.Sent())
	n, _ := w.st.Sends(w.ctx(), acc, sub, time.Time{})
	assert.Zero(t, n, "a refused send is not counted")

	a.Connect(time.Time{})
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "warming_up") // no PairedAt: nothing goes out
}

func TestTheGuardRefusesStates(t *testing.T) {
	for _, tc := range []struct {
		st   account.Status
		code string
	}{
		{account.Status{State: account.StateBanned}, "banned"},
		{account.Status{State: account.StateOutdated}, "outdated"},
		{account.Status{State: account.StateLoggedOut}, "logged_out"},
		{account.Status{State: account.StateConnecting}, "unavailable"},
		{account.Status{State: account.StateError, Detail: "crash_loop"}, "unavailable"},
	} {
		t.Run(string(tc.st.State), func(t *testing.T) {
			w := newWorld(t)
			a := w.account()
			w.family(a)
			_, args := w.prepare(core.Draft{Chat: alice, Text: "hi"})
			a.SetStatus(tc.st)
			_, err := w.svc.Send(w.ctx(), w.c, args)
			refused(t, err, tc.code)
			assert.Zero(t, a.SendCalls(), "refused before the worker")
		})
	}
}

// TestDailyCap: the cap counts the sends of the last 24 hours, a rolling window (SR L7): 3 sends late one evening
// keep the next one out until 24 hours after the first, midnight opens nothing.
func TestDailyCap(t *testing.T) {
	w := newWorldWith(t, core.NewMemory(), func(c *core.Config) { c.DailyCap = 3 })
	a := w.account()
	w.family(a)
	w.clock.add(11 * time.Hour) // 23:00 Warsaw
	first := w.clock.now()
	for range 3 {
		_, args := w.prepare(core.Draft{Chat: alice, Text: "x"})
		_, err := w.svc.Send(w.ctx(), w.c, args)
		require.NoError(t, err)
		w.clock.add(10 * time.Minute)
	}
	_, args := w.prepare(core.Draft{Chat: alice, Text: "one too many"})
	_, err := w.svc.Send(w.ctx(), w.c, args)
	words := refused(t, err, "daily_cap")
	assert.Contains(t, words, "in the last 24 hours")
	assert.Contains(t, words, "2026-12-31 23:00 (Europe/Warsaw)", "the first send leaves the window then")
	require.Len(t, a.Sent(), 3)

	// Another person has a cap of their own.
	b := w.mgr.Account(acc, "per_b")
	b.Connect(w.clock.now().Add(-48 * time.Hour))
	w.family(b)
	other := core.Caller{Acc: acc, Sub: "per_b"}
	out, err := w.svc.Prepare(w.ctx(), other, core.Draft{Chat: alice, Text: "mine"})
	require.NoError(t, err)
	_, err = w.svc.Send(w.ctx(), other, sendArgs(t, out))
	require.NoError(t, err)

	// Midnight Warsaw opens nothing; 24 hours after the first send one place opens, and only one.
	w.clock.add(first.Add(24*time.Hour - time.Second).Sub(w.clock.now()))
	_, args = w.prepare(core.Draft{Chat: alice, Text: "early"})
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "daily_cap")
	w.clock.add(time.Second)
	_, args = w.prepare(core.Draft{Chat: alice, Text: "a day later"})
	_, err = w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
	w.clock.add(core.DefaultSendGap)
	_, args = w.prepare(core.Draft{Chat: alice, Text: "and one more"})
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "daily_cap")
	require.Len(t, a.Sent(), 4)
}

// TestSendGap: two sends of one person are at least 5 seconds apart; the draft stays meanwhile, and a send that did
// not go out does not hold the next one back (SR L7).
func TestSendGap(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, first := w.prepare(core.Draft{Chat: alice, Text: "one"})
	_, second := w.prepare(core.Draft{Chat: bob, Text: "two"})
	_, err := w.svc.Send(w.ctx(), w.c, first)
	require.NoError(t, err)
	w.clock.add(core.DefaultSendGap - time.Millisecond)
	_, err = w.svc.Send(w.ctx(), w.c, second)
	assert.Contains(t, refused(t, err, "too_fast"), "at least 5 seconds")
	w.clock.add(time.Millisecond)
	_, err = w.svc.Send(w.ctx(), w.c, second)
	require.NoError(t, err, "the draft stayed")
	require.Len(t, a.Sent(), 2)

	w.clock.add(core.DefaultSendGap)
	_, third := w.prepare(core.Draft{Chat: alice, Text: "three"})
	a.SetErr(fake.MethodSend, account.ErrNotAllowed)
	_, err = w.svc.Send(w.ctx(), w.c, third)
	refused(t, err, "not_allowed")
	a.SetErr(fake.MethodSend, nil)
	_, fourth := w.prepare(core.Draft{Chat: alice, Text: "four"})
	_, err = w.svc.Send(w.ctx(), w.c, fourth)
	require.NoError(t, err, "a send given back leaves no gap")
}

func TestDefaultCapIsAHundred(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	for i := range 101 {
		w.clock.add(core.DefaultSendGap)
		out, err := w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: alice, Text: "x"})
		require.NoError(t, err)
		_, err = w.svc.Send(w.ctx(), w.c, sendArgs(t, out))
		if i < 100 {
			require.NoError(t, err, i)
		} else {
			refused(t, err, "daily_cap")
		}
	}
	assert.Len(t, a.Sent(), 100)
}
