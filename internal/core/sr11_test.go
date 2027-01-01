package core_test

// The security review of 1.1.0 (setup codes), ported from its proof clone: each proof asserted the finding and is
// turned around here to assert the fix.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

// SR-W-M1: a person whose phone unlinked the device keeps the archive of that link in their worker, so their setup
// is configured with the error logged_out: the apps show the text and the sign-out that erases it, and the hub
// keeps its record of the person.
func TestSR11LoggedOutKeepsTheSignOut(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	a.SetStatus(account.Status{State: account.StateLoggedOut, Detail: "logged_out_phone_gone"})
	assert.Equal(t, linked(core.SetupLoggedOut), w.get())
	assert.Equal(t, linked(core.SetupLoggedOut), w.put(map[string]string{}), "Check says it too")
	assert.Equal(t, contract.Status{Detail: core.DetailLoggedOut}, w.svc.Status(w.ctx(), w.c))

	assert.Equal(t, unlinked(""), w.put(map[string]string{core.FieldPhone: ""}), "the sign-out")
	assert.Equal(t, []string{acc + "/" + sub}, w.mgr.Forgotten())
	assert.Equal(t, 1, a.Logouts())
	w.noAccount()
}

// refusing is the supervisor for a person with no device whose worker the hub does not start: Peek finds nothing (no
// key), and the Account that Get answers fails with err.
type refusing struct {
	*fake.Manager
	err error
}

func (refusing) Peek(context.Context, string, string) (account.Account, bool, error) {
	return nil, false, nil
}

func (m refusing) Get(context.Context, string, string) (account.Account, error) {
	return downAccount{err: m.err}, nil
}

// downAccount is an Account without a worker; anything but these two panics.
type downAccount struct {
	account.Account
	err error
}

func (a downAccount) Status(context.Context) (account.Status, error) { return account.Status{}, a.err }

func (a downAccount) Chats(context.Context, account.ChatFilter) ([]account.Chat, error) {
	return nil, a.err
}

// SR-W-M2: when the hub gives no worker, an attempt says so (full, or try again in a minute) at the first step, and it
// uses none of the person's hourly codes, since no code was asked of WhatsApp.
func TestSR11NoWorkerKeepsTheCap(t *testing.T) {
	for err, want := range map[error]string{account.ErrFull: core.SetupFull, account.ErrUnavailable: core.SetupUnavailable} {
		w := newWorldWith(t, core.NewMemory(), func(c *core.Config) {
			c.Manager = refusing{Manager: c.Manager.(*fake.Manager), err: err}
		})
		for range 2 * core.DefaultPairingsPerHour {
			assert.Equal(t, unlinked(want), w.put(map[string]string{core.FieldPhone: ownPhone}))
		}
		assert.Equal(t, unlinked(""), w.get(), "a plain first step afterwards")
		n, err := w.st.(*core.Memory).TakePairing(w.ctx(), acc, sub, w.clock.now(), 1)
		require.NoError(t, err)
		assert.True(t, n, "nothing was counted")
		assert.Contains(t, w.logs.String(), "a person's worker cannot be had for a pairing")
	}
}

// SR-W-L4: the cap of codes per hour is kept in the Store, so a restart (an update, a redeploy) gives nobody more.
func TestSR11CapHoldsAcrossRestart(t *testing.T) {
	w := newWorld(t)
	for range core.DefaultPairingsPerHour {
		require.Equal(t, core.StepCode, w.put(map[string]string{core.FieldPhone: ownPhone}).Step)
		w.put(map[string]string{core.FieldPhone: ""})
	}
	require.Equal(t, core.SetupTooManyCodes, w.put(map[string]string{core.FieldPhone: ownPhone}).Error)

	restarted, err := core.New(core.Config{Manager: w.mgr, Store: w.st, Now: w.clock.now})
	require.NoError(t, err)
	st, err := restarted.PutSetup(w.ctx(), w.c, map[string]string{core.FieldPhone: ownPhone})
	require.NoError(t, err)
	assert.Equal(t, unlinked(core.SetupTooManyCodes), st, "the same hour, no sixth code after the restart")
	w.clock.add(time.Hour)
	st, err = restarted.PutSetup(w.ctx(), w.c, map[string]string{core.FieldPhone: ownPhone})
	require.NoError(t, err)
	assert.Equal(t, core.StepCode, st.Step, "an hour later")
}

// A code refused before WhatsApp was asked (the account is linked already) is given back; one WhatsApp refused is
// not.
func TestSetupGivesBackCodesNeverAsked(t *testing.T) {
	w := newWorld(t)
	a := w.mgr.Account(acc, sub)
	a.SetErr(fake.MethodStartPairing, account.ErrAlreadyPaired)
	for range 2 * core.DefaultPairingsPerHour {
		assert.Equal(t, unlinked(""), w.put(map[string]string{core.FieldPhone: ownPhone}))
	}
	a.SetErr(fake.MethodStartPairing, account.ErrRateLimited)
	for range core.DefaultPairingsPerHour {
		assert.Equal(t, unlinked(core.SetupRateLimited), w.put(map[string]string{core.FieldPhone: ownPhone}))
	}
	assert.Equal(t, unlinked(core.SetupTooManyCodes), w.put(map[string]string{core.FieldPhone: ownPhone}))
}

// failingCount is a Store whose pairing count cannot be read, as a database that does not answer.
type failingCount struct{ *core.Memory }

func (failingCount) TakePairing(context.Context, string, string, time.Time, int) (bool, error) {
	return false, errors.New("MARKER " + ownPhone)
}

func TestSetupCountFails(t *testing.T) {
	w := newWorldWith(t, failingCount{core.NewMemory()}, nil)
	assert.Equal(t, unlinked(core.SetupUnavailable), w.put(map[string]string{core.FieldPhone: ownPhone}))
	w.noAccount()
	assert.NotContains(t, w.logs.String(), "MARKER")
}

// ctxManager records whether the context of each Forget had ended.
type ctxManager struct {
	*fake.Manager
	ended []bool
}

func (m *ctxManager) Forget(ctx context.Context, acc, sub string) error {
	m.ended = append(m.ended, ctx.Err() != nil)
	return m.Manager.Forget(ctx, acc, sub)
}

// SR-W-L3: a sign-out or a delete whose request ended early still runs: the Manager gets a context that has not
// ended (and bounds it itself).
func TestSR11SignOutOutlivesItsRequest(t *testing.T) {
	var m *ctxManager
	w := newWorldWith(t, core.NewMemory(), func(c *core.Config) {
		m = &ctxManager{Manager: c.Manager.(*fake.Manager)}
		c.Manager = m
	})
	a := w.account()
	ctx, cancel := context.WithCancel(w.ctx())
	cancel()
	_, err := w.svc.PutSetup(ctx, w.c, map[string]string{core.FieldPhone: ""})
	require.NoError(t, err)
	require.NoError(t, w.svc.DeletePerson(ctx, acc, sub))
	require.NoError(t, w.svc.DeleteAccount(ctx, acc))
	assert.Equal(t, []bool{false, false}, m.ended, "the sign-out and the delete (DeleteAccount had nobody left)")
	assert.Equal(t, 1, a.Logouts())
}

// D1: the apps' "Check" is a GET now, so a GET answers everything an empty PUT did, in every state, the expired
// code included.
func TestSetupGetIsTheEmptyPut(t *testing.T) {
	same := func(w *world, what string) {
		t.Helper()
		got := w.get()
		assert.Equal(t, got, w.put(map[string]string{}), what)
		assert.Equal(t, got, w.put(nil), what)
	}
	w := newWorld(t)
	same(w, "never linked")
	w.put(map[string]string{core.FieldPhone: ownPhone})
	same(w, "a code shown")
	w.clock.add(fake.PairingTTL)
	require.Equal(t, core.SetupCodeExpired, w.get().Error)
	same(w, "the code expired")
	for _, st := range []account.Status{{State: account.StateConnecting}, {State: account.StateConnected},
		{State: account.StateLoggedOut}, {State: account.StateBanned}, {State: account.StateOutdated},
		{State: account.StateError}} {
		w := newWorld(t)
		w.mgr.Account(acc, sub).SetStatus(st)
		same(w, string(st.State))
	}
	w = newWorld(t)
	w.account()
	w.mgr.SetGetErr(account.ErrUnavailable)
	same(w, "the worker cannot be reached")
}
