package core_test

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

const ownPhone = "+447700900222"

// put is a setup PUT of the person, which must be taken.
func (w *world) put(values map[string]string) contract.SetupState {
	w.t.Helper()
	st, err := w.svc.PutSetup(w.ctx(), w.c, values)
	require.NoError(w.t, err)
	return w.checked(st)
}

// get is the person's setup.
func (w *world) get() contract.SetupState {
	w.t.Helper()
	return w.checked(w.svc.Setup(w.ctx(), w.c))
}

// checked holds st to the contract's rules the hub checks: every key in fields, a code only for the step "code" and
// one the hub shows.
func (w *world) checked(st contract.SetupState) contract.SetupState {
	w.t.Helper()
	assert.Equal(w.t, []string{core.FieldCode, core.FieldPhone}, sortedKeys(st.Fields))
	assert.Contains(w.t, []string{core.StepPhone, core.StepCode}, st.Step)
	if st.Step != core.StepCode {
		assert.Empty(w.t, st.Codes)
	}
	for k, c := range st.Codes {
		assert.Equal(w.t, core.FieldCode, k)
		assert.True(w.t, contract.ValidSetupCode(c), c)
	}
	if st.Error != "" {
		assert.Contains(w.t, core.SetupErrors, st.Error)
	}
	return st
}

func sortedKeys(m map[string]bool) []string {
	var out []string
	for _, k := range []string{core.FieldCode, core.FieldPhone} {
		if _, ok := m[k]; ok {
			out = append(out, k)
		}
	}
	if len(out) != len(m) {
		return nil
	}
	return out
}

// unlinked is the step "phone" of a person who is not linked, with error code errCode.
func unlinked(errCode string) contract.SetupState {
	return contract.SetupState{Fields: map[string]bool{core.FieldPhone: false, core.FieldCode: false},
		Step: core.StepPhone, Error: errCode}
}

// linked is the setup of a person whose device is linked.
func linked(errCode string) contract.SetupState {
	return contract.SetupState{Fields: map[string]bool{core.FieldPhone: true, core.FieldCode: false},
		Configured: true, Step: core.StepPhone, Error: errCode}
}

// showing is the step "code" with code (shown, never "set").
func showing(code string) contract.SetupState {
	return contract.SetupState{Fields: map[string]bool{core.FieldPhone: true, core.FieldCode: false},
		Step: core.StepCode, Codes: map[string]string{core.FieldCode: code}}
}

func (w *world) noAccount() {
	w.t.Helper()
	_, found, err := w.mgr.Peek(w.ctx(), acc, sub)
	require.NoError(w.t, err)
	assert.False(w.t, found, "no account was made")
}

func TestSetupLinksByCode(t *testing.T) {
	w := newWorld(t)
	assert.Equal(t, unlinked(""), w.get())
	assert.Equal(t, unlinked(""), w.put(map[string]string{}), "an empty PUT re-reads")
	assert.Equal(t, unlinked(""), w.put(nil))
	w.noAccount()
	assert.Equal(t, contract.Status{}, w.svc.Status(w.ctx(), w.c), "no detail: the hub says it needs setup")

	st := w.put(map[string]string{core.FieldPhone: " +44 (7700) 900-222 "})
	a := w.mgr.Account(acc, sub)
	assert.Equal(t, ownPhone, a.PairedPhone(), "the number goes on in international form")
	pending, err := a.Status(w.ctx())
	require.NoError(t, err)
	code := pending.Pairing.Code
	assert.Equal(t, showing(code), st)
	assert.Equal(t, showing(code), w.get(), "the apps read it again while the code is shown")
	assert.Equal(t, showing(code), w.put(map[string]string{}), "Check")
	assert.Equal(t, contract.Status{}, w.svc.Status(w.ctx(), w.c), "never the code, nor a state code")

	// A number sent again from a stale screen asks no second code.
	assert.Equal(t, showing(code), w.put(map[string]string{core.FieldPhone: "+447700900444"}))
	assert.Equal(t, 1, a.Pairings())
	assert.Equal(t, ownPhone, a.PairedPhone())

	require.True(t, a.CompletePairing())
	assert.Equal(t, linked(""), w.get())
	assert.Equal(t, linked(""), w.put(map[string]string{}))
	assert.Equal(t, contract.Status{Configured: true, Healthy: true}, w.svc.Status(w.ctx(), w.c))
	assert.Equal(t, linked(""), w.put(map[string]string{core.FieldPhone: ownPhone}), "linked: nothing to ask")
	assert.Equal(t, 1, a.Pairings())

	logs := w.logs.String()
	assert.Contains(t, logs, "a pairing code was asked for")
	for _, m := range []string{code, ownPhone, "447700900222", "7700"} {
		assert.NotContains(t, logs, m)
	}
}

func TestSetupCodeExpires(t *testing.T) {
	w := newWorld(t)
	first := w.put(map[string]string{core.FieldPhone: ownPhone}).Codes[core.FieldCode]
	require.NotEmpty(t, first)
	w.clock.add(fake.PairingTTL - time.Second)
	assert.Equal(t, showing(first), w.get())
	w.clock.add(time.Second)
	assert.Equal(t, unlinked(core.SetupCodeExpired), w.get())
	assert.Equal(t, unlinked(core.SetupCodeExpired), w.put(map[string]string{}), "Check says it too")

	second := w.put(map[string]string{core.FieldPhone: ownPhone})
	assert.Equal(t, core.StepCode, second.Step)
	assert.NotEqual(t, first, second.Codes[core.FieldCode], "a new code")
	assert.Empty(t, second.Error)

	// An expired code stays said until the sweep forgets the person (an hour after the last code).
	w.clock.add(fake.PairingTTL)
	assert.Equal(t, unlinked(core.SetupCodeExpired), w.get())
	w.clock.add(time.Hour)
	w.svc.Sweep()
	assert.Equal(t, unlinked(""), w.get())
}

func TestSetupRefusesTheNumber(t *testing.T) {
	w := newWorld(t)
	for _, raw := range []string{" ", "7700900222", "+44 7700 abc", "+123", "+00447700900222", "++447700900222",
		"+1234567890123456"} {
		assert.Equal(t, unlinked(core.SetupInvalidPhone), w.put(map[string]string{core.FieldPhone: raw}), raw)
	}
	w.noAccount()
	w.put(map[string]string{core.FieldPhone: "0044 7700 900 222"})
	assert.Equal(t, ownPhone, w.mgr.Account(acc, sub).PairedPhone(), "00 for the plus")
	w.put(map[string]string{core.FieldPhone: ""})
	w.put(map[string]string{core.FieldPhone: "+44\u00a07700.900.222"})
	assert.Equal(t, ownPhone, w.mgr.Account(acc, sub).PairedPhone(), "a no-break space and dots")
}

func TestSetupRefusesOtherKeys(t *testing.T) {
	w := newWorld(t)
	for _, values := range []map[string]string{{core.FieldCode: "ABCD-EFGH"}, {"other": "x"},
		{core.FieldPhone: ownPhone, core.FieldCode: ""}} {
		_, err := w.svc.PutSetup(w.ctx(), w.c, values)
		var r *core.SetupRefusal
		require.ErrorAs(t, err, &r, values)
		assert.NotEmpty(t, r.Message)
	}
	w.noAccount()
	assert.Empty(t, w.mgr.Forgotten())
}

func TestSetupCodesAreCapped(t *testing.T) {
	w := newWorld(t)
	for range core.DefaultPairingsPerHour {
		require.Equal(t, core.StepCode, w.put(map[string]string{core.FieldPhone: ownPhone}).Step)
		w.put(map[string]string{core.FieldPhone: ""}) // start over
	}
	assert.Equal(t, unlinked(core.SetupTooManyCodes), w.put(map[string]string{core.FieldPhone: ownPhone}),
		"starting over does not reset the cap")
	w.clock.add(time.Hour)
	assert.Equal(t, core.StepCode, w.put(map[string]string{core.FieldPhone: ownPhone}).Step)
}

func TestSetupPairingErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want contract.SetupState
	}{
		{account.ErrInvalidPhone, unlinked(core.SetupInvalidPhone)},
		{account.ErrBanned, unlinked(core.SetupBanned)},
		{account.ErrOutdated, unlinked(core.SetupOutdated)},
		{account.ErrRateLimited, unlinked(core.SetupRateLimited)},
		{account.ErrUnavailable, unlinked(core.SetupUnavailable)},
		{context.DeadlineExceeded, unlinked(core.SetupUnavailable)},
		{account.ErrAlreadyPaired, unlinked("")}, // the setup as it is: here, still not linked
		{assertErr("MARKER " + ownPhone), unlinked(core.SetupFailed)},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			w := newWorld(t)
			w.mgr.Account(acc, sub).SetErr(fake.MethodStartPairing, tc.err)
			assert.Equal(t, tc.want, w.put(map[string]string{core.FieldPhone: ownPhone}))
			assert.NotContains(t, w.logs.String(), "MARKER")
			assert.NotContains(t, w.logs.String(), ownPhone)
		})
	}

	// No worker for the person: the code cannot be asked for.
	w := newWorld(t)
	w.mgr.SetGetErr(account.ErrUnavailable)
	assert.Equal(t, linked(core.SetupUnavailable), w.put(map[string]string{core.FieldPhone: ownPhone}),
		"perhaps linked: the person can still sign out")
}

type assertErr string

func (e assertErr) Error() string { return string(e) }

func TestSetupDisconnects(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "hi"})
	assert.Equal(t, linked(""), w.get())

	assert.Equal(t, unlinked(""), w.put(map[string]string{core.FieldPhone: ""}))
	assert.Equal(t, []string{acc + "/" + sub}, w.mgr.Forgotten())
	assert.Equal(t, 1, a.Logouts())
	w.noAccount()
	_, err := w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "no_draft") // drafts go with the disconnect
	assert.Equal(t, unlinked(""), w.put(map[string]string{core.FieldPhone: ""}), "twice")
	assert.Contains(t, w.logs.String(), "a person disconnected their WhatsApp")

	// Starting over at the step "code": the pending code goes, and no "expired" follows.
	code := w.put(map[string]string{core.FieldPhone: ownPhone}).Codes[core.FieldCode]
	require.NotEmpty(t, code)
	assert.Equal(t, unlinked(""), w.put(map[string]string{core.FieldPhone: ""}))
	w.clock.add(fake.PairingTTL)
	assert.Equal(t, unlinked(""), w.get())
}

// failingForget is a Manager whose Forget fails, as a supervisor that cannot reach the worker's store.
type failingForget struct{ *fake.Manager }

func (failingForget) Forget(context.Context, string, string) error {
	return errors.New("MARKER " + ownPhone)
}

func TestSetupDisconnectFails(t *testing.T) {
	w := newWorldWith(t, core.NewMemory(), func(c *core.Config) {
		c.Manager = failingForget{c.Manager.(*fake.Manager)}
	})
	w.account()
	assert.Equal(t, linked(core.SetupUnavailable), w.put(map[string]string{core.FieldPhone: ""}),
		"still linked: never configured false while the device may be linked")
	assert.NotContains(t, w.logs.String(), "MARKER")
}

func TestSetupInEveryState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		state  account.Status
		want   contract.SetupState
		status contract.Status
		pairs  bool // a number at this point asks for a code
	}{
		{"connecting", account.Status{State: account.StateConnecting}, linked(""),
			contract.Status{Configured: true, Healthy: true, Detail: core.DetailConnecting}, false},
		{"syncing", account.Status{State: account.StateConnected, Syncing: true}, linked(""),
			contract.Status{Configured: true, Healthy: true}, false},
		// Logged out: configured, so the apps offer the sign-out that erases the ended link's chats.
		{"logged out", account.Status{State: account.StateLoggedOut, Detail: "phone"}, linked(core.SetupLoggedOut),
			contract.Status{Detail: core.DetailLoggedOut}, true},
		{"banned", account.Status{State: account.StateBanned}, linked(""),
			contract.Status{Configured: true, Detail: core.DetailBanned}, false},
		{"outdated", account.Status{State: account.StateOutdated}, linked(""),
			contract.Status{Configured: true, Detail: core.DetailOutdated}, false},
		{"error", account.Status{State: account.StateError, Detail: "crash_loop"}, linked(""),
			contract.Status{Configured: true, Detail: core.DetailTrouble}, false},
		{"a code the hub cannot show", account.Status{State: account.StatePairing,
			Pairing: &account.Pairing{Code: "abcd efgh", Expires: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}},
			unlinked(core.SetupFailed), contract.Status{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t)
			a := w.mgr.Account(acc, sub)
			a.SetStatus(tc.state)
			assert.Equal(t, tc.want, w.get())
			assert.Equal(t, tc.status, w.svc.Status(w.ctx(), w.c))
			st := w.put(map[string]string{core.FieldPhone: ownPhone})
			if tc.pairs {
				assert.Equal(t, core.StepCode, st.Step)
				assert.Equal(t, 1, a.Pairings())
			} else {
				assert.Equal(t, tc.want, st)
				assert.Zero(t, a.Pairings())
			}
			assert.NotContains(t, w.logs.String(), "abcd")
		})
	}

	// The worker cannot be reached: perhaps linked, so configured, and the setup says why.
	w := newWorld(t)
	w.account()
	w.mgr.SetGetErr(account.ErrUnavailable)
	assert.Equal(t, linked(core.SetupUnavailable), w.get())
	assert.Equal(t, contract.Status{Configured: true, Detail: core.DetailUnavailable}, w.svc.Status(w.ctx(), w.c))
	// Its status cannot be read.
	w = newWorld(t)
	w.account().SetErr(fake.MethodStatus, account.ErrUnavailable)
	assert.Equal(t, linked(core.SetupUnavailable), w.get())
}

func TestSetupIsPerPerson(t *testing.T) {
	w := newWorld(t)
	code := w.put(map[string]string{core.FieldPhone: ownPhone}).Codes[core.FieldCode]
	other := core.Caller{Acc: acc, Sub: "per_b"}
	assert.Equal(t, unlinked(""), w.svc.Setup(w.ctx(), other), "another person sees no code")
	elsewhere := core.Caller{Acc: "acc_other", Sub: sub}
	assert.Equal(t, unlinked(""), w.svc.Setup(w.ctx(), elsewhere), "nor the same person id in another family")
	st, err := w.svc.PutSetup(w.ctx(), other, map[string]string{core.FieldPhone: ""})
	require.NoError(t, err)
	assert.Equal(t, unlinked(""), st)
	assert.Equal(t, showing(code), w.get(), "their sign-out leaves this person's code")
}

func TestDeletes(t *testing.T) {
	w := newWorld(t)
	w.family(w.account())
	b := w.mgr.Account(acc, "per_b")
	other := w.mgr.Account("acc_other", sub)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "hi"})
	_, err := w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)

	require.NoError(t, w.svc.DeletePerson(w.ctx(), acc, sub))
	require.NoError(t, w.svc.DeletePerson(w.ctx(), acc, sub), "twice")
	require.NoError(t, w.svc.DeletePerson(w.ctx(), acc, "never_seen"))
	n, _ := w.st.Sends(w.ctx(), acc, sub, time.Time{})
	assert.Zero(t, n)
	w.noAccount()

	require.NoError(t, w.svc.DeleteAccount(w.ctx(), acc))
	assert.Equal(t, 1, b.Logouts())
	assert.Zero(t, other.Logouts(), "another family is untouched")
	_, found, _ := w.mgr.Peek(w.ctx(), "acc_other", sub)
	assert.True(t, found)
}
