package core_test

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

// manifest is the repository's hub-module.yaml.
func manifest(t *testing.T) contract.Manifest {
	t.Helper()
	data, err := os.ReadFile("../../" + contract.ManifestFile)
	require.NoError(t, err)
	m, err := contract.Parse(data)
	require.NoError(t, err)
	require.Empty(t, contract.Validate(m))
	return m
}

// tab is the person's document in lang, checked as the hub checks it.
func (w *world) tab(lang string) contract.TabDocument {
	w.t.Helper()
	doc := w.svc.Tab(w.ctx(), w.c, lang)
	raw, err := json.Marshal(doc)
	require.NoError(w.t, err)
	parsed, err := contract.ParseTabDocument(raw)
	require.NoError(w.t, err, string(raw))
	require.NoError(w.t, contract.CheckTabForms(parsed, manifest(w.t).Forms))
	return parsed
}

// page is the page of the person's row, checked as the hub checks it.
func (w *world) page(lang string) contract.TabPage {
	w.t.Helper()
	p, err := w.svc.Page(w.ctx(), w.c, lang, core.SectionID, core.RowID)
	require.NoError(w.t, err)
	raw, err := json.Marshal(p)
	require.NoError(w.t, err)
	parsed, err := contract.ParseTabPage(raw)
	require.NoError(w.t, err, string(raw))
	require.NoError(w.t, contract.CheckTabPageForms(parsed, manifest(w.t).Forms))
	return parsed
}

func row(t *testing.T, doc contract.TabDocument) contract.TabRow {
	t.Helper()
	require.Len(t, doc.Sections, 1)
	require.Len(t, doc.Sections[0].Rows, 1)
	return doc.Sections[0].Rows[0]
}

func actionIDs(as []contract.TabAction) []string {
	var out []string
	for _, a := range as {
		out = append(out, a.ID)
	}
	return out
}

var opener = contract.TabActionRequest{Section: core.SectionID, Row: core.RowID, Action: "connect"}

func (w *world) pair(phone string) (contract.TabActionResult, error) {
	return w.svc.FormSubmit(w.ctx(), w.c, "en", core.FormPair, contract.FormRequest{
		Values: map[string]string{core.FieldPhone: phone}, Section: opener.Section, Row: opener.Row,
		Action: opener.Action})
}

func TestTabInEveryState(t *testing.T) {
	ban := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		setup   func(w *world)
		title   string
		actions []string
		blocks  []string
	}{
		{"never connected", func(*world) {}, "Not connected", []string{"connect"}, []string{"text", "steps"}},
		{"pairing", func(w *world) {
			_, err := w.pair("+447700900222")
			require.NoError(w.t, err)
		}, "Type the code on your phone", []string{"connect", "disconnect"}, []string{"qr", "steps", "facts"}},
		{"connecting", func(w *world) { w.account().SetStatus(account.Status{State: account.StateConnecting}) },
			"Connecting…", []string{"disconnect"}, []string{"facts", "text"}},
		{"connected", func(w *world) { w.account() }, "Connected", []string{"disconnect"}, []string{"facts", "text"}},
		{"logged out", func(w *world) { w.account().SetStatus(account.Status{State: account.StateLoggedOut}) },
			"Unlinked", []string{"connect", "disconnect"}, []string{"text", "steps"}},
		{"banned", func(w *world) {
			w.account().SetStatus(account.Status{State: account.StateBanned, BanExpires: ban})
		}, "Restricted by WhatsApp", []string{"disconnect"}, []string{"facts", "text"}},
		{"outdated", func(w *world) { w.account().SetStatus(account.Status{State: account.StateOutdated}) },
			"Needs an update", []string{"disconnect"}, []string{"facts", "text"}},
		{"error", func(w *world) {
			w.account().SetStatus(account.Status{State: account.StateError, Detail: "crash_loop"})
		}, "Not working", []string{"disconnect"}, []string{"facts", "text"}},
		{"worker down", func(w *world) { w.account(); w.mgr.SetGetErr(account.ErrUnavailable) }, "Not reachable",
			[]string{"disconnect"}, []string{"text"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t)
			tc.setup(w)
			r := row(t, w.tab("en"))
			assert.Equal(t, tc.title, r.Title)
			assert.Equal(t, tc.actions, actionIDs(r.Actions))
			assert.True(t, r.Page)
			p := w.page("en")
			var blocks []string
			for _, b := range p.Blocks {
				blocks = append(blocks, b.Type)
			}
			assert.Equal(t, tc.blocks, blocks)
			assert.Equal(t, tc.actions, actionIDs(p.Actions))
			ru := row(t, w.tab("ru-RU"))
			assert.NotEqual(t, r.Title, ru.Title, "Russian")
			w.page("ru")
			if tc.name == "banned" {
				assert.Contains(t, r.Subtitle, "2026-12-31 10:00")
			}
		})
	}
}

func TestPairing(t *testing.T) {
	w := newWorld(t)
	st, err := w.svc.Form(w.ctx(), w.c, "en", core.FormPair, opener)
	require.NoError(t, err)
	assert.Equal(t, contract.FormState{}, st)
	assert.Empty(t, w.mgr.Forgotten())
	_, found, _ := w.mgr.Peek(w.ctx(), acc, sub)
	assert.False(t, found, "looking makes no account")

	res, err := w.pair(" +44 (7700) 900-222 ")
	require.NoError(t, err)
	a := w.mgr.Account(acc, sub)
	assert.Equal(t, "+447700900222", a.PairedPhone())
	s, _ := a.Status(w.ctx())
	code := s.Pairing.Code
	assert.Contains(t, res.Toast, code)
	require.NotNil(t, res.Document)
	att := res.Document.Attention
	require.NotNil(t, att)
	assert.Contains(t, att.Title, code)
	assert.Contains(t, att.Subtitle, "Link with phone number instead")
	assert.Equal(t, code, att.Action.Copy)
	assert.Equal(t, 15, res.Document.RefreshAfter)
	r := row(t, w.tab("en"))
	assert.Equal(t, code, r.Detail)
	p := w.page("en")
	assert.Equal(t, code, p.Blocks[0].Caption, "the code as a QR block's caption")
	assert.Contains(t, strings.Join(p.Blocks[1].Steps, " "), "Linked devices")
	assert.Contains(t, strings.Join(w.page("ru").Blocks[1].Steps, " "), "Связать по номеру телефона")

	require.True(t, a.CompletePairing())
	r = row(t, w.tab("en"))
	assert.Equal(t, "Connected", r.Title)
	assert.Contains(t, r.Subtitle, "history is still arriving")
	assert.Contains(t, r.Subtitle, "Sending opens 2026-12-31 12:00")
	assert.Nil(t, w.tab("en").Attention)
	_, err = w.svc.Form(w.ctx(), w.c, "en", core.FormPair, opener)
	assertFormRefusal(t, err, http.StatusConflict, "not_offered", "")
}

func TestThePairingCodeExpires(t *testing.T) {
	w := newWorld(t)
	_, err := w.pair("+447700900222")
	require.NoError(t, err)
	w.clock.add(fake.PairingTTL)
	r := row(t, w.tab("en"))
	assert.Equal(t, "Not connected", r.Title)
	assert.Nil(t, w.tab("en").Attention)
}

func assertFormRefusal(t *testing.T, err error, status int, code, field string) {
	t.Helper()
	var r *core.FormRefusal
	require.ErrorAs(t, err, &r)
	assert.Equal(t, status, r.Status)
	assert.Equal(t, code, r.Code, r.Message)
	assert.Equal(t, field, r.Field)
	assert.NotEmpty(t, r.Message)
}

func TestPairingRefusals(t *testing.T) {
	w := newWorld(t)
	for raw, code := range map[string]string{"": "required", "7700900222": "invalid_phone",
		"+44 7700 abc": "invalid_phone", "+123": "invalid_phone", "+00447700900222": "invalid_phone",
		"++447700900222": "invalid_phone"} {
		_, err := w.pair(raw)
		field := core.FieldPhone
		assertFormRefusal(t, err, http.StatusBadRequest, code, field)
	}
	_, err := w.svc.FormSubmit(w.ctx(), w.c, "en", core.FormPair, contract.FormRequest{
		Values: map[string]string{"other": "x"}, Section: opener.Section, Row: opener.Row, Action: opener.Action})
	assertFormRefusal(t, err, http.StatusBadRequest, "invalid", "")
	_, err = w.svc.Form(w.ctx(), w.c, "en", "other", opener)
	assertFormRefusal(t, err, http.StatusNotFound, "gone", "")
	_, err = w.svc.Form(w.ctx(), w.c, "en", core.FormPair, contract.TabActionRequest{Action: "conformance"})
	assertFormRefusal(t, err, http.StatusConflict, "not_offered", "")
	_, err = w.svc.Form(w.ctx(), w.c, "en", core.FormPair, contract.TabActionRequest{Section: "x", Row: "y",
		Action: "connect"})
	assertFormRefusal(t, err, http.StatusNotFound, "gone", "")
	_, err = w.pair("00447700900222")
	require.NoError(t, err, "00 for the plus")
	assert.Equal(t, "+447700900222", w.mgr.Account(acc, sub).PairedPhone())
}

func TestPairingIsLimited(t *testing.T) {
	w := newWorld(t)
	for range core.DefaultPairingsPerHour {
		_, err := w.pair("+447700900222")
		require.NoError(t, err)
	}
	_, err := w.pair("+447700900222")
	assertFormRefusal(t, err, http.StatusTooManyRequests, "too_many_codes", "")
	assert.Equal(t, core.DefaultPairingsPerHour, w.mgr.Account(acc, sub).Pairings())
	w.clock.add(time.Hour)
	_, err = w.pair("+447700900222")
	require.NoError(t, err)
}

func TestPairingWorkerErrors(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
		field  string
	}{
		{account.ErrInvalidPhone, http.StatusBadRequest, "invalid_phone", core.FieldPhone},
		{account.ErrAlreadyPaired, http.StatusConflict, "already_paired", ""},
		{account.ErrBanned, http.StatusConflict, "banned", ""},
		{account.ErrOutdated, http.StatusConflict, "outdated", ""},
		{account.ErrRateLimited, http.StatusTooManyRequests, "rate_limited", ""},
		{account.ErrUnavailable, http.StatusServiceUnavailable, "unavailable", ""},
		{assertErr("MARKER +447700900222"), http.StatusServiceUnavailable, "failed", ""},
	} {
		t.Run(tc.code, func(t *testing.T) {
			w := newWorld(t)
			w.mgr.Account(acc, sub).SetErr(fake.MethodStartPairing, tc.err)
			_, err := w.pair("+447700900222")
			assertFormRefusal(t, err, tc.status, tc.code, tc.field)
			assert.NotContains(t, w.logs.String(), "MARKER")
		})
	}
	w := newWorld(t)
	w.mgr.SetGetErr(account.ErrUnavailable)
	_, err := w.pair("+447700900222")
	var r *core.FormRefusal
	require.ErrorAs(t, err, &r)
}

type assertErr string

func (e assertErr) Error() string { return string(e) }

func TestTabActions(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "hi"})

	for _, tc := range []struct {
		req    contract.TabActionRequest
		status int
		code   string
	}{
		{contract.TabActionRequest{Section: "x", Row: core.RowID, Action: "disconnect"}, http.StatusNotFound, "gone"},
		{contract.TabActionRequest{Action: "disconnect"}, http.StatusNotFound, "gone"},
		{contract.TabActionRequest{Section: core.SectionID, Row: core.RowID, Action: "connect"}, http.StatusConflict,
			"not_offered"},
		{contract.TabActionRequest{Section: core.SectionID, Row: core.RowID, Action: "nuke"}, http.StatusConflict,
			"not_offered"},
	} {
		_, err := w.svc.TabAction(w.ctx(), w.c, "en", tc.req)
		var r *core.TabRefusal
		require.ErrorAs(t, err, &r)
		assert.Equal(t, tc.status, r.Status)
		assert.Equal(t, tc.code, r.Code)
	}
	assert.Empty(t, w.mgr.Forgotten())

	res, err := w.svc.TabAction(w.ctx(), w.c, "en", contract.TabActionRequest{Section: core.SectionID,
		Row: core.RowID, Action: "disconnect"})
	require.NoError(t, err)
	assert.Equal(t, "WhatsApp disconnected", res.Toast)
	assert.Equal(t, "Not connected", row(t, *res.Document).Title)
	assert.Equal(t, []string{acc + "/" + sub}, w.mgr.Forgotten())
	assert.Equal(t, 1, a.Logouts())
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "no_draft") // drafts go with the disconnect

	// A posted connect (an app that predates forms) is told to update.
	w2 := newWorld(t)
	_, err = w2.svc.TabAction(w2.ctx(), w2.c, "en", opener)
	var r *core.TabRefusal
	require.ErrorAs(t, err, &r)
	assert.Equal(t, "update_app", r.Code)

	_, err = w2.svc.Page(w2.ctx(), w2.c, "en", core.SectionID, "other")
	require.ErrorAs(t, err, &r)
	assert.Equal(t, http.StatusNotFound, r.Status)
	assert.Equal(t, "gone", r.Code)
}

func TestHubStatus(t *testing.T) {
	w := newWorld(t)
	assert.Equal(t, contract.Status{Healthy: true, Detail: "not_paired"}, w.svc.Status(w.ctx(), w.c))
	_, found, _ := w.mgr.Peek(w.ctx(), acc, sub)
	assert.False(t, found, "the status makes no account")
	a := w.account()
	assert.Equal(t, contract.Status{Configured: true, Healthy: true}, w.svc.Status(w.ctx(), w.c))
	a.SetStatus(account.Status{State: account.StateBanned})
	assert.Equal(t, contract.Status{Configured: true, Detail: "banned"}, w.svc.Status(w.ctx(), w.c))
	w.mgr.SetGetErr(account.ErrUnavailable)
	assert.Equal(t, contract.Status{Configured: true, Detail: "unavailable"}, w.svc.Status(w.ctx(), w.c))
}

func TestPageFactsCountTheSends(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "hi"})
	_, err := w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
	p := w.page("en")
	facts := map[string]string{}
	for _, f := range p.Blocks[0].Facts {
		facts[f.Label] = f.Value
	}
	assert.Equal(t, "1 of 100", facts["Sent in 24 hours"])
	assert.Equal(t, "on", facts["Sending"])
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
	_, found, _ := w.mgr.Peek(w.ctx(), acc, sub)
	assert.False(t, found)

	require.NoError(t, w.svc.DeleteAccount(w.ctx(), acc))
	assert.Equal(t, 1, b.Logouts())
	assert.Zero(t, other.Logouts(), "another family is untouched")
	_, found, _ = w.mgr.Peek(w.ctx(), "acc_other", sub)
	assert.True(t, found)
}
