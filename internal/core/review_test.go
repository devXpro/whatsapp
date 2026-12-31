package core_test

// Tests of the security review's core findings that F4 owns (the pre-release security review: I4, I5).

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/core"
)

// SR-I4: a contact's security-code change shows in whatsapp_read's head and in a draft to them.
func TestSecurityCodeChangeIsShown(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	changed := w.clock.now().Add(-time.Hour)
	a.AddChat(account.Chat{Ref: alice, Kind: account.KindPerson, Name: "Alice", Phone: "+447700900222",
		IdentityChanged: changed})
	out, err := w.svc.Read(w.ctx(), w.c, alice, "", 0)
	require.NoError(t, err)
	assert.Contains(t, out, `"security_code":"The contact's security code changed at 2026-12-30 11:00`)
	draft, _ := w.prepare(core.Draft{Chat: alice, Text: "hi"})
	assert.Contains(t, draft, "Warning: The contact's security code changed at 2026-12-30 11:00")

	out, err = w.svc.Read(w.ctx(), w.c, bob, "", 0)
	require.NoError(t, err)
	assert.NotContains(t, out, "security_code")
	draft, _ = w.prepare(core.Draft{Chat: bob, Text: "hi"})
	assert.NotContains(t, draft, "security code")
}

// SR-I5: the tab's page names the linked number's last digits, so a link of a number not the person's stands out.
func TestPageShowsTheLinkedNumbersTail(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	st, err := a.Status(w.ctx())
	require.NoError(t, err)
	facts := func(lang string) map[string]string {
		out := map[string]string{}
		for _, f := range w.page(lang).Blocks[0].Facts {
			out[f.Label] = f.Value
		}
		return out
	}
	assert.NotContains(t, facts("en"), "Number", "no tail, no fact")
	st.PhoneTail = "123"
	a.SetStatus(st)
	assert.Equal(t, "ends in 123", facts("en")["Number"])
	assert.Equal(t, "заканчивается на 123", facts("ru")["Номер"])
	st.PhoneTail = "1<b>"
	a.SetStatus(st)
	assert.NotContains(t, facts("en"), "Number", "only digits are shown")
}
