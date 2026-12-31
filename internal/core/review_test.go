package core_test

// Tests of the security review's core findings that F4 owns (the pre-release security review: I4).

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
