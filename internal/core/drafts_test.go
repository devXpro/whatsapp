package core_test

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

// sendArgs reads the send arguments at the end of a draft's answer.
func sendArgs(t *testing.T, draft string) core.Confirm {
	t.Helper()
	i := strings.LastIndex(draft, "\n")
	require.Positive(t, i, draft)
	var c core.Confirm
	dec := json.NewDecoder(strings.NewReader(draft[i+1:]))
	dec.DisallowUnknownFields()
	require.NoError(t, dec.Decode(&c), draft)
	return c
}

func (w *world) prepare(d core.Draft) (string, core.Confirm) {
	w.t.Helper()
	out, err := w.svc.Prepare(w.ctx(), w.c, d)
	require.NoError(w.t, err)
	return out, sendArgs(w.t, out)
}

func TestPrepareAndSend(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	out, args := w.prepare(core.Draft{Chat: alice, Text: "See you at 7"})
	assert.Contains(t, out, "Draft "+args.Draft+", not sent.")
	assert.Contains(t, out, "To: Alice (+447700900222) (person, "+alice+")", "the name and the number")
	assert.Contains(t, out, "expires in 30 minutes")
	assert.Equal(t, core.Confirm{Draft: args.Draft, Chat: alice, To: "Alice (+447700900222)", Text: "See you at 7"}, args)
	assert.Empty(t, a.Sent(), "prepare sends nothing")

	res, err := w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
	assert.Contains(t, res, "Sent to Alice (+447700900222)")
	require.Equal(t, []account.SendRequest{{Key: args.Draft, Chat: alice, Text: "See you at 7"}}, a.Sent())
	n, err := w.st.Sends(w.ctx(), acc, sub, time.Time{})
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

func TestPrepareIntoAGroup(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	out, args := w.prepare(core.Draft{Chat: team, Text: "hello team"})
	assert.Contains(t, out, "To: Team (group) (group, "+team+")")
	assert.Equal(t, "Team (group)", args.To)
	_, err := w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err, "a group the person is in, without own messages")
	require.Len(t, a.Sent(), 1)
}

func TestTheRecipientRule(t *testing.T) {
	w := newWorld(t)
	w.family(w.account())
	_, err := w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: fresh, Text: "hi"})
	assert.Contains(t, refused(t, err, "not_sendable"), "never starts a new chat")
	_, err = w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: club, Text: "hi"})
	assert.Contains(t, refused(t, err, "not_sendable"), "not a member")
	_, err = w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: "48999@s.whatsapp.net", Text: "hi"})
	refused(t, err, "not_found")
}

// TestSendTakesTheRecipientFromTheDraft: a chat that stops taking messages between the draft and the send gets
// nothing, and the send never goes to a chat of the call.
func TestSendTakesTheRecipientFromTheDraft(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, args := w.prepare(core.Draft{Chat: team, Text: "hello"})
	a.AddChat(account.Chat{Ref: team, Kind: account.KindGroup, Name: "Team"}) // they left the group
	_, err := w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "not_sendable")
	assert.Empty(t, a.Sent())
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "no_draft") // dropped: it will not go there
	n, _ := w.st.Sends(w.ctx(), acc, sub, time.Time{})
	assert.Zero(t, n)
}

func TestMismatch(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "See you at 7", ReplyTo: "A1"})
	for name, change := range map[string]func(*core.Confirm){
		"chat":     func(c *core.Confirm) { c.Chat = bob },
		"to":       func(c *core.Confirm) { c.To = "Bob (+447700900444)" },
		"text":     func(c *core.Confirm) { c.Text = "See you at 8" },
		"reply_to": func(c *core.Confirm) { c.ReplyTo = "" },
		"space":    func(c *core.Confirm) { c.Text += " " },
	} {
		in := args
		change(&in)
		_, err := w.svc.Send(w.ctx(), w.c, in)
		words := refused(t, err, "mismatch")
		if name != "space" {
			assert.Contains(t, words, "the "+name+" of this call", name)
		}
	}
	assert.Empty(t, a.Sent())
	_, err := w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err, "the draft stays after a mismatch")
	require.Len(t, a.Sent(), 1)
	assert.Equal(t, "A1", a.Sent()[0].ReplyTo)
}

func TestInvisibleCharactersAreShown(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	out, args := w.prepare(core.Draft{Chat: alice, Text: "pay\u200bnow ⟦x"})
	assert.Contains(t, out, "Warning: the text holds 1 invisible")
	assert.Equal(t, "pay⟦U+200B⟧now ⟦U+27E6⟧x", args.Text)
	raw := args
	raw.Text = "pay\u200bnow ⟦x"
	_, err := w.svc.Send(w.ctx(), w.c, raw)
	assert.Contains(t, refused(t, err, "mismatch"), "raw characters")
	_, err = w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
	assert.Equal(t, "pay\u200bnow ⟦x", a.Sent()[0].Text, "what goes out is the text itself")

	_, err = w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: alice, Text: "tag\U000E0041"})
	refused(t, err, "invisible_text")
}

// TestHiddenSelectorsAreShownInTheDraft is SR's proof of M1 through the draft: a text that looks like "ok 👍" but
// carries one variation selector per byte of a secret is shown with its escapes and a warning, the send's arguments
// carry the escapes, and what goes out is the text itself, byte for byte.
func TestHiddenSelectorsAreShownInTheDraft(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	text := "ok 👍"
	for _, b := range []byte("SECRET 555-0100") {
		text += string(rune(0xE0100) + rune(b))
	}
	text += "\u2009❤\uFE0F"
	out, args := w.prepare(core.Draft{Chat: alice, Text: text})
	assert.Contains(t, out, "Warning: the text holds 16 invisible, look-alike or direction-changing character(s)")
	assert.Contains(t, out, "ok 👍⟦U+E0153⟧⟦U+E0145⟧")
	assert.True(t, strings.HasSuffix(args.Text, "⟦U+E0130⟧⟦U+2009⟧❤\uFE0F"), args.Text)
	_, err := w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
	assert.Equal(t, text, a.Sent()[0].Text, "what goes out is the text itself")
}

// TestRecipientsNotInContacts: a person named by the name they chose themselves ("~Name", marked by the worker) is
// "not in your contacts" in the draft, and one known only by a LID shows the LID (SR L4).
func TestRecipientsNotInContacts(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	const lid = "123456789012345@lid"
	a.AddChat(account.Chat{Ref: lid, Kind: account.KindPerson, Name: "~Mama", HasHistory: true, Sendable: true})
	a.AddChat(account.Chat{Ref: bob, Kind: account.KindPerson, Name: "~Bob", Phone: "+447700900444", HasHistory: true,
		Sendable: true})
	out, args := w.prepare(core.Draft{Chat: lid, Text: "hi"})
	assert.Contains(t, out, "To: ~Mama (no number known: "+lid+", not in your contacts: a name they chose themselves)")
	assert.Equal(t, "~Mama (no number known: "+lid+", not in your contacts: a name they chose themselves)", args.To)
	_, args = w.prepare(core.Draft{Chat: bob, Text: "hi"})
	assert.Equal(t, "~Bob (+447700900444, not in your contacts: a name they chose themselves)", args.To)
	_, args = w.prepare(core.Draft{Chat: alice, Text: "hi"})
	assert.Equal(t, "Alice (+447700900222)", args.To, "a saved contact")

	a.AddChat(account.Chat{Ref: lid, Kind: account.KindPerson, HasHistory: true, Sendable: true})
	_, args = w.prepare(core.Draft{Chat: lid, Text: "hi"})
	assert.Equal(t, lid+" (no number known)", args.To, "no name: the LID names the chat")
	out, err := w.svc.Chats(w.ctx(), w.c, core.ChatsQuery{})
	require.NoError(t, err)
	assert.Contains(t, out, `"name":"`+lid+`"`)
}

func TestPrepareRefusals(t *testing.T) {
	w := newWorld(t)
	w.family(w.account())
	for code, d := range map[string]core.Draft{
		"bad_chat":  {Chat: "", Text: "x"},
		"empty":     {Chat: alice, Text: " \n"},
		"too_long":  {Chat: alice, Text: strings.Repeat("я", 4097)},
		"bad_text":  {Chat: alice, Text: "\xff"},
		"bad_reply": {Chat: alice, Text: "x", ReplyTo: "a b"},
	} {
		_, err := w.svc.Prepare(w.ctx(), w.c, d)
		refused(t, err, code)
	}
	_, err := w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: alice, Text: strings.Repeat("я", 4096)})
	require.NoError(t, err)
}

func TestReplyQuotes(t *testing.T) {
	w := newWorld(t)
	w.family(w.account())
	out, _ := w.prepare(core.Draft{Chat: alice, Text: "yes", ReplyTo: "A1"})
	assert.Contains(t, out, `As a reply to message A1: "Alice: Hi, dinner at 7?"`)
	_, err := w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: alice, Text: "yes", ReplyTo: "B1"})
	refused(t, err, "no_message") // B1 is Bob's
}

func TestDraftsExpireAndAreBound(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "hi"})

	// Another person of the family, with a connected WhatsApp of their own, cannot send it.
	other := core.Caller{Acc: acc, Sub: "per_b"}
	b := w.mgr.Account(acc, "per_b")
	b.Connect(w.clock.now().Add(-48 * time.Hour))
	w.family(b)
	_, err := w.svc.Send(w.ctx(), other, args)
	refused(t, err, "no_draft")
	// Nor the same person id in another family.
	_, err = w.svc.Send(w.ctx(), core.Caller{Acc: "acc_other", Sub: sub}, args)
	refused(t, err, "no_draft")
	assert.Empty(t, b.Sent())

	w.clock.add(30 * time.Minute)
	_, err = w.svc.Send(w.ctx(), w.c, args)
	assert.Contains(t, refused(t, err, "no_draft"), "30 minutes")
	assert.Empty(t, a.Sent())

	_, args = w.prepare(core.Draft{Chat: alice, Text: "again"})
	w.clock.add(29 * time.Minute)
	w.svc.Sweep()
	_, err = w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err, "29 minutes on, the draft lives")
	w.clock.add(time.Hour)
	w.svc.Sweep()
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "no_draft")
}

func TestOldestDraftGoes(t *testing.T) {
	w := newWorld(t)
	w.family(w.account())
	_, first := w.prepare(core.Draft{Chat: alice, Text: "0"})
	for range 20 {
		w.clock.add(time.Second)
		w.prepare(core.Draft{Chat: alice, Text: "more"})
	}
	_, err := w.svc.Send(w.ctx(), w.c, first)
	refused(t, err, "no_draft")
}

func TestSendIsIdempotent(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "once"})
	var wg sync.WaitGroup
	outs := make([]string, 5)
	for i := range outs {
		wg.Go(func() {
			out, err := w.svc.Send(w.ctx(), w.c, args)
			assert.NoError(t, err)
			outs[i] = out
		})
	}
	wg.Wait()
	require.Len(t, a.Sent(), 1, "sent once")
	assert.Equal(t, 1, a.SendCalls(), "the repeats never reach the worker")
	already := 0
	for _, o := range outs {
		if strings.Contains(o, "already sent") {
			already++
		}
	}
	assert.Equal(t, 4, already)
	n, _ := w.st.Sends(w.ctx(), acc, sub, time.Time{})
	assert.Equal(t, 1, n, "counted once")
}

// TestALostAnswerIsSentOnce: a send whose answer was lost (the worker went down) keeps its count and its draft; the
// retry carries the same key, which the worker sends once.
func TestALostAnswerIsSentOnce(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	_, args := w.prepare(core.Draft{Chat: alice, Text: "once"})
	a.SetErr(fake.MethodSend, account.ErrUnavailable)
	_, err := w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "unavailable")
	n, _ := w.st.Sends(w.ctx(), acc, sub, time.Time{})
	assert.Equal(t, 1, n, "it may have gone out: counted")
	a.SetErr(fake.MethodSend, nil)
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "too_fast")
	w.clock.add(core.DefaultSendGap)
	_, err = w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
	require.Len(t, a.Sent(), 1)
	assert.Equal(t, args.Draft, a.Sent()[0].Key)
	n, _ = w.st.Sends(w.ctx(), acc, sub, time.Time{})
	assert.Equal(t, 2, n, "the retry counts too: the cap errs on the safe side")
}

// TestDefiniteFailuresAreGivenBack: a send the worker refused for good does not count.
func TestDefiniteFailuresAreGivenBack(t *testing.T) {
	for _, tc := range []struct {
		err       error
		code      string
		keepDraft bool
	}{
		{account.ErrNotAllowed, "not_allowed", false},
		{account.ErrNotFound, "not_found", false},
		{account.ErrRateLimited, "rate_limited", true},
		{account.ErrBanned, "banned", true},
	} {
		t.Run(tc.code, func(t *testing.T) {
			w := newWorld(t)
			a := w.account()
			w.family(a)
			_, args := w.prepare(core.Draft{Chat: alice, Text: "x"})
			a.SetErr(fake.MethodSend, tc.err)
			_, err := w.svc.Send(w.ctx(), w.c, args)
			refused(t, err, tc.code)
			n, _ := w.st.Sends(w.ctx(), acc, sub, time.Time{})
			assert.Zero(t, n)
			a.SetErr(fake.MethodSend, nil)
			_, err = w.svc.Send(w.ctx(), w.c, args)
			if tc.keepDraft {
				require.NoError(t, err)
			} else {
				refused(t, err, "no_draft")
			}
		})
	}
}
