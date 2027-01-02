package worker

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

var (
	lidOfAlice = types.NewJID("333333333333333", types.HiddenUserServer)
	lidOfBob   = types.NewJID("222222222222222", types.HiddenUserServer)
)

func (f *fakeClient) knows(j types.JID, ci types.ContactInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ci.Found = true
	f.contacts[j] = ci
}

// A sender has one name in every message, the one known now, whatever it was when a message was stored; so has a chat.
func TestNamesAreTheOnesKnownNow(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	msg := func(chat, sender types.JID, id, push string, at int) {
		e := evt(chat, sender, id, false, now.Add(time.Duration(at)*time.Second), text("hi"))
		e.Info.PushName = push
		f.emit(e)
	}
	from := func(chat types.JID) map[string]string {
		t.Helper()
		ms, err := h.a.Messages(ctx, account.MessagesQuery{Chat: chat.String()})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, m := range ms {
			out[m.ID] = m.From + "|" + m.FromPhone
		}
		return out
	}
	is := func(step string, got map[string]string, count int, want string) {
		t.Helper()
		if len(got) != count {
			t.Errorf("%s: %d messages, want %d", step, len(got), count)
		}
		for id, n := range got {
			if n != want {
				t.Errorf("%s: %s is from %q, want %q", step, id, n, want)
			}
		}
	}

	// Before the contacts: a number, then a chosen name, then the saved one, each in all messages.
	msg(group, alice, "G1", "", 1)
	msg(alice, alice, "A1", "", 1)
	is("no names", from(group), 1, "+447700900222|+447700900222")
	f.knows(alice, types.ContactInfo{PushName: "Al"})
	msg(group, alice, "G2", "Al", 2)
	is("a chosen name", from(group), 2, "~Al|+447700900222")
	f.knows(alice, types.ContactInfo{PushName: "Al", FullName: "Alice Saved"})
	msg(group, alice, "G3", "Al", 3)
	is("a saved name", from(group), 3, "Alice Saved|+447700900222")
	c, err := h.a.Chat(ctx, alice.String())
	if err != nil || c.Name != "Alice Saved" || c.Last == nil || c.Last.From != "Alice Saved" {
		t.Errorf("the chat: %+v %v", c, err)
	}
	if cs, _ := h.a.Chats(ctx, account.ChatFilter{Name: "alice sav"}); len(cs) != 1 || cs[0].Name != "Alice Saved" {
		t.Errorf("found by the saved name: %+v", cs)
	}
	if ms, _ := h.a.Search(ctx, account.SearchQuery{Text: "hi", Chat: group.String()}); len(ms) != 3 || ms[2].From != "Alice Saved" {
		t.Errorf("search: %+v", ms)
	}
	if r, _ := h.ms.GetMessage(ctx, group.String(), "G1"); r.Msg.From != "+447700900222" {
		t.Errorf("reading changed the store: %+v", r.Msg)
	}

	// The person removes the contact: the chosen name again, in the chat too.
	f.knows(alice, types.ContactInfo{PushName: "Al"})
	is("a removed contact", from(group), 3, "~Al|+447700900222")
	if c, _ := h.a.Chat(ctx, alice.String()); c.Name != "~Al" {
		t.Errorf("the chat of a removed contact: %q", c.Name)
	}
	f.knows(alice, types.ContactInfo{})
	if got := from(group); got["G3"] != "+447700900222|+447700900222" || got["G2"] != "~Al|+447700900222" {
		t.Errorf("no name left: %v", got)
	}

	// Somebody known by a LID only, whose number and name come later; the name is kept under the LID.
	msg(group, lidOfBob, "L1", "", 4)
	if got := from(group)["L1"]; got != "lid:222222222222222|lid:222222222222222" {
		t.Errorf("a LID: %q", got)
	}
	f.mu.Lock()
	f.lids[lidOfBob] = bob
	f.mu.Unlock()
	if got := from(group)["L1"]; got != "+447700900444|+447700900444" {
		t.Errorf("a LID whose number is known: %q", got)
	}
	f.knows(lidOfBob, types.ContactInfo{PushName: "Bobby"})
	if got := from(group)["L1"]; got != "~Bobby|+447700900444" {
		t.Errorf("a name under the LID: %q", got)
	}

	// A name is one line whatever its owner wrote, and without a link the stored names stay.
	f.knows(bob, types.ContactInfo{PushName: "Bo\nb\x00"})
	f.knows(lidOfBob, types.ContactInfo{})
	if got := from(group)["L1"]; got != "~Bo b|+447700900444" {
		t.Errorf("a name of two lines: %q", got)
	}
	f.emit(&events.LoggedOut{OnConnect: true, Reason: events.ConnectFailureLoggedOut})
	if got := from(group); got["G3"] != "Alice Saved|+447700900222" || got["G1"] != "+447700900222|+447700900222" {
		t.Errorf("after the link ended: %v", got)
	}
}

// A contact is one person under two addresses, and the phone names one of them: a new name, or none, holds for both.
func TestASavedNameHoldsForBothAddresses(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	f.mu.Lock()
	f.lids[lidOfAlice] = alice
	f.mu.Unlock()
	saved := func(j types.JID, name string) { // as the library does it, then the event
		f.knows(j, types.ContactInfo{PushName: "Al", FullName: name})
		var act *waSyncAction.ContactAction
		if name != "" {
			act = &waSyncAction.ContactAction{FullName: proto.String(name)}
		}
		f.emit(&events.Contact{JID: j, Action: act})
	}
	f.emit(evt(alice, alice, "A1", false, time.Now(), text("hi")))
	for _, step := range []struct {
		j          types.JID
		name, want string
	}{
		{alice, "Old Name", "Old Name"}, {lidOfAlice, "New Name", "New Name"}, {alice, "Newest", "Newest"},
		{lidOfAlice, "", "~Al"}, {alice, "Again", "Again"}, {alice, "", "~Al"},
	} {
		saved(step.j, step.name)
		c, err := h.a.Chat(ctx, alice.String())
		if err != nil || c.Name != step.want || c.Last.From != step.want {
			t.Errorf("%s saved as %q: the chat is %q, its message from %q, want %q", step.j.Server, step.name, c.Name, c.Last.From, step.want)
		}
	}

	// A chat known by a LID has the number once it is known.
	f.emit(evt(lidOfBob, lidOfBob, "L1", false, time.Now(), text("hi")))
	if c, _ := h.a.Chat(ctx, lidOfBob.String()); c.Phone != "lid:222222222222222" {
		t.Errorf("a LID chat: %+v", c)
	}
	f.mu.Lock()
	f.lids[lidOfBob] = bob
	f.mu.Unlock()
	if c, _ := h.a.Chat(ctx, lidOfBob.String()); c.Phone != "+447700900444" {
		t.Errorf("a LID chat whose number is known: %+v", c)
	}
	if cs, _ := h.a.Chats(ctx, account.ChatFilter{Name: "900444"}); len(cs) != 1 {
		t.Errorf("found by the number: %+v", cs)
	}
}

func TestMentionsAreNamed(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Hour)
	f.mu.Lock()
	f.lids[lidOfAlice] = alice
	f.mu.Unlock()
	f.knows(alice, types.ContactInfo{FullName: "Alice Saved"})
	f.knows(lidOfBob, types.ContactInfo{PushName: "Bobby"})
	number := types.NewJID("555555555555555", types.HiddenUserServer)
	f.mu.Lock()
	f.lids[number] = types.NewJID("447700900999", types.DefaultUserServer)
	f.mu.Unlock()
	for in, want := range map[string]string{
		"@333333333333333 look":             "@Alice Saved look",
		"@333333333333333 @222222222222222": "@Alice Saved @~Bobby",
		"hi @447700900222!":                 "hi @Alice Saved!",
		"@555555555555555":                  "@+447700900999",
		"@999999999999999 who":              "@999999999999999 who",
		"@1234 and 333333333333333":         "@1234 and 333333333333333",
		"@120363000000000001@g.us":          "@120363000000000001@g.us",
		"no mentions":                       "no mentions",
	} {
		if got := h.a.people().text(in); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}

	// In the answers, and only there: what is stored, and what goes to WhatsApp in a reply, stays as it came.
	f.emit(evt(group, bob, "G1", false, now, text("@333333333333333 come")))
	ms, _ := h.a.Messages(ctx, account.MessagesQuery{Chat: group.String()})
	found, _ := h.a.Search(ctx, account.SearchQuery{Text: "come"})
	c, _ := h.a.Chat(ctx, group.String())
	if len(ms) != 1 || ms[0].Text != "@Alice Saved come" || len(found) != 1 || found[0].Text != ms[0].Text || c.Last.Text != ms[0].Text {
		t.Errorf("%+v %+v %+v", ms, found, c.Last)
	}
	if r, _ := h.ms.GetMessage(ctx, group.String(), "G1"); r.Msg.Text != "@333333333333333 come" {
		t.Errorf("reading changed the store: %q", r.Msg.Text)
	}

	// A message cannot make an answer grow without bound, or look up more people than maxMentions.
	f.knows(alice, types.ContactInfo{FullName: strings.Repeat("A", 4000)})
	many := strings.Repeat("@333333333333333 ", 900)
	if got := h.a.people().text(many); got != many || len(h.a.people().of(alice).saved) != msgstore.MaxName {
		t.Errorf("a text of %d bytes", len(got))
	}
	p := h.a.people()
	var b strings.Builder
	for i := range maxMentions {
		fmt.Fprintf(&b, "@1000000000%04d ", i)
	}
	f.knows(alice, types.ContactInfo{FullName: "Alice Saved"})
	if got := p.text("@222222222222222 " + b.String() + "@333333333333333 @222222222222222"); !strings.HasPrefix(got, "@~Bobby ") ||
		!strings.HasSuffix(got, " @333333333333333 @~Bobby") || p.left != 0 {
		t.Errorf("past the bound: …%q, %d left", got[len(got)-40:], p.left)
	}
}
