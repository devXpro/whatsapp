package worker

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// written stands for anything a sender writes: it must not get into an outline.
const written = "SENDER-WROTE-THIS"

// ticket is a business message with a picture in its header.
func ticket() *waE2E.Message {
	return &waE2E.Message{TemplateMessage: &waE2E.TemplateMessage{HydratedTemplate: &waE2E.TemplateMessage_HydratedFourRowTemplate{
		Title:               &waE2E.TemplateMessage_HydratedFourRowTemplate_ImageMessage{ImageMessage: &waE2E.ImageMessage{Caption: proto.String(written)}},
		HydratedContentText: proto.String(written), TemplateID: proto.String(written),
		HydratedButtons: []*waE2E.HydratedTemplateButton{
			{HydratedButton: &waE2E.HydratedTemplateButton_UrlButton{UrlButton: &waE2E.HydratedTemplateButton_HydratedURLButton{URL: proto.String(written)}}},
			{Index: proto.Uint32(1)}},
	}}}
}

// invite is a message of a type this version does not show.
func invite() *waE2E.Message {
	return &waE2E.Message{GroupInviteMessage: &waE2E.GroupInviteMessage{GroupName: proto.String(written)}}
}

// hdTwin is the HD copy of the picture with the id parent, as the phone keeps it.
func hdTwin(parent string) *waE2E.Message {
	return &waE2E.Message{
		AssociatedChildMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			ContextInfo: &waE2E.ContextInfo{PairedMediaType: waE2E.ContextInfo_HD_IMAGE_CHILD.Enum()}}}},
		MessageContextInfo: &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
			AssociationType:  waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD.Enum(),
			ParentMessageKey: &waCommon.MessageKey{ID: proto.String(parent)}}},
	}
}

func TestOutline(t *testing.T) {
	unknown := &waE2E.Message{AlbumMessage: &waE2E.AlbumMessage{ExpectedImageCount: proto.Uint32(2)}}
	unknown.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 9999, protowire.BytesType), written))
	future := &waE2E.Message{MessageContextInfo: &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
		AssociationType: waE2E.MessageAssociation_AssociationType(777).Enum()}}}
	deep := &waE2E.Message{Conversation: proto.String(written)}
	for range 300 {
		deep = &waE2E.Message{AssociatedChildMessage: &waE2E.FutureProofMessage{Message: deep}}
	}
	for name, tc := range map[string]struct {
		m    *waE2E.Message
		want string
	}{
		"template": {ticket(), "templateMessage{hydratedTemplate{imageMessage hydratedButtons[2]{urlButton}}}"},
		"HD twin": {hdTwin(written), "associatedChildMessage{message{imageMessage{contextInfo{pairedMediaType=HD_IMAGE_CHILD}}}} " +
			"messageContextInfo{messageAssociation{associationType=HD_IMAGE_DUAL_UPLOAD parentMessageKey}}"},
		"wrapped text":  {&waE2E.Message{GroupStatusMentionMessage: &waE2E.FutureProofMessage{Message: text(written)}}, "groupStatusMentionMessage{message{conversation}}"},
		"unknown field": {unknown, "albumMessage #9999"},
		"unknown value": {future, "messageContextInfo{messageAssociation{associationType=777}}"},
		"nothing":       {&waE2E.Message{}, ""},
		"deep":          {deep, strings.Repeat("associatedChildMessage{message{", 32)[:maxOutline] + "…"},
	} {
		got := outline(tc.m)
		if got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
		if strings.Contains(got, written) || len(got) > maxOutline+len("…") {
			t.Errorf("%s: %d bytes, %q", name, len(got), got)
		}
	}
}

// A message of a type this version cannot show keeps what it is and its bytes; its deletion erases both.
func TestUnknownMessageKeepsItsBytes(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Minute).Truncate(time.Second)
	get := func(id string) msgstore.Record {
		t.Helper()
		r, err := h.ms.GetMessage(ctx, alice.String(), id)
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		return r
	}

	e := evt(alice, alice, "T1", false, now, nil)
	e.RawMessage = &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: invite()}} // the bytes keep the wrapper
	f.emit(e.UnwrapRaw())
	r := get("T1")
	sent := &waE2E.Message{}
	if err := proto.Unmarshal(r.Raw, sent); err != nil || !proto.Equal(sent, e.RawMessage) {
		t.Errorf("the bytes kept are not the message: %v", err)
	}
	if r.Msg.Kind != account.MsgOther || r.Msg.RawType != "ephemeralMessage{message{groupInviteMessage}}" {
		t.Errorf("%+v", r.Msg)
	}
	if ms, _ := h.a.Messages(ctx, account.MessagesQuery{Chat: alice.String()}); len(ms) != 1 || ms[0].RawType != r.Msg.RawType {
		t.Errorf("messages: %+v", ms)
	}

	// Known types keep neither; of one over the bound only what it is stays.
	f.emit(evt(alice, alice, "K1", false, now, text("hi")))
	if r := get("K1"); r.Msg.RawType != "" || r.Raw != nil {
		t.Errorf("a text: %q, %d bytes", r.Msg.RawType, len(r.Raw))
	}
	f.emit(evt(alice, alice, "B1", false, now, &waE2E.Message{GroupInviteMessage: &waE2E.GroupInviteMessage{Caption: proto.String(strings.Repeat("x", maxRaw))}}))
	if r := get("B1"); r.Msg.RawType != "groupInviteMessage" || r.Raw != nil {
		t.Errorf("a large one: %q, %d bytes", r.Msg.RawType, len(r.Raw))
	}

	f.emit(evt(alice, alice, "R1", false, now, revokeOf("T1")))
	if r := get("T1"); !r.Msg.Deleted || r.Msg.RawType != "" || r.Raw != nil {
		t.Errorf("deleted: %+v, %d bytes", r.Msg, len(r.Raw))
	}

	// A type newer than the library is a message too; a new field next to a reaction does not make it one.
	newer := func(m *waE2E.Message) *waE2E.Message {
		m.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 9999, protowire.BytesType), written))
		return m
	}
	before, _ := h.a.Chat(ctx, alice.String())
	f.emit(evt(alice, alice, "N1", false, now, newer(&waE2E.Message{MessageContextInfo: &waE2E.MessageContextInfo{}})))
	f.emit(evt(alice, alice, "N2", false, now, newer(&waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("+1")}})))
	if r := get("N1"); r.Msg.Kind != account.MsgOther || r.Msg.RawType != "messageContextInfo #9999" || len(r.Raw) == 0 {
		t.Errorf("a newer type: %+v, %d bytes", r.Msg, len(r.Raw))
	}
	if _, err := h.ms.GetMessage(ctx, alice.String(), "N2"); err == nil {
		t.Error("a reaction with a new field is stored")
	}
	if c, _ := h.a.Chat(ctx, alice.String()); c.Unread != before.Unread+1 {
		t.Errorf("unread %d, before %d", c.Unread, before.Unread)
	}
}

// stored puts a message of chat as a version before 1.2.1 kept it: without what it is.
func (h *harness) stored(chat, sender types.JID, id string, at time.Time, kind account.MessageKind) {
	h.t.Helper()
	r := msgstore.Record{Msg: account.Message{ID: id, Chat: chat.String(), Kind: kind, From: "As stored", Time: at},
		SenderJID: sender.String()}
	if sender == ownPN {
		r.SenderJID, r.Msg.From, r.Msg.FromMe, r.Msg.Ack = "", "", true, "read"
	}
	switch kind {
	case account.MsgText:
		r.Msg.Text, r.Msg.Edited = "as stored", true
	case account.MsgOther:
		r.Msg.Text = "unsupported message"
	}
	if err := h.ms.PutMessage(context.Background(), r); err != nil {
		h.t.Fatal(err)
	}
}

// askFast asks the phone soon and fast, and gives it time enough to answer.
func askFast(d *Deps) {
	d.Limits.AskWait, d.Limits.AskPace, d.Limits.AskAnswer = 20*time.Millisecond, time.Microsecond, 5*time.Second
}

// asked answers the requests for history so far.
func (f *fakeClient) asked() []pageAsk {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.pages)
}

// online lets the worker find a phone to ask.
func (f *fakeClient) online() {
	f.mu.Lock()
	f.loggedIn = true
	f.mu.Unlock()
	f.emit(&events.Connected{})
}

// answer is the phone's answer to a request for history.
func answer(t *testing.T, chat types.JID, msgs ...*waHistorySync.HistorySyncMsg) *events.Message {
	return historyEvent(&waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType_ON_DEMAND.Enum(),
		InitialHistBootstrapInlinePayload: blob(t, &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_ON_DEMAND.Enum(),
			Conversations: []*waHistorySync.Conversation{{ID: proto.String(chat.String()), Messages: msgs}}})})
}

// The messages an earlier version could not show are asked of the phone once, by the history before a later message, also
// when that version asked for them in a way of its own. The answers fill them, add what is missing and change nothing else.
func TestLostMessagesAreAskedOnce(t *testing.T) {
	h := newHarness(t, true, askFast)
	f := h.fake()
	phone := h.withPhone()
	ctx := context.Background()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	lidBob := types.NewJID("222222222222222", types.HiddenUserServer)
	f.mu.Lock()
	f.lids[lidOfAlice], f.lids[lidBob] = alice, bob
	f.mu.Unlock()
	h.chat(msgstore.Chat{JID: group.String(), GroupName: "Class", Unread: 7, Muted: true, Archived: true, Member: true, HasHistory: true, LastAt: now})
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: now})
	// The group: a text, then a picture and a lost message in one second, then a text, which the lost one is asked before.
	h.stored(group, bob, "G1", now, account.MsgText)
	h.stored(group, bob, "G2", now.Add(time.Second), account.MsgImage)
	h.stored(group, bob, "G3", now.Add(time.Second), account.MsgOther)
	h.stored(group, ownPN, "G4", now.Add(2*time.Second), account.MsgText)
	phone.chats[group] = []*waHistorySync.HistorySyncMsg{
		webMsg(group, "G0", false, now.Add(-time.Second), lidBob.String(), text("never stored")),
		webMsg(group, "G1", false, now, lidBob.String(), text("other words")),
		webMsg(group, "G2", false, now.Add(time.Second), lidBob.String(), text("no picture")),
		webMsg(group, "G3", false, now.Add(time.Second), lidBob.String(), invite()),
		webMsg(group, "G4", true, now.Add(2*time.Second), "", text("other words")),
	}
	// Alice: both are lost; the newest has no later message to ask before. 1.2.1 and 1.2.2 asked for them in vain.
	h.stored(alice, alice, "A1", now, account.MsgOther)
	h.stored(alice, alice, "A2", now.Add(time.Second), account.MsgOther)
	for id, way := range map[string]int{"A1": 2, "A2": 4} {
		h.a.updateMessage(alice.String(), id, func(r *msgstore.Record) bool { r.Asked = way; return true })
	}
	phone.chats[lidOfAlice] = []*waHistorySync.HistorySyncMsg{
		webMsg(lidOfAlice, "A1", false, now, "", text("hi")), webMsg(lidOfAlice, "A2", false, now.Add(time.Second), "", qrTicket("/v/qr"))}

	f.online()
	h.through()
	asked := about(f.asked())
	slices.Sort(asked[:2]) // the chats with lost messages come first, in no order
	if want := []string{group.User + " G4", lidOfAlice.User + " A2"}; !slices.Equal(asked[:2], want) {
		t.Errorf("asked: %q", asked)
	}
	if got := f.asked(); !slices.ContainsFunc(got, func(x pageAsk) bool {
		return x.before == "G4" && x.fromMe && x.at.Equal(now.Add(2*time.Second)) && x.count == historyPage
	}) {
		t.Errorf("asked: %+v", got)
	}
	g3, err := h.ms.GetMessage(ctx, group.String(), "G3")
	if err != nil || g3.Msg.RawType != "groupInviteMessage" || len(g3.Raw) == 0 || g3.Msg.From != "As stored" ||
		!g3.Msg.Time.Equal(now.Add(time.Second)) || g3.SenderJID != bob.String() {
		t.Errorf("the lost message: %+v %v", g3, err)
	}
	for id, me := range map[string]bool{"G1": false, "G4": true} {
		r, err := h.ms.GetMessage(ctx, group.String(), id)
		if err != nil || r.Msg.Text != "as stored" || !r.Msg.Edited || r.Msg.FromMe != me || (me && r.Msg.Ack != "read") {
			t.Errorf("%s changed: %+v %v", id, r.Msg, err)
		}
	}
	if r, _ := h.ms.GetMessage(ctx, group.String(), "G2"); r.Msg.Kind != account.MsgImage || r.Msg.Text != "" {
		t.Errorf("G2 changed: %+v", r.Msg)
	}
	if r, err := h.ms.GetMessage(ctx, group.String(), "G0"); err != nil || r.Msg.Text != "never stored" {
		t.Errorf("a missing message did not come: %+v %v", r.Msg, err)
	}
	if c, _ := h.ms.GetChat(ctx, group.String()); c.Unread != 7 || !c.Muted || !c.Archived || !c.LastAt.Equal(now.Add(2*time.Second)) && !c.LastAt.Equal(now) {
		t.Errorf("the chat changed: %+v", c)
	}
	if h.status().Syncing {
		t.Error("an answer on demand counts as the phone's own history")
	}
	a1, _ := h.ms.GetMessage(ctx, alice.String(), "A1")
	a2, _ := h.ms.GetMessage(ctx, alice.String(), "A2")
	if a1.Msg.Text != "hi" || a2.Msg.Kind != account.MsgImage || a1.Msg.From != "As stored" {
		t.Errorf("Alice: %+v %+v", a1.Msg, a2.Msg)
	}
	if c, _ := h.ms.GetChat(ctx, alice.String()); c.Unread != 0 {
		t.Errorf("the answers count as %d new messages", c.Unread)
	}
	n := len(f.asked())
	f.emit(&events.Connected{})
	time.Sleep(100 * time.Millisecond)
	if got := f.asked(); len(got) != n {
		t.Errorf("asked again: %q", about(got[n:]))
	}
}

// An answer by id, as 1.2.1 asked, may still come: it is no new message.
func TestALateAnswerByID(t *testing.T) {
	h := connected(t)
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: now})
	h.stored(alice, alice, "A1", now, account.MsgOther)
	late := evt(alice, alice, "A1", false, now, invite())
	late.UnavailableRequestID = "REQ"
	h.fake().emit(late)
	if r, _ := h.ms.GetMessage(context.Background(), alice.String(), "A1"); lost(r) || r.Msg.From != "As stored" {
		t.Errorf("%+v", r)
	}
	if c := h.chats()[alice.String()]; c.Unread != 0 {
		t.Errorf("%d new messages", c.Unread)
	}
}

// Asking for a long run of lost messages that is cut off goes on with the page it was at.
func TestACutOffDoesNotStartOver(t *testing.T) {
	h := newHarness(t, true, askFast)
	f := h.fake()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	h.stored(group, bob, "LAST", now, account.MsgText)
	for i := range 80 {
		h.stored(group, bob, "L"+strconv.Itoa(i), now.Add(-time.Duration(i+1)*time.Second), account.MsgOther)
	}
	f.mu.Lock()
	f.failAfter = 2
	f.onAsk = func(x pageAsk) { f.emit(answer(t, x.chat)) } // it has none of them any more
	f.mu.Unlock()
	p := &pager{a: h.a, cli: f}
	if _, err := h.a.around(p); err == nil || p.sent != 2 {
		t.Fatalf("%d requests, %v", p.sent, err)
	}
	f.mu.Lock()
	f.failAfter = 0
	f.mu.Unlock()
	if left, err := h.a.around(p); left || err != nil {
		t.Fatal(left, err)
	}
	var from []string
	for _, p := range f.asked() {
		from = append(from, p.before)
	}
	// The third failed, and is asked for again; the first two are not.
	if !slices.Equal(from, []string{"LAST", "L24", "L49", "L49", "L74"}) {
		t.Errorf("pages: %v", from)
	}
	if chats, err := h.a.lostByChat(); err != nil || len(chats) != 0 {
		t.Errorf("%d chats are asked about again, %v", len(chats), err)
	}
}

// A long run of lost messages takes several pages, each from a later message than the one before, and a run within one
// second only one.
func TestStretchesOfALongRun(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	run := func(step time.Duration) []string {
		list := []kept{{id: "LAST", at: now}}
		for i := range 60 {
			list = append(list, kept{id: "L" + strconv.Itoa(i), at: now.Add(-time.Minute - time.Duration(i)*step), lost: true})
		}
		var from []string
		for _, p := range stretches(list) {
			from = append(from, p.before.ID)
		}
		return from
	}
	if got := run(time.Second); !slices.Equal(got, []string{"LAST", "L24", "L49"}) {
		t.Errorf("a run over a minute: %v", got)
	}
	if got := run(0); !slices.Equal(got, []string{"LAST"}) {
		t.Errorf("a run within a second: %v", got)
	}
}

// Only a lost message is filled, and only with the copy of its own sender.
func TestFillIsForLostMessagesOnly(t *testing.T) {
	h := connected(t)
	ctx := context.Background()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	h.stored(group, bob, "L1", now, account.MsgOther)
	h.a.fill(evt(group, alice, "L1", false, now, text("another sender's")))
	h.a.fill(evt(group, ownPN, "L1", true, now, text("the person's")))
	h.a.fill(evt(group, bob, "L2", false, now, text("not stored")))
	h.a.fill(evt(group, bob, "L1", false, now, &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{}}))
	if r, err := h.ms.GetMessage(ctx, group.String(), "L1"); err != nil || !lost(r) {
		t.Errorf("%+v %v", r, err)
	}
	if _, err := h.ms.GetMessage(ctx, group.String(), "L2"); err == nil {
		t.Error("an answer added a message")
	}
	h.a.fill(evt(group, bob, "L1", false, now, text("it was a text")))
	h.a.fill(evt(group, bob, "L1", false, now, text("twice")))
	if r, _ := h.ms.GetMessage(ctx, group.String(), "L1"); r.Msg.Kind != account.MsgText || r.Msg.Text != "it was a text" {
		t.Errorf("%+v", r.Msg)
	}
	// With one person the address does not matter, only which of the two wrote it.
	h.stored(bob, bob, "P1", now, account.MsgOther)
	other := types.NewJID("555555555555555", types.HiddenUserServer)
	h.a.fill(evt(bob, ownPN, "P1", true, now, text("mine")))
	h.a.fill(evt(bob, other, "P1", false, now, text("Bob's")))
	if r, _ := h.ms.GetMessage(ctx, bob.String(), "P1"); r.Msg.Text != "Bob's" || r.Msg.FromMe || r.SenderJID != bob.String() {
		t.Errorf("%+v", r)
	}
	h.stored(group, bob, "D1", now, account.MsgOther)
	h.a.updateMessage(group.String(), "D1", func(r *msgstore.Record) bool { r.Msg.Deleted = true; return true })
	h.a.fill(evt(group, bob, "D1", false, now, text("back from the dead")))
	if r, _ := h.ms.GetMessage(ctx, group.String(), "D1"); !r.Msg.Deleted || r.Msg.Kind != account.MsgOther {
		t.Errorf("a deleted message came back: %+v", r.Msg)
	}
}

// What is logged of the asking names no chat, no message and no type.
func TestAskingLogsNoMarkers(t *testing.T) {
	buf := &syncBuf{}
	h := newHarness(t, true, askFast, withLog(logx.New(buf, zapcore.DebugLevel)))
	f := h.fake()
	phone := h.withPhone()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	phone.chats[bob] = []*waHistorySync.HistorySyncMsg{
		webMsg(bob, "MARKER0", false, now.Add(-time.Hour), "", text("MARKER")), webMsg(bob, "MARKER1", false, now, "", invite())}
	h.chat(msgstore.Chat{JID: bob.String(), HasHistory: true, LastAt: now})
	h.stored(bob, bob, "MARKER1", now, account.MsgOther)
	f.online()
	eventually(t, func() bool {
		return strings.Contains(buf.String(), `"msg":"worker: asked the phone for missing messages","chats":1,"requests":2,"messages":1,"left":false`)
	})
	f.mu.Lock()
	f.askErr = errBoom
	f.mu.Unlock()
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: now})
	h.stored(alice, alice, "MARKER2", now, account.MsgText)
	h.a.asked.Store(0)
	f.emit(&events.Connected{})
	eventually(t, func() bool {
		return strings.Contains(buf.String(), "asking the phone for missing messages failed")
	})
	out := buf.String()
	for _, mark := range []string{"MARKER", bob.User, alice.User, "boom", "unsupported", "3EB0FAKE"} {
		if strings.Contains(out, mark) {
			t.Errorf("%q is logged: %s", mark, out)
		}
	}
}
