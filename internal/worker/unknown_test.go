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
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/netguard"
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

func askFast(d *Deps) { d.Limits.AskWait, d.Limits.AskPace = 20*time.Millisecond, time.Microsecond }

// asked answers the requests for history so far.
func (f *fakeClient) asked() []pageAsk {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.pages)
}

// online lets the worker find a phone to ask.
func (f *fakeClient) online(err error) {
	f.mu.Lock()
	f.loggedIn, f.newestErr = true, err
	f.mu.Unlock()
	f.emit(&events.Connected{})
}

// answer is the phone's answer to a request for history.
func answer(t *testing.T, chat types.JID, msgs ...*waHistorySync.HistorySyncMsg) *events.Message {
	return historyEvent(&waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType_ON_DEMAND.Enum(),
		InitialHistBootstrapInlinePayload: blob(t, &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_ON_DEMAND.Enum(),
			Conversations: []*waHistorySync.Conversation{{ID: proto.String(chat.String()), Messages: msgs}}})})
}

// The messages an earlier version could not show are asked of the phone, each once in a way: the history before a later
// message, then the newest of the chat, then the same in its own mode. The answers fill those messages and change nothing
// else.
func TestLostMessagesAreAskedOnce(t *testing.T) {
	// Time enough for an answer before what is left is asked for in the next way.
	h := newHarness(t, true, askFast, func(d *Deps) { d.Limits.AskWait = 300 * time.Millisecond })
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	lidAlice := types.NewJID("333333333333333", types.HiddenUserServer)
	lidBob := types.NewJID("222222222222222", types.HiddenUserServer)
	f.mu.Lock()
	f.lids[lidAlice], f.lids[lidBob] = alice, bob
	f.mu.Unlock()
	for _, c := range []msgstore.Chat{
		{JID: group.String(), Kind: account.KindGroup, GroupName: "Class", Unread: 7, Muted: true, Archived: true, Member: true, HasHistory: true, LastAt: now},
		{JID: alice.String(), Kind: account.KindPerson, HasHistory: true, LastAt: now},
	} {
		if err := h.ms.PutChat(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	// The group: a text, then a picture and a lost message in one second, then a text, which the lost one is asked before.
	h.stored(group, bob, "G1", now, account.MsgText)
	h.stored(group, bob, "G2", now.Add(time.Second), account.MsgImage)
	h.stored(group, bob, "G3", now.Add(time.Second), account.MsgOther)
	h.stored(group, ownPN, "G4", now.Add(2*time.Second), account.MsgText)
	// Alice: both lost; the newest has no later message to ask before.
	h.stored(alice, alice, "A1", now, account.MsgOther)
	h.stored(alice, alice, "A2", now.Add(time.Second), account.MsgOther)

	f.online(nil)
	eventually(t, func() bool { return len(f.asked()) == 3 })
	pages := f.asked()
	slices.SortStableFunc(pages, func(x, y pageAsk) int { return strings.Compare(y.before, x.before) })
	for i, want := range []pageAsk{
		{chat: group, before: "G4", fromMe: true, at: now.Add(2 * time.Second), count: historyPage},
		{chat: lidAlice, before: "A2", at: now.Add(time.Second), count: historyPage},
		{chat: alice, before: "A2", at: now.Add(time.Second), count: historyPage},
	} {
		if got := pages[i]; got.chat != want.chat || got.before != want.before || got.fromMe != want.fromMe ||
			!got.at.Equal(want.at) || got.count != want.count || got.mode {
			t.Errorf("page %d: %+v, want %+v", i, got, want)
		}
	}

	// The phone answers for the group, with more than was asked for: an own message, one that is not stored here.
	f.emit(answer(t, group,
		webMsg(group, "G4", true, now, "", text("other words")),
		webMsg(group, "G3", false, now.Add(time.Minute), lidBob.String(), invite()),
		webMsg(group, "G1", false, now, lidBob.String(), text("other words")),
		webMsg(group, "G0", false, now, lidBob.String(), text("never stored"))))
	eventually(t, func() bool { r, err := h.ms.GetMessage(ctx, group.String(), "G3"); return err == nil && !lost(r) })
	g3, _ := h.ms.GetMessage(ctx, group.String(), "G3")
	if g3.Msg.RawType != "groupInviteMessage" || len(g3.Raw) == 0 || g3.Msg.From != "As stored" ||
		!g3.Msg.Time.Equal(now.Add(time.Second)) || g3.SenderJID != bob.String() {
		t.Errorf("the lost message: %+v", g3)
	}
	for id, me := range map[string]bool{"G1": false, "G4": true} {
		r, err := h.ms.GetMessage(ctx, group.String(), id)
		if err != nil || r.Msg.Text != "as stored" || !r.Msg.Edited || r.Msg.FromMe != me || (me && r.Msg.Ack != "read") {
			t.Errorf("%s changed: %+v %v", id, r.Msg, err)
		}
	}
	if _, err := h.ms.GetMessage(ctx, group.String(), "G0"); err == nil {
		t.Error("a message that was not stored came with the page")
	}
	if c, _ := h.ms.GetChat(ctx, group.String()); c.Unread != 7 || !c.Muted || !c.Archived || !c.LastAt.Equal(now) {
		t.Errorf("the chat changed: %+v", c)
	}
	if h.status().Syncing {
		t.Error("an answer on demand counts as the phone's own history")
	}

	// Alice's are still lost: her newest messages, under both of her addresses. The phone gives one of the two, and the
	// other is asked for in the last way; then no more.
	newest := func(mode bool) []pageAsk {
		return []pageAsk{{chat: lidAlice, count: historyPage, mode: mode}, {chat: alice, count: historyPage, mode: mode}}
	}
	eventually(t, func() bool { return len(f.asked()) == 5 })
	if got := f.asked()[3:]; !slices.Equal(got, newest(false)) {
		t.Errorf("the newest: %+v", got)
	}
	f.emit(answer(t, lidAlice, webMsg(lidAlice, "A2", false, now.Add(time.Second), "", qrTicket("/v/qr"))))
	eventually(t, func() bool { r, _ := h.ms.GetMessage(ctx, alice.String(), "A2"); return r.Msg.Kind == account.MsgImage })
	eventually(t, func() bool { return len(f.asked()) == 7 })
	if got := f.asked()[5:]; !slices.Equal(got, newest(true)) {
		t.Errorf("the last way: %+v", got)
	}
	eventually(t, func() bool { r, _ := h.ms.GetMessage(ctx, alice.String(), "A1"); return r.Asked == askedInitial })

	// An answer by id, as 1.2.1 asked, may still come: it is no new message.
	late := evt(lidAlice, lidAlice, "A1", false, now, invite())
	late.UnavailableRequestID = "REQ"
	f.emit(late)
	if r, _ := h.ms.GetMessage(ctx, alice.String(), "A1"); lost(r) || r.Msg.From != "As stored" {
		t.Errorf("a late answer: %+v", r)
	}
	if c, _ := h.ms.GetChat(ctx, alice.String()); c.Unread != 0 {
		t.Errorf("the answers count as %d new messages", c.Unread)
	}
	f.emit(&events.Connected{})
	time.Sleep(700 * time.Millisecond)
	if got := f.asked(); len(got) != 7 {
		t.Errorf("asked again: %+v", got[7:])
	}
}

// Asking that was cut off goes on with the next connection where it was, also after a restart, and that of an earlier
// link does not hold up a new one. What 1.2.1 asked for by its id is asked for in the ways that are new.
func TestAskingGoesOnWhereItWasCutOff(t *testing.T) {
	h := newHarness(t, true, askFast)
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	h.stored(group, bob, "G1", now, account.MsgOther)
	h.stored(group, bob, "G2", now.Add(time.Second), account.MsgText)
	h.stored(bob, bob, "B1", now, account.MsgOther)
	h.a.updateMessage(bob.String(), "B1", func(r *msgstore.Record) bool { r.Asked = 2; return true })
	asked := func(h *harness, chat types.JID, id string) int {
		r, err := h.ms.GetMessage(ctx, chat.String(), id)
		if err != nil {
			t.Fatal(err)
		}
		return r.Asked
	}
	h.a.asked.Store(999) // an earlier link still waits to ask
	f.online(errBoom)
	eventually(t, func() bool { return len(f.asked()) == 2 && h.a.asked.Load() == 0 })
	if got := f.asked(); got[0].before != "G2" || got[1].before != "" || asked(h, group, "G1") != askedAround || asked(h, bob, "B1") != 2 {
		t.Errorf("%+v, asked %d %d", got, asked(h, group, "G1"), asked(h, bob, "B1"))
	}

	again := newHarness(t, true, askFast, func(d *Deps) { d.Messages = h.ms })
	again.ms = h.ms
	g := again.fake()
	g.online(nil)
	eventually(t, func() bool {
		return asked(again, group, "G1") == askedInitial && asked(again, bob, "B1") == askedInitial
	})
	for _, p := range g.asked() {
		if p.before != "" {
			t.Errorf("the history was asked for twice: %+v", p)
		}
	}
	if n := len(g.asked()); n != 4 {
		t.Errorf("%d requests for two chats in two ways", n)
	}
	last := newHarness(t, true, askFast, func(d *Deps) { d.Messages = h.ms })
	last.fake().online(nil)
	eventually(t, func() bool { return last.a.asked.Load() != 0 })
	time.Sleep(80 * time.Millisecond)
	if got := last.fake().asked(); len(got) != 0 {
		t.Errorf("a restarted worker asked again: %+v", got)
	}
}

// A long chat that is cut off goes on with the page it was at.
func TestACutOffDoesNotStartOver(t *testing.T) {
	h := newHarness(t, true, askFast)
	f := h.fake()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	h.stored(group, bob, "LAST", now, account.MsgText)
	list := []kept{{id: "LAST", at: now}}
	for i := range 80 {
		id, at := "L"+strconv.Itoa(i), now.Add(-time.Duration(i+1)*time.Second)
		h.stored(group, bob, id, at, account.MsgOther)
		list = append(list, kept{id: id, at: at, lost: true})
	}
	f.mu.Lock()
	f.failAfter = 2
	f.mu.Unlock()
	if n, err := h.a.ask(f, askedAround, group.String(), list); n != 2 || err == nil {
		t.Fatalf("%d requests, %v", n, err)
	}
	chats, lost, err := h.a.lostByChat()
	if err != nil || lost != 80 {
		t.Fatalf("%d lost, %v", lost, err)
	}
	f.mu.Lock()
	f.failAfter = 0
	f.mu.Unlock()
	if _, err := h.a.ask(f, askedAround, group.String(), chats[group.String()]); err != nil {
		t.Fatal(err)
	}
	var from []string
	for _, p := range f.asked() {
		from = append(from, p.before)
	}
	// The third failed, and is asked for again; the first two are not.
	if !slices.Equal(from, []string{"LAST", "L24", "L49", "L49", "L74"}) {
		t.Errorf("pages: %v", from)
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

// The request the real client makes: the library's own before a message, and without one an anchor of none, as WhatsApp
// Web's is.
func TestHistoryRequest(t *testing.T) {
	c, ok := NewWhatsmeowClient(context.Background(), netguard.NewHTTPClient())(&store.Device{}, nil).(*waClient)
	if !ok {
		t.Fatal("not the real client")
	}
	at := time.Unix(1_800_000_000, 0)
	get := func(m *types.MessageInfo, initial bool) *waE2E.PeerDataOperationRequestMessage_HistorySyncOnDemandRequest {
		p := c.historyRequest(m, 50, initial).GetProtocolMessage()
		op := p.GetPeerDataOperationRequestMessage()
		if p.GetType() != waE2E.ProtocolMessage_PEER_DATA_OPERATION_REQUEST_MESSAGE || op.GetPeerDataOperationRequestType() != waE2E.PeerDataOperationRequestType_HISTORY_SYNC_ON_DEMAND {
			t.Fatalf("%v", p)
		}
		return op.GetHistorySyncOnDemandRequest()
	}
	r := get(&types.MessageInfo{MessageSource: types.MessageSource{Chat: alice, IsFromMe: true}, ID: "A1", Timestamp: at}, false)
	if r.GetChatJID() != alice.String() || r.GetOldestMsgID() != "A1" || !r.GetOldestMsgFromMe() || r.GetOldestMsgTimestampMS() != at.Unix() ||
		r.GetOnDemandMsgCount() != 50 || r.Mode != nil || r.SupportInlineResponse != nil {
		t.Errorf("before a message: %v", r)
	}
	for _, initial := range []bool{false, true} {
		r := get(&types.MessageInfo{MessageSource: types.MessageSource{Chat: alice}}, initial)
		if r.GetChatJID() != alice.String() || r.OldestMsgID != nil || r.OldestMsgFromMe != nil || r.OldestMsgTimestampMS != nil ||
			r.GetOnDemandMsgCount() != 50 || !r.GetSupportInlineResponse() ||
			(r.GetMode() == waE2E.PeerDataOperationRequestMessage_HistorySyncOnDemandRequest_INITIAL_REVERSE_HISTORY) != initial || (r.Mode != nil) != initial {
			t.Errorf("the newest, %v: %v", initial, r)
		}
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
	h.stored(bob, bob, "MARKER1", time.Now().Add(-time.Hour), account.MsgOther)
	f.online(nil)
	eventually(t, func() bool { return strings.Contains(buf.String(), `"lost":1,"way":4,"requests":1`) })
	f.mu.Lock()
	f.newestErr = errBoom
	f.mu.Unlock()
	h.stored(bob, bob, "MARKER2", time.Now().Add(-time.Hour), account.MsgOther)
	h.a.asked.Store(0)
	f.emit(&events.Connected{})
	eventually(t, func() bool { return strings.Contains(buf.String(), "asking the phone for lost messages failed") })
	out := buf.String()
	for _, mark := range []string{"MARKER", bob.User, "boom", "unsupported"} {
		if strings.Contains(out, mark) {
			t.Errorf("%q is logged: %s", mark, out)
		}
	}
}
