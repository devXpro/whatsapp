package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/wastore"
)

var (
	alice = types.NewJID("447700900222", types.DefaultUserServer)
	bob   = types.NewJID("447700900444", types.DefaultUserServer)
	group = types.NewJID("120363000000000001", types.GroupServer)
)

func evt(chat, sender types.JID, id string, fromMe bool, at time.Time, m *waE2E.Message) *events.Message {
	return &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: chat, Sender: sender,
		IsFromMe: fromMe, IsGroup: chat.Server == types.GroupServer}, ID: id, Timestamp: at, PushName: "Push"},
		Message: m}
}

func text(s string) *waE2E.Message { return &waE2E.Message{Conversation: proto.String(s)} }

func TestStartsByDevice(t *testing.T) {
	h := newHarness(t, false)
	if st := h.status(); st.State != account.StateNotPaired {
		t.Fatalf("unpaired: %+v", st)
	}
	ctx := context.Background()
	if _, err := h.a.Chats(ctx, account.ChatFilter{}); !errors.Is(err, account.ErrNotPaired) {
		t.Errorf("chats unpaired: %v", err)
	}
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "k", Chat: alice.String(), Text: "x"}); !errors.Is(err, account.ErrNotPaired) {
		t.Errorf("send unpaired: %v", err)
	}
	p := newHarness(t, true)
	if st := p.status(); st.State != account.StateConnecting {
		t.Fatalf("paired: %+v", st)
	}
	eventually(t, func() bool { return p.fake().count(&p.fake().connects) == 1 })
	if _, err := New(ctx, Deps{}); err == nil {
		t.Error("no deps accepted")
	}
}

func TestStatusTransitions(t *testing.T) {
	h := connected(t, withRetry(time.Hour))
	f := h.fake()
	if _, err := h.a.Send(context.Background(), account.SendRequest{Key: "k", Chat: "x@s.whatsapp.net", Text: "x"}); !errors.Is(err, account.ErrNotFound) {
		t.Errorf("send while connected to an unknown chat: %v", err)
	}

	f.mu.Lock()
	f.loggedIn = false
	before := f.connects
	f.mu.Unlock()
	f.emit(&events.Disconnected{})
	if st := h.status(); st.State != account.StateConnecting {
		t.Fatalf("disconnected: %+v", st)
	}
	eventually(t, func() bool { return f.count(&f.connects) > before })
	f.emit(&events.Connected{})

	f.emit(&events.KeepAliveTimeout{ErrorCount: 1})
	f.emit(&events.KeepAliveTimeout{ErrorCount: keepAliveLimit})
	if f.count(&f.resets) != 1 {
		t.Errorf("keepalive resets: %d", f.resets)
	}

	f.emit(&events.TemporaryBan{Code: events.TempBanBlockedByUsers, Expire: time.Hour})
	st := h.status()
	if st.State != account.StateBanned || st.BanExpires.IsZero() || time.Until(st.BanExpires) > time.Hour {
		t.Fatalf("ban: %+v", st)
	}
	if _, err := h.a.Send(context.Background(), account.SendRequest{Key: "k", Chat: alice.String(), Text: "x"}); !errors.Is(err, account.ErrBanned) {
		t.Errorf("send banned: %v", err)
	}

	f.emit(&events.Connected{})
	f.emit(&events.StreamReplaced{})
	if st := h.status(); st.State != account.StateError || st.Detail != "stream_replaced" {
		t.Fatalf("replaced: %+v", st)
	}

	f.emit(&events.Connected{})
	f.emit(&events.ClientOutdated{})
	eventually(t, func() bool { return f.count(&f.updates) == 1 })
	f.emit(&events.ClientOutdated{})
	if st := h.status(); st.State != account.StateOutdated {
		t.Fatalf("outdated twice: %+v", st)
	}
	if err := h.a.MarkRead(context.Background(), alice.String()); !errors.Is(err, account.ErrOutdated) {
		t.Error("mark read outdated")
	}

	f.emit(&events.Connected{})
	f.emit(&events.LoggedOut{OnConnect: true, Reason: events.ConnectFailureMainDeviceGone})
	st = h.status()
	if st.State != account.StateLoggedOut || st.Detail != "logged_out_phone_gone" || !st.PairedAt.IsZero() {
		t.Fatalf("logged out: %+v", st)
	}
	// Events of the dropped client change nothing.
	f.emit(&events.Connected{})
	if st := h.status(); st.State != account.StateLoggedOut {
		t.Fatalf("stale client event: %+v", st)
	}
}

func TestOutdatedUpdateFails(t *testing.T) {
	h := connected(t)
	f := h.fake()
	f.mu.Lock()
	f.updateErr = errBoom
	f.mu.Unlock()
	f.emit(&events.ClientOutdated{})
	eventually(t, func() bool { return h.status().State == account.StateOutdated })
}

func TestBanRetry(t *testing.T) {
	h := connected(t)
	f := h.fake()
	f.mu.Lock()
	f.loggedIn = false
	before := f.connects
	f.mu.Unlock()
	f.emit(&events.TemporaryBan{Expire: 20 * time.Millisecond})
	eventually(t, func() bool { return h.status().State == account.StateConnecting })
	eventually(t, func() bool { return f.count(&f.connects) > before })
}

func TestReconnectBackoff(t *testing.T) {
	a := &Account{}
	for n, want := range map[int]time.Duration{0: 0} {
		if got := a.backoff(n); got != want {
			t.Errorf("backoff(%d) = %v", n, got)
		}
	}
	prev := time.Duration(0)
	for n := 1; n <= 12; n++ {
		d := a.backoff(n)
		base := min(time.Second<<min(n-1, 9), 5*time.Minute)
		if d < base*9/10 || d > base*11/10 {
			t.Errorf("backoff(%d) = %v, base %v", n, d, base)
		}
		if n < 9 && d < prev/2 {
			t.Errorf("backoff shrinks at %d", n)
		}
		prev = d
	}
	h := newHarness(t, true)
	f := h.fake()
	f.mu.Lock()
	f.connectErr = errBoom
	f.mu.Unlock()
	f.emit(&events.Disconnected{})
	eventually(t, func() bool { return f.count(&f.connects) >= 5 })
}

func TestPairing(t *testing.T) {
	h := newHarness(t, false)
	ctx := context.Background()
	for _, p := range []string{"", "12", "07700900222", "+44abc"} {
		if _, err := h.a.StartPairing(ctx, p); !errors.Is(err, account.ErrInvalidPhone) {
			t.Errorf("%q: %v", p, err)
		}
	}
	h.next = func() *fakeClient {
		f := newFakeClient()
		f.onConnect = func(f *fakeClient) { f.emit(&events.QR{Codes: []string{"qr-secret"}}) }
		return f
	}
	p, err := h.a.StartPairing(ctx, "+44 7700 900 222")
	if err != nil || p.Code != "ABCD-EFGH" || time.Until(p.Expires) <= 0 {
		t.Fatalf("pairing: %+v %v", p, err)
	}
	st := h.status()
	if st.State != account.StatePairing || st.Pairing == nil || st.Pairing.Code != "ABCD-EFGH" {
		t.Fatalf("status: %+v", st)
	}
	f := h.fake()
	if len(f.pairCalls) != 1 || !f.pairCalls[0] {
		t.Errorf("pair calls %v", f.pairCalls)
	}
	if h.devs.news != 1 {
		t.Errorf("new devices %d", h.devs.news)
	}

	f.mu.Lock()
	f.pairCode = "WXYZ-1234"
	f.mu.Unlock()
	f.emit(&events.PairCodeRefresh{})
	eventually(t, func() bool { st := h.status(); return st.Pairing != nil && st.Pairing.Code == "WXYZ-1234" })
	if f.pairCalls[1] {
		t.Error("a refresh pushes a notification")
	}

	f.emit(&events.PairSuccess{ID: ownPN})
	st = h.status()
	if st.State != account.StateConnecting || st.Pairing != nil || st.PairedAt.IsZero() || !st.Syncing {
		t.Fatalf("paired: %+v", st)
	}
	if at, _ := h.ms.PairedAt(ctx); at.IsZero() {
		t.Error("pairing time not stored")
	}
	if _, err := h.a.StartPairing(ctx, "+447700900222"); !errors.Is(err, account.ErrAlreadyPaired) {
		t.Errorf("again: %v", err)
	}
	f.emit(&events.Connected{})
	if st := h.status(); st.State != account.StateConnected {
		t.Fatalf("connected: %+v", st)
	}
}

func TestPairingFailures(t *testing.T) {
	ctx := context.Background()
	qr := func(f *fakeClient) { f.emit(&events.QR{}) }

	// No QR: the socket never got ready.
	h := newHarness(t, false, withLimits(Limits{QRWait: 20 * time.Millisecond}))
	if _, err := h.a.StartPairing(ctx, "+447700900222"); !errors.Is(err, account.ErrUnavailable) {
		t.Errorf("no qr: %v", err)
	}
	if st := h.status(); st.State != account.StateNotPaired || h.fake().count(&h.fake().disconnects) != 1 {
		t.Errorf("after no qr: %+v", st)
	}

	// Connect fails.
	h = newHarness(t, false)
	h.next = func() *fakeClient { f := newFakeClient(); f.connectErr = errBoom; return f }
	if _, err := h.a.StartPairing(ctx, "+447700900222"); !errors.Is(err, account.ErrUnavailable) {
		t.Errorf("connect: %v", err)
	}

	// The server refuses the number.
	h = newHarness(t, false)
	h.next = func() *fakeClient {
		f := newFakeClient()
		f.onConnect, f.pairErr = qr, whatsmeow.ErrPhoneNumberIsNotInternational
		return f
	}
	if _, err := h.a.StartPairing(ctx, "+447700900222"); !errors.Is(err, account.ErrInvalidPhone) {
		t.Errorf("refused number: %v", err)
	}

	// The code expires.
	h = newHarness(t, false, withLimits(Limits{PairingTTL: 30 * time.Millisecond}))
	h.next = func() *fakeClient { f := newFakeClient(); f.onConnect = qr; return f }
	if _, err := h.a.StartPairing(ctx, "+447700900222"); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		st := h.status()
		return st.State == account.StateNotPaired && st.Detail == "pairing_expired"
	})

	// Pair error and a socket closed during pairing.
	for _, e := range []any{&events.PairError{Error: errBoom}, &events.Disconnected{}, &events.PairCodeRefresh{ForceManualRefresh: true}} {
		h = newHarness(t, false)
		h.next = func() *fakeClient { f := newFakeClient(); f.onConnect = qr; return f }
		if _, err := h.a.StartPairing(ctx, "+447700900222"); err != nil {
			t.Fatal(err)
		}
		h.fake().emit(e)
		if st := h.status(); st.State != account.StateNotPaired || st.Pairing != nil {
			t.Errorf("%T: %+v", e, st)
		}
	}

	// A context that ends while waiting for the socket.
	h = newHarness(t, false)
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := h.a.StartPairing(cctx, "+447700900222"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled: %v", err)
	}
}

func TestLiveMessages(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Minute).Truncate(time.Second)
	f.mu.Lock()
	f.contacts[bob] = types.ContactInfo{Found: true, FullName: "Bob Saved"}
	f.mu.Unlock()

	f.emit(evt(alice, alice, "M1", false, now, text("hello")))
	f.emit(evt(alice, alice, "M2", false, now.Add(time.Second), &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
		Text: proto.String("reply"), ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("M1"), IsForwarded: proto.Bool(true)}}}))
	c, err := h.a.Chat(ctx, alice.String())
	if err != nil || c.Unread != 2 || !c.HasHistory || !c.Sendable || c.Name != "~Push" || c.Phone != "+447700900222" ||
		c.Kind != account.KindPerson || c.Last == nil || c.Last.ID != "M2" {
		t.Fatalf("chat: %+v %v", c, err)
	}
	ms, _ := h.a.Messages(ctx, account.MessagesQuery{Chat: alice.String()})
	if len(ms) != 2 || ms[0].ReplyTo != "M1" || !ms[0].Forwarded || ms[1].From != "~Push" || ms[1].FromPhone != "+447700900222" {
		t.Fatalf("messages: %+v", ms)
	}

	// Edit and revoke.
	f.emit(evt(alice, alice, "E1", false, now.Add(2*time.Second), &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: &waCommon.MessageKey{ID: proto.String("M1")},
		EditedMessage: &waE2E.Message{Conversation: proto.String("hello, edited")}}}))
	f.emit(evt(alice, alice, "R1", false, now.Add(3*time.Second), &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: &waCommon.MessageKey{ID: proto.String("M2")}}}))
	ms, _ = h.a.Messages(ctx, account.MessagesQuery{Chat: alice.String()})
	if len(ms) != 2 || !ms[0].Deleted || ms[0].Text != "" || ms[1].Text != "hello, edited" || !ms[1].Edited {
		t.Fatalf("edit/revoke: %+v", ms)
	}

	// The person answers from the phone: unread resets; receipts raise the ack.
	f.emit(evt(alice, ownPN, "O1", true, now.Add(4*time.Second), text("mine")))
	if c, _ := h.a.Chat(ctx, alice.String()); c.Unread != 0 {
		t.Errorf("unread after own message: %d", c.Unread)
	}
	f.emit(&events.Receipt{MessageSource: types.MessageSource{Chat: alice, Sender: alice}, MessageIDs: []types.MessageID{"O1"},
		Type: types.ReceiptTypeRead})
	f.emit(&events.Receipt{MessageSource: types.MessageSource{Chat: alice, Sender: alice}, MessageIDs: []types.MessageID{"O1"},
		Type: types.ReceiptTypeDelivered})
	if r, _ := h.ms.GetMessage(ctx, alice.String(), "O1"); r.Msg.Ack != "read" || !r.Msg.FromMe || r.Msg.From != "" {
		t.Errorf("ack: %+v", r.Msg)
	}

	// Group: sender name from the contact store, LID sender mapped to the phone.
	lidBob := types.NewJID("222222222222222", types.HiddenUserServer)
	f.mu.Lock()
	f.lids[lidBob] = bob
	f.mu.Unlock()
	f.emit(evt(group, lidBob, "G1", false, now, text("in the group")))
	gm, _ := h.ms.GetMessage(ctx, group.String(), "G1")
	if gm.Msg.From != "Bob Saved" || gm.SenderJID != bob.String() || gm.Msg.FromPhone != "+447700900444" {
		t.Errorf("group sender: %+v %s", gm.Msg, gm.SenderJID)
	}
	if c, _ := h.a.Chat(ctx, group.String()); c.Kind != account.KindGroup || c.Sendable {
		t.Errorf("group before membership: %+v", c)
	}
	f.emit(&events.JoinedGroup{GroupInfo: types.GroupInfo{JID: group, GroupName: types.GroupName{Name: "Family"}}})
	if c, _ := h.a.Chat(ctx, group.String()); c.Name != "Family" || !c.Member || !c.Sendable {
		t.Errorf("joined group: %+v", c)
	}
	f.emit(&events.GroupInfo{JID: group, Leave: []types.JID{ownLID}})
	if c, _ := h.a.Chat(ctx, group.String()); c.Member || c.Sendable {
		t.Errorf("left group: %+v", c)
	}
	f.emit(&events.GroupInfo{JID: group, Join: []types.JID{ownPN}, Name: &types.GroupName{Name: "Family 2"}})
	if c, _ := h.a.Chat(ctx, group.String()); !c.Member || c.Name != "Family 2" {
		t.Errorf("rejoined group: %+v", c)
	}

	// App state from the phone.
	f.emit(&events.Contact{JID: alice, Action: &waSyncAction.ContactAction{FullName: proto.String("Alice Saved")}})
	f.emit(&events.Mute{JID: alice, Action: &waSyncAction.MuteAction{Muted: proto.Bool(true)}})
	f.emit(&events.Archive{JID: alice, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}})
	f.emit(&events.MarkChatAsRead{JID: alice, Action: &waSyncAction.MarkChatAsReadAction{Read: proto.Bool(false)}})
	c, _ = h.a.Chat(ctx, alice.String())
	if c.Name != "Alice Saved" || !c.Muted || !c.Archived || c.Unread != 1 {
		t.Errorf("app state: %+v", c)
	}
	f.emit(&events.Receipt{MessageSource: types.MessageSource{Chat: alice, Sender: ownPN, IsFromMe: true}, Type: types.ReceiptTypeReadSelf})
	if c, _ := h.a.Chat(ctx, alice.String()); c.Unread != 0 {
		t.Errorf("read on the phone: %d", c.Unread)
	}

	// Skipped: statuses, newsletters, reactions; a contact event of an unknown chat creates nothing.
	f.emit(evt(types.StatusBroadcastJID, alice, "S1", false, now, text("status")))
	f.emit(evt(types.NewJID("1", types.NewsletterServer), alice, "N1", false, now, text("news")))
	f.emit(evt(alice, alice, "X1", false, now, &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("+1")}}))
	f.emit(&events.Contact{JID: types.NewJID("48999", types.DefaultUserServer), Action: &waSyncAction.ContactAction{FullName: proto.String("N")}})
	cs, _ := h.a.Chats(ctx, account.ChatFilter{})
	if len(cs) != 2 {
		t.Errorf("chats: %+v", cs)
	}
	if _, err := h.ms.GetMessage(ctx, alice.String(), "X1"); !errors.Is(err, msgstore.ErrNotFound) {
		t.Error("a reaction is stored")
	}
	// Too old for the retention window.
	f.emit(evt(alice, alice, "OLD", false, time.Now().Add(-200*24*time.Hour), text("old")))
	if _, err := h.ms.GetMessage(ctx, alice.String(), "OLD"); !errors.Is(err, msgstore.ErrNotFound) {
		t.Error("an expired message is stored")
	}
}

func TestChatsFilter(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Hour)
	f.emit(evt(alice, alice, "A", false, now, text("a")))
	f.emit(evt(bob, bob, "B", true, now.Add(time.Minute), text("b")))
	f.emit(evt(group, bob, "G", false, now.Add(2*time.Minute), text("g")))
	all, _ := h.a.Chats(ctx, account.ChatFilter{})
	if len(all) != 3 || all[0].Ref != group.String() || all[2].Ref != alice.String() {
		t.Fatalf("order: %+v", all)
	}
	for f, want := range map[account.ChatFilter]int{
		{UnreadOnly: true}: 2, {Kind: account.KindGroup}: 1, {Kind: account.KindPerson}: 2, {Name: "900444"}: 1,
		{Name: "PUSH"}: 1, {Limit: 1}: 1, {Name: "nobody"}: 0,
	} {
		if cs, _ := h.a.Chats(ctx, f); len(cs) != want {
			t.Errorf("%+v: %d", f, len(cs))
		}
	}
	if _, err := h.a.Chat(ctx, "nobody@s.whatsapp.net"); !errors.Is(err, account.ErrNotFound) {
		t.Errorf("unknown chat: %v", err)
	}
	if _, err := h.a.Messages(ctx, account.MessagesQuery{Chat: "nobody@s.whatsapp.net"}); !errors.Is(err, account.ErrNotFound) {
		t.Errorf("messages of an unknown chat: %v", err)
	}
	if len(f.marked) != 0 {
		t.Error("reading marked something read")
	}
}

func TestRefreshGroups(t *testing.T) {
	h := newHarness(t, true)
	f := h.fake()
	ctx := context.Background()
	other := types.NewJID("120363000000000002", types.GroupServer)
	_ = h.ms.PutChat(ctx, msgstore.Chat{JID: other.String(), Kind: account.KindGroup, Member: true})
	f.mu.Lock()
	f.groups = []*types.GroupInfo{{JID: group, GroupName: types.GroupName{Name: "Kids"}}}
	f.loggedIn = true
	f.mu.Unlock()
	f.emit(&events.Connected{})
	eventually(t, func() bool {
		c, err := h.ms.GetChat(ctx, group.String())
		o, _ := h.ms.GetChat(ctx, other.String())
		return err == nil && c.Member && c.GroupName == "Kids" && !o.Member
	})
}

func TestEventPanicRecovered(t *testing.T) {
	h := connected(t)
	f := h.fake()
	f.mu.Lock()
	f.panicOnPN = "panic value with a secret"
	f.mu.Unlock()
	lid := types.NewJID("333", types.HiddenUserServer)
	f.emit(evt(lid, lid, "P1", false, time.Now(), text("x")))
	f.mu.Lock()
	f.panicOnPN = nil
	f.mu.Unlock()
	f.emit(evt(alice, alice, "P2", false, time.Now(), text("still alive")))
	if _, err := h.ms.GetMessage(context.Background(), alice.String(), "P2"); err != nil {
		t.Fatalf("after a panic: %v", err)
	}
}

func TestLogout(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	f.emit(evt(alice, alice, "M1", false, time.Now(), text("x")))
	if err := h.a.Logout(ctx); err != nil {
		t.Fatal(err)
	}
	if f.count(&f.logouts) != 1 || f.count(&f.disconnects) == 0 || h.devs.wipes != 1 || h.mem.Count("acc", "sub") != 0 {
		t.Fatalf("logout: logouts %d wipes %d docs %d", f.logouts, h.devs.wipes, h.mem.Count("acc", "sub"))
	}
	if st := h.status(); st.State != account.StateNotPaired || !st.PairedAt.IsZero() {
		t.Errorf("after logout: %+v", st)
	}
	for _, err := range []error{
		func() error { _, err := h.a.Chats(ctx, account.ChatFilter{}); return err }(),
		func() error {
			_, err := h.a.Send(ctx, account.SendRequest{Key: "k", Chat: alice.String(), Text: "x"})
			return err
		}(),
		func() error { _, err := h.a.StartPairing(ctx, "+447700900222"); return err }(),
	} {
		if !errors.Is(err, account.ErrUnavailable) {
			t.Errorf("after logout: %v", err)
		}
	}
	// Events of the old client are dropped.
	f.emit(evt(alice, alice, "M2", false, time.Now(), text("x")))
	if h.mem.Count("acc", "sub") != 0 {
		t.Error("an event after logout stored something")
	}
}

func TestShutdownOnContext(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx, cancel := context.WithCancel(context.Background())
	a, err := New(ctx, h.a.d)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	eventually(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.closed
	})
	_ = f
}

// TestWithRealDeviceStore runs New and a pairing over the real sealed whatsmeow store (in memory).
func TestWithRealDeviceStore(t *testing.T) {
	devs, err := wastore.NewMemory("acc", "sub", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	ms, _ := msgstore.NewMemory("acc", "sub", make([]byte, 32), msgstore.Options{})
	var made []*store.Device
	a, err := New(context.Background(), Deps{Account: "acc", Person: "sub", Devices: devs, Messages: ms,
		NewClient: func(d *store.Device, _ waLog.Logger) Client {
			made = append(made, d)
			f := newFakeClient()
			f.onConnect = func(f *fakeClient) { f.emit(&events.QR{}) }
			return f
		}})
	if err != nil {
		t.Fatal(err)
	}
	if st, _ := a.Status(context.Background()); st.State != account.StateNotPaired {
		t.Fatalf("%+v", st)
	}
	if _, err := a.StartPairing(context.Background(), "+447700900222"); err != nil {
		t.Fatal(err)
	}
	if len(made) != 1 || made[0].NoiseKey == nil || made[0].Container == nil {
		t.Fatalf("device: %+v", made)
	}
}
