package worker

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

func webMsg(chat types.JID, id string, fromMe bool, at time.Time, participant string, m *waE2E.Message) *waHistorySync.HistorySyncMsg {
	w := &waWeb.WebMessageInfo{Key: &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(fromMe),
		ID: proto.String(id)}, MessageTimestamp: proto.Uint64(unix(at)), Message: m}
	if participant != "" {
		w.Participant = proto.String(participant)
	}
	return &waHistorySync.HistorySyncMsg{Message: w}
}

func zip(t *testing.T, raw []byte) []byte {
	t.Helper()
	var b bytes.Buffer
	w := zlib.NewWriter(&b)
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	return b.Bytes()
}

func blob(t *testing.T, hs *waHistorySync.HistorySync) []byte {
	t.Helper()
	raw, err := proto.Marshal(hs)
	if err != nil {
		t.Fatal(err)
	}
	return zip(t, raw)
}

// historyEvent is the notification the phone sends, as whatsmeow hands it on with ManualHistorySyncDownload.
func historyEvent(n *waE2E.HistorySyncNotification) *events.Message {
	return evt(ownPN, ownPN, "H"+fmt.Sprint(time.Now().UnixNano()), true, time.Now(), &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_HISTORY_SYNC_NOTIFICATION.Enum(),
			HistorySyncNotification: n}})
}

func sampleHistory(now time.Time) *waHistorySync.HistorySync {
	lidCarol := types.NewJID("444444444444444", types.HiddenUserServer)
	carol := types.NewJID("447700900666", types.DefaultUserServer)
	return &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum(), Progress: proto.Uint32(50),
		Conversations: []*waHistorySync.Conversation{
			{ID: proto.String(alice.String()), UnreadCount: proto.Uint32(3), Archived: proto.Bool(true),
				MuteEndTime: proto.Uint64(unix(now.Add(time.Hour))), DisplayName: proto.String("Alice H"),
				Messages: []*waHistorySync.HistorySyncMsg{
					webMsg(alice, "HA2", true, now.Add(-time.Hour), "", text("mine")),
					webMsg(alice, "HA1", false, now.Add(-2*time.Hour), "", text("from alice")),
					webMsg(alice, "HOLD", false, now.Add(-365*24*time.Hour), "", text("too old")),
				}},
			{ID: proto.String(group.String()), Name: proto.String("Group H"), Messages: []*waHistorySync.HistorySyncMsg{
				webMsg(group, "HG1", false, now.Add(-time.Hour), bob.String(), text("in group")),
			}},
			{ID: proto.String(lidCarol.String()), PnJID: proto.String(carol.String()), Messages: []*waHistorySync.HistorySyncMsg{
				webMsg(lidCarol, "HC1", false, now.Add(-time.Hour), "", text("carol via lid")),
			}},
			{ID: proto.String("status@broadcast"), Messages: []*waHistorySync.HistorySyncMsg{
				webMsg(types.StatusBroadcastJID, "HS1", false, now, bob.String(), text("status")),
			}},
			{ID: proto.String("not a jid@@")},
		}}
}

func TestHistoryInline(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	now := time.Now()
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: blob(t, sampleHistory(now))}))
	eventually(t, func() bool { return f.count(&f.stored) == 1 })
	eventually(t, func() bool { _, err := h.ms.GetChat(ctx, group.String()); return err == nil })
	c, err := h.a.Chat(ctx, alice.String())
	if err != nil || c.Unread != 3 || !c.Archived || !c.Muted || !c.HasHistory || c.Name != "~Alice H" || c.Last == nil || c.Last.ID != "HA2" {
		t.Fatalf("alice: %+v %v", c, err)
	}
	ms, _ := h.a.Messages(ctx, account.MessagesQuery{Chat: alice.String()})
	if len(ms) != 2 || !ms[0].FromMe || ms[1].Text != "from alice" {
		t.Fatalf("alice messages: %+v", ms)
	}
	if g, _ := h.a.Chat(ctx, group.String()); g.Name != "Group H" || g.Kind != account.KindGroup {
		t.Errorf("group: %+v", g)
	}
	if r, err := h.ms.GetMessage(ctx, group.String(), "HG1"); err != nil || r.SenderJID != bob.String() {
		t.Errorf("group message: %+v %v", r, err)
	}
	if _, err := h.ms.GetMessage(ctx, "447700900666@s.whatsapp.net", "HC1"); err != nil {
		t.Errorf("LID conversation not stored under the phone: %v", err)
	}
	if cs, _ := h.a.Chats(ctx, account.ChatFilter{}); len(cs) != 3 {
		t.Errorf("chats: %d", len(cs))
	}
	if !h.status().Syncing {
		t.Error("not syncing")
	}
	if f.count(&f.deleted) != 0 {
		t.Error("an inline payload was deleted from the server")
	}
	// Live history does not count as unread; progress 100 ends syncing.
	done := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_RECENT.Enum(), Progress: proto.Uint32(100)}
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: blob(t, done)}))
	eventually(t, func() bool { return !h.status().Syncing })

	// Push names.
	pn := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_PUSH_NAME.Enum(),
		Pushnames: []*waHistorySync.Pushname{{ID: proto.String(bob.String()), Pushname: proto.String("Bobby")}}}
	_ = h.ms.PutChat(ctx, msgstore.Chat{JID: bob.String(), Kind: account.KindPerson})
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: blob(t, pn)}))
	eventually(t, func() bool { c, _ := h.ms.GetChat(ctx, bob.String()); return c.PushName == "Bobby" })

	// A notification that is not from the person's own phone is ignored.
	foreign := historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: blob(t, sampleHistory(now))})
	foreign.Info.IsFromMe = false
	f.emit(foreign)
}

func TestHistoryDownloadAndCaps(t *testing.T) {
	lim := Limits{HistoryCompressed: 64 << 10, HistoryRaw: 1 << 20, HistoryPerChat: 2, SyncIdle: time.Hour}
	h := connected(t, withLimits(lim))
	f := h.fake()
	ctx := context.Background()
	now := time.Now()
	stored := func() int { return f.count(&f.stored) }

	// A downloaded blob with more messages than the per-chat cap: the newest two are kept.
	many := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_FULL.Enum(), Conversations: []*waHistorySync.Conversation{{
		ID: proto.String(bob.String()), Messages: []*waHistorySync.HistorySyncMsg{
			webMsg(bob, "B1", false, now.Add(-3*time.Hour), "", text("1")),
			webMsg(bob, "B3", false, now.Add(-1*time.Hour), "", text("3")),
			webMsg(bob, "B2", false, now.Add(-2*time.Hour), "", text("2")),
		}}}}
	f.mu.Lock()
	f.downloads["/v/hist1"] = blob(t, many)
	f.mu.Unlock()
	f.emit(historyEvent(&waE2E.HistorySyncNotification{DirectPath: proto.String("/v/hist1"), FileLength: proto.Uint64(100)}))
	eventually(t, func() bool { return stored() == 1 })
	eventually(t, func() bool { return f.count(&f.deleted) == 1 })
	rs, _ := h.ms.Messages(ctx, bob.String(), time.Time{}, 0)
	if len(rs) != 2 || rs[0].Msg.ID != "B3" || rs[1].Msg.ID != "B2" {
		t.Fatalf("per-chat cap: %v", rs)
	}

	// A zlib bomb: 16 MiB of zeros in a few KiB, against a 1 MiB cap.
	bomb := zip(t, make([]byte, 16<<20))
	if int64(len(bomb)) > lim.HistoryCompressed {
		t.Fatalf("bomb is %d bytes", len(bomb))
	}
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: bomb}))

	// A declared size over the cap is not downloaded at all.
	dl := f.count(&f.dlCalls)
	f.emit(historyEvent(&waE2E.HistorySyncNotification{DirectPath: proto.String("/v/huge"), FileLength: proto.Uint64(1 << 30)}))

	// A blob that lies about its size is cut off by the file cap.
	f.mu.Lock()
	f.downloads["/v/liar"] = make([]byte, 200<<10)
	f.mu.Unlock()
	f.emit(historyEvent(&waE2E.HistorySyncNotification{DirectPath: proto.String("/v/liar"), FileLength: proto.Uint64(10)}))

	// An inline payload over the cap, garbage and a broken protobuf.
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: make([]byte, lim.HistoryCompressed+1)}))
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: []byte("not zlib")}))
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: zip(t, []byte{0xff, 0xff, 0xff})}))
	// A download error.
	f.emit(historyEvent(&waE2E.HistorySyncNotification{DirectPath: proto.String("/v/missing")}))

	// The worker survives all of it and still processes a good blob, in order after the bad ones.
	good := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_RECENT.Enum(), Conversations: []*waHistorySync.Conversation{{
		ID: proto.String(alice.String()), Messages: []*waHistorySync.HistorySyncMsg{webMsg(alice, "AFTER", false, now, "", text("ok"))}}}}
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: blob(t, good)}))
	eventually(t, func() bool { _, err := h.ms.GetMessage(ctx, alice.String(), "AFTER"); return err == nil })
	if stored() != 2 {
		t.Errorf("blobs stored: %d (bad ones must be dropped)", stored())
	}
	if got := f.count(&f.dlCalls); got != dl+2 { // liar and missing, not huge
		t.Errorf("downloads: %d, want %d", got, dl+2)
	}
}

func TestInflate(t *testing.T) {
	data := zip(t, bytes.Repeat([]byte("a"), 1000))
	if out, err := inflate(data, 1000); err != nil || len(out) != 1000 {
		t.Errorf("exact cap: %d %v", len(out), err)
	}
	if _, err := inflate(data, 999); !errors.Is(err, errCap) {
		t.Errorf("over cap: %v", err)
	}
	if _, err := inflate([]byte("x"), 10); err == nil {
		t.Error("garbage inflates")
	}
	trunc := data[:len(data)/2]
	if _, err := inflate(trunc, 1000); err == nil {
		t.Error("a truncated stream inflates")
	}
}

func TestMemFile(t *testing.T) {
	f := newMemFile(10)
	if n, err := f.Write([]byte("hello")); n != 5 || err != nil {
		t.Fatal(n, err)
	}
	if _, err := f.Write([]byte("worlds")); !errors.Is(err, errCap) {
		t.Fatalf("over cap: %v", err)
	}
	if _, err := f.WriteAt([]byte("HE"), 0); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 3)
	if n, err := f.ReadAt(b, 3); n != 2 || string(b[:n]) != "lo" || err == nil {
		t.Errorf("read at: %q %v", b[:n], err)
	}
	if _, err := f.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	all := make([]byte, 20)
	n, _ := f.Read(all)
	if string(all[:n]) != "HEllo" {
		t.Errorf("read %q", all[:n])
	}
	if err := f.Truncate(2); err != nil || string(f.Bytes()) != "HE" {
		t.Errorf("truncate: %q", f.Bytes())
	}
	if err := f.Truncate(11); !errors.Is(err, errCap) {
		t.Errorf("grow past cap: %v", err)
	}
	if st, _ := f.Stat(); st.Size() != 2 || st.IsDir() {
		t.Errorf("stat %d", st.Size())
	}
	if _, err := f.Seek(-1, 0); err == nil {
		t.Error("negative seek")
	}
	if _, err := f.WriteAt([]byte("x"), -1); err == nil {
		t.Error("negative write")
	}
}

func unix(t time.Time) uint64 { return uint64(max(t.Unix(), 0)) }
