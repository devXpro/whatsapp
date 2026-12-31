package worker

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// TestHistoryWireNumbers: the field numbers the stream parser reads are the ones of the vendored descriptors.
func TestHistoryWireNumbers(t *testing.T) {
	num := func(m proto.Message, name protoreflect.Name) protowire.Number {
		fd := m.ProtoReflect().Descriptor().Fields().ByName(name)
		if fd == nil {
			t.Fatalf("no field %s", name)
		}
		return fd.Number()
	}
	hs := &waHistorySync.HistorySync{}
	for want, got := range map[protowire.Number]protowire.Number{
		num(hs, "syncType"): hsSyncType, num(hs, "conversations"): hsConversations, num(hs, "chunkOrder"): hsChunkOrder,
		num(hs, "progress"): hsProgress, num(hs, "pushnames"): hsPushnames, num(hs, "globalSettings"): hsGlobalSettings,
		num(hs, "phoneNumberToLidMappings"): hsMappings, num(hs, "companionMetaNonce"): hsCompanionNonce,
		num(hs, "nctSalt"): hsNctSalt, num(&waHistorySync.Conversation{}, "messages"): convMessages,
		num(&waHistorySync.HistorySyncMsg{}, "message"):  hmMessage,
		num(&waWeb.WebMessageInfo{}, "messageTimestamp"): wmTimestamp,
	} {
		if want != got {
			t.Errorf("field %d is %d in the descriptor", got, want)
		}
	}
}

// field appends a length-delimited field.
func field(b []byte, num protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func marshal(t testing.TB, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// hostileSize is the size of each hostile blob: 8 MiB of tiny entries.
const hostileSize = 8 << 20

// hostileBlobs are 8 MiB blobs whose entries are as small as the wire allows, each aimed at one list.
func hostileBlobs(t testing.TB, now time.Time) map[string][]byte {
	t.Helper()
	recent := protowire.AppendTag(nil, hsSyncType, protowire.VarintType)
	recent = protowire.AppendVarint(recent, uint64(waHistorySync.HistorySync_RECENT))
	pushType := protowire.AppendTag(nil, hsSyncType, protowire.VarintType)
	pushType = protowire.AppendVarint(pushType, uint64(waHistorySync.HistorySync_PUSH_NAME))
	repeat := func(head, entry []byte) []byte {
		return append(bytes.Clone(head), bytes.Repeat(entry, (hostileSize-len(head))/len(entry))...)
	}
	conv := func(id string, rest []byte) []byte {
		c := field(nil, 1, []byte(id))
		return field(bytes.Clone(recent), hsConversations, append(c, rest...))
	}
	out := map[string][]byte{
		// B2's measurement: a Conversation with an empty id in 4 bytes (x190 when parsed whole).
		"empty conversations": repeat(recent, field(nil, hsConversations, field(nil, 1, nil))),
		"empty push names":    repeat(pushType, field(nil, hsPushnames, nil)),
		"empty LID mappings":  repeat(recent, field(nil, hsMappings, nil)),
		// One conversation of 2-byte messages without a message, and one of 3-byte group participants.
		"empty messages":      conv(alice.String(), bytes.Repeat(field(nil, convMessages, nil), hostileSize/2)),
		"tiny participants":   conv(alice.String(), bytes.Repeat(field(nil, 20, nil), hostileSize/3)),
		"stale messages":      nil,
		"valid conversations": nil,
		"recent messages":     nil,
		"one fat message":     nil,
	}
	// Messages with a timestamp but older than the retention window: picked out without being decoded.
	stale := field(nil, hmMessage, protowire.AppendVarint(protowire.AppendTag(nil, wmTimestamp, protowire.VarintType), 1))
	staleEntry := field(nil, convMessages, stale)
	out["stale messages"] = conv(alice.String(), bytes.Repeat(staleEntry, hostileSize/len(staleEntry)))
	// Distinct valid conversations: each one makes a chat, up to HistoryChats.
	var b []byte
	b = append(b, recent...)
	for i := 0; len(b) < hostileSize; i++ {
		b = field(b, hsConversations, field(nil, 1, []byte(fmt.Sprintf("48%09d@s.whatsapp.net", i))))
	}
	out["valid conversations"] = b
	// Valid recent messages in one chat: the newest HistoryPerChat are decoded and stored.
	var msgs []byte
	for i := 0; len(msgs) < hostileSize; i++ {
		msgs = field(msgs, convMessages, marshal(t, webMsg(alice, fmt.Sprintf("M%d", i), false,
			now.Add(-time.Duration(i)*time.Second), "", text("x"))))
	}
	out["recent messages"] = conv(alice.String(), msgs)
	// One message of 8 MiB of empty user receipts (field 40 of WebMessageInfo).
	wm := marshal(t, &waWeb.WebMessageInfo{Key: &waCommon.MessageKey{RemoteJID: proto.String(alice.String()),
		ID: proto.String("FAT")}, MessageTimestamp: proto.Uint64(unix(now))})
	wm = append(wm, bytes.Repeat(field(nil, 40, nil), hostileSize/3)...)
	out["one fat message"] = conv(alice.String(), field(nil, convMessages, field(nil, hmMessage, wm)))
	return out
}

// TestHistoryAmplification: no 8 MiB blob of tiny entries makes the worker allocate more than 64 MiB to stream it
// (whole, B2 measured 1.5 GiB for the first one). TotalAlloc counts every allocation, so it bounds the peak too.
func TestHistoryAmplification(t *testing.T) {
	const bound = 64 << 20
	now := time.Now()
	for name, raw := range hostileBlobs(t, now) {
		t.Run(name, func(t *testing.T) {
			h := connected(t, withLimits(Limits{SyncIdle: time.Hour}))
			f := h.fake()
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			_, err := h.a.applyHistory(f, raw)
			runtime.ReadMemStats(&after)
			if err != nil {
				t.Fatalf("a well-formed blob was dropped: %v", err)
			}
			grew := after.TotalAlloc - before.TotalAlloc
			t.Logf("%d MiB allocated for %d MiB", grew>>20, len(raw)>>20)
			if grew > bound {
				t.Fatalf("streaming %s allocated %d MiB (bound %d MiB)", name, grew>>20, bound>>20)
			}
			ctx := context.Background()
			switch name {
			case "valid conversations":
				last := fmt.Sprintf("48%09d@s.whatsapp.net", DefaultLimits.HistoryChats-1)
				past := fmt.Sprintf("48%09d@s.whatsapp.net", DefaultLimits.HistoryChats)
				if _, err := h.ms.GetChat(ctx, last); err != nil {
					t.Errorf("the last chat within HistoryChats: %v", err)
				}
				if _, err := h.ms.GetChat(ctx, past); err == nil {
					t.Error("a chat past HistoryChats was kept")
				}
			case "recent messages":
				ms, _ := h.ms.Messages(ctx, alice.String(), time.Time{}, 0)
				if len(ms) != DefaultLimits.HistoryPerChat || ms[0].Msg.ID != "M0" {
					t.Errorf("%d messages kept, newest %+v", len(ms), ms[0].Msg.ID)
				}
			case "one fat message":
				if _, err := h.ms.GetMessage(ctx, alice.String(), "FAT"); err == nil {
					t.Error("a message over historyItemCost was decoded")
				}
			case "tiny participants":
				if _, err := h.ms.GetChat(ctx, alice.String()); err == nil {
					t.Error("a conversation over historyItemCost was kept")
				}
			}
		})
	}
}

// TestHistoryStreamCaps: the lists of one blob are capped (conversations, push names, mappings, messages a chat),
// the newest messages are kept by their wire time, a message or conversation that does not decode is skipped
// without dropping the rest, and whatsmeow gets the header first and then each conversation with its kept messages.
func TestHistoryStreamCaps(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	h := connected(t, withLimits(Limits{HistoryPerChat: 2, HistoryChats: 4, HistoryNames: 2, SyncIdle: time.Hour}))
	carol, dave := types.NewJID("447700900666", types.DefaultUserServer), types.NewJID("447700900888", types.DefaultUserServer)
	f := h.fake()
	at := func(d time.Duration) time.Time { return now.Add(-d) }
	hs := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_RECENT.Enum(), Progress: proto.Uint32(42),
		NctSalt: []byte("salt"),
		PhoneNumberToLidMappings: []*waHistorySync.PhoneNumberToLIDMapping{{PnJID: proto.String("1@s.whatsapp.net")},
			{PnJID: proto.String("2@s.whatsapp.net")}, {PnJID: proto.String("3@s.whatsapp.net")}},
		Conversations: []*waHistorySync.Conversation{
			{ID: proto.String(alice.String()), TcToken: []byte("tc"), Messages: []*waHistorySync.HistorySyncMsg{
				webMsg(alice, "A-OLD", false, at(3*time.Hour), "", text("old")),
				webMsg(alice, "A-NEW", false, at(time.Hour), "", text("new")),
				webMsg(alice, "A-STALE", false, at(200*24*time.Hour), "", text("past the retention")),
				{}, // no message
				webMsg(alice, "A-MID", false, at(2*time.Hour), "", text("mid")),
			}},
			{ID: proto.String(bob.String()), Messages: []*waHistorySync.HistorySyncMsg{
				webMsg(bob, "B1", false, at(time.Minute), "", text("b"))}},
			{ID: proto.String("status@broadcast"), Messages: []*waHistorySync.HistorySyncMsg{
				webMsg(alice, "S1", false, at(time.Minute), "", text("status"))}},
		}}
	raw := marshal(t, hs)
	// A message that does not decode (its key is missing, a required field) is skipped, the chat kept; the fifth
	// conversation is past HistoryChats.
	broken := field(nil, hmMessage, protowire.AppendVarint(protowire.AppendTag(nil, wmTimestamp, protowire.VarintType),
		unix(now)))
	raw = field(raw, hsConversations, append(field(nil, 1, []byte(dave.String())), field(nil, convMessages, broken)...))
	raw = field(raw, hsConversations, field(nil, 1, []byte(carol.String())))
	progress, err := h.a.applyHistory(f, raw)
	if err != nil || progress != 42 {
		t.Fatalf("progress %d, %v", progress, err)
	}
	ids := func(chat string) []string {
		rs, _ := h.ms.Messages(ctx, chat, time.Time{}, 0)
		var out []string
		for _, r := range rs {
			out = append(out, r.Msg.ID)
		}
		return out
	}
	if got := fmt.Sprint(ids(alice.String())); got != "[A-NEW A-MID]" {
		t.Errorf("alice keeps %s", got)
	}
	if got := fmt.Sprint(ids(bob.String())); got != "[B1]" {
		t.Errorf("bob keeps %s", got)
	}
	if _, err := h.a.Chat(ctx, carol.String()); err == nil {
		t.Error("a conversation past HistoryChats was kept")
	}
	if c, err := h.a.Chat(ctx, dave.String()); err != nil || c.HasHistory {
		t.Errorf("a conversation with a broken message: %+v %v", c, err)
	}

	f.mu.Lock()
	parts := f.parts
	f.mu.Unlock()
	if len(parts) < 4 || parts[0].salt != "salt" || len(parts[0].convs) != 0 {
		t.Fatalf("the header is not handed over first: %+v", parts)
	}
	if got := parts[1].mappings; got != 2 {
		t.Errorf("%d mappings handed over, want HistoryNames", got)
	}
	var convs []string
	for _, p := range parts[2:] {
		convs = append(convs, p.convs...)
	}
	want := fmt.Sprint([]string{alice.String() + ":2:tc", bob.String() + ":1:", "status@broadcast:0:", dave.String() + ":0:"})
	if fmt.Sprint(convs) != want {
		t.Errorf("conversations handed over: %v, want %v", convs, want)
	}

	// Push names are capped too, and a malformed blob is dropped whole.
	h2 := connected(t, withLimits(Limits{HistoryNames: 2, SyncIdle: time.Hour}))
	for _, j := range []types.JID{alice, bob, carol} {
		if err := h2.ms.PutChat(ctx, msgstore.Chat{JID: j.String(), Kind: account.KindPerson}); err != nil {
			t.Fatal(err)
		}
	}
	pn := marshal(t, &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_PUSH_NAME.Enum(),
		Pushnames: []*waHistorySync.Pushname{{ID: proto.String(alice.String()), Pushname: proto.String("A")},
			{ID: proto.String(bob.String()), Pushname: proto.String("B")},
			{ID: proto.String(carol.String()), Pushname: proto.String("C")}}})
	if _, err := h2.a.applyHistory(h2.fake(), pn); err != nil {
		t.Fatal(err)
	}
	if c, _ := h2.ms.GetChat(ctx, bob.String()); c.PushName != "B" {
		t.Errorf("bob's push name: %q", c.PushName)
	}
	if c, _ := h2.ms.GetChat(ctx, carol.String()); c.PushName != "" {
		t.Error("a push name past HistoryNames was kept")
	}
	noType := field(nil, hsConversations, field(nil, 1, []byte(alice.String())))
	for _, bad := range [][]byte{append(bytes.Clone(raw), 0xff), {0x12, 0x05, 0x0a}, noType} {
		if _, err := h2.a.applyHistory(h2.fake(), bad); err == nil {
			t.Errorf("a malformed blob (%x...) was applied", bad[:min(4, len(bad))])
		}
	}
}

// TestDecodedCost: the estimate is at least what proto.Unmarshal really allocates for hostile shapes (so a cap on it
// holds), and refuses what passes its budget.
func TestDecodedCost(t *testing.T) {
	now := time.Now()
	shapes := map[string]struct {
		m proto.Message
		b []byte
	}{
		"conversations":  {&waHistorySync.HistorySync{}, bytes.Repeat(field(nil, hsConversations, field(nil, 1, nil)), 1<<16)},
		"participants":   {&waHistorySync.Conversation{}, append(field(nil, 1, []byte("x")), bytes.Repeat(field(nil, 20, nil), 1<<16)...)},
		"receipts":       {&waWeb.WebMessageInfo{}, bytes.Repeat(field(nil, 40, nil), 1<<16)},
		"a real message": {&waHistorySync.HistorySyncMsg{}, marshal(t, webMsg(alice, "R", true, now, "", text("hello")))},
	}
	for name, s := range shapes {
		est, ok := decodedCost(s.m.ProtoReflect().Descriptor(), s.b, 0, 1<<30)
		if !ok {
			t.Fatalf("%s: refused under a 1 GiB budget", name)
		}
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		m := s.m.ProtoReflect().New().Interface()
		_ = proto.UnmarshalOptions{AllowPartial: true}.Unmarshal(s.b, m)
		runtime.ReadMemStats(&after)
		allocated := after.TotalAlloc - before.TotalAlloc
		t.Logf("%s: %d bytes on the wire, %d estimated, %d allocated", name, len(s.b), est, allocated)
		if uint64(est) < allocated/2 { //nolint:gosec // G115: a positive estimate
			t.Errorf("%s: estimated %d, allocated %d", name, est, allocated)
		}
		if _, ok := decodedCost(s.m.ProtoReflect().Descriptor(), s.b, 0, est-1); ok {
			t.Errorf("%s: not refused under its own estimate", name)
		}
	}
	// Malformed bytes and nesting past costDepth are refused.
	if _, ok := decodedCost((&waWeb.WebMessageInfo{}).ProtoReflect().Descriptor(), []byte{0x12, 0x05}, 0, 1<<20); ok {
		t.Error("a truncated field was accepted")
	}
	// Message.viewOnceMessage is a FutureProofMessage whose message is a Message again: two levels a turn.
	msgDesc := (&waE2E.Message{}).ProtoReflect().Descriptor()
	viewOnce := msgDesc.Fields().ByName("viewOnceMessage")
	inner := viewOnce.Message().Fields().ByName("message").Number()
	nest := func(turns int) []byte {
		var b []byte
		for range turns {
			b = field(nil, viewOnce.Number(), field(nil, inner, b))
		}
		return b
	}
	if _, ok := decodedCost(msgDesc, nest(costDepth/2-1), 0, 1<<20); !ok {
		t.Error("nesting within costDepth was refused")
	}
	if _, ok := decodedCost(msgDesc, nest(costDepth/2+1), 0, 1<<20); ok {
		t.Error("nesting past costDepth was accepted")
	}
}
