package worker

import (
	"bytes"
	"compress/zlib"
	"context"
	"io"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
)

// seedMessages are waE2E messages of every kind the converter reads, as the bytes a fuzzer starts from.
func seedMessages(tb testing.TB) [][]byte {
	tb.Helper()
	big := string(bytes.Repeat([]byte("é"), maxTextBytes))
	ms := []*waE2E.Message{
		{Conversation: proto.String("hi")},
		{Conversation: proto.String(big)},
		{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(big),
			ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("x"), IsForwarded: proto.Bool(true)}}},
		{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("c"), DirectPath: proto.String("/v/t62/x"),
			MediaKey: make([]byte, 32), FileLength: proto.Uint64(1 << 63), Width: proto.Uint32(1 << 31)}},
		{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("t"),
			ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String(string(bytes.Repeat([]byte("s"), 4000)))}}},
		{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String(string(bytes.Repeat([]byte("m"), 4000))),
			DirectPath: proto.String("/p")}},
		{VideoMessage: &waE2E.VideoMessage{DirectPath: proto.String("/p"), Seconds: proto.Uint32(1 << 31)}},
		{AudioMessage: &waE2E.AudioMessage{PTT: proto.Bool(true), DirectPath: proto.String("/p")}},
		{DocumentMessage: &waE2E.DocumentMessage{FileName: proto.String(big), Caption: proto.String(big)}},
		{StickerMessage: &waE2E.StickerMessage{DirectPath: proto.String("/s")}},
		{LocationMessage: &waE2E.LocationMessage{DegreesLatitude: proto.Float64(1e308), Name: proto.String(big)}},
		{LiveLocationMessage: &waE2E.LiveLocationMessage{Caption: proto.String(big)}},
		{ContactMessage: &waE2E.ContactMessage{DisplayName: proto.String(big)}},
		{ContactsArrayMessage: &waE2E.ContactsArrayMessage{Contacts: []*waE2E.ContactMessage{
			{DisplayName: proto.String(big)}, {DisplayName: proto.String(big)}}}},
		{PollCreationMessage: &waE2E.PollCreationMessage{Name: proto.String(big),
			Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String(big)}}}},
		{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(),
			Key: &waCommon.MessageKey{ID: proto.String("T")}}},
		{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
			Key:           &waCommon.MessageKey{ID: proto.String("T")},
			EditedMessage: &waE2E.Message{Conversation: proto.String("edited")}}},
		{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
			Key:           &waCommon.MessageKey{ID: proto.String("T")},
			EditedMessage: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{}}}},
		{ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("x")}},
		{},
	}
	var out [][]byte
	for _, m := range ms {
		b, err := proto.Marshal(m)
		if err != nil {
			tb.Fatal(err)
		}
		out = append(out, b)
	}
	return out
}

// checkStored is what any stored message must satisfy, whatever the sender wrote.
func checkStored(t *testing.T, m account.Message) {
	t.Helper()
	if len(m.Text) > maxTextBytes || !utf8.ValidString(m.Text) {
		t.Fatalf("a stored text is %d bytes or not UTF-8", len(m.Text))
	}
	if len(m.From) > maxTextBytes || !utf8.ValidString(m.From) {
		t.Fatalf("a stored sender name is %d bytes or not UTF-8", len(m.From))
	}
	switch m.Kind {
	case account.MsgText, account.MsgImage, account.MsgVideo, account.MsgAudio, account.MsgVoice, account.MsgDocument,
		account.MsgSticker, account.MsgLocation, account.MsgContact, account.MsgPoll, account.MsgOther:
	default:
		t.Fatalf("an unknown kind %q stored", m.Kind)
	}
	if len(m.ReplyTo) > maxStanza || !utf8.ValidString(m.ReplyTo) {
		t.Fatalf("a stored reply id of %d bytes or not UTF-8", len(m.ReplyTo))
	}
	if m.Media != nil && (len(m.Media.Mime) > maxMime || m.Media.Size < 0 || m.Media.Width < 0 || m.Media.Height < 0 || m.Media.Seconds < 0 ||
		len(m.Media.FileName) > maxTextBytes || !utf8.ValidString(m.Media.FileName) || !utf8.ValidString(m.Media.Mime)) {
		t.Fatalf("a stored media description is out of bounds: %+v", *m.Media)
	}
}

// TestClipAndShort: invalid UTF-8 is replaced, not trimmed away, and a long or invalid identifier is dropped.
func TestClipAndShort(t *testing.T) {
	long := strings.Repeat("a", 32000) + "\xff" + strings.Repeat("a", 1<<20)
	if got := clip(long); len(got) != maxTextBytes || !utf8.ValidString(got) {
		t.Fatalf("clip kept %d bytes", len(got))
	}
	if got := clip("x\xe9y"); got != "x\uFFFDy" {
		t.Fatalf("clip: %q", got)
	}
	if short(strings.Repeat("a", maxMime+1), maxMime) != "" || short("a\xff", maxMime) != "" || short("image/png", maxMime) == "" {
		t.Fatal("short")
	}
}

// FuzzConvertMessage: any waE2E.Message becomes a bounded, valid-UTF-8 content without a panic.
func FuzzConvertMessage(f *testing.F) {
	for _, b := range seedMessages(f) {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		m := &waE2E.Message{}
		if err := proto.Unmarshal(raw, m); err != nil {
			return
		}
		if s := outline(m); len(s) > maxOutline+len("…") || !utf8.ValidString(s) {
			t.Fatalf("an outline of %d bytes: %q", len(s), s)
		}
		cv := convertMessage(m)
		for _, s := range []string{cv.c.text} {
			if len(s) > maxTextBytes || !utf8.ValidString(s) {
				t.Fatalf("a converted text is %d bytes or not UTF-8", len(s))
			}
		}
		if cv.c.media != nil && (cv.c.media.Size < 0 || len(cv.c.media.FileName) > maxTextBytes ||
			!utf8.ValidString(cv.c.media.FileName)) {
			t.Fatal("a converted media description is out of bounds")
		}
		if (cv.act == actRevoke || cv.act == actEdit) && cv.target == "" {
			t.Fatal("a revoke or an edit without a target")
		}
	})
}

// FuzzStoreEvent: a live message event with arbitrary JIDs, ids, push name and content is stored (or skipped) without
// a panic, and everything the person then reads back is bounded.
func FuzzStoreEvent(f *testing.F) {
	for _, b := range seedMessages(f) {
		f.Add(b, alice.String(), alice.String(), "ID1", "Push", true, int64(1767000000))
	}
	f.Add([]byte{}, "", "", "", "", false, int64(0))
	f.Add([]byte{}, "120363000000000001@g.us", "111@lid", "ID2", "-", false, int64(-1<<62))
	f.Add([]byte{}, "status@broadcast", "1:2@s.whatsapp.net", "ID3", "x", false, int64(1<<62))
	f.Add([]byte{}, "1@lid", "2@lid", "ID4", string(bytes.Repeat([]byte("p"), 1<<20)), false, int64(1))
	f.Fuzz(func(t *testing.T, raw []byte, chat, sender, id, push string, fromMe bool, ts int64) {
		m := &waE2E.Message{}
		if err := proto.Unmarshal(raw, m); err != nil {
			return
		}
		chatJID, err := types.ParseJID(chat)
		if err != nil {
			return
		}
		senderJID, err := types.ParseJID(sender)
		if err != nil {
			return
		}
		h := connected(t)
		at := time.Unix(ts%1e11, 0)
		ev := evt(chatJID, senderJID, id, fromMe, at, m)
		ev.Info.PushName = push
		h.fake().emit(ev)
		ctx := context.Background()
		chats, err := h.a.Chats(ctx, account.ChatFilter{})
		if err != nil {
			t.Fatalf("chats: %v", err)
		}
		for _, c := range chats {
			if len(c.Name) > maxTextBytes || !utf8.ValidString(c.Name) {
				t.Fatalf("a chat name of %d bytes or not UTF-8", len(c.Name))
			}
			ms, err := h.a.Messages(ctx, account.MessagesQuery{Chat: c.Ref, Limit: 1000})
			if err != nil {
				t.Fatalf("messages: %v", err)
			}
			if len(ms) > maxMessages {
				t.Fatalf("%d messages past the limit", len(ms))
			}
			for _, x := range ms {
				checkStored(t, x)
			}
		}
		if _, err := h.a.Search(ctx, account.SearchQuery{Text: "a"}); err != nil {
			t.Fatalf("search: %v", err)
		}
	})
}

// FuzzHistorySync: any decompressed blob is streamed without a panic, and everything read back is bounded.
func FuzzHistorySync(f *testing.F) {
	now := time.Now()
	hs := sampleHistory(now)
	b, err := proto.Marshal(hs)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Add([]byte{})
	push, _ := proto.Marshal(&waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_PUSH_NAME.Enum(),
		Pushnames: []*waHistorySync.Pushname{{ID: proto.String(alice.String()), Pushname: proto.String("A")},
			{ID: proto.String("junk"), Pushname: proto.String("B")}}})
	f.Add(push)
	hostile, _ := proto.Marshal(&waHistorySync.HistorySync{Conversations: []*waHistorySync.Conversation{
		{ID: proto.String("1@lid"), PnJID: proto.String("not a jid"), UnreadCount: proto.Uint32(1 << 31),
			ConversationTimestamp: proto.Uint64(1 << 63), MuteEndTime: proto.Uint64(1<<64 - 1),
			Messages: []*waHistorySync.HistorySyncMsg{{}, {Message: &waWeb.WebMessageInfo{}},
				webMsg(alice, "", true, now, "", text("x"))}},
		{ID: proto.String("")}, {}}})
	f.Add(hostile)
	f.Fuzz(func(t *testing.T, raw []byte) {
		h := connected(t, withLimits(Limits{HistoryPerChat: 3, HistoryChats: 8, HistoryNames: 8, QRWait: time.Second,
			SyncIdle: time.Hour}))
		if _, err := h.a.applyHistory(h.fake(), raw); err != nil {
			return
		}
		ctx := context.Background()
		chats, err := h.a.Chats(ctx, account.ChatFilter{})
		if err != nil {
			t.Fatalf("chats: %v", err)
		}
		for _, c := range chats {
			if c.Unread < 0 || c.Unread > 1<<20 {
				t.Fatalf("an unread count of %d", c.Unread)
			}
			ms, err := h.a.Messages(ctx, account.MessagesQuery{Chat: c.Ref, Limit: 1000})
			if err != nil {
				t.Fatalf("messages: %v", err)
			}
			for _, x := range ms {
				checkStored(t, x)
			}
		}
	})
}

// FuzzMemFile: any sequence of writes, seeks, truncates and reads on the download buffer never panics and never
// grows past its cap.
func FuzzMemFile(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3}, int64(0), int64(0), int64(0), uint8(0))
	f.Add([]byte("abc"), int64(1<<63-1), int64(1<<63-2), int64(-1), uint8(1))
	f.Add([]byte("abc"), int64(-1), int64(100), int64(1<<62), uint8(2))
	f.Fuzz(func(t *testing.T, data []byte, off, seek, size int64, whence uint8) {
		const limit = 1 << 10
		mf := newMemFile(limit)
		_, _ = mf.Write(data)
		_, _ = mf.WriteAt(data, off)
		_, _ = mf.Seek(seek, int(whence%4))
		_, _ = mf.Write(data)
		_ = mf.Truncate(size)
		_, _ = mf.ReadAt(make([]byte, 16), off)
		_, _ = mf.Read(make([]byte, 16))
		_, _ = mf.Stat()
		if len(mf.Bytes()) > limit {
			t.Fatalf("the buffer holds %d bytes past its cap", len(mf.Bytes()))
		}
	})
}

// FuzzInflate: zlib input of any shape inflates within the cap; a stream that expands past it is refused.
func FuzzInflate(f *testing.F) {
	f.Add(zipF([]byte("hello")), int64(1<<10))
	f.Add(zipF(make([]byte, 1<<20)), int64(1<<10))
	f.Add([]byte{0x78, 0x9c}, int64(10))
	f.Add([]byte{}, int64(0))
	f.Fuzz(func(t *testing.T, data []byte, limit int64) {
		limit %= 1 << 22
		if limit < 0 {
			limit = -limit
		}
		out, err := inflate(data, limit)
		if err == nil && int64(len(out)) > limit {
			t.Fatalf("inflated %d bytes past %d", len(out), limit)
		}
	})
}

// TestInflateBomb: 64 MiB of zeros in a few dozen KB inflates into an error with the memory of the cap, not of the
// bomb.
func TestInflateBomb(t *testing.T) {
	var b bytes.Buffer
	zw := zlib.NewWriter(&b)
	zeros := make([]byte, 1<<20)
	for range 64 {
		if _, err := zw.Write(zeros); err != nil {
			t.Fatal(err)
		}
	}
	_ = zw.Close()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	const limit = 1 << 20
	if _, err := inflate(b.Bytes(), limit); err == nil {
		t.Fatal("a bomb inflated")
	}
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 16*limit {
		t.Fatalf("inflating a bomb allocated %d MiB for a %d MiB cap", grew>>20, limit>>20)
	}
	// A truncated stream and trailing garbage after a valid one fail or are bounded, never hang.
	for _, data := range [][]byte{b.Bytes()[:b.Len()/2], append(zipF([]byte("x")), bytes.Repeat([]byte{0xFF}, 1000)...)} {
		done := make(chan struct{})
		go func() { _, _ = inflate(data, limit); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("inflate hangs")
		}
	}
	_, _ = io.Discard.Write(nil)
}
