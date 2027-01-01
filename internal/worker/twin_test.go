package worker

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

func photo(path string) *waE2E.Message { return &waE2E.Message{ImageMessage: picture(path)} }

// twinOf is the HD copy of a picture: marked on the picture, and with the original's id when it is not "" (a live
// message names it, one from the phone's history may not).
func twinOf(path, original string) *waE2E.Message {
	p := picture(path)
	p.ContextInfo = &waE2E.ContextInfo{PairedMediaType: waE2E.ContextInfo_HD_IMAGE_CHILD.Enum()}
	m := &waE2E.Message{AssociatedChildMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: p}}}
	if original != "" {
		m.MessageContextInfo = &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
			AssociationType:  waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD.Enum(),
			ParentMessageKey: &waCommon.MessageKey{ID: proto.String(original)}}}
	}
	return m
}

// shownIn answers the ids of a chat's messages as the person's assistant reads them, oldest first.
func (h *harness) shownIn(chat types.JID) []string {
	h.t.Helper()
	ms, err := h.a.Messages(context.Background(), account.MessagesQuery{Chat: chat.String(), Limit: 1000})
	if err != nil {
		h.t.Fatal(err)
	}
	ids := make([]string, 0, len(ms))
	for _, m := range slices.Backward(ms) {
		ids = append(ids, m.ID)
	}
	return ids
}

func TestLiveTwinsAreHidden(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	f.emit(evt(group, alice, "P1", false, now, photo("/v/1")))
	f.emit(evt(group, alice, "P1HD", false, now.Add(time.Second), twinOf("/v/1hd", "P1")))
	f.emit(evt(group, alice, "ALBUM", false, now.Add(time.Second), &waE2E.Message{AlbumMessage: &waE2E.AlbumMessage{ExpectedImageCount: proto.Uint32(2)}}))
	// The video of a live photo, and a twin marked only by what it belongs to.
	live := &waE2E.Message{VideoMessage: &waE2E.VideoMessage{DirectPath: proto.String("/v/m"), ContextInfo: &waE2E.ContextInfo{PairedMediaType: waE2E.ContextInfo_MOTION_PHOTO_CHILD.Enum()}}}
	f.emit(evt(group, alice, "P1LIVE", false, now.Add(2*time.Second), live))
	plain := photo("/v/1avif")
	plain.MessageContextInfo = twinOf("", "P1").MessageContextInfo
	f.emit(evt(group, alice, "P1AVIF", false, now.Add(2*time.Second), plain))
	if got := h.shownIn(group); !slices.Equal(got, []string{"P1"}) {
		t.Errorf("shown: %v", got)
	}
	if c, _ := h.a.Chat(ctx, group.String()); c.Unread != 1 {
		t.Errorf("one picture counts as %d new messages", c.Unread)
	}
	// An original its sender deleted stays deleted: its twin does not bring it back.
	f.emit(evt(group, alice, "R1", false, now.Add(3*time.Second), revokeOf("P1")))
	f.emit(evt(group, alice, "P1HD2", false, now.Add(4*time.Second), twinOf("/v/1hd", "P1")))
	if got := h.shownIn(group); !slices.Equal(got, []string{"P1"}) {
		t.Errorf("after the deletion: %v", got)
	}
	// Without its original a twin is the picture: here others are stored, but not the one it names.
	f.emit(evt(group, alice, "P2HD", false, now.Add(5*time.Second), twinOf("/v/2hd", "P2")))
	if r, err := h.ms.GetMessage(ctx, group.String(), "P2HD"); err != nil || r.Msg.Kind != account.MsgImage || r.Keys.DirectPath != "/v/2hd" || r.Twin != "P2" {
		t.Errorf("a twin without its original: %+v %v", r, err)
	}
	// A twin cannot hide behind what is no picture, or not its sender's.
	f.emit(evt(group, bob, "B1", false, now, text("hi")))
	f.emit(evt(group, bob, "B2", false, now, photo("/v/b")))
	for i, named := range []string{"B1", "B2"} {
		id := "H" + strconv.Itoa(i)
		f.emit(evt(group, alice, id, false, now.Add(5*time.Second), twinOf("/v/h", named)))
		if _, err := h.ms.GetMessage(ctx, group.String(), id); err != nil {
			t.Errorf("a picture that names %s: %v", named, err)
		}
		f.emit(evt(group, alice, "R"+id, false, now.Add(6*time.Second), revokeOf(id)))
	}
	// The deletion of a picture that is not stored deletes the twin shown for it: by its sender only.
	f.emit(evt(group, alice, "P4HD", false, now.Add(5*time.Second), twinOf("/v/4hd", "P4")))
	f.emit(evt(group, bob, "R4", false, now.Add(6*time.Second), revokeOf("P4")))
	if r, _ := h.ms.GetMessage(ctx, group.String(), "P4HD"); r.Msg.Deleted {
		t.Error("another member deleted it")
	}
	f.emit(evt(group, alice, "R5", false, now.Add(7*time.Second), revokeOf("P4")))
	if r, _ := h.ms.GetMessage(ctx, group.String(), "P4HD"); !r.Msg.Deleted || r.Keys != nil || r.Msg.Media != nil {
		t.Errorf("the twin of a deleted picture: %+v", r)
	}
	// Pictures of an album name the album, which makes them no twins.
	inAlbum := photo("/v/3")
	inAlbum.MessageContextInfo = &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
		AssociationType: waE2E.MessageAssociation_MEDIA_ALBUM.Enum(), ParentMessageKey: &waCommon.MessageKey{ID: proto.String("ALBUM")}}}
	f.emit(evt(group, alice, "P3", false, now.Add(6*time.Second), inAlbum))
	for _, id := range []string{"P1", "P2HD", "P3"} {
		if !slices.Contains(h.shownIn(group), id) {
			t.Errorf("%s is not shown: %v", id, h.shownIn(group))
		}
	}
}

// From the phone's history twins come without the id of their original: one their sender sent shortly before counts.
func TestTwinsFromHistoryAreHidden(t *testing.T) {
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	sync := func(h *harness, msgs ...*waHistorySync.HistorySyncMsg) {
		t.Helper()
		raw, err := proto.Marshal(&waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_RECENT.Enum(),
			Conversations: []*waHistorySync.Conversation{{ID: proto.String(group.String()), Messages: msgs}}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.a.applyHistory(h.fake(), raw); err != nil {
			t.Fatal(err)
		}
	}
	at := func(id string, s int, by types.JID, m *waE2E.Message) *waHistorySync.HistorySyncMsg {
		return webMsg(group, id, false, now.Add(time.Duration(s)*time.Second), by.String(), m)
	}

	// A run of pictures in one second, then their twins, newest first as the phone sends them; Bob's twin has no
	// original of his own.
	h := connected(t)
	sync(h, at("B9", 9, bob, twinOf("/v/b", "")), at("T3", 2, alice, twinOf("/v/3", "")), at("T2", 1, alice, twinOf("/v/2", "")),
		at("T1", 1, alice, twinOf("/v/1", "")), at("P3", 1, alice, photo("/v/3")), at("P2", 1, alice, photo("/v/2")), at("P1", 1, alice, photo("/v/1")))
	if got := h.shownIn(group); len(got) != 4 || got[3] != "B9" || !slices.Contains(got, "P1") || !slices.Contains(got, "P2") || !slices.Contains(got, "P3") {
		t.Errorf("shown: %v", got)
	}

	// The history starts amid the twins: each of them is shown, not only the first.
	h = connected(t)
	sync(h, at("T3", 2, alice, twinOf("/v/3", "")), at("T2", 1, alice, twinOf("/v/2", "")), at("T1", 1, alice, twinOf("/v/1", "")))
	if got := h.shownIn(group); len(got) != 3 {
		t.Errorf("twins without originals: %v", got)
	}

	// Only the last of three originals is there: it stands for one twin, the others are shown. A second copy of the
	// twin it stands for stays hidden.
	h = connected(t)
	sync(h, at("T3", 4, alice, twinOf("/v/3", "")), at("T2", 3, alice, twinOf("/v/2", "")), at("T1", 2, alice, twinOf("/v/1", "")), at("P3", 1, alice, photo("/v/3")))
	if got := h.shownIn(group); !slices.Equal(got, []string{"P3", "T2", "T3"}) {
		t.Errorf("one original of three: %v", got)
	}
	h.a.storeEvent(evt(group, alice, "T1", false, now.Add(2*time.Second), twinOf("/v/1", "")), false)
	if got := h.shownIn(group); len(got) != 3 {
		t.Errorf("a twin sent again: %v", got)
	}
	// One of other proportions is another picture.
	h = connected(t)
	tall := twinOf("/v/1", "")
	tall.AssociatedChildMessage.Message.ImageMessage.Height = proto.Uint32(900)
	sync(h, at("T1", 2, alice, tall), at("P3", 1, alice, photo("/v/3")))
	if got := h.shownIn(group); len(got) != 2 {
		t.Errorf("another picture's twin: %v", got)
	}

	// A picture of long before is no original.
	h = connected(t)
	sync(h, at("T1", 1000, alice, twinOf("/v/1", "")), at("P1", 1000-601, alice, photo("/v/1")))
	if got := h.shownIn(group); len(got) != 2 {
		t.Errorf("an original of 10 minutes ago: %v", got)
	}
}

// What a version before 1.2.1 stored of twins and album parents goes once the phone says what they are; a ticket gets
// its picture.
func TestLostTwinsGoAndTicketsAreFilled(t *testing.T) {
	h := connected(t)
	ctx := context.Background()
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := h.ms.PutChat(ctx, msgstore.Chat{JID: group.String(), Kind: account.KindGroup, Member: true, HasHistory: true, Unread: 3}); err != nil {
		t.Fatal(err)
	}
	var all, pictures []string
	for i := range 25 { // as in a real chat: 25 pictures, then their 25 twins
		id := "P" + strconv.Itoa(i)
		h.stored(group, bob, id, now.Add(time.Duration(i/6)*time.Second), account.MsgImage)
		h.stored(group, bob, id+"HD", now.Add(time.Duration(4+i/6)*time.Second), account.MsgOther)
		all, pictures = append(all, id+"HD"), append(pictures, id)
	}
	h.stored(group, bob, "ALBUM", now, account.MsgOther)
	h.stored(group, bob, "TICKET", now.Add(time.Minute), account.MsgOther)
	if ms, _ := h.a.Search(ctx, account.SearchQuery{Text: "unsupported", Limit: 100}); len(ms) != 27 {
		t.Fatalf("%d lost messages", len(ms))
	}
	for i, id := range all {
		h.a.fill(evt(group, bob, id, false, now.Add(time.Duration(4+i/6)*time.Second), twinOf("/v/hd", "")))
	}
	h.a.fill(evt(group, bob, "ALBUM", false, now, &waE2E.Message{AlbumMessage: &waE2E.AlbumMessage{}}))
	h.a.fill(evt(group, bob, "TICKET", false, now.Add(time.Minute), qrTicket("/v/qr")))
	got := h.shownIn(group)
	slices.Sort(got)
	want := append(slices.Clone(pictures), "TICKET")
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("shown: %v", got)
	}
	if ms, _ := h.a.Search(ctx, account.SearchQuery{Text: "unsupported", Limit: 100}); len(ms) != 0 {
		t.Errorf("%d are still found", len(ms))
	}
	if r, err := h.ms.GetMessage(ctx, group.String(), "TICKET"); err != nil || r.Msg.Kind != account.MsgImage || r.Keys.DirectPath != "/v/qr" ||
		r.Msg.Media.Ref != group.String()+"/TICKET" || r.Msg.From != "As stored" {
		t.Errorf("the ticket: %+v %v", r, err)
	}
	if c, _ := h.ms.GetChat(ctx, group.String()); c.Unread != 3 {
		t.Errorf("unread: %d", c.Unread)
	}
}

// uploaded is the phone's answer to a request for the file of id: where it is now, sealed with the file's own key.
func uploaded(t *testing.T, id string, key []byte, res waMmsRetry.MediaRetryNotification_ResultType, path string) *events.MediaRetry {
	t.Helper()
	plain, err := proto.Marshal(&waMmsRetry.MediaRetryNotification{StanzaID: &id, Result: res.Enum(), DirectPath: &path})
	if err != nil {
		t.Fatal(err)
	}
	k, err := hkdf.Key(sha256.New, key, nil, "WhatsApp Media Retry Notification", 32)
	if err != nil {
		t.Fatal(err)
	}
	b, err := aes.NewCipher(k)
	if err != nil {
		t.Fatal(err)
	}
	g, err := cipher.NewGCM(b)
	if err != nil {
		t.Fatal(err)
	}
	iv := make([]byte, g.NonceSize())
	_, _ = rand.Read(iv)
	return &events.MediaRetry{MessageID: id, IV: iv, Ciphertext: g.Seal(nil, iv, plain, []byte(id))}
}

// A file WhatsApp's servers do not keep any more is asked of the phone, once: its new place is stored.
func TestOldFilesComeFromThePhone(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	lidAlice := types.NewJID("333333333333333", types.HiddenUserServer)
	f.mu.Lock()
	f.lids[lidAlice] = alice
	f.downloads["/v/new"] = []byte("the file")
	f.mu.Unlock()
	f.emit(evt(alice, alice, "P1", false, time.Now(), photo("/v/old")))
	f.emit(evt(group, alice, "G1", false, time.Now(), photo("/v/old")))
	f.emit(evt(group, ownPN, "O1", true, time.Now(), photo("/v/old")))
	refused := waMmsRetry.MediaRetryNotification_NOT_FOUND
	done := waMmsRetry.MediaRetryNotification_SUCCESS
	f.mu.Lock()
	f.onUpload = func(m types.MessageInfo) {
		f.emit(uploaded(t, "ANOTHER", []byte("key"), done, "/v/another"))
		if m.Chat.Server == types.HiddenUserServer { // the phone knows the chat by the number only
			f.emit(&events.MediaRetry{MessageID: m.ID, Error: &events.MediaRetryError{Code: 2}})
			return
		}
		f.emit(uploaded(t, m.ID, []byte("key"), done, "/v/new"))
	}
	f.mu.Unlock()
	md, err := h.a.Media(ctx, alice.String()+"/P1", 1000)
	if err != nil || string(md.Data) != "the file" {
		t.Fatalf("%+v %v", md, err)
	}
	if r, _ := h.ms.GetMessage(ctx, alice.String(), "P1"); r.Keys.DirectPath != "/v/new" || string(r.Keys.MediaKey) != "key" {
		t.Errorf("stored keys: %+v", r.Keys)
	}
	asked := func() []types.MessageInfo { f.mu.Lock(); defer f.mu.Unlock(); return slices.Clone(f.uploadAsks) }
	if a := asked(); len(a) != 2 || a[0].Chat != lidAlice || a[1].Chat != alice || a[0].IsFromMe || a[0].IsGroup || a[0].ID != "P1" {
		t.Errorf("asked: %+v", a)
	}
	if _, err := h.a.Media(ctx, alice.String()+"/P1", 1000); err != nil || len(asked()) != 2 {
		t.Errorf("again: %v, %d requests", err, len(asked()))
	}
	for id, senders := range map[string][]types.JID{"G1": {lidAlice, alice}, "O1": {ownPN}} {
		before := len(asked())
		if _, err := h.a.Media(ctx, group.String()+"/"+id, 1000); err != nil {
			t.Errorf("%s: %v", id, err)
		}
		a := asked()[before:]
		if len(a) != len(senders) {
			t.Fatalf("%s: asked %+v", id, a)
		}
		for i, m := range a {
			if m.ID != id || m.Chat != group || m.Sender != senders[i] || !m.IsGroup || m.IsFromMe != (id == "O1") {
				t.Errorf("%s: asked %+v", id, m)
			}
		}
	}
	// A late answer to an earlier request is not taken for the one to this.
	f.emit(evt(alice, alice, "P5", false, time.Now(), photo("/v/old")))
	f.emit(uploaded(t, "P5", []byte("key"), done, "/v/gone-again"))
	if md, err := h.a.Media(ctx, alice.String()+"/P5", 1000); err != nil || string(md.Data) != "the file" {
		t.Errorf("after a late answer: %v", err)
	}

	// The phone refuses, answers with another key, answers with a place that does not have it either, or does not answer.
	for i, answer := range []func(types.MessageInfo){
		func(m types.MessageInfo) { f.emit(uploaded(t, m.ID, []byte("key"), refused, "")) },
		func(m types.MessageInfo) { f.emit(uploaded(t, m.ID, []byte("another key"), done, "/v/new")) },
		func(m types.MessageInfo) { f.emit(uploaded(t, m.ID, []byte("key"), done, "/v/nowhere")) },
		nil,
	} {
		id := "X" + strconv.Itoa(i)
		f.emit(evt(bob, bob, id, false, time.Now(), photo("/v/old")))
		f.mu.Lock()
		f.onUpload = answer
		f.mu.Unlock()
		if _, err := h.a.Media(ctx, bob.String()+"/"+id, 1000); !errors.Is(err, account.ErrGone) {
			t.Errorf("answer %d: %v", i, err)
		}
	}
	f.mu.Lock()
	f.askErr = errBoom
	f.mu.Unlock()
	if _, err := h.a.Media(ctx, bob.String()+"/X0", 1000); !errors.Is(err, account.ErrUnavailable) {
		t.Errorf("a request that fails: %v", err)
	}
	// Answers nobody waits for do not block the events.
	for range 20 {
		f.emit(uploaded(t, "X0", []byte("key"), done, "/v/new"))
	}
}
