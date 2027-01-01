package msgstore

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/devXpro/whatsapp/internal/account"
)

// clock is a settable test clock.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func key(b byte) []byte { return bytes.Repeat([]byte{b}, KeySize) }

// Markers that must never appear in a stored document.
const (
	markerJID   = "447700900222@s.whatsapp.net"
	markerPhone = "+447700900222"
	markerName  = "Zbigniew Markerowski"
	markerText  = "secret-marker-text-7f3a"
	markerGroup = "120363999888777666@g.us"
	markerDraft = "draft-key-marker-91c2"
)

// opener opens a person's store over one shared database.
type opener func(t *testing.T, acc, sub string, key []byte, o Options) *Store

func msg(chat, id string, at time.Time, text string) Record {
	return Record{Msg: account.Message{ID: id, Chat: chat, Kind: account.MsgText, Time: at, Text: text}}
}

// runSuite is the behaviour every backend shares.
func runSuite(t *testing.T, open opener, raw func() [][]byte) {
	ctx := context.Background()
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	t.Run("messages", func(t *testing.T) {
		c := &clock{t: base}
		s := open(t, "acc1", "subM", key(1), Options{Retention: 180 * 24 * time.Hour, Now: c.now})
		for i, id := range []string{"A1", "A2", "A3"} {
			if err := s.PutMessage(ctx, msg(markerJID, id, base.Add(time.Duration(i)*time.Minute), "t"+id)); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.PutMessage(ctx, msg(markerGroup, "G1", base, "g")); err != nil {
			t.Fatal(err)
		}
		r, err := s.GetMessage(ctx, markerJID, "A2")
		if err != nil || r.Msg.Text != "tA2" {
			t.Fatalf("get: %+v %v", r, err)
		}
		if _, err := s.GetMessage(ctx, markerJID, "nope"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing: %v", err)
		}
		if _, err := s.GetMessage(ctx, markerGroup, "A2"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("other chat: %v", err)
		}
		rs, err := s.Messages(ctx, markerJID, time.Time{}, 0)
		if err != nil || len(rs) != 3 || rs[0].Msg.ID != "A3" || rs[2].Msg.ID != "A1" {
			t.Fatalf("list: %v %v", ids(rs), err)
		}
		rs, _ = s.Messages(ctx, markerJID, time.Time{}, 2)
		if len(rs) != 2 || rs[0].Msg.ID != "A3" {
			t.Fatalf("limit: %v", ids(rs))
		}
		rs, _ = s.Messages(ctx, markerJID, base.Add(2*time.Minute), 0)
		if len(rs) != 2 || rs[0].Msg.ID != "A2" {
			t.Fatalf("before: %v", ids(rs))
		}
		// Replace.
		up := msg(markerJID, "A2", base.Add(time.Minute), "edited")
		up.Msg.Edited = true
		if err := s.PutMessage(ctx, up); err != nil {
			t.Fatal(err)
		}
		r, _ = s.GetMessage(ctx, markerJID, "A2")
		if r.Msg.Text != "edited" || !r.Msg.Edited {
			t.Fatalf("replace: %+v", r.Msg)
		}
		n := 0
		if err := s.Scan(ctx, func(Record) error { n++; return nil }); err != nil || n != 4 {
			t.Fatalf("scan: %d %v", n, err)
		}
		stop := errors.New("stop")
		if err := s.Scan(ctx, func(Record) error { return stop }); !errors.Is(err, stop) {
			t.Fatalf("scan stop: %v", err)
		}
		if err := s.PutMessage(ctx, Record{}); err == nil {
			t.Fatal("empty message stored")
		}
		// Delete: that message of that chat only, and once more is no error.
		for range 2 {
			if err := s.DeleteMessage(ctx, markerJID, "A2"); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.DeleteMessage(ctx, markerJID, "G1"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.GetMessage(ctx, markerJID, "A2"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("a deleted message: %v", err)
		}
		if _, err := s.GetMessage(ctx, markerGroup, "G1"); err != nil {
			t.Fatalf("a message of another chat went: %v", err)
		}
		if rs, _ := s.Messages(ctx, markerJID, time.Time{}, 0); len(rs) != 2 {
			t.Fatalf("after a deletion: %v", ids(rs))
		}
	})

	t.Run("retention", func(t *testing.T) {
		c := &clock{t: base}
		s := open(t, "acc1", "subR", key(2), Options{Retention: 24 * time.Hour, Now: c.now})
		if err := s.PutMessage(ctx, msg(markerJID, "old", base.Add(-25*time.Hour), "x")); !errors.Is(err, ErrExpired) {
			t.Fatalf("old: %v", err)
		}
		if err := s.PutMessage(ctx, msg(markerJID, "new", base.Add(-time.Hour), "x")); err != nil {
			t.Fatal(err)
		}
		if _, err := s.GetMessage(ctx, markerJID, "new"); err != nil {
			t.Fatal(err)
		}
		c.add(24 * time.Hour)
		if _, err := s.GetMessage(ctx, markerJID, "new"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expired get: %v", err)
		}
		if rs, _ := s.Messages(ctx, markerJID, time.Time{}, 0); len(rs) != 0 {
			t.Fatalf("expired list: %v", ids(rs))
		}
	})

	t.Run("chats sent state", func(t *testing.T) {
		c := &clock{t: base}
		s := open(t, "acc1", "subC", key(3), Options{Retention: time.Hour, Now: c.now})
		for i, j := range []string{markerJID, markerGroup, "447700900700@s.whatsapp.net"} {
			ch := Chat{JID: j, Kind: account.KindPerson, ContactName: markerName, LastAt: base.Add(time.Duration(i) * time.Hour)}
			if err := s.PutChat(ctx, ch); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.PutChat(ctx, Chat{JID: "1@s.whatsapp.net"}); err != nil { // no activity: last
			t.Fatal(err)
		}
		cs, err := s.Chats(ctx)
		if err != nil || len(cs) != 4 || cs[0].JID != "447700900700@s.whatsapp.net" || cs[3].JID != "1@s.whatsapp.net" {
			t.Fatalf("chats: %+v %v", cs, err)
		}
		g, err := s.GetChat(ctx, markerGroup)
		if err != nil || g.ContactName != markerName {
			t.Fatalf("chat: %+v %v", g, err)
		}
		if _, err := s.GetChat(ctx, "x@g.us"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing chat: %v", err)
		}
		if err := s.PutChat(ctx, Chat{}); err == nil {
			t.Fatal("empty chat stored")
		}

		if _, err := s.GetSent(ctx, markerDraft); !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing sent: %v", err)
		}
		if err := s.PutSent(ctx, markerDraft, Sent{ID: "3EB0", Chat: markerJID, Time: base, Done: true}); err != nil {
			t.Fatal(err)
		}
		v, err := s.GetSent(ctx, markerDraft)
		if err != nil || v.ID != "3EB0" || !v.Done || !v.Time.Equal(base) {
			t.Fatalf("sent: %+v %v", v, err)
		}
		if err := s.PutSent(ctx, "", Sent{}); err == nil {
			t.Fatal("empty key stored")
		}

		if p, err := s.PairedAt(ctx); err != nil || !p.IsZero() {
			t.Fatalf("paired at: %v %v", p, err)
		}
		if err := s.SetPairedAt(ctx, base); err != nil {
			t.Fatal(err)
		}
		if p, _ := s.PairedAt(ctx); !p.Equal(base) {
			t.Fatalf("paired at: %v", p)
		}
		if err := s.SetPairedAt(ctx, time.Time{}); err != nil {
			t.Fatal(err)
		}
		if p, _ := s.PairedAt(ctx); !p.IsZero() {
			t.Fatalf("cleared paired at: %v", p)
		}
		c.add(SentRetention)
		if _, err := s.GetSent(ctx, markerDraft); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expired sent: %v", err)
		}
	})

	t.Run("owner", func(t *testing.T) {
		s := open(t, "acc1", "subO", key(8), Options{})
		if same, known, err := s.Owner(ctx, markerJID); err != nil || same || known {
			t.Fatalf("no owner yet: %v %v %v", same, known, err)
		}
		if err := s.SetOwner(ctx, markerJID); err != nil {
			t.Fatal(err)
		}
		if same, known, err := s.Owner(ctx, markerJID); err != nil || !same || !known {
			t.Fatalf("same owner: %v %v %v", same, known, err)
		}
		if same, known, err := s.Owner(ctx, "447700900700@s.whatsapp.net"); err != nil || same || !known {
			t.Fatalf("another owner: %v %v %v", same, known, err)
		}
		if err := s.SetOwner(ctx, ""); err == nil {
			t.Fatal("an empty owner is stored")
		}
		other := open(t, "acc1", "subO", key(9), Options{})
		if _, _, err := other.Owner(ctx, markerJID); !errors.Is(err, ErrOpen) {
			t.Fatalf("another key: %v", err)
		}
		if err := s.Wipe(ctx); err != nil {
			t.Fatal(err)
		}
		if _, known, _ := s.Owner(ctx, markerJID); known {
			t.Fatal("the owner survives the wipe")
		}
	})

	t.Run("cleaned at store time", func(t *testing.T) {
		s := open(t, "acc1", "subL", key(10), Options{})
		r := msg(markerJID, "L1", base, "a\x00b\x1b[31mc\r\nd\te\u0085"+string(make([]byte, MaxText)))
		r.Msg.From = "Ma\x07ma\n"
		r.Msg.Media = &account.MediaInfo{FileName: "f\x00.pdf" + string(bytes.Repeat([]byte("x"), 2*MaxName))}
		if err := s.PutMessage(ctx, r); err != nil {
			t.Fatal(err)
		}
		if r.Msg.Media.FileName[1] != 0 {
			t.Fatal("the caller's record was changed")
		}
		got, err := s.GetMessage(ctx, markerJID, "L1")
		if err != nil {
			t.Fatal(err)
		}
		if got.Msg.Text != "ab[31mc\nd\te" || got.Msg.From != "Mama " || len(got.Msg.Media.FileName) != MaxName ||
			got.Msg.Media.FileName[:5] != "f.pdf" {
			t.Fatalf("stored: %q %q %q", got.Msg.Text, got.Msg.From, got.Msg.Media.FileName[:8])
		}
		if err := s.PutChat(ctx, Chat{JID: markerJID, PushName: "\x1bMama\u200e", GroupName: "g\tg"}); err != nil {
			t.Fatal(err)
		}
		c, _ := s.GetChat(ctx, markerJID)
		if c.PushName != "Mama\u200e" || c.GroupName != "g g" {
			t.Fatalf("chat: %q %q", c.PushName, c.GroupName)
		}
	})

	t.Run("isolation and wipe", func(t *testing.T) {
		a := open(t, "accI", "alice", key(4), Options{})
		b := open(t, "accI", "bob", key(5), Options{})
		// Same person ids, another key: cannot open alice's documents.
		evil := open(t, "accI", "alice", key(6), Options{})
		_ = a.PutMessage(ctx, msg(markerJID, "M1", base, markerText))
		_ = a.PutChat(ctx, Chat{JID: markerJID})
		_ = a.PutSent(ctx, markerDraft, Sent{ID: "x"})
		_ = a.SetPairedAt(ctx, base)
		_ = b.PutMessage(ctx, msg(markerJID, "M1", base, "bob's"))
		_ = b.PutChat(ctx, Chat{JID: markerJID})

		if r, err := b.GetMessage(ctx, markerJID, "M1"); err != nil || r.Msg.Text != "bob's" {
			t.Fatalf("bob: %+v %v", r, err)
		}
		if rs, _ := b.Messages(ctx, markerJID, time.Time{}, 0); len(rs) != 1 || rs[0].Msg.Text != "bob's" {
			t.Fatalf("bob list: %+v", rs)
		}
		if _, err := evil.GetMessage(ctx, markerJID, "M1"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("other key get: %v", err)
		}
		if err := evil.Scan(ctx, func(Record) error { return nil }); !errors.Is(err, ErrOpen) {
			t.Fatalf("other key scan: %v", err)
		}
		if _, err := evil.Chats(ctx); !errors.Is(err, ErrOpen) {
			t.Fatalf("other key chats: %v", err)
		}

		if err := a.Wipe(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := a.GetMessage(ctx, markerJID, "M1"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("after wipe: %v", err)
		}
		if cs, _ := a.Chats(ctx); len(cs) != 0 {
			t.Fatalf("chats after wipe: %v", cs)
		}
		if p, _ := a.PairedAt(ctx); !p.IsZero() {
			t.Fatal("paired at survives the wipe")
		}
		if _, err := a.GetSent(ctx, markerDraft); !errors.Is(err, ErrNotFound) {
			t.Fatal("sent survives the wipe")
		}
		if r, err := b.GetMessage(ctx, markerJID, "M1"); err != nil || r.Msg.Text != "bob's" {
			t.Fatalf("bob after alice's wipe: %v", err)
		}
	})

	t.Run("markers", func(t *testing.T) {
		s := open(t, "accK", "subK", key(7), Options{})
		r := Record{Msg: account.Message{ID: "MK1", Chat: markerJID, Kind: account.MsgImage, Time: base, Text: markerText,
			From: markerName, FromPhone: markerPhone, Media: &account.MediaInfo{Ref: markerJID + "/MK1", FileName: markerName}},
			SenderJID: markerJID, Keys: &MediaKeys{Type: "image", DirectPath: "/v/" + markerText}}
		if err := s.PutMessage(ctx, r); err != nil {
			t.Fatal(err)
		}
		_ = s.PutMessage(ctx, msg(markerGroup, "MK2", base, markerText))
		_ = s.PutChat(ctx, Chat{JID: markerJID, ContactName: markerName, Phone: markerPhone})
		_ = s.PutChat(ctx, Chat{JID: markerGroup, Kind: account.KindGroup, GroupName: markerName})
		_ = s.PutSent(ctx, markerDraft, Sent{ID: "MK3", Chat: markerJID})
		_ = s.SetPairedAt(ctx, base)
		_ = s.SetOwner(ctx, markerJID)
		_ = s.PutChat(ctx, Chat{JID: markerGroup + "2", Kind: account.KindGroup, Admins: []string{markerJID}})
		markers := []string{markerJID, "447700900222", markerName, markerText, markerGroup, "120363999888777666",
			markerDraft, "Markerowski"}
		docs := raw()
		if len(docs) == 0 {
			t.Fatal("no documents scanned")
		}
		for _, d := range docs {
			for _, m := range markers {
				if bytes.Contains(d, []byte(m)) {
					t.Errorf("marker %q found in a stored document", m)
				}
			}
		}
	})

	t.Run("bad key", func(t *testing.T) {
		if _, err := NewMemoryBackend().Open("a", "b", []byte("short"), Options{}); err == nil {
			t.Fatal("a short key is accepted")
		}
		if _, err := NewMemoryBackend().Open("", "b", key(1), Options{}); err == nil {
			t.Fatal("an unnamed person is accepted")
		}
	})
}

func ids(rs []Record) []string {
	out := make([]string, 0, len(rs))
	for _, r := range rs {
		out = append(out, r.Msg.ID)
	}
	return out
}
