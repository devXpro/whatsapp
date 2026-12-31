package msgstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMemorySuite(t *testing.T) {
	m := NewMemoryBackend()
	runSuite(t, func(t *testing.T, acc, sub string, k []byte, o Options) *Store {
		t.Helper()
		s, err := m.Open(acc, sub, k, o)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}, m.Raw)
}

func TestTamper(t *testing.T) {
	ctx := context.Background()
	base := time.Now()
	for _, coll := range []string{CollMessages, CollChats, CollSent} {
		m := NewMemoryBackend()
		s, _ := m.Open("a", "b", key(1), Options{})
		_ = s.PutMessage(ctx, msg(markerJID, "T1", base, "x"))
		_ = s.PutChat(ctx, Chat{JID: markerJID})
		_ = s.PutSent(ctx, "k", Sent{ID: "1"})
		m.Tamper(coll)
		var err error
		switch coll {
		case CollMessages:
			_, err = s.GetMessage(ctx, markerJID, "T1")
			if _, lerr := s.Messages(ctx, markerJID, time.Time{}, 0); !errors.Is(lerr, ErrOpen) {
				t.Errorf("list after tamper: %v", lerr)
			}
		case CollChats:
			_, err = s.GetChat(ctx, markerJID)
			if _, lerr := s.Chats(ctx); !errors.Is(lerr, ErrOpen) {
				t.Errorf("chats after tamper: %v", lerr)
			}
		case CollSent:
			_, err = s.GetSent(ctx, "k")
		}
		if !errors.Is(err, ErrOpen) {
			t.Errorf("%s: err = %v, want ErrOpen", coll, err)
		}
	}
}

// TestSwapRefused: a sealed value moved to another document, or another person's document, does not open.
func TestSwapRefused(t *testing.T) {
	ctx := context.Background()
	base := time.Now()
	m := NewMemoryBackend()
	s, _ := m.Open("a", "b", key(1), Options{})
	_ = s.PutMessage(ctx, msg(markerJID, "S1", base, "one"))
	_ = s.PutMessage(ctx, msg(markerJID, "S2", base, "two"))
	blobs := map[string][]byte{}
	m.Rewrite(CollMessages, func(id string, b []byte) []byte { blobs[id] = b; return b })
	var idsSeen []string
	for id := range blobs {
		idsSeen = append(idsSeen, id)
	}
	m.Rewrite(CollMessages, func(id string, _ []byte) []byte {
		if id == idsSeen[0] {
			return blobs[idsSeen[1]]
		}
		return blobs[idsSeen[0]]
	})
	for _, id := range []string{"S1", "S2"} {
		if _, err := s.GetMessage(ctx, markerJID, id); !errors.Is(err, ErrOpen) {
			t.Errorf("%s: %v", id, err)
		}
	}

	// The same key under another person: the AAD names the person, so nothing opens.
	m2 := NewMemoryBackend()
	a, _ := m2.Open("acc", "alice", key(9), Options{})
	_ = a.PutChat(ctx, Chat{JID: markerJID, ContactName: "x"})
	var blob []byte
	m2.Rewrite(CollChats, func(_ string, b []byte) []byte { blob = b; return b })
	b2, _ := m2.Open("acc", "bob", key(9), Options{})
	_ = b2.PutChat(ctx, Chat{JID: markerJID})
	m2.Rewrite(CollChats, func(id string, b []byte) []byte {
		if id[:len("acc/bob/")] == "acc/bob/" {
			return blob
		}
		return b
	})
	if _, err := b2.GetChat(ctx, markerJID); !errors.Is(err, ErrOpen) {
		t.Errorf("cross-person swap: %v", err)
	}
}

func TestChatName(t *testing.T) {
	cases := []struct {
		c    Chat
		want string
	}{
		{Chat{Kind: "person", ContactName: "C", PushName: "P", Phone: "+1"}, "C"},
		{Chat{Kind: "person", PushName: "P", Phone: "+1"}, "~P"},
		{Chat{Kind: "person", Phone: "lid:123"}, "lid:123"},
		{Chat{Kind: "person", Phone: "+1"}, "+1"},
		{Chat{Kind: "group", GroupName: "G", ContactName: "C"}, "G"},
	}
	for _, tc := range cases {
		if got := tc.c.Name(); got != tc.want {
			t.Errorf("%+v: %q", tc.c, got)
		}
	}
}

func TestDecodeDocValidates(t *testing.T) {
	good, _ := bson.Marshal(doc{ID: "a/b/c", Acc: "a", Sub: "b", TS: 5, Blob: []byte{1}})
	if d, err := decodeDoc(good); err != nil || d.ID != "a/b/c" || d.TS != 5 {
		t.Fatalf("good: %+v %v", d, err)
	}
	for _, bad := range [][]byte{nil, {5, 0, 0, 0}, good[:len(good)-3], append([]byte{0xff, 0xff, 0, 0}, good[4:]...)} {
		if _, err := decodeDoc(bad); !errors.Is(err, errMalformed) {
			t.Errorf("%x: %v", bad, err)
		}
	}
}
