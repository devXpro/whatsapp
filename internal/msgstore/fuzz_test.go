package msgstore

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/devXpro/whatsapp/internal/account"
)

// sealPlain seals arbitrary plaintext exactly as a record of coll with that lookup (as if a bug or a newer format
// had written it).
func (s *Store) sealPlain(coll, lookup string, plain []byte) []byte {
	ns := s.aead.NonceSize()
	out := make([]byte, 1+ns, 1+ns+len(plain)+s.aead.Overhead())
	out[0] = sealVersion
	return s.aead.Seal(out, out[1:1+ns], plain, s.aad(coll, lookup)) //nolint:gosec // G407: a test seals garbage under a nonce it made
}

func seedStore(tb testing.TB) (*Memory, *Store) {
	tb.Helper()
	m := NewMemoryBackend()
	s, err := m.Open("acc", "sub", bytes.Repeat([]byte{5}, KeySize), Options{Retention: 24 * time.Hour,
		Now: func() time.Time { return time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC) }})
	if err != nil {
		tb.Fatal(err)
	}
	ctx := context.Background()
	at := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC)
	for i, id := range []string{"m1", "m2"} {
		r := Record{Msg: account.Message{ID: id, Chat: "c@s.whatsapp.net", Kind: account.MsgText, Text: "hi",
			Time: at.Add(time.Duration(i) * time.Minute)}, SenderJID: "x@s.whatsapp.net",
			Keys: &MediaKeys{Type: "image", DirectPath: "/p", MediaKey: []byte{1}}}
		if err := s.PutMessage(ctx, r); err != nil {
			tb.Fatal(err)
		}
	}
	if err := s.PutChat(ctx, Chat{JID: "c@s.whatsapp.net", Kind: account.KindPerson, PushName: "P", LastAt: at}); err != nil {
		tb.Fatal(err)
	}
	if err := s.PutSent(ctx, "d_1", Sent{ID: "S1", Chat: "c@s.whatsapp.net", Time: at, Done: true}); err != nil {
		tb.Fatal(err)
	}
	if err := s.SetPairedAt(ctx, at); err != nil {
		tb.Fatal(err)
	}
	return m, s
}

// readAll runs every read path of the store.
func readAll(ctx context.Context, s *Store) {
	_, _ = s.GetMessage(ctx, "c@s.whatsapp.net", "m1")
	_, _ = s.Messages(ctx, "c@s.whatsapp.net", time.Time{}, 0)
	_ = s.Scan(ctx, func(Record) error { return nil })
	_, _ = s.GetChat(ctx, "c@s.whatsapp.net")
	_, _ = s.Chats(ctx)
	_, _ = s.GetSent(ctx, "d_1")
	_, _ = s.PairedAt(ctx)
}

// FuzzDecodeRecords seals arbitrary plaintext as every record of a populated store and reads it back through every
// read path: errors are fine, a panic or a hang is not.
func FuzzDecodeRecords(f *testing.F) {
	for _, s := range []string{
		`{}`, `null`, `[]`, `{"m":{"id":"m1","chat":"c@s.whatsapp.net","time":"not a time"}}`,
		`{"m":{"id":"m1","chat":"c@s.whatsapp.net","media":{"size":-1,"width":99999999999999999999}}}`,
		`{"j":"c@s.whatsapp.net","k":"person","u":-5,"la":"0000-00-00T00:00:00Z"}`,
		`{"id":"S1","c":"x","t":"2026-12-30T12:00:00Z","d":true}`,
		`{"m":{"id":"m1","chat":"c@s.whatsapp.net"},"mk":{"k":"AAAA","l":1.5e300}}`,
		`{"m":` + strings.Repeat(`{"m":`, 5000) + `1` + strings.Repeat(`}`, 5001) + `}`,
		`{"m":{"text":"` + strings.Repeat("a", 1<<20) + `"}}`,
	} {
		f.Add([]byte(s))
	}
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xfe})
	f.Fuzz(func(t *testing.T, plain []byte) {
		m, s := seedStore(t)
		for _, c := range Collections {
			m.Rewrite(c, func(id string, _ []byte) []byte {
				return s.sealPlain(c, strings.TrimPrefix(id, "acc/sub/"), plain)
			})
		}
		readAll(context.Background(), s)
	})
}

// FuzzOpenSealed feeds arbitrary bytes as the sealed blob of every collection's records: nothing opens, nothing
// panics.
func FuzzOpenSealed(f *testing.F) {
	_, s0 := seedStore(f)
	valid := s0.sealPlain(CollMessages, "x", []byte(`{}`))
	f.Add(valid)
	f.Add(valid[:len(valid)-1])
	f.Add([]byte{sealVersion})
	f.Add([]byte{})
	f.Add(bytes.Repeat([]byte{sealVersion}, 40))
	f.Fuzz(func(t *testing.T, blob []byte) {
		m, s := seedStore(t)
		for _, c := range Collections {
			m.Rewrite(c, func(string, []byte) []byte { return blob })
		}
		readAll(context.Background(), s)
		for _, c := range Collections {
			var r Record
			// Only a value sealed for this very collection and lookup opens; the valid seed is for another lookup.
			if err := s.open(c, "any", blob, &r); err == nil {
				t.Fatal("a blob that was not sealed here opened")
			}
		}
	})
}

// FuzzDecodeDoc: any bytes as a stored BSON document decode to a document or to errMalformed, in bounded time.
func FuzzDecodeDoc(f *testing.F) {
	good, _ := bson.Marshal(doc{ID: "a/b/c", Acc: "a", Sub: "b", Chat: "x", TS: 5, Blob: []byte{1, 2}})
	f.Add(good)
	f.Add(good[:len(good)-2])
	f.Add([]byte{5, 0, 0, 0, 0})
	f.Add([]byte{0xff, 0xff, 0xff, 0x7f})
	f.Add(bytes.Repeat([]byte{0x03, 'a', 0, 0x05, 0, 0, 0, 0, 0}, 100))
	f.Fuzz(func(t *testing.T, raw []byte) {
		d, err := decodeDoc(raw)
		if err != nil && !errors.Is(err, errMalformed) {
			t.Fatalf("an unexpected error %v", err)
		}
		_ = d
	})
}
