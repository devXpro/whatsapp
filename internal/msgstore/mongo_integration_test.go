//go:build integration

package msgstore

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/docdb/mongodb"
	"github.com/devXpro/whatsapp/internal/testmongo"
)

func TestMain(m *testing.M) { os.Exit(testmongo.Main(m)) }

func testDB(t *testing.T) *mongo.Database {
	t.Helper()
	c, err := mongo.Connect(options.Client().ApplyURI(testmongo.URL()))
	if err != nil {
		t.Fatal(err)
	}
	name := "msgstore_" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "_"))
	db := c.Database(name)
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
		_ = c.Disconnect(context.Background())
	})
	return db
}

// rawDocs answers every document of every collection as raw BSON, the way mongodump would see it.
func rawDocs(t *testing.T, db *mongo.Database) [][]byte {
	t.Helper()
	ctx := context.Background()
	names, err := db.ListCollectionNames(ctx, bson.M{})
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	for _, n := range names {
		cur, err := db.Collection(n).Find(ctx, bson.M{})
		if err != nil {
			t.Fatal(err)
		}
		for cur.Next(ctx) {
			out = append(out, bytes.Clone(cur.Current))
		}
		_ = cur.Close(ctx)
	}
	return out
}

// openDirect is the store without a link, as 1.1.0 had it in the worker.
func openDirect(t testing.TB, db *mongo.Database, acc, sub string, k []byte, o Options) *Store {
	t.Helper()
	d := mongodb.New(db)
	if err := EnsureIndexes(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	s, err := newStore(&mongoBackend{db: d, person: docdb.Person{Acc: acc, Sub: sub}}, acc, sub, k, o)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// openOverLink is a worker's store: over a link to the main process's side, which has the database.
func openOverLink(t testing.TB, db *mongo.Database, acc, sub string, k []byte, o Options) *Store {
	t.Helper()
	d := mongodb.New(db)
	if err := EnsureIndexes(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	return openRemote(t, Serve(d, docdb.Person{Acc: acc, Sub: sub}, free, 0), acc, sub, k, o)
}

func TestMongoSuite(t *testing.T) {
	for name, open := range map[string]func(testing.TB, *mongo.Database, string, string, []byte, Options) *Store{
		"direct": openDirect, "remote": openOverLink,
	} {
		t.Run(name, func(t *testing.T) {
			db := testDB(t)
			runSuite(t, func(t *testing.T, acc, sub string, k []byte, o Options) *Store {
				t.Helper()
				return open(t, db, acc, sub, k, o)
			}, func() [][]byte { return rawDocs(t, db) })
		})
	}
}

// TestMongoFirstWritesAtOnce: writes that all insert the same new document all succeed.
func TestMongoFirstWritesAtOnce(t *testing.T) {
	db := testDB(t)
	links := make([]*Store, 8)
	for i := range links {
		links[i] = openOverLink(t, db, "acc", "sub", key(1), Options{})
	}
	for round := range 100 {
		var wg sync.WaitGroup
		for _, s := range links {
			wg.Go(func() {
				if err := s.PutMessage(context.Background(), msg(markerJID, strconv.Itoa(round), time.Now(), "x")); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}
}

// TestMongoScanWhileMessagesCome: messages that come while others are read hide none of those.
func TestMongoScanWhileMessagesCome(t *testing.T) {
	ctx := context.Background()
	s := openOverLink(t, testDB(t), "acc", "sub", key(1), Options{})
	const old = 20
	base := time.Now()
	for i := range old {
		if err := s.PutMessage(ctx, msg(markerJID, "old"+strconv.Itoa(i), base.Add(-time.Hour), "old")); err != nil {
			t.Fatal(err)
		}
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				_ = s.PutMessage(ctx, msg(markerJID, "new"+strconv.Itoa(i%50), base.Add(time.Duration(i)*time.Second), "new"))
			}
		}
	}()
	defer func() { close(stop); <-stopped }()
	for range 100 {
		n := 0
		if err := s.Scan(ctx, func(r Record) error {
			if r.Msg.Text == "old" {
				n++
			}
			return nil
		}); err != nil || n != old {
			t.Fatalf("%d of %d old messages, %v", n, old, err)
		}
	}
}

func TestMongoPages(t *testing.T) {
	testPages(t, openDirect(t, testDB(t), "acc", "sub", key(1), Options{}))
}

func TestMongoPagesOverTheLink(t *testing.T) {
	testPages(t, openOverLink(t, testDB(t), "acc", "sub", key(1), Options{}))
}

// TestMongoSameDocuments: a person linked on 1.1.0 stays linked: a document written over the link is the same byte
// for byte as a direct one.
func TestMongoSameDocuments(t *testing.T) {
	db := testDB(t)
	direct := openDirect(t, db, "acc", "sub", key(1), Options{})
	remote := openOverLink(t, db, "acc", "sub", key(1), Options{})
	at := time.Date(2027, 1, 1, 12, 0, 0, 123456789, time.FixedZone("", 3600))
	for i, d := range []doc{
		{},
		{Chat: "c0ffee", TS: -7, ExpiresAt: &at, Blob: []byte{1, 2, 0xff}},
		{TS: 1 << 60, Blob: []byte{}},
		{Blob: bytes.Repeat([]byte{7}, docdb.MaxValue)},
	} {
		var raws [][]byte
		for _, s := range []*Store{direct, remote} {
			d.ID, d.Acc, d.Sub = "acc/sub/same", "acc", "sub"
			if err := s.b.put(context.Background(), CollMessages, d); err != nil {
				t.Fatal(err)
			}
			raws = append(raws, rawDocs(t, db)...)
			if err := s.b.del(context.Background(), CollMessages, d.ID); err != nil {
				t.Fatal(err)
			}
		}
		if len(raws) != 2 || !bytes.Equal(raws[0], raws[1]) {
			t.Errorf("document %d differs (%d read)", i, len(raws))
		}
	}
}

func TestMongoIndexes(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	for range 2 { // idempotent
		if err := EnsureIndexes(ctx, mongodb.New(db)); err != nil {
			t.Fatal(err)
		}
	}
	for _, coll := range []string{CollMessages, CollSent} {
		cur, err := db.Collection(coll).Indexes().List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var specs []struct {
			Key bson.M `bson:"key"`
			TTL *int64 `bson:"expireAfterSeconds"`
		}
		if err := cur.All(ctx, &specs); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, s := range specs {
			if _, ok := s.Key["expires_at"]; ok && s.TTL != nil && *s.TTL == 0 {
				found = true
			}
		}
		if !found {
			t.Errorf("%s: no TTL index on expires_at: %v", coll, specs)
		}
	}
}

func TestMongoTamperAndExpiresAt(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	base := time.Now().UTC().Truncate(time.Millisecond)
	s := openOverLink(t, db, "a", "b", key(1), Options{Retention: time.Hour})
	if err := s.PutMessage(ctx, msg(markerJID, "T1", base, "x")); err != nil {
		t.Fatal(err)
	}
	var d doc
	if err := db.Collection(CollMessages).FindOne(ctx, bson.M{}).Decode(&d); err != nil {
		t.Fatal(err)
	}
	if d.ExpiresAt == nil || !d.ExpiresAt.Equal(base.Add(time.Hour)) {
		t.Errorf("expires_at = %v, want %v", d.ExpiresAt, base.Add(time.Hour))
	}
	d.Blob[len(d.Blob)-1] ^= 1
	if _, err := db.Collection(CollMessages).UpdateOne(ctx, bson.M{"_id": d.ID}, bson.M{"$set": bson.M{"blob": d.Blob}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetMessage(ctx, markerJID, "T1"); !errors.Is(err, ErrOpen) {
		t.Errorf("tampered: %v", err)
	}
}

// TestKeepFor: what was stored for a shorter time stays as long as what comes now, and is not touched otherwise. Nothing
// goes earlier, and a message from a clock that is ahead keeps its time.
func TestKeepFor(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	const day = 24 * time.Hour
	now := time.Now().UTC().Truncate(time.Millisecond)
	short := openOverLink(t, db, "a", "b", key(1), Options{Retention: 180 * day})
	long := openOverLink(t, db, "a", "c", key(2), Options{Retention: 400 * day})
	for id, at := range map[string]time.Time{"OLD": now.Add(-179 * day), "NEW": now.Add(-time.Minute), "AHEAD": now.Add(48 * time.Hour)} {
		if err := short.PutMessage(ctx, msg(markerJID, id, at, id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := long.PutMessage(ctx, msg(markerJID, "LONG", now.Add(-10*day), "LONG")); err != nil {
		t.Fatal(err)
	}
	if err := short.PutSent(ctx, "K", Sent{ID: "S", Chat: markerJID}); err != nil {
		t.Fatal(err)
	}
	expires := func(coll string) map[int64]time.Time {
		cur, err := db.Collection(coll).Find(ctx, bson.M{})
		if err != nil {
			t.Fatal(err)
		}
		var ds []doc
		if err := cur.All(ctx, &ds); err != nil {
			t.Fatal(err)
		}
		out := map[int64]time.Time{}
		for _, d := range ds {
			out[d.TS] = *d.ExpiresAt
		}
		return out
	}
	before, sent := expires(CollMessages), expires(CollSent)
	for range 2 { // again changes nothing
		if err := KeepFor(ctx, mongodb.New(db), 365*day); err != nil {
			t.Fatal(err)
		}
		after := expires(CollMessages)
		if len(after) != 4 {
			t.Fatalf("%v", after)
		}
		for ts, was := range before {
			at := time.UnixMilli(ts)
			want := at.Add(365 * day)
			if at.After(now) || was.After(want) {
				want = was
			}
			if !after[ts].Equal(want) {
				t.Errorf("a message of %v goes %v, want %v (was %v)", at, after[ts], want, was)
			}
		}
		if got := expires(CollSent); len(got) != 1 || !maps.EqualFunc(got, sent, time.Time.Equal) {
			t.Errorf("receipts: %v, were %v", got, sent)
		}
	}
	for _, id := range []string{"OLD", "NEW", "AHEAD"} {
		if r, err := short.GetMessage(ctx, markerJID, id); err != nil || r.Msg.Text != id {
			t.Errorf("%s: %+v %v", id, r.Msg, err)
		}
	}
}

// TestWipePerson: the key-less wipe of the main process takes every document of the person and nobody else's.
func TestWipePerson(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	for _, sub := range []string{"b", "c"} {
		s := openOverLink(t, db, "a", sub, key(2), Options{})
		if err := s.PutMessage(ctx, Record{Msg: account.Message{ID: "M1", Chat: markerJID, Text: "hi",
			Time: time.Now()}}); err != nil {
			t.Fatal(err)
		}
		if err := s.SetPairedAt(ctx, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	count := func(sub string) int64 {
		var n int64
		for _, c := range Collections {
			k, err := db.Collection(c).CountDocuments(ctx, bson.M{"acc": "a", "sub": sub})
			if err != nil {
				t.Fatal(err)
			}
			n += k
		}
		return n
	}
	if count("b") == 0 {
		t.Fatal("nothing stored")
	}
	if err := WipePerson(ctx, mongodb.New(db), "", "b"); err == nil {
		t.Fatal("a wipe without an account")
	}
	if err := WipePerson(ctx, mongodb.New(db), "a", "b"); err != nil {
		t.Fatal(err)
	}
	if n := count("b"); n != 0 {
		t.Fatalf("%d documents left", n)
	}
	if count("c") == 0 {
		t.Fatal("another person's documents were wiped")
	}
}

// BenchmarkScan reads 50 000 messages, as the first search after a start does, without a link and over one.
func BenchmarkScan(b *testing.B) {
	const n = 50_000
	ctx := context.Background()
	c, err := mongo.Connect(options.Client().ApplyURI(testmongo.URL()))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = c.Disconnect(ctx) }()
	db := c.Database("msgstore_bench")
	_ = db.Drop(ctx) // what an interrupted run left
	defer func() { _ = db.Drop(ctx) }()
	direct := openDirect(b, db, "acc", "sub", key(1), Options{Retention: 180 * 24 * time.Hour})
	base := time.Now().Truncate(time.Second)
	docs := make([]any, 0, 1000)
	for i := range n {
		r := msg(markerJID, "M"+strconv.Itoa(i), base.Add(-time.Duration(i/3)*time.Minute), strings.Repeat("text ", 40))
		l := direct.lookup("msg", r.Msg.Chat, r.Msg.ID)
		blob, err := direct.seal(CollMessages, l, r)
		if err != nil {
			b.Fatal(err)
		}
		exp := r.Msg.Time.Add(180 * 24 * time.Hour)
		docs = append(docs, doc{ID: direct.docID(l), Acc: "acc", Sub: "sub", Chat: direct.lookup("chat", markerJID),
			TS: r.Msg.Time.UnixMilli(), ExpiresAt: &exp, Blob: blob})
		if len(docs) == cap(docs) {
			if _, err := db.Collection(CollMessages).InsertMany(ctx, docs); err != nil {
				b.Fatal(err)
			}
			docs = docs[:0]
		}
	}
	for name, s := range map[string]*Store{"direct": direct,
		"remote": openOverLink(b, db, "acc", "sub", key(1), Options{})} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				got := 0
				if err := s.Scan(ctx, func(Record) error { got++; return nil }); err != nil || got != n {
					b.Fatalf("%d messages, %v", got, err)
				}
			}
		})
	}
}
