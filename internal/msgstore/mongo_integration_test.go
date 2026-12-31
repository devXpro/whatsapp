//go:build integration

package msgstore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/devXpro/whatsapp/internal/account"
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

func TestMongoSuite(t *testing.T) {
	db := testDB(t)
	runSuite(t, func(t *testing.T, acc, sub string, k []byte, o Options) *Store {
		t.Helper()
		s, err := OpenMongo(context.Background(), db, acc, sub, k, o)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}, func() [][]byte { return rawDocs(t, db) })
}

func TestMongoIndexes(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	if _, err := OpenMongo(ctx, db, "a", "b", key(1), Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenMongo(ctx, db, "a", "c", key(1), Options{}); err != nil { // idempotent
		t.Fatal(err)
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
	s, err := OpenMongo(ctx, db, "a", "b", key(1), Options{Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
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

// TestWipePerson: the key-less wipe of the main process takes every document of the person and nobody else's.
func TestWipePerson(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	for _, sub := range []string{"b", "c"} {
		s, err := OpenMongo(ctx, db, "a", sub, key(2), Options{})
		if err != nil {
			t.Fatal(err)
		}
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
	if err := WipePerson(ctx, db, "", "b"); err == nil {
		t.Fatal("a wipe without an account")
	}
	if err := WipePerson(ctx, db, "a", "b"); err != nil {
		t.Fatal(err)
	}
	if n := count("b"); n != 0 {
		t.Fatalf("%d documents left", n)
	}
	if count("c") == 0 {
		t.Fatal("another person's documents were wiped")
	}
}
