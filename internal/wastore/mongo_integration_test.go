//go:build integration

package wastore

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/devXpro/whatsapp/internal/testmongo"
)

func TestMain(m *testing.M) { os.Exit(testmongo.Main(m)) }

func connect(t *testing.T) *mongo.Client {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(testmongo.URL()).SetServerSelectionTimeout(10 * time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return client
}

// freshDB is a database of its own for one test, dropped at the end.
func freshDB(t *testing.T, client *mongo.Client) *mongo.Database {
	t.Helper()
	db := client.Database("wt_" + strings.ToLower(rand.Text()[:12]))
	t.Cleanup(func() { _ = db.Drop(context.Background()) })
	return db
}

func TestMongo(t *testing.T) {
	client := connect(t)
	runSuite(t, func(t *testing.T) harness {
		db := freshDB(t, client)
		return harness{open: func(t *testing.T, acc, sub string, key []byte) *Store {
			s, err := Open(context.Background(), db, acc, sub, key)
			require.NoError(t, err)
			return s
		}}
	})
}

func TestMongoOpen(t *testing.T) {
	ctx := context.Background()
	db := freshDB(t, connect(t))
	_, err := Open(ctx, nil, "acc", "sub", newKey())
	require.Error(t, err)
	_, err = Open(ctx, db, "acc", "sub", newKey()[:31])
	require.ErrorIs(t, err, ErrInvalidKey)
	_, err = Open(ctx, db, "", "sub", newKey())
	require.Error(t, err)

	// The indexes exist after Open, and a second Open changes nothing.
	_, err = Open(ctx, db, "acc", "sub", newKey())
	require.NoError(t, err)
	_, err = Open(ctx, db, "acc", "sub2", newKey())
	require.NoError(t, err)
	for _, c := range collections {
		cur, err := db.Collection(c.name).Indexes().List(ctx)
		require.NoError(t, err)
		var idx []struct {
			Key bson.D `bson:"key"`
		}
		require.NoError(t, cur.All(ctx, &idx))
		want := 2 // _id and acc/sub
		for _, on := range []bool{c.g, c.p, c.n} {
			if on {
				want++
			}
		}
		require.Len(t, idx, want, c.name)
	}

	// A cancelled context reaches the caller.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = Open(cancelled, db, "acc", "sub", newKey())
	require.Error(t, err)
}

// TestMongoDump looks at the raw documents the way mongodump would see them: only the opaque person ids, lookups,
// plain numbers and sealed values, never a marker (the suite's Markers test checks the bytes; this one the shape).
func TestMongoDump(t *testing.T) {
	ctx := context.Background()
	db := freshDB(t, connect(t))
	s, err := Open(ctx, db, "acc", "sub", newKey())
	require.NoError(t, err)
	populate(t, s)
	names, err := db.ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	require.ElementsMatch(t, Collections(), names)
	for _, n := range names {
		cur, err := db.Collection(n).Find(ctx, bson.D{})
		require.NoError(t, err)
		for cur.Next(ctx) {
			elems, err := cur.Current.Elements()
			require.NoError(t, err)
			for _, e := range elems {
				require.Contains(t, []string{"_id", "acc", "sub", "g", "p", "n", "f", "v"}, e.Key(), n)
			}
		}
		require.NoError(t, cur.Close(ctx))
	}
}

// TestWipePerson: the key-less wipe of the main process takes every record of the person and nobody else's.
func TestWipePerson(t *testing.T) {
	ctx := context.Background()
	db := freshDB(t, connect(t))
	for _, sub := range []string{"sub1", "sub2"} {
		s, err := Open(ctx, db, "acc", sub, newKey())
		require.NoError(t, err)
		require.NoError(t, s.PutIdentity(ctx, "447700900222.0:1", [32]byte{1}))
		require.NoError(t, s.PutSession(ctx, "447700900222.0:1", []byte("session")))
	}
	count := func(sub string) int64 {
		var n int64
		for _, c := range Collections() {
			k, err := db.Collection(c).CountDocuments(ctx, bson.M{"acc": "acc", "sub": sub})
			require.NoError(t, err)
			n += k
		}
		return n
	}
	require.Positive(t, count("sub1"))
	require.Error(t, WipePerson(ctx, db, "acc", ""))
	require.Error(t, WipePerson(ctx, nil, "acc", "sub1"))
	require.NoError(t, WipePerson(ctx, db, "acc", "sub1"))
	require.Zero(t, count("sub1"))
	require.Positive(t, count("sub2"), "another person keeps theirs")
	require.NoError(t, WipePerson(ctx, db, "acc", "sub1"), "twice")
}
