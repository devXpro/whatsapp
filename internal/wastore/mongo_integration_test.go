//go:build integration

package wastore

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/docdb/mongodb"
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

// mongoView is the direct backend with a look at the whole database.
type mongoView struct {
	*mongoBackend
	db *mongo.Database
}

func (v mongoView) raw(ctx context.Context) (map[string][][]byte, error) { return rawDocs(ctx, v.db) }

// rawDocs answers every document of every collection of db, as mongodump would see them.
func rawDocs(ctx context.Context, db *mongo.Database) (map[string][][]byte, error) {
	names, err := db.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		return nil, err
	}
	out := map[string][][]byte{}
	for _, n := range names {
		cur, err := db.Collection(n).Find(ctx, bson.D{})
		if err != nil {
			return nil, err
		}
		for cur.Next(ctx) {
			out[n] = append(out[n], bytes.Clone(cur.Current))
		}
		if err := cur.Close(ctx); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func directBackend(t *testing.T, db *mongo.Database, acc, sub string) mongoView {
	t.Helper()
	d := mongodb.New(db)
	require.NoError(t, EnsureIndexes(context.Background(), d))
	return mongoView{mongoBackend: &mongoBackend{db: d, person: docdb.Person{Acc: acc, Sub: sub}}, db: db}
}

// openDirect is the store without a link, as 1.1.0 had it in the worker.
func openDirect(t *testing.T, db *mongo.Database, acc, sub string, key []byte) *Store {
	t.Helper()
	s, err := newStore(directBackend(t, db, acc, sub), acc, sub, key)
	require.NoError(t, err)
	return s
}

func openRemoteMongo(t *testing.T, db *mongo.Database, acc, sub string, key []byte) *Store {
	t.Helper()
	d := mongodb.New(db)
	require.NoError(t, EnsureIndexes(context.Background(), d))
	return openRemote(t, Serve(d, docdb.Person{Acc: acc, Sub: sub}, free), acc, sub, key,
		func(ctx context.Context) (map[string][][]byte, error) { return rawDocs(ctx, db) })
}

func TestMongo(t *testing.T) {
	client := connect(t)
	for name, open := range map[string]func(*testing.T, *mongo.Database, string, string, []byte) *Store{
		"direct": openDirect, "remote": openRemoteMongo,
	} {
		t.Run(name, func(t *testing.T) {
			runSuite(t, func(t *testing.T) harness {
				db := freshDB(t, client)
				return harness{open: func(t *testing.T, acc, sub string, key []byte) *Store {
					return open(t, db, acc, sub, key)
				}}
			})
		})
	}
}

// TestMongoSameDocuments: a person linked on 1.1.0 stays linked: what the two ways write is the same byte for byte,
// and each opens what the other wrote.
func TestMongoSameDocuments(t *testing.T) {
	client := connect(t)
	a, b := freshDB(t, client), freshDB(t, client)
	testSameDocuments(t, directBackend(t, a, "acc", "sub"), openRemoteMongo(t, b, "acc", "sub", newKey()).be.backend)

	db, key := freshDB(t, client), newKey()
	populate(t, openDirect(t, db, "acc", "sub", key))
	s := openRemoteMongo(t, db, "acc", "sub", key)
	for coll, read := range readers {
		require.NoError(t, read(context.Background(), s), coll)
	}
	populate(t, openRemoteMongo(t, db, "acc", "sub2", key))
	s = openDirect(t, db, "acc", "sub2", key)
	for coll, read := range readers {
		require.NoError(t, read(context.Background(), s), coll)
	}
}

func TestMongoPages(t *testing.T) {
	client := connect(t)
	testPages(t, directBackend(t, freshDB(t, client), "acc", "sub"))
	testPages(t, openRemoteMongo(t, freshDB(t, client), "acc", "sub", newKey()).be.backend)
}

// TestMongoFirstWritesAtOnce: writes that all insert the same new record all succeed.
func TestMongoFirstWritesAtOnce(t *testing.T) {
	ctx := context.Background()
	d := mongodb.New(freshDB(t, connect(t)))
	p := docdb.Person{Acc: "acc", Sub: "sub"}
	links := make([]*Store, 8)
	for i := range links {
		var err error
		links[i], err = OpenRemote(link(t, Serve(d, p, free)), p.Acc, p.Sub, bytesOf(KeySize, 1))
		require.NoError(t, err)
	}
	for round := range 100 {
		var wg sync.WaitGroup
		for _, s := range links {
			wg.Go(func() {
				assert.NoError(t, s.PutSession(ctx, fmt.Sprintf("48%d:0", round), []byte("s")))
				assert.NoError(t, s.PutMessageSecret(ctx, markerPN, markerPN, fmt.Sprint(round), []byte("s")))
			})
		}
		wg.Wait()
	}
}

func TestEnsureIndexes(t *testing.T) {
	ctx := context.Background()
	db := freshDB(t, connect(t))
	require.NoError(t, EnsureIndexes(ctx, mongodb.New(db)))
	require.NoError(t, EnsureIndexes(ctx, mongodb.New(db)), "a second time changes nothing")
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
	require.Error(t, EnsureIndexes(cancelled, mongodb.New(db)))
}

// TestMongoDump looks at the raw documents the way mongodump would see them: only the opaque person ids, lookups,
// plain numbers and sealed values, never a marker (the suite's Markers test checks the bytes; this one the shape).
func TestMongoDump(t *testing.T) {
	ctx := context.Background()
	db := freshDB(t, connect(t))
	populate(t, openRemoteMongo(t, db, "acc", "sub", newKey()))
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
		s := openRemoteMongo(t, db, "acc", sub, newKey())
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
	d := mongodb.New(db)
	require.Error(t, WipePerson(ctx, d, "acc", ""))
	require.Error(t, WipePerson(ctx, nil, "acc", "sub1"))
	require.NoError(t, WipePerson(ctx, d, "acc", "sub1"))
	require.Zero(t, count("sub1"))
	require.Positive(t, count("sub2"), "another person keeps theirs")
	require.NoError(t, WipePerson(ctx, d, "acc", "sub1"), "twice")
}

// BenchmarkFillLIDCache reads 50 000 LID mappings, as every start of a worker may, over a link.
func BenchmarkFillLIDCache(b *testing.B) {
	const n = 50_000
	ctx := context.Background()
	c, err := mongo.Connect(options.Client().ApplyURI(testmongo.URL()))
	require.NoError(b, err)
	defer func() { _ = c.Disconnect(ctx) }()
	db := c.Database("wastore_bench")
	_ = db.Drop(ctx) // what an interrupted run left
	defer func() { _ = db.Drop(ctx) }()
	d := mongodb.New(db)
	require.NoError(b, EnsureIndexes(ctx, d))
	s, err := OpenRemote(link(b, Serve(d, docdb.Person{Acc: "acc", Sub: "sub"}, free)), "acc", "sub", newKey())
	require.NoError(b, err)
	ms := make([]store.LIDMapping, n)
	for i := range ms {
		ms[i] = store.LIDMapping{LID: types.NewJID(fmt.Sprint(770000+i), types.HiddenUserServer),
			PN: types.NewJID(fmt.Sprint(480000+i), types.DefaultUserServer)}
	}
	began := time.Now()
	require.NoError(b, s.PutManyLIDMappings(ctx, ms))
	b.Logf("writing them took %v", time.Since(began))
	for b.Loop() {
		require.NoError(b, s.FillLIDCache(ctx))
	}
}
