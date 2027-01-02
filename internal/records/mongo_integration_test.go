//go:build integration

package records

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

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/testmongo"
)

func TestMain(m *testing.M) { os.Exit(testmongo.Main(m)) }

func testDB(t *testing.T) *mongo.Database {
	t.Helper()
	ctx := context.Background()
	c, err := mongo.Connect(options.Client().ApplyURI(testmongo.URL()))
	require.NoError(t, err)
	db := c.Database("records_" + strings.ToLower(rand.Text()[:12]))
	t.Cleanup(func() { _ = db.Drop(ctx); _ = c.Disconnect(ctx) })
	return db
}

func onMongo(t *testing.T) *Server {
	t.Helper()
	s, err := New(context.Background(), Config{DB: testDB(t), Retention: testRetention})
	require.NoError(t, err)
	return s
}

func TestHostileWorkerOnMongo(t *testing.T) { testHostile(t, onMongo(t)) }

// TestWipe: the main process's wipe takes every record of one person in both stores and nobody else's.
func TestWipe(t *testing.T) {
	s := onMongo(t)
	a, b := dial(t, s, "acc", "a"), dial(t, s, "acc", "b")
	fill(t, a, "acc", "a")
	fill(t, b, "acc", "b")
	before := stored(t, b)
	require.Error(t, s.Wipe(context.Background(), "acc", ""))
	require.NoError(t, s.Wipe(context.Background(), "acc", "a"))
	for coll, rs := range stored(t, a) {
		require.Empty(t, rs, coll)
	}
	require.Equal(t, before, stored(t, b))
}

// TestALongerRetention: a main process that keeps messages longer keeps the ones its predecessor stored as long.
func TestALongerRetention(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	expires := func() time.Time {
		raw, err := db.Collection(msgstore.CollMessages).FindOne(ctx, bson.D{}).Raw()
		require.NoError(t, err)
		return raw.Lookup("expires_at").Time()
	}
	s, err := New(ctx, Config{DB: db, Retention: testRetention})
	require.NoError(t, err)
	fill(t, dial(t, s, "acc", "a"), "acc", "a")
	before := expires()
	_, err = New(ctx, Config{DB: db, Retention: testRetention + time.Hour})
	require.NoError(t, err)
	require.Equal(t, before.Add(time.Hour), expires())
}

// TestBudgetOnMongo: what the database holds is what the budget counts, at least docdb.MinCost for a record.
func TestBudgetOnMongo(t *testing.T) {
	ctx := context.Background()
	s := onMongo(t)
	a, p := dial(t, s, "acc", "a"), docdb.Person{Acc: "acc", Sub: "a"}
	size := func() int64 {
		n, err := s.size(ctx, p)
		require.NoError(t, err)
		return n
	}
	require.Zero(t, size())
	fill(t, dial(t, s, "acc", "b"), "acc", "b")
	require.Zero(t, size(), "another person's do not count")
	require.NoError(t, a.Call(ctx, "wa.insert", obj{"c": "wa_sessions", "r": obj{"id": "acc/a/small", "v": []byte{1}}}, nil))
	require.EqualValues(t, docdb.MinCost, size())
	require.NoError(t, a.Call(ctx, "wa.insert", obj{"c": "wa_sessions", "r": obj{"id": "acc/a/large", "v": make([]byte, 1<<20)}}, nil))
	require.InDelta(t, docdb.MinCost+1<<20, size(), 200)

	who := s.person(p)
	who.used = budget // as if it had written that much since it was measured
	who.measured = time.Now()
	put := func() error {
		return a.Call(ctx, "wa.insert", obj{"c": "wa_sessions", "r": obj{"id": "acc/a/" + strings.ToLower(rand.Text()), "v": []byte{1}}}, nil)
	}
	require.ErrorIs(t, put(), ipc.ErrStorageFull)
	who.measured = time.Now().Add(-measureEvery)
	require.NoError(t, put(), "measured again: there is room")
}
