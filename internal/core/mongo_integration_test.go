//go:build integration

package core_test

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/devXpro/whatsapp/internal/core"
	"github.com/devXpro/whatsapp/internal/testmongo"
)

func TestMain(m *testing.M) { os.Exit(testmongo.Main(m)) }

// db is a fresh database of the test server, dropped at the end.
func db(t *testing.T) *mongo.Database {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(testmongo.URL()))
	require.NoError(t, err)
	d := client.Database("wa_core_" + strings.ToLower(rand.Text()[:10]))
	t.Cleanup(func() {
		_ = d.Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})
	return d
}

func open(t *testing.T, d *mongo.Database) *core.Mongo {
	t.Helper()
	m, err := core.OpenMongo(context.Background(), d)
	require.NoError(t, err)
	return m
}

// TestMongoCapHoldsAcrossRestarts: the 100 sends of 24 hours are counted in Mongo; a module that restarts (a new
// Store over the same database, a new Service) still refuses the 101st, and the 5 seconds after the last send.
func TestMongoCapHoldsAcrossRestarts(t *testing.T) {
	d := db(t)
	w := newWorldWith(t, open(t, d), nil)
	a := w.account()
	w.family(a)
	for i := range 60 {
		w.clock.add(core.DefaultSendGap)
		out, err := w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: alice, Text: "x"})
		require.NoError(t, err)
		_, err = w.svc.Send(w.ctx(), w.c, sendArgs(t, out))
		require.NoError(t, err, i)
	}
	// The restart: a new Store and Service over the same database and the same person's WhatsApp.
	w2 := newWorldWith(t, open(t, d), nil)
	w2.mgr = w.mgr
	svc, err := core.New(core.Config{Manager: w.mgr, Store: open(t, d), Now: w.clock.now})
	require.NoError(t, err)
	w2.svc = svc
	out, err := w2.svc.Prepare(w2.ctx(), w2.c, core.Draft{Chat: alice, Text: "x"})
	require.NoError(t, err)
	_, err = w2.svc.Send(w2.ctx(), w2.c, sendArgs(t, out))
	refused(t, err, "too_fast")
	for i := range 41 {
		w.clock.add(core.DefaultSendGap)
		out, err := w2.svc.Prepare(w2.ctx(), w2.c, core.Draft{Chat: alice, Text: "x"})
		require.NoError(t, err)
		_, err = w2.svc.Send(w2.ctx(), w2.c, sendArgs(t, out))
		if i < 40 {
			require.NoError(t, err, i)
		} else {
			refused(t, err, "daily_cap")
		}
	}
	assert.Len(t, a.Sent(), 100)
}

func TestMongoCounter(t *testing.T) {
	ctx := context.Background()
	d := db(t)
	m := open(t, d)
	t0 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	l := core.SendLimits{Window: 24 * time.Hour, Cap: 25, Gap: 0}

	// Concurrent takes never count past the limit, first sends of a person included.
	var ok atomic.Int32
	var wg sync.WaitGroup
	for range 40 {
		wg.Go(func() {
			took, err := m.TakeSend(ctx, "acc", "sub", t0, l)
			assert.NoError(t, err)
			if took.OK {
				ok.Add(1)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int32(25), ok.Load())
	n, err := m.Sends(ctx, "acc", "sub", time.Time{})
	require.NoError(t, err)
	assert.Equal(t, 25, n)
	m2 := open(t, d) // a restart
	full, err := m2.TakeSend(ctx, "acc", "sub", t0.Add(time.Hour), l)
	require.NoError(t, err)
	assert.Equal(t, core.Take{Full: true, Next: full.Next}, full)
	assert.False(t, full.Next.Before(t0.Add(24*time.Hour)), "the oldest send leaves the window at the earliest")

	// A send given back frees a place, in a rolling window: the times leave it 24 hours after they were taken.
	require.NoError(t, m.DeletePerson(ctx, "acc", "sub"))
	for i := range 25 {
		took, err := m.TakeSend(ctx, "acc", "sub", t0.Add(time.Duration(i)*time.Minute), l)
		require.NoError(t, err)
		require.True(t, took.OK, i)
	}
	require.NoError(t, m.GiveBackSend(ctx, "acc", "sub", t0.Add(24*time.Minute)))
	took, err := m.TakeSend(ctx, "acc", "sub", t0.Add(time.Hour), l)
	require.NoError(t, err)
	assert.True(t, took.OK, "a send given back frees a place")
	took, err = m.TakeSend(ctx, "acc", "sub", t0.Add(2*time.Hour), l)
	require.NoError(t, err)
	assert.Equal(t, core.Take{Full: true, Next: t0.Add(24 * time.Hour)}, took)
	took, err = m.TakeSend(ctx, "acc", "sub", t0.Add(24*time.Hour-time.Millisecond), l)
	require.NoError(t, err)
	assert.False(t, took.OK, "the first send is still in the window")
	took, err = m.TakeSend(ctx, "acc", "sub", t0.Add(24*time.Hour), l)
	require.NoError(t, err)
	assert.True(t, took.OK, "24 hours after the first send")
	n, _ = m.Sends(ctx, "acc", "sub", t0.Add(59*time.Minute))
	assert.Equal(t, 2, n, "since")

	// The gap: no send within Gap of the last one, judged across a restart.
	g := core.SendLimits{Window: 24 * time.Hour, Cap: 100, Gap: 5 * time.Second}
	took, err = m.TakeSend(ctx, "acc", "gap", t0, g)
	require.NoError(t, err)
	require.True(t, took.OK)
	took, err = m2.TakeSend(ctx, "acc", "gap", t0.Add(4*time.Second), g)
	require.NoError(t, err)
	assert.Equal(t, core.Take{Next: t0.Add(5 * time.Second)}, took)
	took, _ = m2.TakeSend(ctx, "acc", "gap", t0.Add(5*time.Second), g)
	assert.True(t, took.OK)

	// Giving back what was never taken changes nothing; people count apart; a zero cap refuses.
	require.NoError(t, m.GiveBackSend(ctx, "acc", "other", t0))
	n, _ = m.Sends(ctx, "acc", "other", time.Time{})
	assert.Zero(t, n)
	took, _ = m.TakeSend(ctx, "acc2", "sub", t0, l)
	assert.True(t, took.OK)
	took, _ = m.TakeSend(ctx, "acc", "zero", t0, core.SendLimits{Window: time.Hour})
	assert.True(t, took.Full)
	_, err = m.TakeSend(ctx, "$acc", "$sub", t0, l)
	require.NoError(t, err, "ids are literals in the update")
	n, _ = m.Sends(ctx, "$acc", "$sub", time.Time{})
	assert.Equal(t, 1, n)

	// The document: plain numbers and ids, an expiry an hour after the last send's window, a TTL index.
	var doc bson.M
	require.NoError(t, d.Collection(core.SendCountCollection).FindOne(ctx, bson.M{"acc": "acc", "sub": "gap"}).Decode(&doc))
	exp := doc["expires_at"].(bson.DateTime).Time()
	assert.Equal(t, t0.Add(5*time.Second+25*time.Hour), exp.UTC())
	assert.Equal(t, "$acc", func() any {
		var x bson.M
		_ = d.Collection(core.SendCountCollection).FindOne(ctx, bson.M{"sub": "$sub"}).Decode(&x)
		return x["acc"]
	}())
	cur, err := d.Collection(core.SendCountCollection).Indexes().List(ctx)
	require.NoError(t, err)
	var idx []bson.M
	require.NoError(t, cur.All(ctx, &idx))
	ttl := false
	for _, i := range idx {
		if _, ok := i["expireAfterSeconds"]; ok {
			ttl = true
		}
	}
	assert.True(t, ttl)

	accounts, _, err := m.Usage(ctx)
	require.NoError(t, err)
	assert.Positive(t, accounts["acc"])
	assert.Positive(t, accounts["acc2"])
	_, err = d.Collection("wa_other").InsertOne(ctx, bson.M{"x": 1})
	require.NoError(t, err)
	_, shared, err := m.Usage(ctx)
	require.NoError(t, err)
	assert.Positive(t, shared, "a document of no account")

	require.NoError(t, m.DeletePerson(ctx, "acc", "sub"))
	n, _ = m.Sends(ctx, "acc", "sub", time.Time{})
	assert.Zero(t, n)
	n, _ = m.Sends(ctx, "acc2", "sub", time.Time{})
	assert.Equal(t, 1, n)
	require.NoError(t, m.DeleteAccount(ctx, "acc2"))
	n, _ = m.Sends(ctx, "acc2", "sub", time.Time{})
	assert.Zero(t, n)
	require.NoError(t, m.Ping(ctx))
}

// TestMongoPairingCounter: the pairing codes of the last hour are counted in Mongo, atomically, apart from the
// sends, across a restart, and the person's or the account's delete drops them; a sign-out (Forget) does not.
func TestMongoPairingCounter(t *testing.T) {
	ctx := context.Background()
	d := db(t)
	m := open(t, d)
	t0 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	var ok atomic.Int32
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			took, err := m.TakePairing(ctx, "acc", "sub", t0, core.DefaultPairingsPerHour)
			assert.NoError(t, err)
			if took {
				ok.Add(1)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int32(core.DefaultPairingsPerHour), ok.Load())
	n, err := m.Sends(ctx, "acc", "sub", time.Time{})
	require.NoError(t, err)
	assert.Zero(t, n, "the codes are not sends")

	m2 := open(t, d) // a restart
	took, err := m2.TakePairing(ctx, "acc", "sub", t0.Add(59*time.Minute), core.DefaultPairingsPerHour)
	require.NoError(t, err)
	assert.False(t, took, "the same hour after a restart")
	require.NoError(t, m2.GiveBackPairing(ctx, "acc", "sub", t0))
	took, err = m2.TakePairing(ctx, "acc", "sub", t0.Add(59*time.Minute), core.DefaultPairingsPerHour)
	require.NoError(t, err)
	assert.True(t, took, "a code given back frees a place")
	took, err = m2.TakePairing(ctx, "acc", "sub", t0.Add(time.Hour), core.DefaultPairingsPerHour)
	require.NoError(t, err)
	assert.True(t, took, "an hour later")

	var doc bson.M
	require.NoError(t, d.Collection(core.PairingCountCollection).FindOne(ctx, bson.M{"acc": "acc", "sub": "sub"}).
		Decode(&doc))
	assert.ElementsMatch(t, []string{"_id", "acc", "sub", "t", "ok", "expires_at"}, func() []string {
		var keys []string
		for k := range doc {
			keys = append(keys, k)
		}
		return keys
	}(), "plain numbers and ids only")
	cur, err := d.Collection(core.PairingCountCollection).Indexes().List(ctx)
	require.NoError(t, err)
	var idx []bson.M
	require.NoError(t, cur.All(ctx, &idx))
	assert.Len(t, idx, 3, "_id, acc+sub, the TTL")

	took, _ = m.TakePairing(ctx, "acc2", "sub", t0, 1)
	assert.True(t, took)
	require.NoError(t, m.DeletePerson(ctx, "acc", "sub"))
	took, _ = m.TakePairing(ctx, "acc", "sub", t0.Add(time.Hour), 1)
	assert.True(t, took, "the person's delete dropped the codes")
	require.NoError(t, m.DeleteAccount(ctx, "acc2"))
	took, _ = m.TakePairing(ctx, "acc2", "sub", t0, 1)
	assert.True(t, took, "the account's delete dropped the codes")
}
