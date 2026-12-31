//go:build integration

package vault

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/devXpro/whatsapp/internal/testmongo"
)

func TestMain(m *testing.M) { os.Exit(testmongo.Main(m)) }

func testDB(t *testing.T) *mongo.Database {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(testmongo.URL()))
	require.NoError(t, err)
	db := client.Database("vault_" + t.Name())
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})
	return db
}

func TestKeys(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	kek := NewDataKey()
	_, err := NewKeys(ctx, db, []byte("short"))
	require.Error(t, err)
	k, err := NewKeys(ctx, db, kek)
	require.NoError(t, err)

	_, err = k.DataKey(ctx, "", "p")
	require.Error(t, err)

	a1, err := k.DataKey(ctx, "acc_a", "per_1")
	require.NoError(t, err)
	assert.Len(t, a1, KeySize)
	again, err := k.DataKey(ctx, "acc_a", "per_1")
	require.NoError(t, err)
	assert.Equal(t, a1, again, "a stored key is answered, not a new one")
	b1, err := k.DataKey(ctx, "acc_b", "per_1")
	require.NoError(t, err)
	assert.NotEqual(t, a1, b1)

	// At rest the key is wrapped.
	var raw bson.M
	require.NoError(t, db.Collection(PeopleCollection).FindOne(ctx, bson.M{"_id": "acc_a/per_1"}).Decode(&raw))
	stored := raw["key"].(bson.Binary).Data
	assert.NotContains(t, string(stored), string(a1))
	got, err := Unwrap(kek, stored, "acc_a", "per_1")
	require.NoError(t, err)
	assert.Equal(t, a1, got)

	people, err := k.People(ctx)
	require.NoError(t, err)
	assert.Equal(t, []Person{{"acc_a", "per_1"}, {"acc_b", "per_1"}}, people)
	has, err := k.Has(ctx, "acc_a", "per_1")
	require.NoError(t, err)
	assert.True(t, has)
	has, err = k.Has(ctx, "acc_a", "per_2")
	require.NoError(t, err)
	assert.False(t, has, "Has makes no key")
	people, err = k.People(ctx)
	require.NoError(t, err)
	assert.Len(t, people, 2)

	// A KEK that is not the one that wrapped the keys opens none.
	other, err := NewKeys(ctx, db, NewDataKey())
	require.NoError(t, err)
	_, err = other.DataKey(ctx, "acc_a", "per_1")
	require.ErrorIs(t, err, ErrOpen)

	// A record copied under another person's id does not open.
	_, err = db.Collection(PeopleCollection).InsertOne(ctx, bson.M{"_id": "acc_c/per_9", "acc": "acc_a",
		"sub": "per_1", "key": stored})
	require.NoError(t, err)
	_, err = k.DataKey(ctx, "acc_c", "per_9")
	require.ErrorIs(t, err, ErrOpen)
	people, err = k.People(ctx)
	require.NoError(t, err)
	assert.Len(t, people, 2, "a foreign record is not listed")
	has, err = k.Has(ctx, "acc_c", "per_9")
	require.NoError(t, err)
	assert.False(t, has, "a foreign record is not a key")

	require.NoError(t, k.Delete(ctx, "acc_a", "per_1"))
	require.NoError(t, k.Delete(ctx, "acc_a", "per_1"), "deleting twice is no error")
	fresh, err := k.DataKey(ctx, "acc_a", "per_1")
	require.NoError(t, err)
	assert.NotEqual(t, a1, fresh, "a forgotten person gets a new key")
}

func TestKeysConcurrentCreate(t *testing.T) {
	ctx := context.Background()
	k, err := NewKeys(ctx, testDB(t), NewDataKey())
	require.NoError(t, err)
	var wg sync.WaitGroup
	keys := make([][]byte, 16)
	for i := range keys {
		wg.Go(func() {
			dk, err := k.DataKey(ctx, "acc", "sub")
			assert.NoError(t, err)
			keys[i] = dk
		})
	}
	wg.Wait()
	for _, dk := range keys {
		assert.Equal(t, keys[0], dk, "every caller gets the one stored key")
	}
}
