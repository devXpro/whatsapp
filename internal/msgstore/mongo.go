package msgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// mongoBackend keeps the documents in the module's database.
type mongoBackend struct{ db *mongo.Database }

// OpenMongo returns a person's store in db and makes sure the indexes exist (idempotent): per-person listing
// indexes and the TTL index on expires_at that drops a message after the retention window.
func OpenMongo(ctx context.Context, db *mongo.Database, acc, sub string, key []byte, o Options) (*Store, error) {
	if err := EnsureIndexes(ctx, db); err != nil {
		return nil, err
	}
	return newStore(&mongoBackend{db: db}, acc, sub, key, o)
}

// WipePerson deletes every document of the person acc/sub in db without their data key: the main process does it
// when it forgets a person whose worker is down.
func WipePerson(ctx context.Context, db *mongo.Database, acc, sub string) error {
	if db == nil || acc == "" || sub == "" {
		return errors.New("msgstore: a wipe needs a database, an account and a person id")
	}
	if err := (&mongoBackend{db: db}).wipe(ctx, acc, sub); err != nil {
		return backendErr(err)
	}
	return nil
}

// EnsureIndexes creates the store's indexes.
func EnsureIndexes(ctx context.Context, db *mongo.Database) error {
	ttl := options.Index().SetExpireAfterSeconds(0)
	idx := map[string][]mongo.IndexModel{
		CollMessages: {
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}, {Key: "chat", Value: 1}, {Key: "ts", Value: -1}}},
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}, {Key: "ts", Value: -1}}},
			{Keys: bson.D{{Key: "expires_at", Value: 1}}, Options: ttl},
		},
		CollChats: {
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}, {Key: "ts", Value: -1}}},
		},
		CollSent: {
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}}},
			{Keys: bson.D{{Key: "expires_at", Value: 1}}, Options: ttl},
		},
		CollState: {
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}}},
		},
	}
	for _, coll := range Collections {
		if _, err := db.Collection(coll).Indexes().CreateMany(ctx, idx[coll]); err != nil {
			return fmt.Errorf("msgstore: creating the indexes of %s: %w", coll, ErrBackend)
		}
	}
	return nil
}

func notExpired(now time.Time) bson.M {
	return bson.M{"$or": bson.A{bson.M{"expires_at": bson.M{"$exists": false}}, bson.M{"expires_at": bson.M{"$gt": now}}}}
}

func (m *mongoBackend) put(ctx context.Context, coll string, d doc) error {
	_, err := m.db.Collection(coll).ReplaceOne(ctx, bson.M{"_id": d.ID}, d, options.Replace().SetUpsert(true))
	return err
}

func (m *mongoBackend) get(ctx context.Context, coll, id string, now time.Time) (doc, error) {
	raw, err := m.db.Collection(coll).FindOne(ctx, bson.M{"$and": bson.A{bson.M{"_id": id}, notExpired(now)}}).Raw()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return doc{}, ErrNotFound
	}
	if err != nil {
		return doc{}, err
	}
	return decodeDoc(raw)
}

// errMalformed is a stored document that is not valid BSON.
var errMalformed = errors.New("msgstore: a malformed document")

// decodeDoc validates a raw document before decoding it: mongo-driver v2.10.1 can loop forever unmarshalling
// malformed BSON into a struct (found by A1's fuzzing).
func decodeDoc(raw bson.Raw) (doc, error) {
	if err := raw.Validate(); err != nil {
		return doc{}, errMalformed
	}
	var d doc
	if err := bson.Unmarshal(raw, &d); err != nil {
		return doc{}, errMalformed
	}
	return d, nil
}

func (m *mongoBackend) list(ctx context.Context, coll string, q listQuery, fn func(doc) error) error {
	f := bson.M{"acc": q.acc, "sub": q.sub}
	if q.chat != "" {
		f["chat"] = q.chat
	}
	if q.before != 0 {
		f["ts"] = bson.M{"$lt": q.before}
	}
	opts := options.Find().SetSort(bson.D{{Key: "ts", Value: -1}, {Key: "_id", Value: 1}})
	if q.limit > 0 {
		opts.SetLimit(int64(q.limit))
	}
	cur, err := m.db.Collection(coll).Find(ctx, bson.M{"$and": bson.A{f, notExpired(q.now)}}, opts)
	if err != nil {
		return err
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	for cur.Next(ctx) {
		d, err := decodeDoc(cur.Current)
		if err != nil {
			return err
		}
		if err := fn(d); err != nil {
			return err
		}
	}
	return cur.Err()
}

func (m *mongoBackend) del(ctx context.Context, coll, id string) error {
	_, err := m.db.Collection(coll).DeleteOne(ctx, bson.M{"_id": id})
	return err
}

func (m *mongoBackend) wipe(ctx context.Context, acc, sub string) error {
	for _, coll := range Collections {
		if _, err := m.db.Collection(coll).DeleteMany(ctx, bson.M{"acc": acc, "sub": sub}); err != nil {
			return err
		}
	}
	return nil
}
