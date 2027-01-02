package msgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/devXpro/whatsapp/internal/docdb"
)

// mongoBackend is one person's documents in the module's database.
type mongoBackend struct {
	db     docdb.DB
	person docdb.Person
}

var _ backend = (*mongoBackend)(nil)

// WipePerson deletes every document of the person acc/sub in db without their data key: the main process does it
// when it forgets a person whose worker is down.
func WipePerson(ctx context.Context, db docdb.DB, acc, sub string) error {
	p := docdb.Person{Acc: acc, Sub: sub}
	if db == nil || !p.Valid() {
		return errors.New("msgstore: a wipe needs a database, an account and a person id")
	}
	if err := (&mongoBackend{db: db, person: p}).wipe(ctx); err != nil {
		return backendErr(err)
	}
	return nil
}

// EnsureIndexes creates the store's indexes (idempotent): per-person listing indexes and the index on expires_at
// that drops a message after the retention window.
func EnsureIndexes(ctx context.Context, db docdb.DB) error {
	// The listing indexes hold the whole order, the _id too: else every page would sort all that is left.
	idx := map[string][]docdb.Index{
		CollMessages: {
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}, {Key: "chat", Value: 1}, {Key: "ts", Value: -1},
				{Key: "_id", Value: 1}}},
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}, {Key: "ts", Value: -1}, {Key: "_id", Value: 1}}},
			{Keys: bson.D{{Key: "expires_at", Value: 1}}, Expire: true},
		},
		CollChats: {
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}, {Key: "ts", Value: -1}, {Key: "_id", Value: 1}}},
		},
		CollSent: {
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}}},
			{Keys: bson.D{{Key: "expires_at", Value: 1}}, Expire: true},
		},
		CollState: {
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}}},
		},
	}
	for _, coll := range Collections {
		if err := db.CreateIndexes(ctx, coll, idx[coll]); err != nil {
			return fmt.Errorf("msgstore: creating the indexes of %s: %w", coll, ErrBackend)
		}
	}
	return nil
}

// KeepFor makes every stored message stay for retention from its time, as PutMessage stores a new one: those a version
// that kept them for less stored would go too early. It never makes one go earlier, and leaves one from a clock that is
// ahead as it is.
func KeepFor(ctx context.Context, db docdb.DB, retention time.Duration) error {
	until := bson.D{{Key: "$add", Value: bson.A{bson.D{{Key: "$toDate", Value: "$ts"}}, retention.Milliseconds()}}}
	err := db.Write(ctx, CollMessages, []docdb.Write{{Kind: docdb.UpdateComputed,
		Filter: bson.D{{Key: "expires_at", Value: bson.D{{Key: "$exists", Value: true}}},
			{Key: "ts", Value: bson.D{{Key: "$lte", Value: time.Now().UnixMilli()}}},
			{Key: "$expr", Value: bson.D{{Key: "$lt", Value: bson.A{"$expires_at", until}}}}},
		Doc: bson.D{{Key: "expires_at", Value: until}}}})
	if err != nil {
		return fmt.Errorf("msgstore: keeping the messages longer: %w", ErrBackend)
	}
	return nil
}

func notExpired(now int64) bson.D {
	return bson.D{{Key: "$or", Value: []bson.D{
		{{Key: "expires_at", Value: bson.D{{Key: "$exists", Value: false}}}},
		{{Key: "expires_at", Value: bson.D{{Key: "$gt", Value: time.UnixMilli(now)}}}},
	}}}
}

// and selects what every filter selects.
func and(fs ...bson.D) bson.D { return bson.D{{Key: "$and", Value: fs}} }

func (m *mongoBackend) put(ctx context.Context, coll string, d doc) error {
	// The id is the person's (server.handle); see docdb.ByIDAlone.
	return m.db.Write(ctx, coll, []docdb.Write{{Kind: docdb.Replace, Filter: docdb.ByIDAlone(d.ID), Doc: d}})
}

func (m *mongoBackend) get(ctx context.Context, coll, id string, now int64) (doc, error) {
	raw, err := m.db.FindOne(ctx, coll, and(m.person.ByID(id), notExpired(now)))
	if err != nil {
		return doc{}, err
	}
	if raw == nil {
		return doc{}, ErrNotFound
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

func (m *mongoBackend) page(ctx context.Context, coll string, q listQuery) (*docdb.Page[doc], error) {
	f := m.person.Filter()
	if q.Chat != "" {
		f = append(f, bson.E{Key: "chat", Value: q.Chat})
	}
	fs := []bson.D{f, notExpired(q.Now)}
	if q.Before != 0 {
		fs = append(fs, bson.D{{Key: "ts", Value: bson.D{{Key: "$lt", Value: q.Before}}}})
	}
	if q.After != nil { // the first bound is for the index, the second for documents of the same time
		fs = append(fs, bson.D{{Key: "ts", Value: bson.D{{Key: "$lte", Value: q.After.TS}}}},
			bson.D{{Key: "$or", Value: []bson.D{
				{{Key: "ts", Value: bson.D{{Key: "$lt", Value: q.After.TS}}}},
				{{Key: "_id", Value: bson.D{{Key: "$gt", Value: q.After.ID}}}},
			}}})
	}
	out := &docdb.Page[doc]{}
	var err error
	out.More, err = m.db.Page(ctx, coll, and(fs...), bson.D{{Key: "ts", Value: -1}, {Key: "_id", Value: 1}}, q.Limit,
		func(raw bson.Raw) error {
			d, err := decodeDoc(raw)
			out.Records = append(out.Records, d)
			return err
		})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (m *mongoBackend) del(ctx context.Context, coll, id string) error {
	_, err := m.db.Delete(ctx, coll, m.person.ByID(id))
	return err
}

func (m *mongoBackend) wipe(ctx context.Context) error {
	for _, coll := range Collections {
		if _, err := m.db.Delete(ctx, coll, m.person.Filter()); err != nil {
			return err
		}
	}
	return nil
}
