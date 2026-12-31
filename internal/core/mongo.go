package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// SendCountCollection keeps the times of each person's recent sends.
const SendCountCollection = "wa_sendcount"

// PairingCountCollection keeps the times of each person's pairing codes of the last hour (the cap of codes).
const PairingCountCollection = "wa_paircount"

// sendCountKeep is how long a person's times outlive their last send's window before Mongo's TTL monitor drops them.
const sendCountKeep = time.Hour

// Mongo is the Store over the module's database. The send times live in SendCountCollection, one document per
// person: {_id, acc, sub, t: [unix milliseconds, oldest first], ok, expires_at}, with a TTL index on expires_at;
// the pairing codes' times live in PairingCountCollection, in documents of the same form. Usage measures every
// collection of the database, by its plain acc field.
type Mongo struct {
	db *mongo.Database
}

var _ Store = (*Mongo)(nil)

// sendTimes is a person's document: the times of the sends in the window, and whether the last take counted.
type sendTimes struct {
	T  []int64 `bson:"t"`
	OK bool    `bson:"ok"`
}

// decodeSendTimes reads a person's document. It is validated first: mongo-driver v2.10.1 can loop forever
// unmarshalling malformed BSON (A1's fuzzing).
func decodeSendTimes(raw bson.Raw) (sendTimes, error) {
	var doc sendTimes
	if raw.Validate() != nil || bson.Unmarshal(raw, &doc) != nil {
		return sendTimes{}, errors.New("core: the send counter is malformed")
	}
	return doc, nil
}

// OpenMongo uses db and makes sure the indexes of SendCountCollection and PairingCountCollection exist.
func OpenMongo(ctx context.Context, db *mongo.Database) (*Mongo, error) {
	m := &Mongo{db: db}
	for _, c := range []*mongo.Collection{m.c(), m.pc()} {
		_, err := c.Indexes().CreateMany(ctx, []mongo.IndexModel{
			{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}}},
			{Keys: bson.D{{Key: "expires_at", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(0)},
		})
		if err != nil {
			return nil, fmt.Errorf("core: creating the indexes of %s: %w", c.Name(), err)
		}
	}
	return m, nil
}

func (m *Mongo) c() *mongo.Collection  { return m.db.Collection(SendCountCollection) }
func (m *Mongo) pc() *mongo.Collection { return m.db.Collection(PairingCountCollection) }

// countID is the document id of a person. The hub's ids hold no NUL.
func countID(acc, sub string) string { return acc + "\x00" + sub }

// TakeSend implements Store: one atomic update of the person's document (an upsert, with an update pipeline) drops
// the times outside the window, judges the send by what is left, and appends at only when it may go. Two first
// sends at once may collide on the insert (a duplicate key), so it is tried twice.
func (m *Mongo) TakeSend(ctx context.Context, acc, sub string, at time.Time, l SendLimits) (Take, error) {
	res, err := takeIn(ctx, m.c(), acc, sub, at, l)
	if err != nil {
		return Take{}, fmt.Errorf("core: counting a send: %w", err)
	}
	return res, nil
}

// TakePairing implements Store, as TakeSend over PairingCountCollection.
func (m *Mongo) TakePairing(ctx context.Context, acc, sub string, at time.Time, perHour int) (bool, error) {
	res, err := takeIn(ctx, m.pc(), acc, sub, at, pairingLimits(perHour))
	if err != nil {
		return false, fmt.Errorf("core: counting a pairing code: %w", err)
	}
	return res.OK, nil
}

// GiveBackPairing implements Store.
func (m *Mongo) GiveBackPairing(ctx context.Context, acc, sub string, at time.Time) error {
	_, err := m.pc().UpdateOne(ctx, bson.M{"_id": countID(acc, sub)}, bson.M{"$pull": bson.M{"t": at.UnixMilli()}})
	if err != nil {
		return fmt.Errorf("core: giving a pairing code back: %w", err)
	}
	return nil
}

// takeIn is TakeSend's update over collection c.
func takeIn(ctx context.Context, c *mongo.Collection, acc, sub string, at time.Time, l SendLimits) (Take, error) {
	now := at.UnixMilli()
	expires := at.Add(l.Window + sendCountKeep)
	kept := bson.M{"$filter": bson.M{"input": bson.M{"$ifNull": bson.A{"$t", bson.A{}}},
		"cond": bson.M{"$gt": bson.A{"$$this", at.Add(-l.Window).UnixMilli()}}}}
	// $max of no times is null, and null sorts before every number: no send yet is no gap.
	ok := bson.M{"$and": bson.A{bson.M{"$lt": bson.A{bson.M{"$size": "$t"}, l.Cap}},
		bson.M{"$lte": bson.A{bson.M{"$max": "$t"}, at.Add(-l.Gap).UnixMilli()}}}}
	update := mongo.Pipeline{
		{{Key: "$set", Value: bson.M{"acc": bson.M{"$literal": acc}, "sub": bson.M{"$literal": sub}, "t": kept}}},
		{{Key: "$set", Value: bson.M{"ok": ok}}},
		{{Key: "$set", Value: bson.M{
			"t":          bson.M{"$cond": bson.A{"$ok", bson.M{"$concatArrays": bson.A{"$t", bson.A{now}}}, "$t"}},
			"expires_at": bson.M{"$cond": bson.A{"$ok", expires, bson.M{"$ifNull": bson.A{"$expires_at", expires}}}},
		}}},
	}
	var err error
	for range 2 {
		var raw bson.Raw
		raw, err = c.FindOneAndUpdate(ctx, bson.M{"_id": countID(acc, sub)}, update,
			options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Raw()
		switch {
		case err == nil:
			doc, bad := decodeSendTimes(raw)
			if bad != nil {
				return Take{}, bad
			}
			if doc.OK {
				return Take{OK: true}, nil
			}
			times := make([]time.Time, len(doc.T))
			for i, t := range doc.T {
				times[i] = time.UnixMilli(t).In(at.Location())
			}
			return judge(times, at, l), nil
		case !mongo.IsDuplicateKeyError(err):
			return Take{}, err
		}
	}
	return Take{}, err
}

// GiveBackSend implements Store.
func (m *Mongo) GiveBackSend(ctx context.Context, acc, sub string, at time.Time) error {
	_, err := m.c().UpdateOne(ctx, bson.M{"_id": countID(acc, sub)}, bson.M{"$pull": bson.M{"t": at.UnixMilli()}})
	if err != nil {
		return fmt.Errorf("core: giving a send back: %w", err)
	}
	return nil
}

// Sends implements Store.
func (m *Mongo) Sends(ctx context.Context, acc, sub string, since time.Time) (int, error) {
	raw, err := m.c().FindOne(ctx, bson.M{"_id": countID(acc, sub)}).Raw()
	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
		return 0, nil
	case err != nil:
		return 0, fmt.Errorf("core: reading the sends: %w", err)
	}
	doc, err := decodeSendTimes(raw)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, t := range doc.T {
		if t > since.UnixMilli() {
			n++
		}
	}
	return n, nil
}

// DeletePerson implements Store.
func (m *Mongo) DeletePerson(ctx context.Context, acc, sub string) error {
	for _, c := range []*mongo.Collection{m.c(), m.pc()} {
		if _, err := c.DeleteMany(ctx, bson.M{"acc": acc, "sub": sub}); err != nil {
			return fmt.Errorf("core: deleting a person's counts: %w", err)
		}
	}
	return nil
}

// DeleteAccount implements Store.
func (m *Mongo) DeleteAccount(ctx context.Context, acc string) error {
	for _, c := range []*mongo.Collection{m.c(), m.pc()} {
		if _, err := c.DeleteMany(ctx, bson.M{"acc": acc}); err != nil {
			return fmt.Errorf("core: deleting an account's counts: %w", err)
		}
	}
	return nil
}

// Usage implements Store: the size of every document of the database, grouped by its acc field; a document without
// one belongs to no account.
func (m *Mongo) Usage(ctx context.Context) (map[string]int64, int64, error) {
	names, err := m.db.ListCollectionNames(ctx, bson.M{})
	if err != nil {
		return nil, 0, fmt.Errorf("core: listing collections: %w", err)
	}
	accounts := map[string]int64{}
	var shared int64
	for _, n := range names {
		cur, err := m.db.Collection(n).Aggregate(ctx, mongo.Pipeline{{{Key: "$group", Value: bson.M{
			"_id": "$acc", "bytes": bson.M{"$sum": bson.M{"$bsonSize": "$$ROOT"}}}}}})
		if err != nil {
			return nil, 0, fmt.Errorf("core: measuring a collection: %w", err)
		}
		var groups []struct {
			ID    bson.RawValue `bson:"_id"`
			Bytes int64         `bson:"bytes"`
		}
		if err := cur.All(ctx, &groups); err != nil {
			return nil, 0, fmt.Errorf("core: measuring a collection: %w", err)
		}
		for _, g := range groups {
			if acc, ok := g.ID.StringValueOK(); ok && acc != "" {
				accounts[acc] += g.Bytes
			} else {
				shared += g.Bytes
			}
		}
	}
	return accounts, shared, nil
}

// Ping implements Store.
func (m *Mongo) Ping(ctx context.Context) error { return m.db.Client().Ping(ctx, nil) }
