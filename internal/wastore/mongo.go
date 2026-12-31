package wastore

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Open returns the store of the person acc/sub with this data key in the module's database, making sure the
// indexes exist (idempotent).
func Open(ctx context.Context, db *mongo.Database, acc, sub string, dataKey []byte) (*Store, error) {
	if db == nil {
		return nil, errors.New("wastore: no database")
	}
	if err := EnsureIndexes(ctx, db); err != nil {
		return nil, err
	}
	return newStore(&mongoBackend{db: db, acc: acc, sub: sub}, acc, sub, dataKey)
}

// WipePerson deletes every record of the person acc/sub in db without their data key: the main process does it when
// it forgets a person whose worker is down.
func WipePerson(ctx context.Context, db *mongo.Database, acc, sub string) error {
	if db == nil || acc == "" || sub == "" {
		return errors.New("wastore: a wipe needs a database, an account and a person id")
	}
	return (&mongoBackend{db: db, acc: acc, sub: sub}).wipe(ctx)
}

// EnsureIndexes creates the indexes of every collection; it does nothing when they exist.
func EnsureIndexes(ctx context.Context, db *mongo.Database) error {
	for _, c := range collections {
		models := []mongo.IndexModel{{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}}}}
		for _, field := range []struct {
			name string
			on   bool
		}{{"g", c.g}, {"p", c.p}, {"n", c.n}} {
			if field.on {
				models = append(models, mongo.IndexModel{
					Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}, {Key: field.name, Value: 1}}})
			}
		}
		if _, err := db.Collection(c.name).Indexes().CreateMany(ctx, models); err != nil {
			return fmt.Errorf("wastore: creating the indexes of %s: %w", c.name, err)
		}
	}
	return nil
}

// mongoBackend is one person's records in the module's database.
type mongoBackend struct {
	db       *mongo.Database
	acc, sub string
}

var _ backend = (*mongoBackend)(nil)

func (m *mongoBackend) c(name string) *mongo.Collection { return m.db.Collection(name) }

func (m *mongoBackend) person() bson.D {
	return bson.D{{Key: "acc", Value: m.acc}, {Key: "sub", Value: m.sub}}
}

func (m *mongoBackend) byID(id string) bson.D {
	return append(bson.D{{Key: "_id", Value: id}}, m.person()...)
}

func (m *mongoBackend) where(f filter) bson.D {
	d := m.person()
	if f.G != nil {
		d = append(d, bson.E{Key: "g", Value: bson.D{{Key: "$in", Value: f.G}}})
	}
	if f.P != nil {
		d = append(d, bson.E{Key: "p", Value: f.P})
	}
	if f.NLt != nil || f.NLte != nil {
		var n bson.D
		if f.NLt != nil {
			n = append(n, bson.E{Key: "$lt", Value: *f.NLt})
		}
		if f.NLte != nil {
			n = append(n, bson.E{Key: "$lte", Value: *f.NLte})
		}
		d = append(d, bson.E{Key: "n", Value: n})
	}
	if f.F != nil {
		d = append(d, bson.E{Key: "f", Value: *f.F})
	}
	if f.NotID != "" {
		d = append(d, bson.E{Key: "_id", Value: bson.D{{Key: "$ne", Value: f.NotID}}})
	}
	return d
}

func wrap(what, coll string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("wastore: %s %s: %w", what, coll, err)
}

func (m *mongoBackend) get(ctx context.Context, coll, id string) (*record, error) {
	raw, err := m.c(coll).FindOne(ctx, m.byID(id)).Raw()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, wrap("reading", coll, err)
	}
	r, err := decodeRecord(raw)
	if err != nil {
		return nil, wrap("reading", coll, err)
	}
	return &r, nil
}

// errMalformed is a stored document that is not valid BSON.
var errMalformed = errors.New("a malformed document")

// decodeRecord validates a raw document before decoding it: mongo-driver v2.10.1 can loop forever unmarshalling
// malformed BSON into a struct (found by A1's fuzzing).
func decodeRecord(raw bson.Raw) (record, error) {
	var r record
	if raw.Validate() != nil || bson.Unmarshal(raw, &r) != nil {
		return record{}, errMalformed
	}
	return r, nil
}

// decodeAll decodes every document of a cursor, each validated first.
func decodeAll(ctx context.Context, cur *mongo.Cursor) ([]record, error) {
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	var rs []record
	for cur.Next(ctx) {
		r, err := decodeRecord(cur.Current)
		if err != nil {
			return nil, err
		}
		rs = append(rs, r)
	}
	if err := cur.Err(); err != nil {
		return nil, err
	}
	return rs, nil
}

func (m *mongoBackend) getMany(ctx context.Context, coll string, ids []string) ([]record, error) {
	var out []record
	for part := range slices.Chunk(ids, batch) {
		filter := append(m.person(), bson.E{Key: "_id", Value: bson.D{{Key: "$in", Value: part}}})
		cur, err := m.c(coll).Find(ctx, filter)
		if err != nil {
			return nil, wrap("reading", coll, err)
		}
		rs, err := decodeAll(ctx, cur)
		if err != nil {
			return nil, wrap("reading", coll, err)
		}
		out = append(out, rs...)
	}
	return out, nil
}

func (m *mongoBackend) find(ctx context.Context, coll string, q query) ([]record, error) {
	opts := options.Find()
	if q.sort != 0 {
		opts.SetSort(bson.D{{Key: "n", Value: q.sort}, {Key: "_id", Value: 1}})
	} else {
		opts.SetSort(bson.D{{Key: "_id", Value: 1}})
	}
	if q.limit > 0 {
		opts.SetLimit(int64(q.limit))
	}
	cur, err := m.c(coll).Find(ctx, m.where(q.filter), opts)
	if err != nil {
		return nil, wrap("reading", coll, err)
	}
	rs, err := decodeAll(ctx, cur)
	if err != nil {
		return nil, wrap("reading", coll, err)
	}
	return rs, nil
}

func (m *mongoBackend) count(ctx context.Context, coll string, f filter) (int64, error) {
	n, err := m.c(coll).CountDocuments(ctx, m.where(f))
	return n, wrap("counting", coll, err)
}

func (m *mongoBackend) insert(ctx context.Context, coll string, r record) error {
	_, err := m.c(coll).InsertOne(ctx, r)
	if mongo.IsDuplicateKeyError(err) {
		return errExists
	}
	return wrap("writing", coll, err)
}

// unset is a record without its id, for $setOnInsert (the id comes from the filter).
func unset(r record) bson.D {
	d := bson.D{{Key: "acc", Value: r.Acc}, {Key: "sub", Value: r.Sub}, {Key: "n", Value: r.N}, {Key: "f", Value: r.F},
		{Key: "v", Value: r.V}}
	if r.G != nil {
		d = append(d, bson.E{Key: "g", Value: r.G})
	}
	if r.P != nil {
		d = append(d, bson.E{Key: "p", Value: r.P})
	}
	return d
}

func (m *mongoBackend) write(ctx context.Context, coll string, ops []op) error {
	if len(ops) == 0 {
		return nil
	}
	models := make([]mongo.WriteModel, 0, len(ops))
	for _, o := range ops {
		switch o.kind {
		case opPut:
			models = append(models, mongo.NewReplaceOneModel().SetFilter(bson.D{{Key: "_id", Value: o.rec.ID}}).
				SetReplacement(o.rec).SetUpsert(true))
		case opPutIfAbsent:
			models = append(models, mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "_id", Value: o.rec.ID}}).
				SetUpdate(bson.D{{Key: "$setOnInsert", Value: unset(o.rec)}}).SetUpsert(true))
		case opDelete:
			models = append(models, mongo.NewDeleteOneModel().SetFilter(m.byID(o.id)))
		case opDeleteWhere:
			models = append(models, mongo.NewDeleteManyModel().SetFilter(m.where(o.f)))
		case opSetFlag:
			models = append(models, mongo.NewUpdateManyModel().SetFilter(m.where(o.f)).
				SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "f", Value: o.flag}}}}))
		}
	}
	_, err := m.c(coll).BulkWrite(ctx, models, options.BulkWrite().SetOrdered(true))
	return wrap("writing", coll, err)
}

func (m *mongoBackend) deleteWhere(ctx context.Context, coll string, f filter) (int64, error) {
	res, err := m.c(coll).DeleteMany(ctx, m.where(f))
	if err != nil {
		return 0, wrap("deleting from", coll, err)
	}
	return res.DeletedCount, nil
}

func (m *mongoBackend) wipe(ctx context.Context) error {
	for _, c := range collections {
		if _, err := m.c(c.name).DeleteMany(ctx, m.person()); err != nil {
			return wrap("wiping", c.name, err)
		}
	}
	return nil
}

func (m *mongoBackend) raw(ctx context.Context) (map[string][][]byte, error) {
	names, err := m.db.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("wastore: listing collections: %w", err)
	}
	out := map[string][][]byte{}
	for _, n := range names {
		cur, err := m.db.Collection(n).Find(ctx, bson.D{})
		if err != nil {
			return nil, wrap("reading", n, err)
		}
		for cur.Next(ctx) {
			out[n] = append(out[n], append([]byte(nil), cur.Current...))
		}
		if err := cur.Close(ctx); err != nil {
			return nil, wrap("reading", n, err)
		}
	}
	return out, nil
}
