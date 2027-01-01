package wastore

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/devXpro/whatsapp/internal/docdb"
)

// WipePerson deletes every record of the person acc/sub in db without their data key: the main process does it when
// it forgets a person whose worker is down.
func WipePerson(ctx context.Context, db docdb.DB, acc, sub string) error {
	p := docdb.Person{Acc: acc, Sub: sub}
	if db == nil || !p.Valid() {
		return errors.New("wastore: a wipe needs a database, an account and a person id")
	}
	return (&mongoBackend{db: db, person: p}).wipe(ctx)
}

// EnsureIndexes creates the indexes of every collection; it does nothing when they exist.
func EnsureIndexes(ctx context.Context, db docdb.DB) error {
	for _, c := range collections {
		idx := []docdb.Index{{Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}}}}
		for _, field := range []struct {
			name string
			on   bool
		}{{"g", c.g}, {"p", c.p}, {"n", c.n}} {
			if field.on {
				idx = append(idx, docdb.Index{
					Keys: bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}, {Key: field.name, Value: 1}}})
			}
		}
		if err := db.CreateIndexes(ctx, c.name, idx); err != nil {
			return fmt.Errorf("wastore: creating the indexes of %s: %w", c.name, err)
		}
	}
	return nil
}

// mongoBackend is one person's records in the module's database.
type mongoBackend struct {
	db     docdb.DB
	person docdb.Person
}

var _ backend = (*mongoBackend)(nil)

func (m *mongoBackend) where(f filter) bson.D {
	d := m.person.Filter()
	if f.IDs != nil {
		d = append(d, bson.E{Key: "_id", Value: bson.D{{Key: "$in", Value: f.IDs}}})
	}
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
		d = and(d, bson.D{{Key: "_id", Value: bson.D{{Key: "$ne", Value: f.NotID}}}})
	}
	return d
}

// and selects what every filter selects.
func and(fs ...bson.D) bson.D { return bson.D{{Key: "$and", Value: fs}} }

// order is q's order, and rest the filter of p's records past q.After in it (nil: all of them).
func (q query) order(p docdb.Person) (order, rest bson.D) {
	if q.Sort == 0 {
		// Every id of the person lies between their prefix and its end. Saying so lets the database walk the ids in
		// order, where it would else sort all of the person's records for each page, and stop at the last of them.
		from := p.Prefix()
		if q.After != nil {
			from = q.After.ID
		}
		return bson.D{{Key: "_id", Value: 1}},
			bson.D{{Key: "_id", Value: bson.D{{Key: "$gt", Value: from}, {Key: "$lt", Value: p.End()}}}}
	}
	order = bson.D{{Key: "n", Value: q.Sort}, {Key: "_id", Value: 1}}
	if q.After == nil {
		return order, nil
	}
	past := "$gt"
	if q.Sort < 0 {
		past = "$lt"
	}
	return order, bson.D{{Key: "$or", Value: []bson.D{
		{{Key: "n", Value: bson.D{{Key: past, Value: q.After.N}}}},
		{{Key: "n", Value: q.After.N}, {Key: "_id", Value: bson.D{{Key: "$gt", Value: q.After.ID}}}},
	}}}
}

func wrap(what, coll string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("wastore: %s %s: %w", what, coll, err)
}

func (m *mongoBackend) get(ctx context.Context, coll, id string) (*record, error) {
	raw, err := m.db.FindOne(ctx, coll, m.person.ByID(id))
	if err != nil || raw == nil {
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

func (m *mongoBackend) page(ctx context.Context, coll string, q query) (*docdb.Page[record], error) {
	f := m.where(q.filter)
	order, rest := q.order(m.person)
	if rest != nil {
		f = and(f, rest)
	}
	out := &docdb.Page[record]{}
	var err error
	out.More, err = m.db.Page(ctx, coll, f, order, q.Limit, func(raw bson.Raw) error {
		r, err := decodeRecord(raw)
		out.Records = append(out.Records, r)
		return err
	})
	if err != nil {
		return nil, wrap("reading", coll, err)
	}
	return out, nil
}

func (m *mongoBackend) count(ctx context.Context, coll string, f filter) (int64, error) {
	n, err := m.db.Count(ctx, coll, m.where(f))
	return n, wrap("counting", coll, err)
}

func (m *mongoBackend) insert(ctx context.Context, coll string, r record) error {
	ok, err := m.db.Insert(ctx, coll, r)
	if err == nil && !ok {
		return errExists
	}
	return wrap("writing", coll, err)
}

// unset is a record without its id, for docdb.SetOnInsert (the id comes from the filter).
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
	ws := make([]docdb.Write, 0, len(ops))
	for _, o := range ops {
		switch o.Kind {
		case opPut: // the id is the person's (server.claim); see docdb.ByIDAlone
			ws = append(ws, docdb.Write{Kind: docdb.Replace, Filter: docdb.ByIDAlone(o.Rec.ID), Doc: o.Rec})
		case opPutIfAbsent:
			ws = append(ws, docdb.Write{Kind: docdb.SetOnInsert, Filter: docdb.ByIDAlone(o.Rec.ID), Doc: unset(o.Rec)})
		case opDelete:
			ws = append(ws, docdb.Write{Kind: docdb.DeleteOne, Filter: m.person.ByID(o.ID)})
		case opDeleteWhere:
			ws = append(ws, docdb.Write{Kind: docdb.DeleteMany, Filter: m.where(o.F)})
		case opSetFlag:
			ws = append(ws, docdb.Write{Kind: docdb.UpdateFields, Filter: m.where(o.F),
				Doc: bson.D{{Key: "f", Value: o.Flag}}})
		}
	}
	return wrap("writing", coll, m.db.Write(ctx, coll, ws))
}

func (m *mongoBackend) deleteWhere(ctx context.Context, coll string, f filter) (int64, error) {
	n, err := m.db.Delete(ctx, coll, m.where(f))
	return n, wrap("deleting from", coll, err)
}

func (m *mongoBackend) wipe(ctx context.Context) error {
	for _, c := range collections {
		if _, err := m.db.Delete(ctx, c.name, m.person.Filter()); err != nil {
			return wrap("wiping", c.name, err)
		}
	}
	return nil
}
