package wastore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
)

// Serve is the main process's side of OpenRemote for the person p (Valid) in db.
// What the person adds is asked of spend first.
func Serve(db docdb.DB, p docdb.Person, spend docdb.Spend) ipc.Handler {
	return server{be: &mongoBackend{db: db, person: p}, person: p, spend: spend}.handle
}

// server answers one worker's requests. The worker may be taken over: what it names must be the person's own, and
// nothing reaches the backend before all of it was checked.
type server struct {
	be     backend
	person docdb.Person
	spend  docdb.Spend
}

// maxLookup is the largest group or parent lookup; ours are HMAC-SHA256 values.
const maxLookup = 64

// handle implements ipc.Handler.
func (s server) handle(ctx context.Context, method string, body json.RawMessage) (any, error) {
	var r request
	if err := docdb.Decode(body, &r); err != nil {
		return nil, err
	}
	if method == methodWipe {
		return nil, s.be.wipe(ctx)
	}
	if !slices.ContainsFunc(collections, func(c collection) bool { return c.name == r.Coll }) {
		return nil, docdb.ErrRefused
	}
	switch method {
	case methodGet:
		if !s.person.Owns(r.ID) {
			return nil, docdb.ErrRefused
		}
		rec, err := s.be.get(ctx, r.Coll, r.ID)
		return gotRecord{Rec: rec}, err
	case methodPage:
		if !s.allowsQuery(r.Q) {
			return nil, docdb.ErrRefused
		}
		return s.be.page(ctx, r.Coll, r.Q)
	case methodCount:
		if !s.allowsFilter(r.F) {
			return nil, docdb.ErrRefused
		}
		n, err := s.be.count(ctx, r.Coll, r.F)
		return counted{N: n}, err
	case methodInsert:
		if !s.claim(&r.Rec) {
			return nil, docdb.ErrRefused
		}
		if err := s.spend(ctx, docdb.Cost(len(r.Rec.V))); err != nil {
			return nil, err
		}
		err := s.be.insert(ctx, r.Coll, r.Rec)
		if errors.Is(err, errExists) {
			return inserted{Exists: true}, nil
		}
		return inserted{}, err
	case methodWrite:
		if !s.allowsOps(r.Ops) {
			return nil, docdb.ErrRefused
		}
		var cost int64
		for _, o := range r.Ops {
			if o.Kind == opPut || o.Kind == opPutIfAbsent {
				cost += docdb.Cost(len(o.Rec.V))
			}
		}
		if cost > 0 { // what only deletes or flags needs no room
			if err := s.spend(ctx, cost); err != nil {
				return nil, err
			}
		}
		return nil, s.be.write(ctx, r.Coll, r.Ops)
	case methodDelete:
		if !s.allowsFilter(r.F) {
			return nil, docdb.ErrRefused
		}
		n, err := s.be.deleteWhere(ctx, r.Coll, r.F)
		return counted{N: n}, err
	}
	return nil, docdb.ErrRefused
}

// claim makes r the person's own record; false when its id is not theirs or a field is over its limit.
func (s server) claim(r *record) bool {
	r.Acc, r.Sub = s.person.Acc, s.person.Sub
	return s.person.Owns(r.ID) && len(r.V) <= docdb.MaxValue && len(r.G) <= maxLookup && len(r.P) <= maxLookup
}

func (s server) allowsFilter(f filter) bool {
	return len(f.IDs) <= docdb.MaxKeys && len(f.G) <= docdb.MaxKeys && len(f.P) <= maxLookup &&
		(f.NotID == "" || s.person.Owns(f.NotID)) &&
		!slices.ContainsFunc(f.IDs, func(id string) bool { return !s.person.Owns(id) }) &&
		!slices.ContainsFunc(f.G, func(g []byte) bool { return len(g) > maxLookup })
}

func (s server) allowsQuery(q query) bool {
	return s.allowsFilter(q.filter) && q.Sort >= -1 && q.Sort <= 1 && q.Limit >= 0 &&
		(q.After == nil || s.person.Owns(q.After.ID))
}

// allowsOps checks a batch and claims the records it writes.
func (s server) allowsOps(ops []op) bool {
	if len(ops) > maxOps {
		return false
	}
	for i := range ops {
		ok := false
		switch o := &ops[i]; o.Kind {
		case opPut, opPutIfAbsent:
			ok = s.claim(&o.Rec)
		case opDelete:
			ok = s.person.Owns(o.ID)
		case opDeleteWhere, opSetFlag:
			ok = s.allowsFilter(o.F)
		}
		if !ok {
			return false
		}
	}
	return true
}
