package msgstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
)

// Serve is the main process's side of OpenRemote for the person p (Valid) in db.
// What the person adds is asked of spend first, and a message that would not expire within retention from now is refused
// (0: none is; tests only).
func Serve(db docdb.DB, p docdb.Person, spend docdb.Spend, retention time.Duration) ipc.Handler {
	return server{b: &mongoBackend{db: db, person: p}, person: p, spend: spend, retention: retention}.handle
}

// server answers one worker's requests. The worker may be taken over: what it names must be the person's own, and
// nothing reaches the backend before all of it was checked.
type server struct {
	b      backend
	person docdb.Person
	spend  docdb.Spend

	retention time.Duration
}

// clockSkew is how far a worker's clock may be ahead of the main process's.
const clockSkew = time.Minute

// expires tells whether d goes when it has to: how long messages are kept is not the worker's word.
func (s server) expires(coll string, d doc) bool {
	if coll != CollMessages || s.retention <= 0 {
		return true
	}
	return d.ExpiresAt != nil && !d.ExpiresAt.After(time.Now().Add(s.retention+clockSkew))
}

// handle implements ipc.Handler.
func (s server) handle(ctx context.Context, method string, body json.RawMessage) (any, error) {
	var r request
	if err := docdb.Decode(body, &r); err != nil {
		return nil, err
	}
	if method == methodWipe {
		return nil, s.b.wipe(ctx)
	}
	if !slices.Contains(Collections, r.Coll) {
		return nil, docdb.ErrRefused
	}
	switch method {
	case methodPut:
		d := r.Doc
		d.Acc, d.Sub = s.person.Acc, s.person.Sub
		if !s.person.Owns(d.ID) || len(d.Blob) > docdb.MaxValue || !allowsChat(d.Chat) ||
			!s.expires(r.Coll, d) {
			return nil, docdb.ErrRefused
		}
		if err := s.spend(ctx, docdb.Cost(len(d.Blob))); err != nil {
			return nil, err
		}
		return nil, s.b.put(ctx, r.Coll, d)
	case methodGet:
		if !s.person.Owns(r.ID) {
			return nil, docdb.ErrRefused
		}
		d, err := s.b.get(ctx, r.Coll, r.ID, r.Now)
		if errors.Is(err, ErrNotFound) {
			return gotDoc{}, nil
		}
		if err != nil {
			return nil, err
		}
		return gotDoc{Doc: &d}, nil
	case methodPage:
		if !allowsChat(r.Q.Chat) || r.Q.Limit < 0 || (r.Q.After != nil && !s.person.Owns(r.Q.After.ID)) {
			return nil, docdb.ErrRefused
		}
		return s.b.page(ctx, r.Coll, r.Q)
	case methodDel:
		if !s.person.Owns(r.ID) {
			return nil, docdb.ErrRefused
		}
		return nil, s.b.del(ctx, r.Coll, r.ID)
	}
	return nil, docdb.ErrRefused
}

// allowsChat tells whether c can be a chat's lookup, or none.
func allowsChat(c string) bool { return c == "" || docdb.ValidLookup(c) }
