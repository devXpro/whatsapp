package msgstore

import (
	"context"
	"errors"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/docdb"
)

// MethodPrefix starts the names of this package's methods on the records link.
const MethodPrefix = "msg."

// The methods: OpenRemote's store asks them, Serve answers them. The body of each is a request.
const (
	methodPut  = MethodPrefix + "put"  // Coll, Doc
	methodGet  = MethodPrefix + "get"  // Coll, ID, Now; answers a gotDoc
	methodPage = MethodPrefix + "page" // Coll, Q; answers a docdb.Page
	methodDel  = MethodPrefix + "del"  // Coll, ID
	methodWipe = MethodPrefix + "wipe"
)

type request struct {
	Coll string    `json:"c,omitempty"`
	ID   string    `json:"id,omitempty"`
	Now  int64     `json:"now,omitempty"`
	Doc  doc       `json:"d,omitzero"`
	Q    listQuery `json:"q,omitzero"`
}

type gotDoc struct {
	Doc *doc `json:"d,omitempty"`
}

// OpenRemote returns the store of the person acc/sub with this data key for that person's worker: it asks the main
// process for the documents, over rec.
func OpenRemote(rec account.Records, acc, sub string, key []byte, o Options) (*Store, error) {
	if rec == nil {
		return nil, errors.New("msgstore: no way to the records")
	}
	return newStore(&remote{rec: rec, person: docdb.Person{Acc: acc, Sub: sub}}, acc, sub, key, o)
}

// remote is a backend on the other side of a records link, which serves one person only.
type remote struct {
	rec    account.Records
	person docdb.Person
}

var _ backend = (*remote)(nil)

func (r *remote) put(ctx context.Context, coll string, d doc) error {
	return r.rec.Call(ctx, methodPut, request{Coll: coll, Doc: d}, nil)
}

func (r *remote) get(ctx context.Context, coll, id string, now int64) (doc, error) {
	var got gotDoc
	if err := r.rec.Call(ctx, methodGet, request{Coll: coll, ID: id, Now: now}, &got); err != nil {
		return doc{}, err
	}
	if got.Doc == nil {
		return doc{}, ErrNotFound
	}
	got.Doc.Acc, got.Doc.Sub = r.person.Acc, r.person.Sub
	return *got.Doc, nil
}

func (r *remote) page(ctx context.Context, coll string, q listQuery) (*docdb.Page[doc], error) {
	var p docdb.Page[doc]
	if err := r.rec.Call(ctx, methodPage, request{Coll: coll, Q: q}, &p); err != nil {
		return nil, err
	}
	for i := range p.Records {
		p.Records[i].Acc, p.Records[i].Sub = r.person.Acc, r.person.Sub
	}
	return &p, nil
}

func (r *remote) del(ctx context.Context, coll, id string) error {
	return r.rec.Call(ctx, methodDel, request{Coll: coll, ID: id}, nil)
}

func (r *remote) wipe(ctx context.Context) error { return r.rec.Call(ctx, methodWipe, request{}, nil) }
