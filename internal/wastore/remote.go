package wastore

import (
	"context"
	"errors"
	"fmt"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/docdb"
)

// MethodPrefix starts the names of this package's methods on the records link.
const MethodPrefix = "wa."

// The methods: OpenRemote's store asks them, Serve answers them. The body of each is a request.
const (
	methodGet    = MethodPrefix + "get"    // Coll, ID; answers a gotRecord
	methodPage   = MethodPrefix + "page"   // Coll, Q; answers a docdb.Page
	methodCount  = MethodPrefix + "count"  // Coll, F; answers a counted
	methodInsert = MethodPrefix + "insert" // Coll, Rec; answers an inserted
	methodWrite  = MethodPrefix + "write"  // Coll, Ops
	methodDelete = MethodPrefix + "delete" // Coll, F; answers a counted
	methodWipe   = MethodPrefix + "wipe"
)

type request struct {
	Coll string `json:"c,omitempty"`
	ID   string `json:"id,omitempty"`
	Q    query  `json:"q,omitzero"`
	F    filter `json:"f,omitzero"`
	Rec  record `json:"r,omitzero"`
	Ops  []op   `json:"ops,omitempty"`
}

type gotRecord struct {
	Rec *record `json:"r,omitempty"`
}

type counted struct {
	N int64 `json:"n"`
}

type inserted struct {
	Exists bool `json:"exists,omitempty"`
}

// Limits of one write request. What weighs more goes in several, in the same order.
const (
	maxOps     = 500
	maxOpsSize = docdb.MaxValue
)

// OpenRemote returns the store of the person acc/sub with this data key for that person's worker: it asks the main
// process for the records, over rec.
func OpenRemote(rec account.Records, acc, sub string, key []byte) (*Store, error) {
	if rec == nil {
		return nil, errors.New("wastore: no way to the records")
	}
	return newStore(&remote{rec: rec, acc: acc, sub: sub}, acc, sub, key)
}

// remote is a backend on the other side of a records link, which serves one person only.
type remote struct {
	rec      account.Records
	acc, sub string
}

var _ backend = (*remote)(nil)

func (r *remote) call(ctx context.Context, method string, in request, out any) error {
	if err := r.rec.Call(ctx, method, in, out); err != nil {
		return fmt.Errorf("wastore: %s %s: %w", method, in.Coll, err)
	}
	return nil
}

func (r *remote) get(ctx context.Context, coll, id string) (*record, error) {
	var got gotRecord
	if err := r.call(ctx, methodGet, request{Coll: coll, ID: id}, &got); err != nil {
		return nil, err
	}
	if got.Rec != nil {
		got.Rec.Acc, got.Rec.Sub = r.acc, r.sub
	}
	return got.Rec, nil
}

func (r *remote) page(ctx context.Context, coll string, q query) (*docdb.Page[record], error) {
	var p docdb.Page[record]
	if err := r.call(ctx, methodPage, request{Coll: coll, Q: q}, &p); err != nil {
		return nil, err
	}
	for i := range p.Records {
		p.Records[i].Acc, p.Records[i].Sub = r.acc, r.sub
	}
	return &p, nil
}

func (r *remote) count(ctx context.Context, coll string, f filter) (int64, error) {
	var n counted
	err := r.call(ctx, methodCount, request{Coll: coll, F: f}, &n)
	return n.N, err
}

func (r *remote) insert(ctx context.Context, coll string, rec record) error {
	var done inserted
	if err := r.call(ctx, methodInsert, request{Coll: coll, Rec: rec}, &done); err != nil {
		return err
	}
	if done.Exists {
		return errExists
	}
	return nil
}

func (r *remote) write(ctx context.Context, coll string, ops []op) error {
	for len(ops) > 0 {
		n, size := 0, 0
		for n < len(ops) && n < maxOps {
			size += opSize(ops[n])
			if n > 0 && size > maxOpsSize {
				break
			}
			n++
		}
		if err := r.call(ctx, methodWrite, request{Coll: coll, Ops: ops[:n]}, nil); err != nil {
			return err
		}
		ops = ops[n:]
	}
	return nil
}

// opSize is about what o weighs in a request. A group lookup counts for more than its bytes: it is also one of the
// elements docdb.Decode counts.
func opSize(o op) int { return 512 + len(o.Rec.V) + 256*(len(o.F.G)+len(o.F.IDs)) }

func (r *remote) deleteWhere(ctx context.Context, coll string, f filter) (int64, error) {
	var n counted
	err := r.call(ctx, methodDelete, request{Coll: coll, F: f}, &n)
	return n.N, err
}

func (r *remote) wipe(ctx context.Context) error { return r.call(ctx, methodWipe, request{}, nil) }
