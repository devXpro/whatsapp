package wastore

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// MemoryDB is an in-memory database for any number of people's stores; it behaves as the Mongo one and keeps the
// same sealed records. Use it where several stores must share a database (isolation tests); NewMemory is one
// person's store on a database of its own.
type MemoryDB struct {
	mu    sync.Mutex
	colls map[string]map[string]record
}

// NewMemoryDB returns an empty in-memory database.
func NewMemoryDB() *MemoryDB { return &MemoryDB{colls: map[string]map[string]record{}} }

// Open returns the store of the person acc/sub with this data key on the database.
func (db *MemoryDB) Open(acc, sub string, dataKey []byte) (*Store, error) {
	return newStore(&memory{db: db, acc: acc, sub: sub}, acc, sub, dataKey)
}

// NewMemory returns one person's store on an in-memory database of its own.
func NewMemory(acc, sub string, dataKey []byte) (*Store, error) {
	return NewMemoryDB().Open(acc, sub, dataKey)
}

// memory is one person's view of a MemoryDB.
type memory struct {
	db       *MemoryDB
	acc, sub string
}

var _ backend = (*memory)(nil)

func clone(r record) record {
	r.G = bytes.Clone(r.G)
	r.P = bytes.Clone(r.P)
	r.V = bytes.Clone(r.V)
	return r
}

func (m *memory) coll(name string) map[string]record {
	c := m.db.colls[name]
	if c == nil {
		c = map[string]record{}
		m.db.colls[name] = c
	}
	return c
}

func (m *memory) mine(r record) bool { return r.Acc == m.acc && r.Sub == m.sub }

func (m *memory) match(r record, f filter) bool {
	switch {
	case !m.mine(r):
		return false
	case f.G != nil && !slices.ContainsFunc(f.G, func(g []byte) bool { return bytes.Equal(g, r.G) }):
		return false
	case f.P != nil && !bytes.Equal(f.P, r.P):
		return false
	case f.NLt != nil && r.N >= *f.NLt:
		return false
	case f.NLte != nil && r.N > *f.NLte:
		return false
	case f.F != nil && r.F != *f.F:
		return false
	case f.NotID != "" && r.ID == f.NotID:
		return false
	}
	return true
}

func (m *memory) get(ctx context.Context, coll, id string) (*record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	r, ok := m.coll(coll)[id]
	if !ok || !m.mine(r) {
		return nil, nil
	}
	r = clone(r)
	return &r, nil
}

func (m *memory) getMany(ctx context.Context, coll string, ids []string) ([]record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	c := m.coll(coll)
	var out []record
	for _, id := range ids {
		if r, ok := c[id]; ok && m.mine(r) {
			out = append(out, clone(r))
		}
	}
	return out, nil
}

func (m *memory) find(ctx context.Context, coll string, q query) ([]record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	var out []record
	for _, r := range m.coll(coll) {
		if m.match(r, q.filter) {
			out = append(out, clone(r))
		}
	}
	slices.SortFunc(out, func(a, b record) int {
		if c := cmp.Compare(a.N, b.N) * q.sort; c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	if q.limit > 0 && len(out) > q.limit {
		out = out[:q.limit]
	}
	return out, nil
}

func (m *memory) count(ctx context.Context, coll string, f filter) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	var n int64
	for _, r := range m.coll(coll) {
		if m.match(r, f) {
			n++
		}
	}
	return n, nil
}

func (m *memory) insert(ctx context.Context, coll string, r record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	c := m.coll(coll)
	if _, ok := c[r.ID]; ok {
		return errExists
	}
	c[r.ID] = clone(r)
	return nil
}

func (m *memory) write(ctx context.Context, coll string, ops []op) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	c := m.coll(coll)
	for _, o := range ops {
		switch o.kind {
		case opPut:
			c[o.rec.ID] = clone(o.rec)
		case opPutIfAbsent:
			if _, ok := c[o.rec.ID]; !ok {
				c[o.rec.ID] = clone(o.rec)
			}
		case opDelete:
			if r, ok := c[o.id]; ok && m.mine(r) {
				delete(c, o.id)
			}
		case opDeleteWhere:
			maps.DeleteFunc(c, func(_ string, r record) bool { return m.match(r, o.f) })
		case opSetFlag:
			for id, r := range c {
				if m.match(r, o.f) {
					r.F = o.flag
					c[id] = r
				}
			}
		}
	}
	return nil
}

func (m *memory) deleteWhere(ctx context.Context, coll string, f filter) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	var n int64
	maps.DeleteFunc(m.coll(coll), func(_ string, r record) bool {
		if m.match(r, f) {
			n++
			return true
		}
		return false
	})
	return n, nil
}

func (m *memory) wipe(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	for _, c := range m.db.colls {
		maps.DeleteFunc(c, func(_ string, r record) bool { return m.mine(r) })
	}
	return nil
}

func (m *memory) raw(ctx context.Context) (map[string][][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.db.mu.Lock()
	defer m.db.mu.Unlock()
	out := map[string][][]byte{}
	for name, c := range m.db.colls {
		for _, r := range c {
			b, err := bson.Marshal(r)
			if err != nil {
				return nil, err
			}
			out[name] = append(out[name], b)
		}
	}
	return out, nil
}
