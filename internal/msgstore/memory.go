package msgstore

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"
)

// Memory is an in-memory backend with the Mongo backend's behaviour (sealed documents, expiry on read), for tests.
// One Memory can hold several people, like one database.
type Memory struct {
	mu    sync.Mutex
	colls map[string]map[string]doc
}

// NewMemoryBackend returns an empty in-memory database.
func NewMemoryBackend() *Memory { return &Memory{colls: map[string]map[string]doc{}} }

// NewMemory returns a person's store over a fresh in-memory database.
func NewMemory(acc, sub string, key []byte, o Options) (*Store, error) {
	return newStore(NewMemoryBackend(), acc, sub, key, o)
}

// Open returns a person's store over this database.
func (m *Memory) Open(acc, sub string, key []byte, o Options) (*Store, error) {
	return newStore(m, acc, sub, key, o)
}

// Raw answers a copy of every stored document's fields as bytes (id, acc, sub, chat and blob), for marker scans.
func (m *Memory) Raw() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out [][]byte
	for _, c := range m.colls {
		for _, d := range c {
			out = append(out, []byte(d.ID+"\x00"+d.Acc+"\x00"+d.Sub+"\x00"+d.Chat), slices.Clone(d.Blob))
		}
	}
	return out
}

// Count answers the number of documents of a person in every collection.
func (m *Memory) Count(acc, sub string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, c := range m.colls {
		for _, d := range c {
			if d.Acc == acc && d.Sub == sub {
				n++
			}
		}
	}
	return n
}

// Tamper flips a byte of every blob in coll (tests).
func (m *Memory) Tamper(coll string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, d := range m.colls[coll] {
		if len(d.Blob) > 0 {
			d.Blob = slices.Clone(d.Blob)
			d.Blob[len(d.Blob)-1] ^= 1
			m.colls[coll][id] = d
		}
	}
}

// Rewrite applies fn to every document in coll (tests: swapping blobs between documents or people).
func (m *Memory) Rewrite(coll string, fn func(id string, blob []byte) []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, d := range m.colls[coll] {
		d.Blob = fn(id, d.Blob)
		m.colls[coll][id] = d
	}
}

func expired(d doc, now time.Time) bool { return d.ExpiresAt != nil && !d.ExpiresAt.After(now) }

func (m *Memory) put(_ context.Context, coll string, d doc) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.colls[coll]
	if c == nil {
		c = map[string]doc{}
		m.colls[coll] = c
	}
	d.Blob = slices.Clone(d.Blob)
	c[d.ID] = d
	return nil
}

func (m *Memory) get(_ context.Context, coll, id string, now time.Time) (doc, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.colls[coll][id]
	if !ok || expired(d, now) {
		return doc{}, ErrNotFound
	}
	d.Blob = slices.Clone(d.Blob)
	return d, nil
}

func (m *Memory) list(_ context.Context, coll string, q listQuery, fn func(doc) error) error {
	m.mu.Lock()
	var ds []doc
	for _, d := range m.colls[coll] {
		if d.Acc != q.acc || d.Sub != q.sub || expired(d, q.now) {
			continue
		}
		if q.chat != "" && d.Chat != q.chat {
			continue
		}
		if q.before != 0 && d.TS >= q.before {
			continue
		}
		d.Blob = slices.Clone(d.Blob)
		ds = append(ds, d)
	}
	m.mu.Unlock()
	slices.SortFunc(ds, func(a, b doc) int {
		if a.TS != b.TS {
			if a.TS > b.TS {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	if q.limit > 0 && len(ds) > q.limit {
		ds = ds[:q.limit]
	}
	for _, d := range ds {
		if err := fn(d); err != nil {
			return err
		}
	}
	return nil
}

func (m *Memory) del(_ context.Context, coll, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.colls[coll], id)
	return nil
}

func (m *Memory) wipe(_ context.Context, acc, sub string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.colls {
		for id, d := range c {
			if d.Acc == acc && d.Sub == sub {
				delete(c, id)
			}
		}
	}
	return nil
}
