package msgstore

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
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
	return NewMemoryBackend().Open(acc, sub, key, o)
}

// Open returns a person's store over this database.
func (m *Memory) Open(acc, sub string, key []byte, o Options) (*Store, error) {
	return newStore(memoryView{Memory: m, person: docdb.Person{Acc: acc, Sub: sub}}, acc, sub, key, o)
}

// Serve is the main process's side of OpenRemote for the person p (Valid) on this database.
func (m *Memory) Serve(p docdb.Person, spend docdb.Spend, retention time.Duration) ipc.Handler {
	return server{b: memoryView{Memory: m, person: p}, person: p, spend: spend,
		retention: retention}.handle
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

// memoryView is one person's view of a Memory.
type memoryView struct {
	*Memory
	person docdb.Person
}

var _ backend = memoryView{}

func (m memoryView) mine(d doc) bool { return d.Acc == m.person.Acc && d.Sub == m.person.Sub }

func expired(d doc, now int64) bool { return d.ExpiresAt != nil && d.ExpiresAt.UnixMilli() <= now }

func (m memoryView) put(_ context.Context, coll string, d doc) error {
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

func (m memoryView) get(_ context.Context, coll, id string, now int64) (doc, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.colls[coll][id]
	if !ok || !m.mine(d) || expired(d, now) {
		return doc{}, ErrNotFound
	}
	d.Blob = slices.Clone(d.Blob)
	return d, nil
}

func (m memoryView) page(_ context.Context, coll string, q listQuery) (*docdb.Page[doc], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	compare := func(a, b place) int {
		if c := cmp.Compare(b.TS, a.TS); c != 0 { // the newest first
			return c
		}
		return strings.Compare(a.ID, b.ID)
	}
	var all []doc
	for _, d := range m.colls[coll] {
		if m.mine(d) && !expired(d, q.Now) && (q.Chat == "" || d.Chat == q.Chat) && (q.Before == 0 || d.TS < q.Before) &&
			(q.After == nil || compare(place{d.TS, d.ID}, *q.After) > 0) {
			all = append(all, d)
		}
	}
	slices.SortFunc(all, func(a, b doc) int { return compare(place{a.TS, a.ID}, place{b.TS, b.ID}) })
	if n := docdb.PageLimit(q.Limit); len(all) > n {
		all = all[:n]
	}
	out := &docdb.Page[doc]{}
	for _, d := range all {
		d.Blob = slices.Clone(d.Blob)
		if !out.Add(d, len(d.Blob)) {
			break
		}
	}
	return out, nil
}

func (m memoryView) del(_ context.Context, coll, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d, ok := m.colls[coll][id]; ok && m.mine(d) {
		delete(m.colls[coll], id)
	}
	return nil
}

func (m memoryView) wipe(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.colls {
		maps.DeleteFunc(c, func(_ string, d doc) bool { return m.mine(d) })
	}
	return nil
}
