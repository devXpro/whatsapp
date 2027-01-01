package wastore

import (
	"context"
	"fmt"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
)

// raw answers every document of every collection of the database (all people) as BSON by collection, for the tests
// that look for what must never be stored or must be gone.
func (b paged) raw(ctx context.Context) (map[string][][]byte, error) {
	return b.backend.(interface {
		raw(ctx context.Context) (map[string][][]byte, error)
	}).raw(ctx)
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

// viewed is a worker's backend with a look at the database behind it.
type viewed struct {
	*remote
	look func(ctx context.Context) (map[string][][]byte, error)
}

func (v viewed) raw(ctx context.Context) (map[string][][]byte, error) { return v.look(ctx) }

// free is a docdb.Spend without a limit.
func free(context.Context, int64) error { return nil }

// link connects a worker's end to h over a pipe.
func link(t testing.TB, h ipc.Handler) *ipc.Caller {
	t.Helper()
	a, b := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ipc.ServeCalls(context.Background(), b, h, ipc.ServeOptions{MaxFrame: 4 << 20, MaxInFlight: 4})
	}()
	c := ipc.NewCaller(a, 4<<20)
	t.Cleanup(func() { _ = c.Close(); <-done })
	return c
}

// openRemote opens the person's store over a link to h; look sees the database behind it.
func openRemote(t *testing.T, h ipc.Handler, acc, sub string, key []byte,
	look func(ctx context.Context) (map[string][][]byte, error)) *Store {
	t.Helper()
	s, err := OpenRemote(link(t, h), acc, sub, key)
	require.NoError(t, err)
	s.be = paged{viewed{remote: s.be.backend.(*remote), look: look}}
	return s
}

func TestRemote(t *testing.T) {
	runSuite(t, func(*testing.T) harness {
		db := NewMemoryDB()
		return harness{open: func(t *testing.T, acc, sub string, key []byte) *Store {
			return openRemote(t, db.Serve(docdb.Person{Acc: acc, Sub: sub}, free), acc, sub, key, (&memory{db: db}).raw)
		}}
	})
}

func TestOpenRemoteNeedsALink(t *testing.T) {
	_, err := OpenRemote(nil, "acc", "sub", newKey())
	require.Error(t, err)
}

// testSameDocuments: what a worker writes over the link is stored byte for byte as a direct store writes it, for
// every kind of write and every shape of a record. direct and remote are two backends of one person on two databases.
func testSameDocuments(t *testing.T, direct, remote backend) {
	ctx := context.Background()
	id := func(l string) string { return "acc/sub/" + l }
	rec := func(l string, r record) record { r.ID, r.Acc, r.Sub = id(l), "acc", "sub"; return r }
	all := []record{
		rec("plain", record{V: []byte("v")}),
		rec("nil", record{}),
		rec("empty", record{G: []byte{}, P: []byte{}, V: []byte{}}),
		rec("full", record{G: bytesOf(32, 1), P: bytesOf(32, 2), N: -5, F: true, V: bytesOf(1000, 0xff)}),
		rec("big", record{N: 1 << 62, V: bytesOf(docdb.MaxValue, 7)}),
	}
	flag := true
	for _, b := range []backend{direct, remote} {
		var puts, inserts []op
		for _, r := range all {
			puts = append(puts, putOp(r))
			inserts = append(inserts, putIfAbsentOp(r))
		}
		require.NoError(t, b.write(ctx, collSessions, puts))
		require.NoError(t, b.write(ctx, collMsgSecrets, inserts))
		require.NoError(t, b.write(ctx, collMsgSecrets, []op{putIfAbsentOp(rec("plain", record{V: []byte("other")}))}))
		for _, r := range all {
			require.NoError(t, b.insert(ctx, collEventBuffer, r))
			require.ErrorIs(t, b.insert(ctx, collEventBuffer, r), errExists)
		}
		require.NoError(t, b.write(ctx, collEventBuffer, []op{
			setFlagOp(filter{F: new(bool)}, flag), deleteOp(id("nil")), deleteWhereOp(filter{G: [][]byte{bytesOf(32, 1)}}),
		}))
	}
	a, err := paged{direct}.raw(ctx)
	require.NoError(t, err)
	b, err := paged{remote}.raw(ctx)
	require.NoError(t, err)
	require.Len(t, a, 3)
	require.Len(t, a[collEventBuffer], 3)
	require.Len(t, a[collMsgSecrets], len(all))
	for c := range a {
		// Not require.ElementsMatch: its message would print megabytes.
		require.Len(t, b[c], len(a[c]), c)
		have := map[string]bool{}
		for _, d := range a[c] {
			have[string(d)] = true
		}
		for _, d := range b[c] {
			require.True(t, have[string(d)], "a document of %s differs", c)
		}
	}
}

func TestSameDocuments(t *testing.T) {
	db := NewMemoryDB()
	s := openRemote(t, db.Serve(docdb.Person{Acc: "acc", Sub: "sub"}, free), "acc", "sub", newKey(), (&memory{db: db}).raw)
	testSameDocuments(t, &memory{db: NewMemoryDB(), acc: "acc", sub: "sub"}, s.be.backend)
}

// testPages: a listing of many records, and of large ones, comes whole and in order, whatever comes and goes
// between its pages.
func testPages(t *testing.T, be backend) {
	ctx := context.Background()
	b := paged{be}
	const n = 1203
	var ops []op
	for i := range n {
		ops = append(ops, putOp(record{ID: "acc/sub/" + recordName(i), Acc: "acc", Sub: "sub", N: int64(i / 7), V: []byte{1}}))
	}
	require.NoError(t, b.write(ctx, collPreKeys, ops))
	for _, q := range []query{{}, {Sort: 1}, {Sort: -1}, {Sort: -1, Limit: 700}, {Limit: 500}, {Sort: 1, Limit: 3}} {
		rs, err := b.find(ctx, collPreKeys, q)
		require.NoError(t, err)
		want := n
		if q.Limit > 0 {
			want = q.Limit
		}
		require.Len(t, rs, want)
		for i := 1; i < len(rs); i++ {
			p, r := rs[i-1], rs[i]
			inOrder := p.ID < r.ID
			if q.Sort != 0 && p.N != r.N {
				inOrder = (p.N < r.N) == (q.Sort > 0)
			}
			require.True(t, inOrder, "%+v at %d", q, i)
		}
	}

	// Records that come and go between two pages: those of before that stay are all there, once.
	p, err := b.page(ctx, collPreKeys, query{Sort: 1})
	require.NoError(t, err)
	require.True(t, p.More)
	require.Len(t, p.Records, docdb.MaxPage)
	last := p.Records[len(p.Records)-1]
	require.NoError(t, b.write(ctx, collPreKeys, []op{
		deleteOp(p.Records[0].ID), deleteOp(last.ID),
		putOp(record{ID: "acc/sub/new", Acc: "acc", Sub: "sub", N: -1, V: []byte{1}}),
	}))
	rs, err := b.find(ctx, collPreKeys, query{Sort: 1, After: &place{N: last.N, ID: last.ID}})
	require.NoError(t, err)
	require.Len(t, rs, n-docdb.MaxPage)
	require.Equal(t, "acc/sub/"+recordName(docdb.MaxPage), rs[0].ID)

	// Large values: fewer to a page, and a batch of them goes in several requests.
	ops = nil
	for i := range 7 {
		ops = append(ops, putOp(record{ID: "acc/sub/" + recordName(i), Acc: "acc", Sub: "sub", V: bytesOf(docdb.MaxValue/3, byte(i))}))
	}
	require.NoError(t, b.write(ctx, collContacts, ops))
	p, err = b.page(ctx, collContacts, query{})
	require.NoError(t, err)
	require.True(t, p.More)
	require.Len(t, p.Records, 3)
	rs, err = b.find(ctx, collContacts, query{})
	require.NoError(t, err)
	require.Len(t, rs, 7)
	ids := []string{}
	for i := range n + 3 {
		ids = append(ids, "acc/sub/"+recordName(i))
	}
	rs, err = b.getMany(ctx, collContacts, ids)
	require.NoError(t, err)
	require.Len(t, rs, 7)
}

// recordName is a lookup that sorts as i.
func recordName(i int) string { return fmt.Sprintf("r%05d", i) }

func TestPages(t *testing.T) {
	db := NewMemoryDB()
	testPages(t, &memory{db: db, acc: "acc", sub: "sub"})
	s, err := OpenRemote(link(t, NewMemoryDB().Serve(docdb.Person{Acc: "acc", Sub: "sub"}, free)), "acc", "sub", newKey())
	require.NoError(t, err)
	testPages(t, s.be.backend)
}
