package msgstore

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
)

// free is a docdb.Spend without a limit.
func free(context.Context, int64) error { return nil }

// openRemote opens a worker's store over a link to h, the main process's side.
func openRemote(t testing.TB, h ipc.Handler, acc, sub string, k []byte, o Options) *Store {
	t.Helper()
	a, b := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ipc.ServeCalls(context.Background(), b, h, ipc.ServeOptions{MaxFrame: 4 << 20, MaxInFlight: 4})
	}()
	c := ipc.NewCaller(a, 4<<20)
	t.Cleanup(func() { _ = c.Close(); <-done })
	s, err := OpenRemote(c, acc, sub, k, o)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRemoteSuite(t *testing.T) {
	m := NewMemoryBackend()
	runSuite(t, func(t *testing.T, acc, sub string, k []byte, o Options) *Store {
		t.Helper()
		return openRemote(t, m.Serve(docdb.Person{Acc: acc, Sub: sub}, free, 0), acc, sub, k, o)
	}, m.Raw)
}

func TestOpenRemoteNeedsALink(t *testing.T) {
	if _, err := OpenRemote(nil, "a", "b", key(1), Options{}); err == nil {
		t.Fatal("a store without a link")
	}
}

// testPages: a long listing comes whole, the newest first and then by id, whatever comes and goes between its pages.
func testPages(t *testing.T, s *Store) {
	ctx := context.Background()
	const n = 1203
	id := func(i int) string { return fmt.Sprintf("acc/sub/d%05d", i) }
	put := func(d doc) {
		t.Helper()
		d.Acc, d.Sub, d.Blob = "acc", "sub", []byte{1}
		if err := s.b.put(ctx, CollMessages, d); err != nil {
			t.Fatal(err)
		}
	}
	for i := range n { // d0 is the newest; seven share a time, across the ends of the pages too
		put(doc{ID: id(i), Chat: fmt.Sprintf("c%d", i%2), TS: int64(1000 - i/7)})
	}
	list := func(q listQuery, between func(i int)) []string {
		t.Helper()
		var got []string
		if err := s.list(ctx, CollMessages, q, func(d doc) error {
			between(len(got))
			got = append(got, d.ID)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	check := func(got []string, want func(i int) int, count int) {
		t.Helper()
		if len(got) != count {
			t.Fatalf("%d documents, want %d", len(got), count)
		}
		for i := range got {
			if got[i] != id(want(i)) {
				t.Fatalf("at %d: %s, want %s", i, got[i], id(want(i)))
			}
		}
	}
	same := func(i int) int { return i }
	check(list(listQuery{}, func(int) {}), same, n)
	check(list(listQuery{Limit: 700}, func(int) {}), same, 700)
	check(list(listQuery{Limit: 500}, func(int) {}), same, 500)
	check(list(listQuery{Chat: "c1"}, func(int) {}), func(i int) int { return 2*i + 1 }, n/2)
	check(list(listQuery{Before: 1000}, func(int) {}), func(i int) int { return i + 7 }, n-7)

	// While the first page is read: a newer message comes, a listed one goes, and so does the page's last one.
	check(list(listQuery{}, func(i int) {
		if i != 3 {
			return
		}
		put(doc{ID: "acc/sub/new", TS: 5000})
		for _, gone := range []int{0, docdb.MaxPage - 1} {
			if err := s.b.del(ctx, CollMessages, id(gone)); err != nil {
				t.Fatal(err)
			}
		}
	}), same, n)
}

func TestPages(t *testing.T) {
	s, err := NewMemory("acc", "sub", key(1), Options{})
	if err != nil {
		t.Fatal(err)
	}
	testPages(t, s)
	testPages(t, openRemote(t, NewMemoryBackend().Serve(docdb.Person{Acc: "acc", Sub: "sub"}, free, 0), "acc", "sub", key(1), Options{}))
}

// TestMessageFromAheadIsKept: a message dated in the future expires as one of now, so the main process, which trusts
// no later expiry, takes it.
func TestMessageFromAheadIsKept(t *testing.T) {
	ctx := context.Background()
	const keep = 24 * time.Hour
	h := NewMemoryBackend().Serve(docdb.Person{Acc: "a", Sub: "b"}, free, keep)
	s := openRemote(t, h, "a", "b", key(1), Options{Retention: keep})
	for id, at := range map[string]time.Time{"now": time.Now(), "ahead": time.Now().Add(1000 * time.Hour)} {
		if err := s.PutMessage(ctx, msg(markerJID, id, at, "x")); err != nil {
			t.Errorf("%s: %v", id, err)
		}
		if r, err := s.GetMessage(ctx, markerJID, id); err != nil || !r.Msg.Time.Equal(at) {
			t.Errorf("%s: %v %v", id, r.Msg.Time, err)
		}
	}
	// A worker that keeps them for longer, or for ever, is refused.
	for _, r := range []time.Duration{0, 2 * keep} {
		if err := openRemote(t, h, "a", "b", key(1), Options{Retention: r}).PutMessage(ctx, msg(markerJID, "x", time.Now(), "x")); err == nil {
			t.Errorf("a message kept for %v was taken", r)
		}
	}
}
