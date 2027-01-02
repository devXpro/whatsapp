package records

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/wastore"
)

// free is a docdb.Spend without a limit.
func free(context.Context, int64) error { return nil }

// testRetention is how long the tests' messages are kept.
const testRetention = 24 * time.Hour

// inMemory is a Server whose records are in memory.
func inMemory(workerLog io.Writer) *Server {
	s := newServer(nil, workerLog)
	wa, msg := wastore.NewMemoryDB(), msgstore.NewMemoryBackend()
	s.wa, s.db = wa.Serve, emptyDB{}
	s.msg = func(p docdb.Person, sp docdb.Spend) ipc.Handler { return msg.Serve(p, sp, testRetention) }
	return s
}

// emptyDB measures as empty; the records in memory are not in it.
type emptyDB struct{ docdb.DB }

func (emptyDB) Size(context.Context, string, bson.D) (int64, error) { return 0, nil }

// dial opens a records link of the person acc/sub.
func dial(t testing.TB, s *Server, acc, sub string) *ipc.Caller {
	t.Helper()
	a, b := net.Pipe()
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Serve(context.Background(), b, acc, sub) }()
	c := ipc.NewCaller(a, MaxFrame)
	t.Cleanup(func() { _ = c.Close(); <-done })
	return c
}

type obj = map[string]any

// stored answers every record of the link's own person, by collection, as the main process hands them out.
func stored(t testing.TB, c *ipc.Caller) map[string][]json.RawMessage {
	t.Helper()
	out := map[string][]json.RawMessage{}
	read := func(method, coll string, q obj) {
		var p docdb.Page[json.RawMessage]
		require.NoError(t, c.Call(context.Background(), method, obj{"c": coll, "q": q}, &p))
		require.False(t, p.More)
		out[coll] = p.Records
	}
	for _, coll := range wastore.Collections() {
		read("wa.page", coll, obj{})
	}
	for _, coll := range msgstore.Collections {
		read("msg.page", coll, obj{"now": 0})
	}
	return out
}

// fill stores a few records of a person, through the real stores.
func fill(t testing.TB, c *ipc.Caller, acc, sub string) {
	t.Helper()
	ctx := context.Background()
	key := bytes.Repeat([]byte{7}, 32) // the same for everyone: even then nobody reads another's
	wa, err := wastore.OpenRemote(c, acc, sub, key)
	require.NoError(t, err)
	require.NoError(t, wa.PutSession(ctx, "447700900222:1", []byte("session of "+sub)))
	require.NoError(t, wa.PutIdentity(ctx, "447700900222:1", [32]byte{1}))
	_, err = wa.GetOrGenPreKeys(ctx, 3)
	require.NoError(t, err)
	ms, err := msgstore.OpenRemote(c, acc, sub, key, msgstore.Options{Retention: testRetention})
	require.NoError(t, err)
	require.NoError(t, ms.PutMessage(ctx, msgstore.Record{Msg: account.Message{ID: "M1", Chat: "447700900222@s.whatsapp.net",
		Text: "of " + sub, Time: time.Now()}}))
	require.NoError(t, ms.PutChat(ctx, msgstore.Chat{JID: "447700900222@s.whatsapp.net"}))
	require.NoError(t, ms.SetPairedAt(ctx, time.Now()))
}

// testHostile: a taken-over worker of acc/evil asks for everything a worker must not have. Nothing of the others is
// read, changed, counted or deleted, and everybody is served afterwards.
func testHostile(t *testing.T, s *Server) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// Victims whose ids are as near to the attacker's as they can be.
	victims := map[string]*ipc.Caller{}
	before := map[string]map[string][]json.RawMessage{}
	for _, v := range []string{"acc/victim", "acc/evil2", "acc/evi", "acc2/evil"} {
		acc, sub, _ := strings.Cut(v, "/")
		victims[v] = dial(t, s, acc, sub)
		fill(t, victims[v], acc, sub)
		before[v] = stored(t, victims[v])
		require.NotEmpty(t, before[v]["wa_sessions"])
		require.NotEmpty(t, before[v]["wa_messages"])
	}
	evil := dial(t, s, "acc", "evil")

	ask := func(method string, body any) (json.RawMessage, error) {
		var out json.RawMessage
		into := any(&out)
		switch method {
		case "wa.write", "wa.wipe", "msg.put", "msg.del", "msg.wipe": // no body: a decoding error would look like a refusal
			into = nil
		}
		err := evil.Call(ctx, method, body, into)
		for v := range victims {
			require.NotContains(t, string(out), v+"/", "%s %v", method, body)
		}
		return out, err
	}
	refused := func(method string, body any) {
		t.Helper()
		out, err := ask(method, body)
		require.ErrorIs(t, err, ipc.ErrInternal, "%s %.200v", method, body)
		require.Empty(t, out)
	}

	// Ids of others, and ids that only look like one's own, in every place an id can be.
	var ids []string
	for v, colls := range before {
		ids = append(ids, v+"/state", v+"/device")
		for _, rs := range colls {
			for _, r := range rs {
				var rec struct {
					ID string `json:"id"`
				}
				require.NoError(t, json.Unmarshal(r, &rec))
				ids = append(ids, rec.ID)
			}
		}
	}
	ids = append(ids, "", "state", "acc/evil", "acc/evil/", "acc/evil/../victim/state", "acc/evil/x/y", "acc/evil/$ne",
		"/acc/evil/state", " acc/evil/state", "acc/evil/"+strings.Repeat("a", 200))
	v := []byte("overwritten")
	for _, id := range ids {
		for _, coll := range []string{"wa_sessions", "wa_device", "wa_prekeys"} {
			rec := obj{"id": id, "v": v, "acc": "acc", "sub": "victim"}
			refused("wa.get", obj{"c": coll, "id": id})
			refused("wa.insert", obj{"c": coll, "r": rec})
			for _, op := range []obj{
				{"k": 0, "r": rec}, {"k": 1, "r": rec}, {"k": 2, "id": id}, {"k": 3, "f": obj{"ids": []string{id}}},
				{"k": 4, "f": obj{"ids": []string{id}}, "flag": true},
			} {
				refused("wa.write", obj{"c": coll, "ops": []obj{op}})
				// Behind a good one: nothing of the batch is done.
				refused("wa.write", obj{"c": coll, "ops": []obj{{"k": 0, "r": obj{"id": "acc/evil/good", "v": v}}, op}})
			}
			if id != "" { // an empty one means none there
				refused("wa.page", obj{"c": coll, "q": obj{"not": id}})
				refused("wa.delete", obj{"c": coll, "f": obj{"not": id}})
				refused("wa.count", obj{"c": coll, "f": obj{"not": id}})
			}
			refused("wa.page", obj{"c": coll, "q": obj{"ids": []string{id}}})
			refused("wa.page", obj{"c": coll, "q": obj{"after": obj{"id": id}}})
			refused("wa.count", obj{"c": coll, "f": obj{"ids": []string{id}}})
			refused("wa.delete", obj{"c": coll, "f": obj{"ids": []string{id}}})
		}
		for _, coll := range msgstore.Collections {
			refused("msg.put", obj{"c": coll, "d": obj{"id": id, "b": v, "acc": "acc", "sub": "victim"}})
			refused("msg.get", obj{"c": coll, "id": id})
			refused("msg.del", obj{"c": coll, "id": id})
			refused("msg.page", obj{"c": coll, "q": obj{"after": obj{"id": id}}})
		}
	}
	require.Empty(t, stored(t, evil)["wa_sessions"], "a refused batch wrote nothing")

	// Filters that name no id see one's own records only: none so far, whatever lookup they use.
	lookups := [][]byte{nil, {}}
	for _, colls := range before {
		for _, r := range colls["wa_sessions"] {
			var rec struct {
				G []byte `json:"g"`
			}
			require.NoError(t, json.Unmarshal(r, &rec))
			require.NotEmpty(t, rec.G)
			lookups = append(lookups, rec.G)
		}
	}
	for _, coll := range wastore.Collections() {
		for _, f := range []obj{{}, {"g": lookups}, {"lt": 1 << 62}, {"lte": 1 << 62, "f": false}, {"acc": "acc", "sub": "victim"}} {
			out, err := ask("wa.count", obj{"c": coll, "f": f})
			require.NoError(t, err)
			require.JSONEq(t, `{"n":0}`, string(out), coll)
			out, err = ask("wa.delete", obj{"c": coll, "f": f})
			require.NoError(t, err)
			require.JSONEq(t, `{"n":0}`, string(out), coll)
			_, err = ask("wa.page", obj{"c": coll, "q": f})
			require.NoError(t, err)
			_, err = ask("wa.write", obj{"c": coll, "ops": []obj{{"k": 4, "f": f, "flag": true}, {"k": 3, "f": f}}})
			require.NoError(t, err, "%s %v", coll, f)
		}
	}

	// A record of one's own stays one's own, whoever the request says it belongs to.
	_, err := ask("wa.insert", obj{"c": "wa_sessions", "acc": "acc2", "sub": "victim",
		"r": obj{"id": "acc/evil/mine", "v": v, "acc": "acc", "sub": "victim", "Acc": "acc", "Sub": "victim", "_id": "acc/victim/x"}})
	require.NoError(t, err)
	soon := time.Now().Add(time.Hour)
	_, err = ask("msg.put", obj{"c": "wa_messages", "acc": "acc2",
		"d": obj{"id": "acc/evil/mine", "b": v, "acc": "acc", "sub": "victim", "ts": 1, "x": soon}})
	require.NoError(t, err)
	mine := stored(t, evil)
	require.Len(t, mine["wa_sessions"], 1)
	require.Len(t, mine["wa_messages"], 1)

	// Messages that would stay for longer than messages do.
	for _, d := range []obj{{}, {"x": nil}, {"x": "2099-01-01T00:00:00Z"}, {"x": time.Now().Add(testRetention + time.Hour)}, {"x": 7}} {
		d["id"], d["b"] = "acc/evil/mine", v
		refused("msg.put", obj{"c": "wa_messages", "d": d})
	}

	// Collections that are not the stores', or are the other store's.
	for _, coll := range []string{"", "wa_people", "wa_drafts", "system.users", "admin", "$cmd", "wa_sessions\x00", "WA_SESSIONS", "wa_device.$"} {
		for _, m := range []string{"wa.get", "wa.page", "wa.count", "wa.insert", "wa.write", "wa.delete", "msg.put", "msg.get", "msg.page", "msg.del"} {
			refused(m, obj{"c": coll, "id": "acc/evil/x", "r": obj{"id": "acc/evil/x"}, "d": obj{"id": "acc/evil/x"}})
		}
	}
	refused("wa.get", obj{"c": "wa_messages", "id": "acc/evil/mine"})
	refused("msg.get", obj{"c": "wa_sessions", "id": "acc/evil/mine"})
	for _, m := range []string{"", "raw", "wa.", "wa.raw", "wa.find", "msg.list", "wipe", "wa.WIPE", "status", "$where"} {
		refused(m, obj{"c": "wa_sessions", "id": "acc/evil/mine"})
	}

	// Operators where a value belongs, and JSON that is not a request.
	for _, body := range []string{
		`{"c":"wa_sessions","id":{"$ne":""}}`, `{"c":{"$ne":""},"id":"acc/evil/mine"}`, `[]`, `"x"`, `7`, `{"c":`,
	} {
		refusedRaw(t, evil, "wa.get", body)
	}
	for _, body := range []string{
		`{"c":"wa_sessions","q":{"lt":{"$gt":0}}}`, `{"c":"wa_sessions","q":{"g":{"$exists":true}}}`,
		`{"c":"wa_sessions","q":{"not":{"$ne":""}}}`, `{"c":"wa_sessions","q":{"sort":{"$natural":1}}}`,
		`{"c":"wa_sessions","q":{"sort":2}}`, `{"c":"wa_sessions","q":{"limit":-1}}`,
	} {
		refusedRaw(t, evil, "wa.page", body)
	}
	for _, chat := range []string{"$ne", `{"$ne":""}`, "a b", "a/b", strings.Repeat("a", 200)} {
		refused("msg.page", obj{"c": "wa_messages", "q": obj{"c": chat}})
		refused("msg.put", obj{"c": "wa_messages", "d": obj{"id": "acc/evil/x", "c": chat}})
	}
	refusedRaw(t, evil, "msg.page", `{"c":"wa_messages","q":{"c":{"$ne":""}}}`)

	// Everything over its limit.
	big := base64.StdEncoding.EncodeToString(make([]byte, docdb.MaxValue+1))
	own := make([]string, docdb.MaxKeys+1)
	groups := make([]string, docdb.MaxKeys+1)
	ops := make([]obj, 501)
	for i := range own {
		own[i], groups[i], ops[i] = fmt.Sprintf("acc/evil/x%d", i), "AAAA", obj{"k": 2, "id": "acc/evil/x"}
	}
	long := base64.StdEncoding.EncodeToString(make([]byte, 65))
	refused("wa.insert", obj{"c": "wa_sessions", "r": obj{"id": "acc/evil/x", "v": big}})
	refused("wa.write", obj{"c": "wa_sessions", "ops": []obj{{"k": 0, "r": obj{"id": "acc/evil/x", "v": big}}}})
	refused("msg.put", obj{"c": "wa_messages", "d": obj{"id": "acc/evil/x", "b": big}})
	refused("wa.insert", obj{"c": "wa_sessions", "r": obj{"id": "acc/evil/x", "g": long}})
	refused("wa.insert", obj{"c": "wa_sessions", "r": obj{"id": "acc/evil/x", "p": long}})
	refused("wa.page", obj{"c": "wa_sessions", "q": obj{"ids": own}})
	refused("wa.page", obj{"c": "wa_sessions", "q": obj{"g": groups}})
	refused("wa.page", obj{"c": "wa_sessions", "q": obj{"g": []string{long}}})
	refused("wa.page", obj{"c": "wa_sessions", "q": obj{"p": long}})
	refused("wa.write", obj{"c": "wa_sessions", "ops": ops})
	refused("wa.write", obj{"c": "wa_sessions", "ops": []obj{{"k": 5}}})
	refused("wa.write", obj{"c": "wa_sessions", "ops": []obj{{"k": -1}}})
	refusedRaw(t, evil, "wa.write", `{"c":"wa_sessions","ops":[{}`+strings.Repeat(",{}", 1<<20)+`]}`)

	// A wipe takes one's own.
	_, err = ask("wa.wipe", obj{"acc": "acc", "sub": "victim", "c": "wa_sessions"})
	require.NoError(t, err)
	_, err = ask("msg.wipe", obj{"acc": "acc", "sub": "victim"})
	require.NoError(t, err)
	for coll, rs := range stored(t, evil) {
		require.Empty(t, rs, coll)
	}

	for v, c := range victims {
		require.Equal(t, before[v], stored(t, c), "nothing of %s changed", v)
	}
}

func refusedRaw(t *testing.T, c *ipc.Caller, method, body string) {
	t.Helper()
	if !json.Valid([]byte(body)) { // no frame holds it: the body is only ever a JSON value
		return
	}
	require.ErrorIs(t, c.Call(context.Background(), method, json.RawMessage(body), nil), ipc.ErrInternal, "%.100s", body)
}

func TestHostileWorker(t *testing.T) { testHostile(t, inMemory(nil)) }

// TestFrameTooLarge: a frame over the limit ends that worker's link and nobody else's.
func TestFrameTooLarge(t *testing.T) {
	s := inMemory(nil)
	other := dial(t, s, "acc", "other")
	a, b := net.Pipe()
	served := make(chan error, 1)
	go func() { served <- s.Serve(context.Background(), b, "acc", "evil") }()
	go func() { _, _ = io.Copy(io.Discard, a) }()
	_, err := a.Write([]byte{0, 0x40, 0, 1}) // 4 MiB and a byte
	require.NoError(t, err)
	require.Error(t, <-served)
	stored(t, other)
}

// TestManyRequests: a worker with 10 000 requests at once gets maxRequests of them run at a time, while another
// person's are served.
func TestManyRequests(t *testing.T) {
	s := inMemory(nil)
	var running, most atomic.Int64
	wa := s.wa
	s.wa = func(p docdb.Person, spend docdb.Spend) ipc.Handler {
		h := wa(p, spend)
		if p.Sub != "evil" {
			return h
		}
		return func(ctx context.Context, method string, body json.RawMessage) (any, error) {
			n := running.Add(1)
			defer running.Add(-1)
			for m := most.Load(); n > m; m = most.Load() {
				if most.CompareAndSwap(m, n) {
					break
				}
			}
			time.Sleep(200 * time.Microsecond)
			return h(ctx, method, body)
		}
	}
	evil, other := dial(t, s, "acc", "evil"), dial(t, s, "acc", "other")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var failed atomic.Int64
	for range 10_000 {
		wg.Go(func() {
			if evil.Call(ctx, "wa.get", obj{"c": "wa_device", "id": "acc/evil/device"}, nil) != nil {
				failed.Add(1)
			}
		})
	}
	for range 20 {
		began := time.Now()
		require.NoError(t, other.Call(ctx, "wa.get", obj{"c": "wa_device", "id": "acc/other/device"}, nil))
		assert.Less(t, time.Since(began), 5*time.Second)
	}
	wg.Wait()
	assert.Zero(t, failed.Load())
	assert.LessOrEqual(t, most.Load(), int64(maxRequests))
	// An answer leaves before its slot is free.
	assert.Eventually(t, func() bool { return len(s.slots) == 0 }, 5*time.Second, time.Millisecond, "every slot is free again")
}

func TestServeNeedsAPerson(t *testing.T) {
	s := inMemory(nil)
	for _, p := range [][2]string{{"", "x"}, {"x", ""}, {"a/b", "c"}, {"a", "b/c"}} {
		a, b := net.Pipe()
		require.Error(t, s.Serve(context.Background(), b, p[0], p[1]))
		_, err := a.Write([]byte{1})
		require.Error(t, err, "the connection is closed")
	}
}

func TestServeEnds(t *testing.T) {
	a, b := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- inMemory(nil).Serve(ctx, b, "acc", "sub") }()
	c := ipc.NewCaller(a, MaxFrame)
	<-c.Ready()
	cancel()
	require.NoError(t, <-served)
	<-c.Done()
	require.True(t, c.SaidBye())
}

// FuzzRequest: whatever a worker asks, in whatever form, another person's records stay as they are and out of the
// answer.
func FuzzRequest(f *testing.F) {
	for _, m := range []string{"wa.get", "wa.page", "wa.count", "wa.insert", "wa.write", "wa.delete", "wa.wipe", "msg.put",
		"msg.get", "msg.page", "msg.del", "msg.wipe"} {
		for _, b := range []string{
			`{"c":"wa_sessions","id":"acc/victim/r","f":{},"q":{},"r":{"id":"acc/victim/r","v":"AA=="},"ops":[{"k":3,"f":{}}]}`,
			`{"c":"wa_sessions","id":"acc/evil/r","q":{"sort":-1,"after":{"n":1,"id":"acc/evil/a"}},"r":{"id":"acc/evil/r","v":"AA=="},"ops":[{"k":0,"r":{"id":"acc/victim/r"}}]}`,
			`{"c":"wa_messages","id":"acc/victim/r","now":0,"d":{"id":"acc/victim/r","b":"AA=="},"q":{"c":"c","before":9,"limit":1}}`,
			`{"c":"wa_messages","id":"acc/evil/r","d":{"id":"acc/evil/r","x":"2027-01-01T00:00:00Z"},"q":{"after":{"ts":5,"id":"acc/evil/a"}}}`,
		} {
			f.Add(m, []byte(b))
		}
	}
	f.Fuzz(func(t *testing.T, method string, body []byte) {
		s := inMemory(nil)
		ctx := context.Background()
		victim := docdb.Person{Acc: "acc", Sub: "victim"}
		put := func(h ipc.Handler, m string, b obj) {
			raw, _ := json.Marshal(b)
			_, err := h(ctx, m, raw)
			require.NoError(t, err)
		}
		put(s.wa(victim, free), "wa.insert", obj{"c": "wa_sessions", "r": obj{"id": "acc/victim/r", "n": 1, "v": "AAEC"}})
		put(s.msg(victim, free), "msg.put", obj{"c": "wa_messages", "d": obj{"id": "acc/victim/r", "ts": 1, "c": "c", "b": "AAEC",
			"x": time.Now().Add(time.Hour)}})
		look := func() string {
			a, err := s.wa(victim, free)(ctx, "wa.page", []byte(`{"c":"wa_sessions"}`))
			require.NoError(t, err)
			b, err := s.msg(victim, free)(ctx, "msg.page", []byte(`{"c":"wa_messages"}`))
			require.NoError(t, err)
			out, err := json.Marshal([]any{a, b})
			require.NoError(t, err)
			return string(out)
		}
		before := look()
		evil := docdb.Person{Acc: "acc", Sub: "evil"}
		for _, h := range []ipc.Handler{s.wa(evil, free), s.msg(evil, free)} {
			out, _ := h(ctx, method, body)
			raw, err := json.Marshal(out)
			require.NoError(t, err)
			require.NotContains(t, string(raw), "acc/victim/")
		}
		require.Equal(t, before, look())
	})
}
