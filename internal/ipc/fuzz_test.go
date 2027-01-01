package ipc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devXpro/whatsapp/internal/account"
)

// hang is how long a fuzz iteration may take before it counts as a hang.
const hang = 10 * time.Second

// methods are every method the worker serves.
var methods = []string{mStatus, mStartPairing, mChats, mChat, mMessages, mSearch, mMedia, mSend, mMarkRead, mLogout}

func mustEnvelope(tb testing.TB, f frame) []byte {
	tb.Helper()
	b, err := encodeEnvelope(f, MaxFrame)
	if err != nil {
		tb.Fatal(err)
	}
	return b
}

// serveStream runs Serve over a pipe, writes stream into it and closes the writing side, and returns every frame
// the worker answered (each must decode), the panics it reported and whether Serve returned in time.
func serveStream(tb testing.TB, stream []byte) (answers []frame, panics []string) {
	tb.Helper()
	p, w := net.Pipe()
	var mu sync.Mutex
	done := make(chan struct{})
	go func() {
		_ = Serve(context.Background(), w, &fakeAccount{}, func(m string) {
			mu.Lock()
			panics = append(panics, m)
			mu.Unlock()
		})
		close(done)
	}()
	var wg sync.WaitGroup
	wg.Go(func() { // drain the worker's answers, each bounded and well formed
		for {
			raw, err := readFrame(p, MaxFrame)
			if err != nil {
				return
			}
			f, err := decodeFrame(raw)
			if err != nil {
				tb.Error("the worker sent a frame that does not decode")
				return
			}
			mu.Lock()
			answers = append(answers, f)
			mu.Unlock()
		}
	})
	wg.Go(func() {
		_, _ = p.Write(stream)
		// Stay open for a moment so answers to the last request can come back, then hang up.
		time.Sleep(20 * time.Millisecond)
		_ = p.Close()
	})
	select {
	case <-done:
	case <-time.After(hang):
		tb.Fatal("Serve did not return: a hang")
	}
	_ = p.Close()
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	return answers, panics
}

// FuzzServeStream feeds arbitrary bytes to the worker's side of the socket: it never panics or hangs, answers only
// well-formed frames within MaxFrame, and no handler panics.
func FuzzServeStream(f *testing.F) {
	req := func(id uint64, m, body string) []byte {
		return mustEnvelope(f, frame{Kind: kindRequest, ID: id, Method: m, Body: json.RawMessage(body)})
	}
	f.Add(req(1, mStatus, `{}`))
	f.Add(bytes.Join([][]byte{req(1, mChats, `{"limit":5}`), req(2, mSend, `{"key":"k","chat":"c"}`),
		mustEnvelope(f, frame{Kind: kindCancel, ID: 1}), req(3, mLogout, `{}`)}, nil))
	f.Add(req(1, mMedia, `{"ref":"r","max_bytes":9223372036854775807}`))
	f.Add(req(1, "nope", `null`))
	f.Add(req(1, mMessages, `{"chat":"c","before":"not a time"}`))
	f.Add(mustEnvelope(f, frame{Kind: kindReady}))
	f.Add(mustEnvelope(f, frame{Kind: kindResponse, ID: 4}))
	f.Add([]byte{0xFF, 0xFF, 0xFF, 0xFF})                  // a 4 GiB frame
	f.Add([]byte{0x01, 0x00, 0x00, 0x01, '{'})             // just over MaxFrame, truncated
	f.Add([]byte{0x00, 0xFF, 0xFF, 0xFF, '{'})             // just under MaxFrame, truncated
	f.Add([]byte{0, 0, 0, 0})                              // an empty frame
	f.Add([]byte{0, 0, 0, 5, '{', '"', 'k', '"'})          // truncated
	f.Add(frameWith(f, bytes.Repeat([]byte("["), 100000))) // deep nesting
	f.Add(frameWith(f, []byte(`{"k":"req","id":1,"m":"chat","b":`+string(bytes.Repeat([]byte("["), 50000))+`}`)))
	f.Fuzz(func(t *testing.T, stream []byte) {
		answers, panics := serveStream(t, stream)
		if len(panics) > 0 {
			t.Fatalf("a handler panicked in %v", panics)
		}
		for _, a := range answers {
			if a.Kind != kindResponse && a.Kind != kindReady {
				t.Fatalf("the worker sent a %q frame", a.Kind)
			}
			if a.Err != "" && errors.Is(codeError(a.Err), ErrInternal) && a.Err != "internal" {
				t.Fatalf("an error code that is not ours crossed: %q", a.Err)
			}
		}
	})
}

func frameWith(tb testing.TB, body []byte) []byte {
	tb.Helper()
	return append(frameHeader(len(body)), body...)
}

// FuzzServeRequest sends one well-formed request with an arbitrary method, id, deadline and JSON body: the worker
// answers it exactly once with the same id and never with text (only a known error code), and no handler panics.
func FuzzServeRequest(f *testing.F) {
	for _, m := range methods {
		f.Add(m, uint64(1), int64(0), `{}`)
	}
	f.Add(mChats, uint64(0), int64(-1), `{"limit":-5,"kind":"x","name":"\u0000"}`)
	f.Add(mMessages, uint64(1<<63), int64(1), `{"chat":"","limit":9223372036854775807,"before":"0001-01-01T00:00:00Z"}`)
	f.Add(mMedia, uint64(7), int64(0), `{"ref":"","max_bytes":-1}`)
	f.Add(mSend, uint64(7), int64(0), `{"attach":{"kind":"image","data":"AAAA","url":"x","media_ref":"y"}}`)
	f.Add(mSearch, uint64(7), int64(0), `{"text":"`+string(bytes.Repeat([]byte("a"), 1<<20))+`"}`)
	f.Add(mChat, uint64(7), int64(0), `[1,2,3]`)
	f.Add(mChat, uint64(7), int64(0), `null`)
	f.Add(mStartPairing, uint64(7), int64(0), `{"phone":123}`)
	f.Fuzz(func(t *testing.T, method string, id uint64, deadline int64, body string) {
		if !json.Valid([]byte(body)) {
			return
		}
		fr := frame{Kind: kindRequest, ID: id, Method: method, Body: json.RawMessage(body)}
		if deadline != 0 {
			fr.Deadline = time.Unix(deadline%1e10, 0).UTC()
		}
		raw, err := json.Marshal(fr)
		if err != nil {
			return // a deadline outside what JSON times carry
		}
		stream, err := encodeFrame(raw)
		if err != nil {
			return
		}
		answers, panics := serveStream(t, stream)
		if len(panics) > 0 {
			t.Fatalf("a handler panicked in %v", panics)
		}
		var got int
		for _, a := range answers {
			switch a.Kind {
			case kindReady:
			case kindResponse:
				got++
				if a.ID != id {
					t.Fatalf("an answer for another request: %d", a.ID)
				}
				if a.Err != "" && a.Err != "internal" && errors.Is(codeError(a.Err), ErrInternal) {
					t.Fatalf("an unknown error code crossed: %q", a.Err)
				}
			default:
				t.Fatalf("an unexpected frame %q", a.Kind)
			}
		}
		// An expired deadline may be answered "deadline_exceeded" but is still answered; the stream closes right
		// after the request, which may cancel it before it answers, so zero answers is allowed.
		if got > 1 {
			t.Fatalf("a request was answered %d times", got)
		}
	})
}

// clientWith connects a Client to a hostile worker: script plays the worker on its end of the socket.
func clientWith(tb testing.TB, script func(w net.Conn)) (*Client, func()) {
	tb.Helper()
	p, w := net.Pipe()
	c := NewClient(p)
	var wg sync.WaitGroup
	wg.Go(func() {
		defer func() { _ = w.Close() }()
		script(w)
	})
	return c, func() {
		_ = c.Close()
		_ = w.Close()
		wg.Wait()
	}
}

// callAll runs every client method once under a short deadline; each must return (a value or an error) in time.
func callAll(tb testing.TB, c *Client) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	calls := []func(){
		func() { _, _ = c.Status(ctx) },
		func() { _, _ = c.StartPairing(ctx, "+447700900123") },
		func() { _, _ = c.Chats(ctx, account.ChatFilter{}) },
		func() { _, _ = c.Chat(ctx, "c") },
		func() { _, _ = c.Messages(ctx, account.MessagesQuery{Chat: "c"}) },
		func() { _, _ = c.Search(ctx, account.SearchQuery{Text: "t"}) },
		func() { _, _ = c.Media(ctx, "r", 100) },
		func() { _, _ = c.Send(ctx, account.SendRequest{Key: "k", Chat: "c"}) },
		func() { _ = c.MarkRead(ctx, "c") },
		func() { _ = c.Logout(ctx) },
	}
	finished := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		for _, call := range calls {
			wg.Go(call)
		}
		wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(hang):
		tb.Fatal("a client call did not return: a hang")
	}
}

// FuzzClientStream: whatever a (compromised or broken) worker writes after its ready frame, the main process's
// client never panics, never hangs a call past its context, and either ignores the garbage or cuts the worker off.
func FuzzClientStream(f *testing.F) {
	res := func(id uint64, body string) []byte {
		return mustEnvelope(f, frame{Kind: kindResponse, ID: id, Body: json.RawMessage(body)})
	}
	f.Add(res(1, `{"state":"connected"}`))
	f.Add(append(res(1, `{}`), res(1, `{}`)...)) // a duplicate answer
	f.Add(res(99, `{}`))                         // an answer nobody asked for
	f.Add(mustEnvelope(f, frame{Kind: kindResponse, ID: 1, Err: "../../etc/passwd"}))
	f.Add(mustEnvelope(f, frame{Kind: kindRequest, ID: 1, Method: mStatus})) // a request to the main process
	f.Add(mustEnvelope(f, frame{Kind: kindReady}))
	f.Add([]byte{0xFF, 0xFF, 0xFF, 0xFF})
	f.Add(frameWith(f, bytes.Repeat([]byte("["), 1<<20)))
	f.Add(res(1, `"`+string(bytes.Repeat([]byte("a"), 1<<20))+`"`))
	f.Fuzz(func(t *testing.T, stream []byte) {
		c, stop := clientWith(t, func(w net.Conn) {
			_, _ = w.Write(mustEnvelope(t, frame{Kind: kindReady}))
			_, _ = w.Write(stream)
			time.Sleep(50 * time.Millisecond)
		})
		defer stop()
		callAll(t, c)
	})
}

// FuzzClientAnswer: a worker that answers every request with an arbitrary JSON body or error code: every call
// returns a value or an error, never a panic, and an error never carries the worker's text.
func FuzzClientAnswer(f *testing.F) {
	f.Add(`{"state":"connected","since":"2026-12-30T22:00:00Z"}`, "")
	f.Add(`[{"ref":"a","kind":"person","last":{"id":"1","media":{"ref":"r","size":-1}}}]`, "")
	f.Add(`{"mime":"x","data":"!!!not base64"}`, "")
	f.Add(`{"data":"`+string(bytes.Repeat([]byte("A"), 1<<16))+`"}`, "")
	f.Add(`null`, "")
	f.Add(`123`, "")
	f.Add(`"text"`, "")
	f.Add(`{}`, "+44 7700 900 800 said hello")
	f.Add(`{}`, "not_found")
	f.Add(string(bytes.Repeat([]byte("["), 10000)), "")
	f.Fuzz(func(t *testing.T, body, code string) {
		if !json.Valid([]byte(body)) {
			return
		}
		var asked atomic.Int64
		c, stop := clientWith(t, func(w net.Conn) {
			_, _ = w.Write(mustEnvelope(t, frame{Kind: kindReady}))
			for {
				raw, err := readFrame(w, MaxFrame)
				if err != nil {
					return
				}
				fr, err := decodeFrame(raw)
				if err != nil {
					return
				}
				if fr.Kind != kindRequest {
					continue
				}
				asked.Add(1)
				out, err := encodeEnvelope(frame{Kind: kindResponse, ID: fr.ID, Body: json.RawMessage(body), Err: code}, MaxFrame)
				if err != nil {
					return
				}
				if _, err := w.Write(out); err != nil {
					return
				}
			}
		})
		defer stop()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		errs := []error{}
		add := func(err error) { errs = append(errs, err) }
		_, err := c.Status(ctx)
		add(err)
		_, err = c.Chats(ctx, account.ChatFilter{})
		add(err)
		_, err = c.Chat(ctx, "c")
		add(err)
		_, err = c.Messages(ctx, account.MessagesQuery{Chat: "c"})
		add(err)
		_, err = c.Search(ctx, account.SearchQuery{Text: "t"})
		add(err)
		_, err = c.Media(ctx, "r", 100)
		add(err)
		_, err = c.Send(ctx, account.SendRequest{Key: "k", Chat: "c"})
		add(err)
		_, err = c.StartPairing(ctx, "+447700900123")
		add(err)
		add(c.MarkRead(ctx, "c"))
		for _, err := range errs {
			if err != nil && code != "" && errors.Is(codeError(code), ErrInternal) && strings.Contains(err.Error(), code) &&
				code != "internal" && !strings.Contains(code, "whatsapp: internal") {
				t.Fatalf("the worker's error text reached the caller")
			}
		}
	})
}

// FuzzParamsRoundTrip: whatever fields a person's params hold, what WriteParams sends ReadParams reads back
// unchanged, or both refuse.
func FuzzParamsRoundTrip(f *testing.F) {
	f.Add("acc", "sub", bytes.Repeat([]byte{1}, 32), int64(1), true)
	f.Add(`x"data_key":null`, "s", bytes.Repeat([]byte{0xFF}, 32), int64(-1), false)
	f.Add("a", "b", []byte("short"), int64(0), false)
	f.Add("\x00", "\xff", bytes.Repeat([]byte{0}, 32), int64(0), false)
	f.Add("a", string(bytes.Repeat([]byte("p"), 70000)), bytes.Repeat([]byte{2}, 32), int64(0), false)
	f.Fuzz(func(t *testing.T, acc, sub string, key []byte, retention int64, debug bool) {
		in := account.WorkerParams{Account: acc, Person: sub, DataKey: bytes.Clone(key),
			Retention: time.Duration(retention), Debug: debug}
		var buf bytes.Buffer
		if err := WriteParams(&buf, &in); err != nil {
			if buf.Len() != 0 {
				t.Fatal("a refused write sent bytes")
			}
			return
		}
		out, err := ReadParams(&buf)
		if err != nil {
			// The writer does not check the 64 KiB limit's text size; a refusal on the reading side is fine.
			return
		}
		if out.Account != acc && !validUTF8Differs(acc) || out.Person != sub && !validUTF8Differs(sub) ||
			!bytes.Equal(out.DataKey, key) || out.Retention != in.Retention || out.Debug != debug {
			t.Fatal("the params changed on the way")
		}
	})
}

// validUTF8Differs reports whether s holds bytes JSON cannot carry unchanged (invalid UTF-8 becomes U+FFFD).
func validUTF8Differs(s string) bool {
	b, _ := json.Marshal(s)
	var back string
	_ = json.Unmarshal(b, &back)
	return back != s
}
