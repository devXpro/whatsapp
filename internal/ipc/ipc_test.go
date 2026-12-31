package ipc

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/preview"
)

// fakeAccount answers fixed values; hooks replace single methods.
type fakeAccount struct {
	status   func(ctx context.Context) (account.Status, error)
	media    func(ctx context.Context, ref string, maxBytes int64) (account.Media, error)
	messages func(ctx context.Context, q account.MessagesQuery) ([]account.Message, error)
	preview  func(ctx context.Context, ref string, maxSide int) (account.Media, error)
	logouts  atomic.Int32
}

var t0 = time.Date(2026, 12, 30, 22, 0, 0, 0, time.UTC)

func (f *fakeAccount) Status(ctx context.Context) (account.Status, error) {
	if f.status != nil {
		return f.status(ctx)
	}
	return account.Status{State: account.StateConnected, Since: t0, PairedAt: t0.Add(-time.Hour), Syncing: true}, nil
}

func (f *fakeAccount) StartPairing(_ context.Context, phone string) (account.Pairing, error) {
	if phone != "+447700900123" {
		return account.Pairing{}, account.ErrInvalidPhone
	}
	return account.Pairing{Code: "ABCD-EFGH", Expires: t0.Add(3 * time.Minute)}, nil
}

func (f *fakeAccount) Chats(_ context.Context, fl account.ChatFilter) ([]account.Chat, error) {
	return []account.Chat{{Ref: "1@s.whatsapp.net", Kind: account.KindPerson, Name: fl.Name, Unread: fl.Limit,
		Sendable: true, Last: &account.Message{ID: "m1", Text: "hi"}}}, nil
}

func (f *fakeAccount) Chat(_ context.Context, ref string) (account.Chat, error) {
	if ref == "missing" {
		return account.Chat{}, account.ErrNotFound
	}
	return account.Chat{Ref: ref, Kind: account.KindGroup, Member: true}, nil
}

func (f *fakeAccount) Messages(ctx context.Context, q account.MessagesQuery) ([]account.Message, error) {
	if f.messages != nil {
		return f.messages(ctx, q)
	}
	return []account.Message{{ID: "m1", Chat: q.Chat, Time: q.Before, Media: &account.MediaInfo{Ref: "r", Size: 5}}}, nil
}

func (f *fakeAccount) Search(_ context.Context, q account.SearchQuery) ([]account.Message, error) {
	return []account.Message{{ID: q.Text, Chat: q.Chat}}, nil
}

func (f *fakeAccount) Media(ctx context.Context, ref string, maxBytes int64) (account.Media, error) {
	if f.media != nil {
		return f.media(ctx, ref, maxBytes)
	}
	return account.Media{Mime: "image/jpeg", FileName: ref, Data: []byte{0, 1, 2, 255}}, nil
}

func (f *fakeAccount) Preview(ctx context.Context, ref string, maxSide int) (account.Media, error) {
	if f.preview != nil {
		return f.preview(ctx, ref, maxSide)
	}
	return account.Media{Mime: "image/jpeg", FileName: ref, Data: []byte(strconv.Itoa(maxSide))}, nil
}

func (f *fakeAccount) ProbeURL(_ context.Context, url string) (account.URLInfo, error) {
	if url == "changed" {
		return account.URLInfo{}, &account.Error{Code: "url_changed"}
	}
	return account.URLInfo{Size: int64(len(url)), Mime: "text/plain", SHA256: "ab", Image: true}, nil
}

func (f *fakeAccount) Send(_ context.Context, r account.SendRequest) (account.Sent, error) {
	return account.Sent{ID: r.Key + "/" + r.Chat + "/" + r.Text + "/" + r.ReplyTo, Time: t0}, nil
}

func (f *fakeAccount) MarkRead(_ context.Context, ref string) error {
	if ref == "nope" {
		return account.ErrNotAllowed
	}
	return nil
}

func (f *fakeAccount) Logout(context.Context) error {
	f.logouts.Add(1)
	return nil
}

// serve connects a client to a served fake over a pipe.
func serve(t *testing.T, a account.Account, onPanic func(string)) (*Client, <-chan error) {
	t.Helper()
	p, w := net.Pipe()
	errc := make(chan error, 1)
	go func() { errc <- Serve(context.Background(), w, a, onPanic) }()
	c := NewClient(p)
	t.Cleanup(func() { _ = c.Close() })
	return c, errc
}

func TestRoundTrip(t *testing.T) {
	f := &fakeAccount{}
	c, _ := serve(t, f, nil)
	ctx := context.Background()

	st, err := c.Status(ctx)
	require.NoError(t, err)
	assert.Equal(t, account.StateConnected, st.State)
	assert.True(t, st.Since.Equal(t0))
	assert.True(t, st.Syncing)

	pr, err := c.StartPairing(ctx, "+447700900123")
	require.NoError(t, err)
	assert.Equal(t, "ABCD-EFGH", pr.Code)

	chats, err := c.Chats(ctx, account.ChatFilter{Name: "Mama", Limit: 7})
	require.NoError(t, err)
	require.Len(t, chats, 1)
	assert.Equal(t, "Mama", chats[0].Name)
	assert.Equal(t, 7, chats[0].Unread)
	assert.Equal(t, "hi", chats[0].Last.Text)

	ch, err := c.Chat(ctx, "g@g.us")
	require.NoError(t, err)
	assert.Equal(t, account.Chat{Ref: "g@g.us", Kind: account.KindGroup, Member: true}, ch)

	ms, err := c.Messages(ctx, account.MessagesQuery{Chat: "x", Before: t0})
	require.NoError(t, err)
	require.Len(t, ms, 1)
	assert.Equal(t, "x", ms[0].Chat)
	assert.Equal(t, int64(5), ms[0].Media.Size)

	ms, err = c.Search(ctx, account.SearchQuery{Text: "q", Chat: "y"})
	require.NoError(t, err)
	assert.Equal(t, []account.Message{{ID: "q", Chat: "y"}}, ms)

	md, err := c.Media(ctx, "file.jpg", 100)
	require.NoError(t, err)
	assert.Equal(t, account.Media{Mime: "image/jpeg", FileName: "file.jpg", Data: []byte{0, 1, 2, 255}}, md)

	sent, err := c.Send(ctx, account.SendRequest{Key: "k", Chat: "c", Text: "t", ReplyTo: "r"})
	require.NoError(t, err)
	assert.Equal(t, "k/c/t/r", sent.ID)

	require.NoError(t, c.MarkRead(ctx, "c"))
	require.NoError(t, c.Logout(ctx))
	assert.Equal(t, int32(1), f.logouts.Load())
}

func TestErrorCodes(t *testing.T) {
	ctx := context.Background()
	for _, want := range []error{
		account.ErrNotPaired, account.ErrAlreadyPaired, account.ErrLoggedOut, account.ErrBanned,
		account.ErrOutdated, account.ErrNotFound, account.ErrNotAllowed, account.ErrTooLarge,
		account.ErrInvalidPhone, account.ErrRateLimited, account.ErrUnavailable, ErrInternal,
		context.Canceled, context.DeadlineExceeded,
	} {
		f := &fakeAccount{status: func(context.Context) (account.Status, error) {
			return account.Status{}, fmt.Errorf("wrapped: %w", want)
		}}
		c, _ := serve(t, f, nil)
		_, err := c.Status(ctx)
		require.ErrorIs(t, err, want)
	}

	// Errors with text never cross: not the text, not an unknown code.
	const private = "+44 7700 900 800 said hello"
	for _, e := range []error{errors.New(private), &account.Error{Code: private}} {
		f := &fakeAccount{status: func(context.Context) (account.Status, error) { return account.Status{}, e }}
		c, _ := serve(t, f, nil)
		_, err := c.Status(ctx)
		require.ErrorIs(t, err, ErrInternal)
		assert.NotContains(t, err.Error(), "600")
	}
	assert.Equal(t, ErrInternal, codeError("+44 7700"))

	c, _ := serve(t, &fakeAccount{}, nil)
	_, err := c.StartPairing(ctx, "bad")
	require.ErrorIs(t, err, account.ErrInvalidPhone)
	_, err = c.Chat(ctx, "missing")
	require.ErrorIs(t, err, account.ErrNotFound)
	require.ErrorIs(t, c.MarkRead(ctx, "nope"), account.ErrNotAllowed)
}

func TestConcurrentCalls(t *testing.T) {
	f := &fakeAccount{messages: func(_ context.Context, q account.MessagesQuery) ([]account.Message, error) {
		time.Sleep(time.Duration(q.Limit%7) * time.Millisecond)
		return []account.Message{{ID: q.Chat}}, nil
	}}
	c, _ := serve(t, f, nil)
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Go(func() {
			chat := fmt.Sprintf("chat-%d", i)
			ms, err := c.Messages(context.Background(), account.MessagesQuery{Chat: chat, Limit: i})
			assert.NoError(t, err)
			assert.Equal(t, []account.Message{{ID: chat}}, ms)
		})
	}
	wg.Wait()
}

func TestCancellation(t *testing.T) {
	seen := make(chan error, 1)
	f := &fakeAccount{status: func(ctx context.Context) (account.Status, error) {
		<-ctx.Done()
		seen <- ctx.Err()
		return account.Status{}, ctx.Err()
	}}
	c, _ := serve(t, f, nil)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	_, err := c.Status(ctx)
	require.ErrorIs(t, err, context.Canceled)
	select {
	case e := <-seen:
		require.ErrorIs(t, e, context.Canceled, "the cancel frame reaches the worker")
	case <-time.After(5 * time.Second):
		t.Fatal("the worker's request was not canceled")
	}
	// The client still works afterwards.
	_, err = c.Chat(context.Background(), "x")
	require.NoError(t, err)

	// A canceled context fails before anything is sent.
	_, err = c.Chat(ctx, "x")
	require.ErrorIs(t, err, context.Canceled)
}

func TestDeadlineCrosses(t *testing.T) {
	got := make(chan time.Time, 1)
	f := &fakeAccount{status: func(ctx context.Context) (account.Status, error) {
		dl, _ := ctx.Deadline()
		got <- dl
		<-ctx.Done()
		return account.Status{}, ctx.Err()
	}}
	c, _ := serve(t, f, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	want, _ := ctx.Deadline()
	_, err := c.Status(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.True(t, (<-got).Equal(want))
}

func TestSocketGone(t *testing.T) {
	block := make(chan struct{})
	f := &fakeAccount{status: func(context.Context) (account.Status, error) {
		<-block
		return account.Status{}, nil
	}}
	defer close(block)
	c, errc := serve(t, f, nil)
	res := make(chan error, 1)
	go func() { _, err := c.Status(context.Background()); res <- err }()
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, c.Close())
	require.ErrorIs(t, <-res, account.ErrUnavailable, "a pending call ends with the socket")
	start := time.Now()
	_, err := c.Chat(context.Background(), "x")
	require.ErrorIs(t, err, account.ErrUnavailable)
	assert.Less(t, time.Since(start), time.Second)
	select {
	case err := <-errc:
		require.NoError(t, err, "a closed socket ends Serve cleanly")
	case <-time.After(handlerGrace + 5*time.Second):
		t.Fatal("Serve did not return")
	}
}

func TestCallsWaitForReady(t *testing.T) {
	p, w := net.Pipe()
	c := NewClient(p)
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := c.Status(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded, "no ready frame yet")
	go func() { _ = Serve(context.Background(), w, &fakeAccount{}, nil) }()
	<-c.Ready()
	_, err = c.Status(context.Background())
	require.NoError(t, err)
}

func TestPanicIsContained(t *testing.T) {
	var method atomic.Value
	f := &fakeAccount{status: func(context.Context) (account.Status, error) { panic("secret +447700900800") }}
	c, _ := serve(t, f, func(m string) { method.Store(m) })
	_, err := c.Status(context.Background())
	require.ErrorIs(t, err, ErrInternal)
	assert.Equal(t, "status", method.Load())
	_, err = c.Chat(context.Background(), "x")
	require.NoError(t, err, "the worker goes on")
	assert.Equal(t, "unknown", safeMethod("+447700900800"))
}

func TestMediaLimits(t *testing.T) {
	var asked atomic.Int64
	f := &fakeAccount{media: func(_ context.Context, ref string, maxBytes int64) (account.Media, error) {
		asked.Store(maxBytes)
		switch ref {
		case "huge":
			return account.Media{Data: make([]byte, MaxFrame)}, nil
		case "ignores-limit":
			return account.Media{Data: make([]byte, maxBytes+1), Mime: "image/png"}, nil
		case "at-limit":
			return account.Media{Data: make([]byte, maxBytes)}, nil
		}
		return account.Media{Data: make([]byte, MaxMedia)}, nil
	}}
	c, _ := serve(t, f, nil)
	m, err := c.Media(context.Background(), "max", 1<<40)
	require.NoError(t, err)
	assert.Len(t, m.Data, MaxMedia, "a MaxMedia item fits a frame")
	assert.Equal(t, int64(MaxMedia), asked.Load(), "the client lowers maxBytes")
	_, err = c.Media(context.Background(), "huge", 1<<40)
	require.ErrorIs(t, err, account.ErrTooLarge, "an answer over the frame limit")
	// A worker that answers more than it was asked for is refused, not passed on.
	m, err = c.Media(context.Background(), "ignores-limit", 100)
	require.ErrorIs(t, err, account.ErrTooLarge, "an answer over maxBytes")
	assert.Empty(t, m.Data)
	assert.Empty(t, m.Mime)
	m, err = c.Media(context.Background(), "at-limit", 100)
	require.NoError(t, err)
	assert.Len(t, m.Data, 100, "exactly maxBytes is fine")
}

// TestPreviewAndProbe: both methods cross the socket; a preview larger than preview.MaxImage is refused; the
// url_changed refusal keeps its code.
func TestPreviewAndProbe(t *testing.T) {
	ctx := context.Background()
	f := &fakeAccount{}
	c, _ := serve(t, f, nil)
	md, err := c.Preview(ctx, "pic", 800)
	require.NoError(t, err)
	assert.Equal(t, account.Media{Mime: "image/jpeg", FileName: "pic", Data: []byte("800")}, md)
	u, err := c.ProbeURL(ctx, "https://x.example/a")
	require.NoError(t, err)
	assert.Equal(t, account.URLInfo{Size: 19, Mime: "text/plain", SHA256: "ab", Image: true}, u)
	_, err = c.ProbeURL(ctx, "changed")
	require.ErrorIs(t, err, ErrURLChanged)
	require.NotErrorIs(t, err, ErrInternal)

	f2 := &fakeAccount{preview: func(context.Context, string, int) (account.Media, error) {
		return account.Media{Data: make([]byte, preview.MaxImage+1)}, nil
	}}
	c2, _ := serve(t, f2, nil)
	_, err = c2.Preview(ctx, "big", 800)
	require.ErrorIs(t, err, account.ErrTooLarge)
}

// TestHTMLCharactersAreNotEscaped: <, > and & cross as one byte each, not as \u003c: 12 MiB of them fit the 16 MiB
// frame (escaped they would take 72 MiB and the answer would be refused as too large).
func TestHTMLCharactersAreNotEscaped(t *testing.T) {
	text := strings.Repeat("<&>", 4<<20)
	c, _ := serve(t, &fakeAccount{messages: func(context.Context, account.MessagesQuery) ([]account.Message, error) {
		return []account.Message{{ID: "m1", Text: text}}, nil
	}}, nil)
	got, err := c.Messages(context.Background(), account.MessagesQuery{Chat: "c"})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, text, got[0].Text)
	b, err := marshal(map[string]string{"t": "<&>"})
	require.NoError(t, err)
	assert.Equal(t, `{"t":"<&>"}`, string(b))
}

func TestReadFrameLimits(t *testing.T) {
	hdr := func(n uint32) []byte { return binary.BigEndian.AppendUint32(nil, n) }
	_, err := readFrame(bytes.NewReader(hdr(MaxFrame+1)), MaxFrame)
	require.ErrorIs(t, err, ErrFrameTooLarge)
	_, err = readFrame(bytes.NewReader(hdr(^uint32(0))), MaxFrame)
	require.ErrorIs(t, err, ErrFrameTooLarge)
	_, err = readFrame(bytes.NewReader(hdr(0)), MaxFrame)
	require.ErrorIs(t, err, errEmptyFrame)
	_, err = readFrame(bytes.NewReader(append(hdr(10), 1, 2)), MaxFrame)
	require.Error(t, err, "a short body")
	_, err = readFrame(bytes.NewReader([]byte{0, 0}), MaxFrame)
	require.Error(t, err, "a short header")
	b, err := readFrame(bytes.NewReader(append(hdr(2), 'h', 'i')), MaxFrame)
	require.NoError(t, err)
	assert.Equal(t, "hi", string(b))

	_, err = encodeFrame(make([]byte, MaxFrame+1))
	require.ErrorIs(t, err, ErrFrameTooLarge)
	_, err = encodeFrame(nil)
	require.ErrorIs(t, err, errEmptyFrame)

	_, err = decodeFrame([]byte(`{"k":"+447700900800"}`))
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "600")
	_, err = decodeFrame([]byte(`not json +447700900800`))
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "600")
}

func TestOversizedFrameBreaksTheSocket(t *testing.T) {
	p, w := net.Pipe()
	errc := make(chan error, 1)
	go func() { errc <- Serve(context.Background(), w, &fakeAccount{}, nil) }()
	buf := make([]byte, 1024)
	_, err := p.Read(buf) // the ready frame
	require.NoError(t, err)
	_, err = p.Write(binary.BigEndian.AppendUint32(nil, MaxFrame+1))
	require.NoError(t, err)
	require.Error(t, <-errc)
	_ = p.Close()

	// A client cuts off a worker that sends a too-large frame too.
	p, w = net.Pipe()
	c := NewClient(p)
	go func() { _, _ = w.Write(binary.BigEndian.AppendUint32(nil, MaxFrame+1)) }()
	select {
	case <-c.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the client kept a broken socket")
	}
	_ = w.Close()
}

func TestUnknownMethodAndBadBody(t *testing.T) {
	p, w := net.Pipe()
	go func() { _ = Serve(context.Background(), w, &fakeAccount{}, nil) }()
	defer func() { _ = p.Close() }()
	_, err := readFrame(p, MaxFrame) // ready
	require.NoError(t, err)
	for _, f := range []frame{
		{Kind: kindRequest, ID: 1, Method: "exec"},
		{Kind: kindRequest, ID: 2, Method: mChat, Body: []byte(`[1,2]`)},
	} {
		b, err := encodeEnvelope(f)
		require.NoError(t, err)
		_, err = p.Write(b)
		require.NoError(t, err)
		raw, err := readFrame(p, MaxFrame)
		require.NoError(t, err)
		r, err := decodeFrame(raw)
		require.NoError(t, err)
		assert.Equal(t, f.ID, r.ID)
		assert.Equal(t, "internal", r.Err)
	}
}

func TestParams(t *testing.T) {
	key := bytes.Repeat([]byte{0xA7}, 32)
	p := account.WorkerParams{Account: "acc_a", Person: "per_1", DataKey: bytes.Clone(key),
		DBURLFile: "/run/secrets/db", DBName: "whatsapp", Retention: 180 * 24 * time.Hour}
	var buf bytes.Buffer
	require.NoError(t, WriteParams(&buf, &p))
	assert.Equal(t, make([]byte, 32), p.DataKey, "the parent's copy is zeroed")
	assert.Contains(t, buf.String(), base64.StdEncoding.EncodeToString(key))

	got, err := ReadParams(&buf)
	require.NoError(t, err)
	assert.Equal(t, key, got.DataKey)
	assert.Equal(t, "acc_a", got.Account)
	assert.Equal(t, "per_1", got.Person)
	assert.Equal(t, "/run/secrets/db", got.DBURLFile)
	assert.Equal(t, "whatsapp", got.DBName)
	assert.Equal(t, 180*24*time.Hour, got.Retention)

	// A field whose text looks like the key's slot does not confuse the encoder.
	p = account.WorkerParams{Account: `x"data_key":null`, Person: "p", DataKey: bytes.Clone(key)}
	buf.Reset()
	require.NoError(t, WriteParams(&buf, &p))
	got, err = ReadParams(&buf)
	require.NoError(t, err)
	assert.Equal(t, `x"data_key":null`, got.Account)
	assert.Equal(t, key, got.DataKey)

	for _, bad := range []account.WorkerParams{
		{Account: "a", Person: "p", DataKey: []byte("short")},
		{Person: "p", DataKey: bytes.Clone(key)},
		{Account: "a", DataKey: bytes.Clone(key)},
	} {
		buf.Reset()
		err := WriteParams(&buf, &bad)
		require.Error(t, err)
		assert.Zero(t, buf.Len())
	}

	for _, raw := range []string{`{"acc":"a","sub":"p","data_key":"c2hvcnQ="}`, `{"acc":`, `[]`} {
		buf.Reset()
		buf.Write(frameHeader(len(raw)))
		buf.WriteString(raw)
		_, err := ReadParams(&buf)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "c2hvcnQ")
	}
	buf.Reset()
	buf.Write(binary.BigEndian.AppendUint32(nil, maxParams+1))
	_, err = ReadParams(&buf)
	require.Error(t, err)
}

func FuzzDecode(f *testing.F) {
	for _, s := range []string{
		`{"k":"req","id":1,"m":"status","b":{}}`, `{"k":"res","id":1,"e":"not_found"}`, `{"k":"ready"}`,
		`{"k":"cancel","id":7}`, `{"k":"res","id":2,"b":{"state":"connected"}}`, ``, `{`,
	} {
		f.Add(frameHeader(len(s)), []byte(s))
	}
	f.Fuzz(func(t *testing.T, hdr, body []byte) {
		raw, err := readFrame(bytes.NewReader(append(hdr, body...)), 1<<16)
		if err != nil {
			return
		}
		if len(raw) > 1<<16 {
			t.Fatalf("a frame over the limit: %d", len(raw))
		}
		fr, err := decodeFrame(raw)
		if err != nil {
			if strings.Contains(err.Error(), string(raw)) && len(raw) > 3 {
				t.Fatal("an error echoes the frame")
			}
			return
		}
		_ = codeError(fr.Err)
	})
}

func FuzzReadParams(f *testing.F) {
	for _, s := range []string{
		`{"acc":"a","sub":"p","data_key":"p6enp6enp6enp6enp6enp6enp6enp6enp6enp6enp6c="}`, `{"acc":"a"}`, `null`,
	} {
		f.Add(append(frameHeader(len(s)), s...))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		p, err := ReadParams(bytes.NewReader(raw))
		if err == nil && (len(p.DataKey) != 32 || p.Account == "" || p.Person == "") {
			t.Fatal("invalid params accepted")
		}
	})
}

func frameHeader(n int) []byte {
	return binary.BigEndian.AppendUint32(nil, uint32(n)) //nolint:gosec // G115: test sizes are small
}
