package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/netguard"
)

// sendHarness is online, with a person chat (alice, with history), a group the person is in and one it left,
// and a person chat without any message (carol).
func sendHarness(t *testing.T, opts ...opt) (*harness, *fakeClient) {
	t.Helper()
	h := newHarness(t, true, opts...)
	f := h.fake()
	f.mu.Lock()
	f.groups = []*types.GroupInfo{{JID: group}}
	f.loggedIn = true
	f.mu.Unlock()
	f.emit(&events.Connected{})
	eventually(t, func() bool { return h.status().State == account.StateConnected })
	ctx := context.Background()
	f.emit(evt(alice, alice, "A1", false, time.Now().Add(-time.Hour), text("hi there")))
	f.emit(evt(group, bob, "G1", false, time.Now().Add(-time.Hour), text("group hi")))
	f.emit(&events.JoinedGroup{GroupInfo: types.GroupInfo{JID: group}})
	left := types.NewJID("120363000000000009", types.GroupServer)
	_ = h.ms.PutChat(ctx, msgstore.Chat{JID: left.String(), Kind: account.KindGroup, HasHistory: true})
	_ = h.ms.PutChat(ctx, msgstore.Chat{JID: "447700900888@s.whatsapp.net", Kind: account.KindPerson})
	return h, f
}

func TestSendRules(t *testing.T) {
	h, f := sendHarness(t)
	ctx := context.Background()
	for name, tc := range map[string]struct {
		req  account.SendRequest
		want error
	}{
		"no key":           {account.SendRequest{Chat: alice.String(), Text: "x"}, account.ErrNotAllowed},
		"no text":          {account.SendRequest{Key: "k0", Chat: alice.String(), Text: "  "}, account.ErrNotAllowed},
		"too long":         {account.SendRequest{Key: "k0", Chat: alice.String(), Text: strings.Repeat("x", maxTextBytes+1)}, account.ErrTooLarge},
		"unknown chat":     {account.SendRequest{Key: "k1", Chat: "48111@s.whatsapp.net", Text: "x"}, account.ErrNotFound},
		"no history":       {account.SendRequest{Key: "k2", Chat: "447700900888@s.whatsapp.net", Text: "x"}, account.ErrNotAllowed},
		"left group":       {account.SendRequest{Key: "k3", Chat: "120363000000000009@g.us", Text: "x"}, account.ErrNotAllowed},
		"unknown reply":    {account.SendRequest{Key: "k4", Chat: alice.String(), Text: "x", ReplyTo: "nope"}, account.ErrNotFound},
		"two sources":      {account.SendRequest{Key: "k5", Chat: alice.String(), Attach: &account.Attachment{Kind: account.AttachImage, Data: []byte("x"), URL: "https://a"}}, account.ErrNotAllowed},
		"no source":        {account.SendRequest{Key: "k6", Chat: alice.String(), Attach: &account.Attachment{Kind: account.AttachImage}}, account.ErrNotAllowed},
		"bad kind":         {account.SendRequest{Key: "k7", Chat: alice.String(), Attach: &account.Attachment{Kind: "video", Data: []byte("x")}}, account.ErrNotAllowed},
		"inline too large": {account.SendRequest{Key: "k8", Chat: alice.String(), Attach: &account.Attachment{Kind: account.AttachDocument, Data: make([]byte, account.MaxAttachInline+1)}}, account.ErrTooLarge},
	} {
		if _, err := h.a.Send(ctx, tc.req); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", name, err, tc.want)
		}
	}
	if len(f.sent) != 0 {
		t.Fatalf("sent %d", len(f.sent))
	}

	// A person chat with history and a group the person is in are sendable.
	s1, err := h.a.Send(ctx, account.SendRequest{Key: "d1", Chat: alice.String(), Text: "hello", ReplyTo: "A1"})
	if err != nil || s1.ID == "" {
		t.Fatalf("send: %v", err)
	}
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "d2", Chat: group.String(), Text: "to group"}); err != nil {
		t.Fatalf("group send: %v", err)
	}
	if len(f.sent) != 2 || f.sent[0].to != alice || f.sent[0].id != s1.ID {
		t.Fatalf("sent %+v", f.sent)
	}
	ext := f.sent[0].msg.GetExtendedTextMessage()
	if ext.GetText() != "hello" || ext.GetContextInfo().GetStanzaID() != "A1" || ext.GetContextInfo().GetParticipant() != alice.String() ||
		ext.GetContextInfo().GetQuotedMessage().GetConversation() != "hi there" {
		t.Errorf("reply context: %+v", ext)
	}
	if f.sent[1].msg.GetConversation() != "to group" {
		t.Errorf("plain text: %+v", f.sent[1].msg)
	}
	// The own message is stored, the chat reads.
	if r, err := h.ms.GetMessage(ctx, alice.String(), s1.ID); err != nil || !r.Msg.FromMe || r.Msg.Text != "hello" || r.Msg.Ack != "sent" {
		t.Errorf("own message: %+v %v", r.Msg, err)
	}

	// Idempotent: the same key answers the first result and sends nothing; another chat under it is refused.
	again, err := h.a.Send(ctx, account.SendRequest{Key: "d1", Chat: alice.String(), Text: "hello", ReplyTo: "A1"})
	if err != nil || again.ID != s1.ID || len(f.sent) != 2 {
		t.Errorf("again: %+v %v (%d sends)", again, err, len(f.sent))
	}
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "d1", Chat: group.String(), Text: "hello"}); !errors.Is(err, account.ErrNotAllowed) {
		t.Errorf("key reused for another chat: %v", err)
	}
}

func TestSendRetryAndRateLimit(t *testing.T) {
	h, f := sendHarness(t)
	ctx := context.Background()
	f.mu.Lock()
	f.sendErr = fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 463)
	f.mu.Unlock()
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "r1", Chat: alice.String(), Text: "x"}); !errors.Is(err, account.ErrRateLimited) {
		t.Fatalf("463: %v", err)
	}
	f.mu.Lock()
	f.sendErr = errBoom
	f.mu.Unlock()
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "r1", Chat: alice.String(), Text: "x"}); !errors.Is(err, account.ErrUnavailable) {
		t.Fatalf("other failure: %v", err)
	}
	f.mu.Lock()
	f.sendErr = nil
	f.mu.Unlock()
	s, err := h.a.Send(ctx, account.SendRequest{Key: "r1", Chat: alice.String(), Text: "x"})
	if err != nil {
		t.Fatal(err)
	}
	// Every attempt of one key used one message id, so WhatsApp delivers it once.
	if len(f.sent) != 3 || f.sent[0].id != f.sent[2].id || f.sent[2].id != s.ID {
		t.Errorf("ids: %+v", f.sent)
	}

	f.emit(&events.NotifyAccountReachoutTimelock{IsActive: true})
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "r2", Chat: alice.String(), Text: "x"}); !errors.Is(err, account.ErrRateLimited) {
		t.Errorf("timelock: %v", err)
	}
	f.emit(&events.NotifyAccountReachoutTimelock{IsActive: false})
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "r2", Chat: alice.String(), Text: "x"}); err != nil {
		t.Errorf("after timelock: %v", err)
	}
	for _, err := range []error{whatsmeow.ErrIQRateOverLimit, fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 429)} {
		if !errors.Is(sendErr(err), account.ErrRateLimited) {
			t.Errorf("%v not rate limited", err)
		}
	}
	if !errors.Is(sendErr(fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 500)), account.ErrUnavailable) {
		t.Error("500")
	}
}

func pngBytes(t *testing.T) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewRGBA(image.Rect(0, 0, 3, 2))); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

type oneResolver struct{}

func (oneResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
}

// fetchTo returns a public-only fetch client whose connections go to srv (the names resolve to a public address).
func fetchTo(srv *httptest.Server) func(*Deps) {
	target := srv.Listener.Addr().String()
	return func(d *Deps) {
		d.Fetch = netguard.PublicClient(&netguard.Dialer{Resolver: oneResolver{},
			DialContext: func(ctx context.Context, n, _ string) (net.Conn, error) {
				var dl net.Dialer
				return dl.DialContext(ctx, n, target)
			}}, 5*time.Second)
	}
}

// sumOf is the hex SHA-256 a draft pins a link's bytes with.
func sumOf(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestSendAttachments(t *testing.T) {
	img := pngBytes(t)
	var changes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pic":
			_, _ = w.Write(img)
		case "/changes":
			_, _ = fmt.Fprintf(w, "version %d", changes.Add(1))
		case "/lies":
			w.Header().Set("Content-Type", "image/png")
			_, _ = io.WriteString(w, "%PDF-1.4 not a png")
		case "/big":
			_, _ = w.Write(make([]byte, 5000))
		case "/big-chunked":
			w.Header().Set("Transfer-Encoding", "chunked")
			for range 10 {
				_, _ = w.Write(make([]byte, 1000))
				w.(http.Flusher).Flush()
			}
		case "/private":
			http.Redirect(w, r, "http://192.168.1.1/x", http.StatusFound)
		case "/gone":
			http.NotFound(w, r)
		case "/doc":
			w.Header().Set("Content-Type", "application/pdf")
			_, _ = io.WriteString(w, "%PDF-1.4 fake")
		}
	}))
	defer srv.Close()
	h, f := sendHarness(t, withFetch(fetchTo(srv)), withLimits(Limits{AttachURL: 4096, SyncIdle: time.Hour}))
	ctx := context.Background()

	// Inline image: uploaded as an image with the text as caption and the reply context.
	s, err := h.a.Send(ctx, account.SendRequest{Key: "a1", Chat: alice.String(), Text: "look", ReplyTo: "A1",
		Attach: &account.Attachment{Kind: account.AttachImage, Data: img}})
	if err != nil {
		t.Fatal(err)
	}
	im := f.sent[0].msg.GetImageMessage()
	if im == nil || im.GetCaption() != "look" || im.GetMimetype() != "image/png" || im.GetDirectPath() != "/v/uploaded" ||
		im.GetWidth() != 3 || im.GetHeight() != 2 || im.GetContextInfo().GetStanzaID() != "A1" || f.uploadTypes[0] != whatsmeow.MediaImage {
		t.Fatalf("image: %+v", im)
	}
	r, _ := h.ms.GetMessage(ctx, alice.String(), s.ID)
	if r.Msg.Kind != account.MsgImage || r.Keys == nil || r.Msg.Media == nil || r.Msg.Media.Ref != alice.String()+"/"+s.ID {
		t.Fatalf("stored own image: %+v", r)
	}

	// An "image" that is not one goes as a document, with the declared type and a file name.
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "a2", Chat: alice.String(),
		Attach: &account.Attachment{Kind: account.AttachImage, Data: []byte("plain notes"), FileName: "notes.txt", Mime: "text/plain"}}); err != nil {
		t.Fatal(err)
	}
	dm := f.sent[1].msg.GetDocumentMessage()
	if dm == nil || dm.GetFileName() != "notes.txt" || dm.GetMimetype() != "text/plain" || dm.Caption != nil || f.uploadTypes[1] != whatsmeow.MediaDocument {
		t.Fatalf("document: %+v", dm)
	}

	// A link, fetched through the public-only client, pinned to the bytes its draft showed.
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "a3", Chat: group.String(),
		Attach: &account.Attachment{Kind: account.AttachImage, URL: "http://pics.example.com/pic", SHA256: sumOf(img)}}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(f.uploads[2], img) || f.sent[2].msg.GetImageMessage() == nil {
		t.Fatal("fetched image not sent as an image")
	}
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "a4", Chat: group.String(),
		Attach: &account.Attachment{Kind: account.AttachDocument, URL: "http://files.example.com/doc",
			SHA256: sumOf([]byte("%PDF-1.4 fake"))}}); err != nil {
		t.Fatal(err)
	}
	if got := f.sent[3].msg.GetDocumentMessage().GetMimetype(); got != "application/pdf" {
		t.Errorf("fetched document type %q", got)
	}

	// The bytes at send time differ from the draft's: refused with its own code (a refusal like ErrNotAllowed);
	// a link without its pin is refused before it is fetched.
	_, err = h.a.Send(ctx, account.SendRequest{Key: "c1", Chat: group.String(),
		Attach: &account.Attachment{Kind: account.AttachDocument, URL: "http://x.example.com/changes",
			SHA256: sumOf([]byte("version 0"))}})
	var ae *account.Error
	if !errors.As(err, &ae) || ae.Code != "url_changed" {
		t.Errorf("a changed link: %v", err)
	}
	for _, pin := range []string{"", "abc", strings.Repeat("zz", 32), sumOf(img)[:62]} {
		before := changes.Load()
		if _, err := h.a.Send(ctx, account.SendRequest{Key: "c2" + pin, Chat: group.String(),
			Attach: &account.Attachment{Kind: account.AttachDocument, URL: "http://x.example.com/changes", SHA256: pin}}); !errors.Is(err, account.ErrNotAllowed) {
			t.Errorf("pin %q: %v", pin, err)
		}
		if changes.Load() != before {
			t.Errorf("pin %q: the link was fetched", pin)
		}
	}
	// The server's Content-Type is not the type that goes out: the bytes are.
	lies := []byte("%PDF-1.4 not a png")
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "c3", Chat: group.String(),
		Attach: &account.Attachment{Kind: account.AttachDocument, URL: "http://x.example.com/lies", SHA256: sumOf(lies)}}); err != nil {
		t.Fatal(err)
	}
	if got := f.sent[4].msg.GetDocumentMessage().GetMimetype(); got != "application/pdf" {
		t.Errorf("a link's type %q, not by its bytes", got)
	}

	// Refused links: a private address after a redirect, oversized bodies (declared and not), 404, other schemes.
	for path, want := range map[string]error{
		"http://x.example.com/private":     account.ErrNotAllowed,
		"http://x.example.com/big":         account.ErrTooLarge,
		"http://x.example.com/big-chunked": account.ErrTooLarge,
		"http://x.example.com/gone":        account.ErrNotFound,
		"ftp://x.example.com/file":         account.ErrNotAllowed,
		"file:///etc/passwd":               account.ErrNotAllowed,
	} {
		if _, err := h.a.Send(ctx, account.SendRequest{Key: "bad" + path, Chat: alice.String(),
			Attach: &account.Attachment{Kind: account.AttachDocument, URL: path, SHA256: sumOf(nil)}}); !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", path, err, want)
		}
	}
	if len(f.sent) != 5 {
		t.Errorf("refused links were sent: %d", len(f.sent))
	}

	// Stored media is downloaded (capped) and uploaded again, as the same type or another, without a forwarded flag:
	// its stored direct path may have expired.
	ups := len(f.uploads)
	f.mu.Lock()
	f.downloads[r.Keys.DirectPath] = img
	dls := f.dlCalls
	f.mu.Unlock()
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "a5", Chat: group.String(), Text: "again",
		Attach: &account.Attachment{Kind: account.AttachImage, MediaRef: r.Msg.Media.Ref}}); err != nil {
		t.Fatal(err)
	}
	re := f.sent[5].msg.GetImageMessage()
	f.mu.Lock()
	downloaded := f.dlCalls - dls
	f.mu.Unlock()
	if len(f.uploads) != ups+1 || downloaded != 1 || re.GetContextInfo().GetIsForwarded() || re.GetCaption() != "again" {
		t.Errorf("re-send: %d uploads, %+v", len(f.uploads)-ups, re)
	}
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "a6", Chat: group.String(),
		Attach: &account.Attachment{Kind: account.AttachDocument, MediaRef: r.Msg.Media.Ref}}); err != nil {
		t.Fatal(err)
	}
	if len(f.uploads) != ups+2 || f.sent[6].msg.GetDocumentMessage() == nil {
		t.Errorf("re-upload: %d uploads", len(f.uploads))
	}
	if _, err := h.a.Send(ctx, account.SendRequest{Key: "a7", Chat: group.String(),
		Attach: &account.Attachment{Kind: account.AttachImage, MediaRef: alice.String() + "/A1"}}); !errors.Is(err, account.ErrNotFound) {
		t.Errorf("text message as media: %v", err)
	}

	// The default client (no fakes) never fetches from a private address.
	h2, _ := sendHarness(t)
	for _, u := range []string{"http://127.0.0.1:1/x", "http://169.254.169.254/latest/meta-data", "http://[::1]/x", srv.URL + "/pic"} {
		if _, err := h2.a.Send(ctx, account.SendRequest{Key: u, Chat: alice.String(),
			Attach: &account.Attachment{Kind: account.AttachImage, URL: u, SHA256: sumOf(img)}}); !errors.Is(err, account.ErrNotAllowed) {
			t.Errorf("%s: %v", u, err)
		}
	}
}

func TestMedia(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	dp := "/v/img"
	m := &waE2E.Message{ImageMessage: &waE2E.ImageMessage{DirectPath: proto.String(dp), Mimetype: proto.String("image/jpeg"),
		FileLength: proto.Uint64(100), MediaKey: []byte("k")}}
	f.emit(evt(alice, alice, "I1", false, time.Now(), m))
	ref := alice.String() + "/I1"
	f.mu.Lock()
	f.downloads[dp] = bytes.Repeat([]byte{1}, 100)
	f.mu.Unlock()
	md, err := h.a.Media(ctx, ref, 1000)
	if err != nil || len(md.Data) != 100 || md.Mime != "image/jpeg" {
		t.Fatalf("media: %v %v", len(md.Data), err)
	}
	dl := f.count(&f.dlCalls)
	if _, err := h.a.Media(ctx, ref, 99); !errors.Is(err, account.ErrTooLarge) || f.count(&f.dlCalls) != dl {
		t.Errorf("declared too large: %v", err)
	}
	// The sender lied about the size: the download is cut off.
	f.mu.Lock()
	f.downloads[dp] = make([]byte, 5000)
	f.mu.Unlock()
	if _, err := h.a.Media(ctx, ref, 1000); !errors.Is(err, account.ErrTooLarge) {
		t.Errorf("lying size: %v", err)
	}
	f.mu.Lock()
	delete(f.downloads, dp)
	f.mu.Unlock()
	if _, err := h.a.Media(ctx, ref, 1000); !errors.Is(err, account.ErrNotFound) {
		t.Errorf("gone: %v", err)
	}
	f.mu.Lock()
	f.downloadErr = errBoom
	f.mu.Unlock()
	if _, err := h.a.Media(ctx, ref, 1000); !errors.Is(err, account.ErrUnavailable) {
		t.Errorf("failing: %v", err)
	}
	for _, r := range []string{"", "x", alice.String() + "/", "/I1", alice.String() + "/nope"} {
		if _, err := h.a.Media(ctx, r, 1000); !errors.Is(err, account.ErrNotFound) {
			t.Errorf("%q: %v", r, err)
		}
	}
	f.emit(evt(alice, alice, "T1", false, time.Now(), text("no media")))
	if _, err := h.a.Media(ctx, alice.String()+"/T1", 1000); !errors.Is(err, account.ErrNotFound) {
		t.Errorf("text: %v", err)
	}
	if (storedMedia{&msgstore.MediaKeys{Type: "sticker"}}).GetMediaType() != whatsmeow.MediaImage ||
		(storedMedia{&msgstore.MediaKeys{Type: "audio"}}).GetMediaType() != whatsmeow.MediaAudio ||
		whatsmeow.GetMediaType(storedMedia{&msgstore.MediaKeys{Type: "video"}}) != whatsmeow.MediaVideo {
		t.Error("media types")
	}
}

func TestSearch(t *testing.T) {
	for _, budget := range []int64{32 << 20, 10} { // the in-RAM index, and the scan past its budget
		h := connected(t, withLimits(Limits{IndexBytes: budget, SyncIdle: time.Hour}))
		f := h.fake()
		ctx := context.Background()
		now := time.Now().Add(-time.Hour)
		if ms, _ := h.a.Search(ctx, account.SearchQuery{Text: "x"}); len(ms) != 0 {
			t.Fatal("empty store")
		}
		f.emit(evt(alice, alice, "S1", false, now, text("Pizza tonight?")))
		f.emit(evt(alice, alice, "S2", false, now.Add(time.Minute), text("no PIZZA for you")))
		f.emit(evt(group, bob, "S3", false, now.Add(2*time.Minute), &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			Caption: proto.String("pizza photo"), DirectPath: proto.String("/v/p")}}))
		f.emit(evt(group, bob, "S4", false, now.Add(3*time.Minute), text("pasta")))
		ms, err := h.a.Search(ctx, account.SearchQuery{Text: "pIzZa"})
		if err != nil || len(ms) != 3 || ms[0].ID != "S3" || ms[2].ID != "S1" {
			t.Fatalf("budget %d: %+v %v", budget, ms, err)
		}
		if ms, _ := h.a.Search(ctx, account.SearchQuery{Text: "pizza", Chat: alice.String(), Limit: 1}); len(ms) != 1 || ms[0].ID != "S2" {
			t.Errorf("chat+limit: %+v", ms)
		}
		// Later writes reach the index: a new message, an edit, a revoke.
		f.emit(evt(bob, bob, "S5", false, now.Add(4*time.Minute), text("pizza later")))
		f.emit(&events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: alice, Sender: alice}, ID: "RV",
			Timestamp: now}, Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(),
			Key: keyOf("S1")}}})
		ms, _ = h.a.Search(ctx, account.SearchQuery{Text: "pizza"})
		if len(ms) != 3 || ms[0].ID != "S5" {
			t.Errorf("budget %d after writes: %+v", budget, ms)
		}
		if ms, _ := h.a.Search(ctx, account.SearchQuery{Text: "  "}); len(ms) != 0 {
			t.Error("blank query")
		}
	}
}

func TestMarkRead(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	now := time.Now().Add(-time.Hour)
	f.emit(evt(group, alice, "G1", false, now, text("1")))
	f.emit(evt(group, bob, "G2", false, now.Add(time.Second), text("2")))
	f.emit(evt(group, alice, "G3", false, now.Add(2*time.Second), text("3")))
	f.emit(evt(alice, alice, "P1", false, now, text("p")))
	if err := h.a.MarkRead(ctx, group.String()); err != nil {
		t.Fatal(err)
	}
	if len(f.marked) != 2 {
		t.Fatalf("marked %+v", f.marked)
	}
	got := map[string]int{}
	for _, m := range f.marked {
		if m.chat != group {
			t.Errorf("chat %v", m.chat)
		}
		got[m.sender.String()] += len(m.ids)
	}
	if got[alice.String()] != 2 || got[bob.String()] != 1 {
		t.Errorf("by sender %v", got)
	}
	if c, _ := h.a.Chat(ctx, group.String()); c.Unread != 0 {
		t.Errorf("unread %d", c.Unread)
	}
	if err := h.a.MarkRead(ctx, group.String()); err != nil || len(f.marked) != 2 {
		t.Errorf("nothing unread: %v %d", err, len(f.marked))
	}
	if err := h.a.MarkRead(ctx, alice.String()); err != nil || len(f.marked) != 3 || !f.marked[2].sender.IsEmpty() {
		t.Errorf("person chat: %+v", f.marked)
	}
	if err := h.a.MarkRead(ctx, "nobody@s.whatsapp.net"); !errors.Is(err, account.ErrNotFound) {
		t.Errorf("unknown: %v", err)
	}
	f.emit(evt(alice, alice, "P2", false, now, text("p2")))
	f.mu.Lock()
	f.markErr = errBoom
	f.mu.Unlock()
	if err := h.a.MarkRead(ctx, alice.String()); !errors.Is(err, account.ErrUnavailable) {
		t.Errorf("failing: %v", err)
	}
}

func keyOf(id string) *waCommon.MessageKey { return &waCommon.MessageKey{ID: proto.String(id)} }
