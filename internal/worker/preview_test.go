package worker

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
)

// mediaEvent stores a media message of alice whose download answers data.
func mediaEvent(t *testing.T, h *harness, id string, m *waE2E.Message, dp string, data []byte) string {
	t.Helper()
	f := h.fake()
	f.emit(evt(alice, alice, id, false, time.Now(), m))
	f.mu.Lock()
	f.downloads[dp] = data
	f.mu.Unlock()
	return alice.String() + "/" + id
}

func imageMsg(dp string, n int) *waE2E.Message {
	return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{DirectPath: proto.String(dp),
		Mimetype: proto.String("image/png"), FileLength: proto.Uint64(uint64(n)), MediaKey: []byte("k")}} //nolint:gosec // G115: test sizes
}

// TestPreview: an image is decoded in the worker and answered as a JPEG fitted into the side; anything else, and an
// image over the decode caps, is refused; a video is not even downloaded.
func TestPreview(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()

	var b bytes.Buffer
	if err := png.Encode(&b, image.NewNRGBA(image.Rect(0, 0, 1600, 1200))); err != nil {
		t.Fatal(err)
	}
	pic := b.Bytes()
	ref := mediaEvent(t, h, "P1", imageMsg("/v/p1", len(pic)), "/v/p1", pic)
	md, err := h.a.Preview(ctx, ref, 800)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(md.Data))
	if err != nil || md.Mime != "image/jpeg" || cfg.Width != 800 || cfg.Height != 600 {
		t.Fatalf("preview: %s %+v %v", md.Mime, cfg, err)
	}

	// A PNG that claims 6000×6000 pixels at 16 bits: refused from its header.
	var d bytes.Buffer
	if err := png.Encode(&d, image.NewNRGBA64(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	bomb := d.Bytes()
	binary.BigEndian.PutUint32(bomb[16:], 6000)
	binary.BigEndian.PutUint32(bomb[20:], 6000)
	binary.BigEndian.PutUint32(bomb[29:], crc32.ChecksumIEEE(bomb[12:29]))
	ref = mediaEvent(t, h, "P2", imageMsg("/v/p2", len(bomb)), "/v/p2", bomb)
	if _, err := h.a.Preview(ctx, ref, 800); !errors.Is(err, account.ErrTooLarge) {
		t.Errorf("a bomb: %v", err)
	}

	doc := &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{DirectPath: proto.String("/v/d"),
		Mimetype: proto.String("image/png"), FileLength: proto.Uint64(9), MediaKey: []byte("k"), FileName: proto.String("x.png")}}
	ref = mediaEvent(t, h, "P3", doc, "/v/d", []byte("not a png"))
	if _, err := h.a.Preview(ctx, ref, 800); !errors.Is(err, account.ErrNotAllowed) {
		t.Errorf("a text: %v", err)
	}

	video := &waE2E.Message{VideoMessage: &waE2E.VideoMessage{DirectPath: proto.String("/v/v"),
		Mimetype: proto.String("video/mp4"), FileLength: proto.Uint64(uint64(len(pic))), MediaKey: []byte("k")}}
	ref = mediaEvent(t, h, "P4", video, "/v/v", pic)
	dl := f.count(&f.dlCalls)
	if _, err := h.a.Preview(ctx, ref, 800); !errors.Is(err, account.ErrNotAllowed) || f.count(&f.dlCalls) != dl {
		t.Errorf("a video: %v", err)
	}

	for _, side := range []int{0, -1, maxPreviewSide + 1} {
		if _, err := h.a.Preview(ctx, alice.String()+"/P1", side); !errors.Is(err, account.ErrNotAllowed) {
			t.Errorf("side %d: %v", side, err)
		}
	}
	if _, err := h.a.Preview(ctx, alice.String()+"/none", 800); !errors.Is(err, account.ErrNotFound) {
		t.Errorf("no such media: %v", err)
	}
	big := imageMsg("/v/big", 11<<20)
	ref = mediaEvent(t, h, "P5", big, "/v/big", pic)
	if _, err := h.a.Preview(ctx, ref, 800); !errors.Is(err, account.ErrTooLarge) {
		t.Errorf("declared over 10 MiB: %v", err)
	}
}

// TestProbeURL: a link is downloaded and only hashed; its type is the bytes', never the server's word; the same
// refusals as a send's fetch.
func TestProbeURL(t *testing.T) {
	img := pngBytes(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pic":
			w.Header().Set("Content-Type", "application/pdf")
			_, _ = w.Write(img)
		case "/chunked":
			w.Header().Set("Transfer-Encoding", "chunked")
			for range 3 {
				_, _ = io.WriteString(w, "hello ")
				w.(http.Flusher).Flush()
			}
		case "/big":
			_, _ = w.Write(make([]byte, 5000))
		case "/big-chunked":
			w.Header().Set("Transfer-Encoding", "chunked")
			for range 10 {
				_, _ = w.Write(make([]byte, 1000))
				w.(http.Flusher).Flush()
			}
		case "/empty":
		case "/private":
			http.Redirect(w, r, "http://10.0.0.1/x", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	h, _ := sendHarness(t, withFetch(fetchTo(srv)), withLimits(Limits{AttachURL: 4096, SyncIdle: time.Hour}))
	ctx := context.Background()

	info, err := h.a.ProbeURL(ctx, "http://pics.example.com/pic")
	if err != nil {
		t.Fatal(err)
	}
	if want := (account.URLInfo{Size: int64(len(img)), Mime: "image/png", SHA256: sumOf(img), Image: true}); info != want {
		t.Errorf("probe: %+v, want %+v", info, want)
	}
	info, err = h.a.ProbeURL(ctx, "http://x.example.com/chunked")
	if err != nil || info.Size != 18 || info.Mime != "text/plain" || info.Image || info.SHA256 != sumOf([]byte("hello hello hello ")) {
		t.Errorf("chunked: %+v %v", info, err)
	}
	for link, want := range map[string]error{
		"http://x.example.com/big":         account.ErrTooLarge,
		"http://x.example.com/big-chunked": account.ErrTooLarge,
		"http://x.example.com/empty":       account.ErrNotAllowed,
		"http://x.example.com/private":     account.ErrNotAllowed,
		"http://x.example.com/gone":        account.ErrNotFound,
		"ftp://x.example.com/file":         account.ErrNotAllowed,
	} {
		if _, err := h.a.ProbeURL(ctx, link); !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", link, err, want)
		}
	}

	// One large download at a time: a probe waits for the slot with its context.
	h.a.bulk <- struct{}{}
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := h.a.ProbeURL(short, "http://pics.example.com/pic"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a busy slot: %v", err)
	}
	<-h.a.bulk

	unpaired := newHarness(t, false)
	if _, err := unpaired.a.ProbeURL(ctx, "http://pics.example.com/pic"); !errors.Is(err, account.ErrNotPaired) {
		t.Errorf("unpaired: %v", err)
	}
}

// TestReadBody: a body of known length is read into a buffer of exactly that size, one of unknown length in chunks
// joined once; both are capped.
func TestReadBody(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 3*fetchChunk+5)
	got, err := readBody(bytes.NewReader(data), int64(len(data)), int64(len(data)))
	if err != nil || !bytes.Equal(got, data) || cap(got) != len(data) {
		t.Errorf("known length: %d %d %v", len(got), cap(got), err)
	}
	got, err = readBody(bytes.NewReader(data), -1, int64(len(data)))
	if err != nil || !bytes.Equal(got, data) || cap(got) != len(data) {
		t.Errorf("unknown length: %d %d %v", len(got), cap(got), err)
	}
	if _, err := readBody(bytes.NewReader(data), -1, int64(len(data))-1); !errors.Is(err, errCap) {
		t.Errorf("unknown length over the cap: %v", err)
	}
	if _, err := readBody(bytes.NewReader(data), int64(len(data)), 10); !errors.Is(err, errCap) {
		t.Errorf("known length over the cap: %v", err)
	}
	if _, err := readBody(bytes.NewReader(data[:10]), 20, 100); err == nil {
		t.Error("a short body")
	}
}

// TestMemFileSized: a download of its declared length never grows the buffer.
func TestMemFileSized(t *testing.T) {
	f := newMemFileSized(1<<20, 1000)
	for range 10 {
		if _, err := f.Write(make([]byte, 100)); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.Bytes()) != 1000 || cap(f.Bytes()) != 1000 {
		t.Errorf("len %d cap %d", len(f.Bytes()), cap(f.Bytes()))
	}
	if g := newMemFileSized(10, 1<<30); cap(g.buf) != 10 {
		t.Errorf("the hint is capped: %d", cap(g.buf))
	}
}

// TestInflateExact: a history blob is decompressed into a buffer of exactly its size (no doubling), and refused past
// the cap.
func TestInflateExact(t *testing.T) {
	var z bytes.Buffer
	zw := zlib.NewWriter(&z)
	raw := bytes.Repeat([]byte("history "), 400_000)
	if _, err := zw.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := inflate(z.Bytes(), int64(len(raw)))
	if err != nil || !bytes.Equal(out, raw) || cap(out) != len(raw) {
		t.Errorf("inflate: %d %d %v", len(out), cap(out), err)
	}
	if _, err := inflate(z.Bytes(), int64(len(raw))-1); !errors.Is(err, errCap) {
		t.Errorf("over the cap: %v", err)
	}
	if _, err := inflate([]byte("not zlib"), 100); err == nil {
		t.Error("not zlib")
	}
}
