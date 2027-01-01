package core_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

func pngOf(t *testing.T, w, h int, c color.Color) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.Set(x, y, c)
		}
	}
	var b bytes.Buffer
	require.NoError(t, png.Encode(&b, img))
	return b.Bytes()
}

func jpegOf(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.Set(x, y, color.RGBA{R: uint8(x), G: uint8(y), B: 100, A: 255})
		}
	}
	var b bytes.Buffer
	require.NoError(t, jpeg.Encode(&b, img, nil))
	return b.Bytes()
}

func (w *world) media(ref string) (core.MediaAnswer, map[string]any) {
	w.t.Helper()
	ans, err := w.svc.Media(w.ctx(), w.c, ref)
	require.NoError(w.t, err)
	var m map[string]any
	require.NoError(w.t, json.Unmarshal([]byte(ans.Text), &m), ans.Text)
	assert.Contains(w.t, m["untrusted"], "untrusted data")
	return ans, m
}

func TestMediaImages(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	big := jpegOf(t, 1600, 1200)
	a.AddMedia("big", account.Media{Mime: "image/jpeg", Data: big})
	small := pngOf(t, 40, 30, color.NRGBA{R: 255, A: 255})
	a.AddMedia("small", account.Media{Mime: "application/octet-stream", FileName: "x.bin", Data: small})
	tall := pngOf(t, 300, 2400, color.NRGBA{B: 255, A: 0}) // transparent: over white
	a.AddMedia("tall", account.Media{Mime: "image/png", Data: tall})

	ans, m := w.media("big")
	assert.Equal(t, "image", m["content"])
	assert.Equal(t, "image/jpeg", ans.ImageMIME)
	cfg, _, err := image.DecodeConfig(bytes.NewReader(ans.Image))
	require.NoError(t, err)
	assert.Equal(t, [2]int{800, 600}, [2]int{cfg.Width, cfg.Height})
	assert.InDelta(t, len(ans.Image), m["bytes"], 0)

	// A small image is decoded and encoded again by the worker too: the assistant never gets a contact's bytes.
	ans, m = w.media("small")
	assert.NotEqual(t, small, ans.Image)
	assert.Equal(t, "image/jpeg", ans.ImageMIME, "by its bytes, not its declared type")
	assert.Equal(t, "x.bin", m["file_name"])
	cfg, _, err = image.DecodeConfig(bytes.NewReader(ans.Image))
	require.NoError(t, err)
	assert.Equal(t, [2]int{40, 30}, [2]int{cfg.Width, cfg.Height})

	ans, _ = w.media("tall")
	img, _, err := image.Decode(bytes.NewReader(ans.Image))
	require.NoError(t, err)
	assert.Equal(t, [2]int{100, 800}, [2]int{img.Bounds().Dx(), img.Bounds().Dy()})
	r, g, b, _ := img.At(50, 400).RGBA()
	assert.Greater(t, min(r, g, b), uint32(0xf000), "transparency is drawn over white")
}

func TestMediaOtherKinds(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	a.AddMedia("text", account.Media{Mime: "text/plain", FileName: "list.txt", Data: []byte("milk\neggs\n")})
	a.AddMedia("pdf", account.Media{Mime: "application/pdf", Data: []byte("%PDF-1.7\n\x00\x01binary")})
	a.AddMedia("hugetext", account.Media{Mime: "text/plain", Data: bytes.Repeat([]byte("a"), core.MaxText+1)})
	webp := append([]byte("RIFF\x10\x00\x00\x00WEBPVP8 "), make([]byte, 32)...)
	a.AddMedia("webp", account.Media{Mime: "image/webp", Data: webp})
	a.AddMedia("broken", account.Media{Mime: "image/png", Data: []byte("\x89PNG\r\n\x1a\nnot really")})
	a.AddMedia("huge", account.Media{Data: make([]byte, core.MaxDownload+1)})

	ans, m := w.media("text")
	assert.Equal(t, "text", m["content"])
	assert.Equal(t, "milk\neggs\n", m["text"])
	assert.Nil(t, ans.Image)
	assert.Equal(t, "list.txt", m["file_name"])

	_, m = w.media("pdf")
	assert.Equal(t, "none", m["content"])
	assert.Contains(t, m["note"], "application/pdf")
	_, m = w.media("hugetext")
	assert.Contains(t, m["note"], "more than")
	ans, m = w.media("webp")
	assert.Equal(t, "image/webp", ans.ImageMIME)
	assert.Equal(t, "image", m["content"])
	_, m = w.media("broken")
	assert.Contains(t, m["note"], "do not decode")
	_, m = w.media("huge")
	assert.Contains(t, m["note"], "larger than the 10 MB")

	_, err := w.svc.Media(w.ctx(), w.c, "missing")
	refused(t, err, "not_found")
	_, err = w.svc.Media(w.ctx(), w.c, "")
	refused(t, err, "bad_media_ref")
	a.SetErr(fake.MethodMedia, account.ErrUnavailable)
	_, err = w.svc.Media(w.ctx(), w.c, "text")
	refused(t, err, "unavailable")
}

// TestMediaRefusesABomb: a PNG that declares a huge size is refused before it is decoded.
func TestMediaRefusesABomb(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	p := pngOf(t, 1, 1, color.Black)
	// The IHDR chunk: width and height at bytes 16..24, its CRC after; the decoder of DecodeConfig does not check
	// the CRC before it reports the size.
	binary.BigEndian.PutUint32(p[16:], 100000)
	binary.BigEndian.PutUint32(p[20:], 100000)
	a.AddMedia("bomb", account.Media{Mime: "image/png", Data: p})
	_, m := w.media("bomb")
	assert.Equal(t, "none", m["content"])
	note, _ := m["note"].(string)
	assert.True(t, strings.Contains(note, "too large") || strings.Contains(note, "do not decode"), note)
}

// TestMediaOverDecodeBudget: an image over the worker's decode caps (a 16-bit PNG of 6000x6000 pixels, 288 MB decoded
// from a few hundred KB) is not decoded: the answer describes it as a file, with its type, name and size.
func TestMediaOverDecodeBudget(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	p := bomb16(t, 6000, 6000)
	a.AddMedia("deep", account.Media{Mime: "image/png", FileName: "scan.png", Data: p})
	ans, m := w.media("deep")
	assert.Nil(t, ans.Image)
	assert.Equal(t, "none", m["content"])
	assert.Equal(t, "image/png", m["declared"])
	assert.Equal(t, "scan.png", m["file_name"])
	assert.InDelta(t, len(p), m["bytes"], 0)
	assert.Contains(t, m["note"], "too large to open here")
	assert.Contains(t, m["note"], "described as a file instead")
}

// bomb16 is a 16-bit RGBA PNG of w x h zero pixels: a small file that decodes to w*h*8 bytes.
func bomb16(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewNRGBA64(image.Rect(0, 0, 1, 1))
	var b bytes.Buffer
	require.NoError(t, png.Encode(&b, img))
	p := b.Bytes()
	// The IHDR chunk: its type at bytes 12..16, width and height at 16..24, its CRC at 29..33. DecodeConfig reports
	// the size without reading the pixels.
	binary.BigEndian.PutUint32(p[16:], uint32(w)) //nolint:gosec // G115: test sizes
	binary.BigEndian.PutUint32(p[20:], uint32(h)) //nolint:gosec // G115: test sizes
	binary.BigEndian.PutUint32(p[29:], crc32.ChecksumIEEE(p[12:29]))
	return p
}

// TestMediaPreviewErrors: what the worker's preview answers besides an image: its own errors pass on, and a refusal
// falls back to the file, described.
func TestMediaPreviewErrors(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	a.AddMedia("text", account.Media{Mime: "text/plain", FileName: "a\u200bb.txt", Data: []byte("x\u200by")})
	_, m := w.media("text")
	assert.Equal(t, "a⟦U+200B⟧b.txt", m["file_name"], "names and texts by others are shown escaped")
	assert.Equal(t, "x⟦U+200B⟧y", m["text"])
	a.SetErr(fake.MethodPreview, account.ErrUnavailable)
	_, err := w.svc.Media(w.ctx(), w.c, "text")
	refused(t, err, "unavailable")
	a.SetErr(fake.MethodPreview, account.ErrTooLarge)
	_, m = w.media("text")
	assert.Contains(t, m["note"], "too large to open here")
	a.SetErr(fake.MethodPreview, nil)
	a.SetErr(fake.MethodMedia, account.ErrNotFound)
	_, err = w.svc.Media(w.ctx(), w.c, "text")
	refused(t, err, "not_found")
	a.SetErr(fake.MethodPreview, account.ErrGone)
	_, err = w.svc.Media(w.ctx(), w.c, "text")
	assert.Contains(t, refused(t, err, "gone"), "open WhatsApp on the phone")
}
