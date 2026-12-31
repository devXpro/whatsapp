package preview

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The fixtures in testdata are flat pictures (no content), made with ImageMagick and Pillow:
//   - prog2000.jpg: 2000×2000 progressive JPEG, 4:4:4, 10 scans (Pillow progressive=True, subsampling=0)
//   - prog420.jpg: 1200×900 progressive JPEG, 4:2:0, 10 scans
//   - cmyk1200.jpg: 1200×1200 baseline CMYK JPEG (Adobe APP14)
//   - cmyk_prog1200.jpg: the same, progressive: 18 scans
//   - inter1500.png: 1500×1500 interlaced (Adam7) RGBA PNG
func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name)) //nolint:gosec // G304: a fixed fixture name
	require.NoError(t, err)
	return b
}

func encodeJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewYCbCr(image.Rect(0, 0, w, h), image.YCbCrSubsampleRatio420)
	for i := range img.Y {
		img.Y[i] = uint8(i)
	}
	var b bytes.Buffer
	require.NoError(t, jpeg.Encode(&b, img, &jpeg.Options{Quality: 80}))
	return b.Bytes()
}

func encodePNG(t *testing.T, img image.Image) []byte {
	t.Helper()
	var b bytes.Buffer
	require.NoError(t, png.Encode(&b, img))
	return b.Bytes()
}

// setIHDR patches a PNG's width and height (and its CRC): the header then claims a size its data does not have.
func setIHDR(t *testing.T, p []byte, w, h uint32) []byte {
	t.Helper()
	p = bytes.Clone(p)
	binary.BigEndian.PutUint32(p[16:], w)
	binary.BigEndian.PutUint32(p[20:], h)
	binary.BigEndian.PutUint32(p[29:], crc32.ChecksumIEEE(p[12:29]))
	return p
}

// setSOF patches a JPEG's frame size.
func setSOF(t *testing.T, src []byte, w, h uint16) []byte {
	t.Helper()
	p := bytes.Clone(src)
	for i := 2; i+9 < len(p); {
		require.Equal(t, byte(0xFF), p[i])
		m := p[i+1]
		if m == 0xC0 || m == 0xC1 || m == 0xC2 {
			binary.BigEndian.PutUint16(p[i+5:], h)
			binary.BigEndian.PutUint16(p[i+7:], w)
			return p
		}
		i += 2 + int(binary.BigEndian.Uint16(p[i+2:]))
	}
	t.Fatal("no SOF")
	return nil
}

// repeatLastScan answers src with its last SOS segment (header and entropy-coded data) repeated times more (the
// security review's CPU proof: Go's decoder walks every block once per scan).
func repeatLastScan(t *testing.T, src []byte, times int) []byte {
	t.Helper()
	var lastStart, lastEnd, eoi int
	for i := 2; i+1 < len(src); {
		require.Equal(t, byte(0xFF), src[i], "a marker at %d", i)
		m := src[i+1]
		if m == 0xD9 {
			eoi = i
			break
		}
		end := i + 2 + (int(src[i+2])<<8 | int(src[i+3]))
		if m == 0xDA {
			j := end
			for j+1 < len(src) && (src[j] != 0xFF || src[j+1] == 0 || (src[j+1] >= 0xD0 && src[j+1] <= 0xD7)) {
				j++
			}
			lastStart, lastEnd, end = i, j, j
		}
		i = end
	}
	require.NotZero(t, eoi)
	out := append([]byte{}, src[:eoi]...)
	for range times {
		out = append(out, src[lastStart:lastEnd]...)
	}
	return append(out, src[eoi:]...)
}

// measured runs Image on data and answers what it allocated.
func measured(t *testing.T, data []byte) (Result, uint64, error) {
	t.Helper()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	r, err := Image(context.Background(), data, 800)
	runtime.ReadMemStats(&after)
	return r, after.TotalAlloc - before.TotalAlloc, err
}

// noDecode fails the test if a decoder is reached.
func noDecode(t *testing.T) {
	t.Helper()
	beforeDecode = func() { t.Error("a refused image reached the decoder") }
	t.Cleanup(func() { beforeDecode = nil })
}

// TestDecodesWithinTheEstimate: every image that passes the caps allocates no more than its estimate (and the
// overhead) while it is decoded, scaled and encoded: the estimate is conservative for Go's decoders, progressive
// coefficient buffers, CMYK conversion and Adam7 passes included.
func TestDecodesWithinTheEstimate(t *testing.T) {
	gray := image.NewGray(image.Rect(0, 0, 3000, 2000))
	deep := image.NewNRGBA64(image.Rect(0, 0, 1000, 1000))
	pal := image.NewPaletted(image.Rect(0, 0, 1500, 1000), color.Palette{color.Black, color.White})
	var g bytes.Buffer
	require.NoError(t, gif.Encode(&g, pal, nil))
	cases := map[string][]byte{
		"progressive 4:4:4": fixture(t, "prog2000.jpg"),
		"progressive 4:2:0": fixture(t, "prog420.jpg"),
		"cmyk":              fixture(t, "cmyk1200.jpg"),
		"interlaced png":    fixture(t, "inter1500.png"),
		"baseline 12 MP":    encodeJPEG(t, 4000, 3000),
		"gray png":          encodePNG(t, gray),
		"16-bit png":        encodePNG(t, deep),
		"gif":               g.Bytes(),
		"12 scans":          repeatLastScan(t, fixture(t, "prog2000.jpg"), 2),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			format := map[string]string{"image/jpeg": "jpeg", "image/png": "png", "image/gif": "gif"}[Sniff(data)]
			c, err := check(format, data)
			require.NoError(t, err)
			r, alloc, err := measured(t, data)
			require.NoError(t, err)
			t.Logf("%d×%d: estimate %d MiB, allocated %d MiB", c.w, c.h, (c.cost+overhead)>>20, alloc>>20)
			assert.LessOrEqual(t, alloc, uint64(c.cost+overhead), "the estimate is below what the decode took") //nolint:gosec // G115: positive
			assert.Equal(t, "image/jpeg", r.Mime)
			assert.Equal(t, 800, max(r.W, r.H))
			assert.Equal(t, [2]int{c.w, c.h}, [2]int{r.SrcW, r.SrcH})
			cfg, err := jpeg.DecodeConfig(bytes.NewReader(r.Data))
			require.NoError(t, err)
			assert.Equal(t, [2]int{r.W, r.H}, [2]int{cfg.Width, cfg.Height})
		})
	}
}

// TestCapsRefuseBeforeDecoding: the security review's images (H1) and their kin are refused from their header, and
// the decoder is never reached.
func TestCapsRefuseBeforeDecoding(t *testing.T) {
	prog, cmyk, inter := fixture(t, "prog2000.jpg"), fixture(t, "cmyk1200.jpg"), fixture(t, "inter1500.png")
	deep := encodePNG(t, image.NewNRGBA64(image.Rect(0, 0, 1, 1)))
	cases := []struct {
		name, cap string
		data      []byte
	}{
		{"progressive 5792×5792", "pixels", setSOF(t, prog, 5792, 5792)},
		{"progressive 7000×7000", "pixels", setSOF(t, prog, 7000, 7000)},
		{"progressive 4000×4000", "decode budget", setSOF(t, prog, 4000, 4000)},
		{"baseline 65535×65535", "pixels", setSOF(t, encodeJPEG(t, 8, 8), 65535, 65535)},
		{"cmyk 3000×3000", "cmyk", setSOF(t, cmyk, 3000, 3000)},
		{"cmyk progressive (18 scans)", "scans", fixture(t, "cmyk_prog1200.jpg")},
		{"2,010 scans", "scans", repeatLastScan(t, prog, 2000)},
		{"13 scans", "scans", repeatLastScan(t, prog, 3)},
		{"interlaced 2100×2100", "interlaced", setIHDR(t, inter, 2100, 2100)},
		{"interlaced 5792×5792", "pixels", setIHDR(t, inter, 5792, 5792)},
		{"16-bit 3000×3000", "16-bit", setIHDR(t, deep, 3000, 3000)},
		{"16-bit 6000×6000", "pixels", setIHDR(t, deep, 6000, 6000)},
		{"16-bit row of 7.9 MP", "decode budget", setIHDR(t, deep, 7_900_000, 1)},
		{"png 100000×100000", "pixels", setIHDR(t, deep, 100000, 100000)},
		{"png 2^31×1", "pixels", setIHDR(t, deep, 1<<31, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			noDecode(t)
			start := time.Now()
			_, err := Image(context.Background(), tc.data, 800)
			require.ErrorIs(t, err, ErrTooLarge)
			var ce *capError
			require.True(t, errors.As(err, &ce))
			assert.Equal(t, tc.cap, ce.cap)
			assert.Less(t, time.Since(start), 100*time.Millisecond)
		})
	}
}

// TestNotImages: anything but a JPEG, PNG, GIF or WebP, and a header that does not parse, is ErrNotImage; a WebP
// goes as it is up to MaxImage.
func TestNotImages(t *testing.T) {
	webp := append([]byte("RIFF\x10\x00\x00\x00WEBPVP8 "), make([]byte, 32)...)
	r, err := Image(context.Background(), webp, 800)
	require.NoError(t, err)
	assert.Equal(t, Result{Data: webp, Mime: "image/webp"}, r)
	_, err = Image(context.Background(), append(bytes.Clone(webp), make([]byte, MaxImage)...), 800)
	require.ErrorIs(t, err, ErrTooLarge)
	_, err = Image(context.Background(), make([]byte, MaxSource+1), 800)
	require.ErrorIs(t, err, ErrTooLarge)

	deep := encodePNG(t, image.NewNRGBA64(image.Rect(0, 0, 1, 1)))
	for name, data := range map[string][]byte{
		"text":            []byte("milk\neggs\n"),
		"pdf":             []byte("%PDF-1.7\n\x00\x01binary"),
		"png signature":   []byte("\x89PNG\r\n\x1a\nnot really"),
		"jpeg soi":        {0xFF, 0xD8, 0xFF},
		"jpeg no frame":   {0xFF, 0xD8, 0xFF, 0xDA, 0, 2, 1, 2, 0xFF, 0xD9},
		"jpeg arithmetic": {0xFF, 0xD8, 0xFF, 0xC9, 0, 2, 0xFF, 0xD9},
		"png lies":        setIHDR(t, deep, 2000, 2000), // within the caps, but its data is 1×1
		"gif header":      []byte("GIF89a\x01"),
	} {
		_, err := Image(context.Background(), data, 800)
		require.ErrorIs(t, err, ErrNotImage, name)
	}
	_, err = Image(context.Background(), deep, 0)
	require.ErrorIs(t, err, ErrNotImage)
}

// TestOneDecodeAtATime: a decode holds the process's slot until it finishes; a call returns at its context's end
// whether it waits for the slot or for its decode.
func TestOneDecodeAtATime(t *testing.T) {
	data := encodeJPEG(t, 1000, 1000)
	release := make(chan struct{})
	started := make(chan struct{}, 4)
	beforeDecode = func() {
		started <- struct{}{}
		<-release
	}
	defer func() { beforeDecode = nil }()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := Image(ctx, data, 800)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the call returns at its deadline, its decode goes on")
	<-started

	ctx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()
	_, err = Image(ctx2, data, 800)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the slot is still held by the first decode")
	assert.Empty(t, started, "no second decode started")

	close(release)
	beforeDecode = nil
	require.Eventually(t, func() bool { return len(slot) == 0 }, 5*time.Second, 5*time.Millisecond)
	r, err := Image(context.Background(), data, 800)
	require.NoError(t, err)
	assert.Equal(t, 800, r.W)
}

// TestDownscale: an image is fitted into the side, transparency drawn over white, a small one keeps its size.
func TestDownscale(t *testing.T) {
	tall := image.NewNRGBA(image.Rect(0, 0, 300, 2400)) // transparent
	r, err := Image(context.Background(), encodePNG(t, tall), 800)
	require.NoError(t, err)
	img, err := jpeg.Decode(bytes.NewReader(r.Data))
	require.NoError(t, err)
	assert.Equal(t, [2]int{100, 800}, [2]int{img.Bounds().Dx(), img.Bounds().Dy()})
	cr, cg, cb, _ := img.At(50, 400).RGBA()
	assert.Greater(t, min(cr, cg, cb), uint32(0xf000), "transparency is drawn over white")

	small := image.NewNRGBA(image.Rect(0, 0, 40, 30))
	r, err = Image(context.Background(), encodePNG(t, small), 800)
	require.NoError(t, err)
	assert.Equal(t, [4]int{40, 30, 40, 30}, [4]int{r.W, r.H, r.SrcW, r.SrcH})
}

// TestReviewFixtures runs the security review's own files (SR_FIXTURES names their directory, e.g.
// /tmp/wa-sr-tools/out): each is refused or decoded within its estimate.
func TestReviewFixtures(t *testing.T) {
	dir := os.Getenv("SR_FIXTURES")
	if dir == "" {
		t.Skip("SR_FIXTURES names a directory of images")
	}
	files, err := filepath.Glob(filepath.Join(dir, "*"))
	require.NoError(t, err)
	for _, f := range files {
		data, err := os.ReadFile(f) //nolint:gosec // G304: fixtures named by the tester
		require.NoError(t, err)
		start := time.Now()
		r, alloc, err := measured(t, data)
		t.Logf("%s: %d KB, err=%v, %d×%d, allocated %d MiB in %v", filepath.Base(f), len(data)>>10, err, r.SrcW,
			r.SrcH, alloc>>20, time.Since(start).Round(time.Millisecond))
		if err == nil {
			assert.LessOrEqual(t, alloc, uint64(Budget), filepath.Base(f))
		} else {
			require.ErrorIs(t, err, ErrTooLarge, filepath.Base(f))
		}
	}
}

// FuzzImage: no header makes the checks or the decoders panic, hang or answer more than the side asked for.
func FuzzImage(f *testing.F) {
	for _, name := range []string{"prog420.jpg", "cmyk1200.jpg", "inter1500.png"} {
		b, err := os.ReadFile(filepath.Join("testdata", name)) //nolint:gosec // G304: a fixed fixture name
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte("GIF89a\x01\x00\x01\x00\x00\x00\x00;"))
	f.Fuzz(func(t *testing.T, data []byte) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		r, err := Image(ctx, data, 64)
		if err == nil && r.Mime == "image/jpeg" && max(r.W, r.H) > 64 {
			t.Fatalf("a preview of %d×%d", r.W, r.H)
		}
	})
}
