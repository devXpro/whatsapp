// Package preview opens untrusted images for the assistant: an image a contact sent is decoded only here, in the
// person's worker process (never in the module's main process), and only after its header passed caps that bound the
// decoder's memory and CPU (check.go). At most one image is decoded at a time per process, and a call returns at its
// deadline.
//
// A decode that runs past its call's end cannot be stopped (Go's decoders take no context): it goes on in the
// background, holding the decode slot, until it finishes. The header caps bound that work (at most MaxPixels, at
// most MaxScans scans, at most Budget bytes by a conservative estimate), so a runaway decode costs that worker's CPU
// for a while and no other person's; the worker's memory limit backs the estimate.
package preview

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/draw"
	"image/gif"
	"image/jpeg"
	"image/png"
	"mime"
	"net/http"
	"time"
)

const (
	// MaxSource is the most of an image file the worker looks at for a preview.
	MaxSource = 10 << 20
	// MaxImage is the largest preview: a WebP (which the module cannot decode) goes as it is up to this size.
	MaxImage = 5 << 20
	// DecodeTimeout bounds one preview within its call's context.
	DecodeTimeout = 20 * time.Second
	jpegQuality   = 85
)

// ErrNotImage is a file that is not a JPEG, PNG, GIF or WebP image, or whose header does not parse.
var ErrNotImage = errors.New("preview: not an image")

// ErrTooLarge is an image refused by a cap before it is decoded (match with errors.Is).
var ErrTooLarge = errors.New("preview: the image is too large to decode")

// capError is ErrTooLarge with the cap that refused it (a fixed word, never content), for tests.
type capError struct{ cap string }

func (e *capError) Error() string        { return "preview: the image is over the " + e.cap + " cap" }
func (e *capError) Is(target error) bool { return target == ErrTooLarge }

func tooLarge(which string) error { return &capError{cap: which} }

// Result is a preview: a JPEG (or a WebP as it was sent), its size in pixels and the size of the source image (zero
// for a WebP).
type Result struct {
	Data       []byte
	Mime       string
	W, H       int
	SrcW, SrcH int
}

// slot is held by the one decode of this process that runs.
var slot = make(chan struct{}, 1)

// beforeDecode is a test hook, called in the decode's goroutine with the slot held.
var beforeDecode func()

// Sniff names the type of data by its first bytes (net/http's sniffer), without parameters: "image/jpeg",
// "text/plain", "application/octet-stream"...
func Sniff(data []byte) string {
	t, _, err := mime.ParseMediaType(http.DetectContentType(data))
	if err != nil {
		return "application/octet-stream"
	}
	return t
}

// Image previews an image file for the assistant: a JPEG, PNG or GIF (its first frame) decoded and re-encoded as a
// JPEG fitted into maxSide pixels (transparency over white), a WebP of at most MaxImage bytes as it is. Anything
// else is ErrNotImage; an image over a cap ErrTooLarge. It waits for the decode slot and returns at ctx's end (the
// decode itself may go on, see the package comment).
func Image(ctx context.Context, data []byte, maxSide int) (Result, error) {
	if maxSide <= 0 {
		return Result{}, ErrNotImage
	}
	if len(data) > MaxSource {
		return Result{}, tooLarge("file size")
	}
	var format string
	switch Sniff(data) {
	case "image/jpeg":
		format = "jpeg"
	case "image/png":
		format = "png"
	case "image/gif":
		format = "gif"
	case "image/webp":
		if len(data) > MaxImage {
			return Result{}, tooLarge("webp size")
		}
		return Result{Data: data, Mime: "image/webp"}, nil
	default:
		return Result{}, ErrNotImage
	}
	c, err := check(format, data)
	if err != nil {
		return Result{}, err
	}
	select {
	case slot <- struct{}{}:
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(ctx, DecodeTimeout)
	defer cancel()
	type answer struct {
		r   Result
		err error
	}
	done := make(chan answer, 1)
	go func() {
		defer func() { <-slot }()
		defer func() {
			if r := recover(); r != nil { // a decoder bug: the value may hold image bytes, never shown
				done <- answer{err: ErrNotImage}
			}
		}()
		if beforeDecode != nil {
			beforeDecode()
		}
		r, err := render(c, data, maxSide)
		done <- answer{r, err}
	}()
	select {
	case a := <-done:
		return a.r, a.err
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

// render decodes data by its checked format (never by a decoder another package registered) and encodes it fitted
// into maxSide.
func render(c checked, data []byte, maxSide int) (Result, error) {
	var src image.Image
	var err error
	r := bytes.NewReader(data)
	switch c.format {
	case "jpeg":
		src, err = jpeg.Decode(r)
	case "png":
		src, err = png.Decode(r)
	default:
		src, err = gif.Decode(r)
	}
	if err != nil {
		return Result{}, ErrNotImage
	}
	dst := downscale(src, maxSide)
	var out bytes.Buffer
	if err := jpeg.Encode(&out, dst, &jpeg.Options{Quality: jpegQuality}); err != nil {
		return Result{}, ErrNotImage
	}
	b := dst.Bounds()
	return Result{Data: out.Bytes(), Mime: "image/jpeg", W: b.Dx(), H: b.Dy(), SrcW: c.w, SrcH: c.h}, nil
}

// downscale fits src into maxSide pixels by averaging the source pixels under each new one (a box filter), over a
// white background. A source that fits is only drawn onto white. Pixels are read with RGBA64At (every decoder's
// image has it), which boxes nothing.
func downscale(src image.Image, maxSide int) *image.RGBA {
	b := src.Bounds()
	sw, sh := b.Dx(), b.Dy()
	dw, dh := sw, sh
	switch {
	case sw >= sh && sw > maxSide:
		dw, dh = maxSide, max(1, sh*maxSide/sw)
	case sh > sw && sh > maxSide:
		dw, dh = max(1, sw*maxSide/sh), maxSide
	}
	dst := image.NewRGBA(image.Rect(0, 0, dw, dh))
	if dw == sw && dh == sh {
		draw.Draw(dst, dst.Bounds(), image.NewUniform(color.White), image.Point{}, draw.Src)
		draw.Draw(dst, dst.Bounds(), src, b.Min, draw.Over)
		return dst
	}
	at := func(x, y int) (r, g, b, a uint32) { return src.At(x, y).RGBA() }
	if s, ok := src.(image.RGBA64Image); ok {
		at = func(x, y int) (r, g, b, a uint32) {
			c := s.RGBA64At(x, y)
			return uint32(c.R), uint32(c.G), uint32(c.B), uint32(c.A)
		}
	}
	for dy := range dh {
		y0, y1 := b.Min.Y+dy*sh/dh, b.Min.Y+(dy+1)*sh/dh
		y1 = max(y1, y0+1)
		for dx := range dw {
			x0, x1 := b.Min.X+dx*sw/dw, b.Min.X+(dx+1)*sw/dw
			x1 = max(x1, x0+1)
			var r, g, bl, al, n uint64
			for y := y0; y < y1; y++ {
				for x := x0; x < x1; x++ {
					cr, cg, cb, ca := at(x, y) // alpha-premultiplied, 16 bits
					r, g, bl, al, n = r+uint64(cr), g+uint64(cg), bl+uint64(cb), al+uint64(ca), n+1
				}
			}
			white := 0xffff - al/n // what shows of the white background
			dst.SetRGBA(dx, dy, color.RGBA{R: to8(r/n + white), G: to8(g/n + white), B: to8(bl/n + white), A: 0xff})
		}
	}
	return dst
}

// to8 is a 16-bit channel value as 8 bits, clamped.
func to8(v uint64) uint8 { return uint8(min(v, 0xffff) >> 8) }
