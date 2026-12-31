package preview

import (
	"bytes"
	"encoding/binary"
	"image/gif"
)

// The caps checked from an image's header before it is decoded (pixels are width × height).
const (
	// MaxPixels bounds any image: the assistant gets 800 px, and 16 MP covers every phone photo.
	MaxPixels = 16_000_000
	// MaxScans bounds the scans of a JPEG: Go's decoder walks every block once per scan and has no limit of its own,
	// so 10 MiB of tiny scans would take an hour of CPU. Encoders write at most 10 (libjpeg's progressive script).
	MaxScans = 12
	// MaxInterlaced bounds an interlaced (Adam7) PNG, which decodes each of its seven passes into an image of its own.
	MaxInterlaced = 4_000_000
	// MaxCMYK bounds a 4-component (CMYK or YCCK) JPEG, which is converted into one more image after it is decoded.
	MaxCMYK = 8_000_000
	// MaxDeep bounds a 16-bit PNG: 8 bytes a pixel decoded.
	MaxDeep = 8_000_000
	// Budget bounds what one decode may allocate by the estimate of decodeCost, with what the scaling and encoding
	// take on top (overhead).
	Budget = 96 << 20
	// overhead is what scaling and encoding take beyond the decoded image: the 800 px RGBA picture, the JPEG encoder's
	// buffers and the answer.
	overhead = 4 << 20
)

// checked is an image that passed the header checks: its format, size and the estimated bytes its decode allocates.
type checked struct {
	format string // "jpeg", "png", "gif"
	w, h   int
	cost   int64
}

// check reads the header of data (already sniffed as format) and refuses, before anything is decoded, an image over
// the caps or whose estimated decode cost is over Budget: ErrTooLarge. A header that does not parse is ErrNotImage.
func check(format string, data []byte) (checked, error) {
	var c checked
	var err error
	switch format {
	case "jpeg":
		c, err = checkJPEG(data)
	case "png":
		c, err = checkPNG(data)
	case "gif":
		c, err = checkGIF(data)
	default:
		return checked{}, ErrNotImage
	}
	if err != nil {
		return checked{}, err
	}
	if c.cost+overhead > Budget {
		return checked{}, tooLarge("decode budget")
	}
	return c, nil
}

// pixels is w × h, refusing an empty image or one over MaxPixels (the product of two positive 32-bit values fits an
// int64).
func pixels(w, h int64) (int64, error) {
	if w <= 0 || h <= 0 {
		return 0, ErrNotImage
	}
	if p := w * h; p <= MaxPixels {
		return p, nil
	}
	return 0, tooLarge("pixels")
}

// jpegComp is a frame component: its sampling factors.
type jpegComp struct {
	id   byte
	h, v int64
}

// checkJPEG walks the markers of a JPEG without decoding it: one baseline, extended or progressive Huffman frame
// (the ones Go decodes), at most MaxScans scans, and the cost of Go's decoder for its components: the component
// planes, for a 4-component image the CMYK image made from them, for an RGB one the RGBA image, and for a
// progressive one a 64 × int32 coefficient block per 8 × 8 block of every component (decoder.progCoeffs).
func checkJPEG(data []byte) (checked, error) {
	if len(data) < 4 || data[0] != 0xFF || data[1] != 0xD8 {
		return checked{}, ErrNotImage
	}
	var (
		w, h        int64
		comps       []jpegComp
		progressive bool
		frames      int
		scans       int
		jfif        bool
		adobe       = -1 // the APP14 transform, -1 without APP14
	)
	i := 2
	for {
		if i >= len(data) || data[i] != 0xFF {
			return checked{}, ErrNotImage
		}
		for i < len(data) && data[i] == 0xFF { // fill bytes
			i++
		}
		if i >= len(data) {
			return checked{}, ErrNotImage
		}
		m := data[i]
		i++
		switch {
		case m == 0xD9: // EOI
			i = len(data)
		case m == 0x01 || m >= 0xD0 && m <= 0xD7: // TEM, RSTn: no length
			continue
		}
		if i >= len(data) {
			break
		}
		if i+2 > len(data) {
			return checked{}, ErrNotImage
		}
		n := int(binary.BigEndian.Uint16(data[i:]))
		if n < 2 || i+n > len(data) {
			return checked{}, ErrNotImage
		}
		seg := data[i+2 : i+n]
		i += n
		switch m {
		case 0xC0, 0xC1, 0xC2: // SOF0 baseline, SOF1 extended, SOF2 progressive
			frames++
			if frames > 1 {
				return checked{}, ErrNotImage
			}
			progressive = m == 0xC2
			var err error
			if w, h, comps, err = jpegFrame(seg); err != nil {
				return checked{}, err
			}
		case 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF: // lossless, hierarchical, arithmetic
			return checked{}, ErrNotImage
		case 0xE0:
			jfif = jfif || bytes.HasPrefix(seg, []byte("JFIF\x00"))
		case 0xEE:
			if len(seg) >= 12 && bytes.HasPrefix(seg, []byte("Adobe")) {
				adobe = int(seg[11])
			}
		case 0xDA: // SOS: the entropy-coded data follows, up to the next marker that is not a stuffed byte or RSTn
			scans++
			if scans > MaxScans {
				return checked{}, tooLarge("scans")
			}
			for i+1 < len(data) && (data[i] != 0xFF || data[i+1] == 0x00 || data[i+1] == 0xFF ||
				data[i+1] >= 0xD0 && data[i+1] <= 0xD7) {
				i++
			}
			if i+1 >= len(data) {
				i = len(data) // a truncated last scan: the decoder reports it
			}
		}
	}
	if frames == 0 || scans == 0 {
		return checked{}, ErrNotImage
	}
	px, err := pixels(w, h)
	if err != nil {
		return checked{}, err
	}
	if len(comps) == 4 && px > MaxCMYK {
		return checked{}, tooLarge("cmyk")
	}
	return checked{format: "jpeg", w: int(w), h: int(h), cost: jpegCost(w, h, comps, progressive, jfif, adobe)}, nil
}

// jpegFrame reads a SOF segment: 8-bit precision, 1, 3 or 4 components with sampling factors 1 to 4.
func jpegFrame(seg []byte) (w, h int64, comps []jpegComp, err error) {
	if len(seg) < 6 || seg[0] != 8 {
		return 0, 0, nil, ErrNotImage
	}
	h, w = int64(binary.BigEndian.Uint16(seg[1:])), int64(binary.BigEndian.Uint16(seg[3:]))
	nf := int(seg[5])
	if nf != 1 && nf != 3 && nf != 4 || len(seg) != 6+3*nf {
		return 0, 0, nil, ErrNotImage
	}
	for k := range nf {
		c := seg[6+3*k:]
		hv := jpegComp{id: c[0], h: int64(c[1] >> 4), v: int64(c[1] & 0x0F)}
		if hv.h < 1 || hv.h > 4 || hv.v < 1 || hv.v > 4 {
			return 0, 0, nil, ErrNotImage
		}
		if nf == 1 {
			hv.h, hv.v = 1, 1 // as Go's decoder: a single component is never interleaved
		}
		comps = append(comps, hv)
	}
	return w, h, comps, nil
}

// jpegCost is what Go's decoder allocates for a frame, at least: per component a plane of (8·h·mxx) × (8·v·myy)
// bytes (and a coefficient block of 256 bytes per 8 × 8 block when progressive), and the 4-byte-a-pixel image a
// CMYK, YCCK or RGB frame is converted into.
func jpegCost(w, h int64, comps []jpegComp, progressive, jfif bool, adobe int) int64 {
	var hmax, vmax int64 = 1, 1
	for _, c := range comps {
		hmax, vmax = max(hmax, c.h), max(vmax, c.v)
	}
	mxx, myy := (w+8*hmax-1)/(8*hmax), (h+8*vmax-1)/(8*vmax)
	full := 8 * hmax * mxx * 8 * vmax * myy
	var cost int64
	for _, c := range comps {
		blocks := mxx * c.h * myy * c.v
		cost += blocks * 64
		if progressive {
			cost += blocks * 256
		}
	}
	rgb := len(comps) == 3 && !jfif && (adobe == 0 || comps[0].id == 'R' && comps[1].id == 'G' && comps[2].id == 'B')
	if len(comps) == 4 || rgb {
		cost += 4 * full
	}
	return cost
}

// checkPNG reads a PNG's IHDR: the decoded image (8 bytes a pixel at 16 bits, 1 for a palette, else 4: a
// transparency chunk can turn gray into NRGBA), twice for an interlaced one (the full image and its passes), and the
// decoder's two rows.
func checkPNG(data []byte) (checked, error) {
	const sig = "\x89PNG\r\n\x1a\n"
	if len(data) < 33 || string(data[:8]) != sig || string(data[12:16]) != "IHDR" ||
		binary.BigEndian.Uint32(data[8:]) != 13 {
		return checked{}, ErrNotImage
	}
	w, h := int64(binary.BigEndian.Uint32(data[16:])), int64(binary.BigEndian.Uint32(data[20:]))
	depth, ctype, interlace := int64(data[24]), data[25], data[28]
	if w > 1<<31-1 || h > 1<<31-1 {
		return checked{}, tooLarge("pixels")
	}
	px, err := pixels(w, h)
	if err != nil {
		return checked{}, err
	}
	var channels int64
	switch ctype {
	case 0, 3:
		channels = 1
	case 2:
		channels = 3
	case 4:
		channels = 2
	case 6:
		channels = 4
	default:
		return checked{}, ErrNotImage
	}
	switch depth {
	case 1, 2, 4, 8, 16:
	default:
		return checked{}, ErrNotImage
	}
	if interlace > 1 {
		return checked{}, ErrNotImage
	}
	if depth == 16 && px > MaxDeep {
		return checked{}, tooLarge("16-bit")
	}
	if interlace == 1 && px > MaxInterlaced {
		return checked{}, tooLarge("interlaced")
	}
	var bpp int64 = 4
	switch {
	case depth == 16:
		bpp = 8
	case ctype == 3:
		bpp = 1
	}
	cost := px * bpp
	if interlace == 1 {
		cost *= 2
	}
	cost += 2 * (1 + (channels*depth*w+7)/8)
	return checked{format: "png", w: int(w), h: int(h), cost: cost}, nil
}

// checkGIF reads a GIF's logical screen: its first frame decodes into a paletted image (a byte a pixel) no larger.
func checkGIF(data []byte) (checked, error) {
	cfg, err := gif.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return checked{}, ErrNotImage
	}
	px, err := pixels(int64(cfg.Width), int64(cfg.Height))
	if err != nil {
		return checked{}, err
	}
	return checked{format: "gif", w: cfg.Width, h: cfg.Height, cost: px}, nil
}
