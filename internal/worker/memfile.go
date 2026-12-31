package worker

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"time"
)

// errCap is returned when a download grows past its cap.
var errCap = errors.New("worker: the download is larger than allowed")

// memFile is a whatsmeow.File in memory with a hard size cap: whatsmeow's DownloadToFile copies the response body
// without a limit (download-to-file.go:206), so the cap here is what bounds a download. No temporary file is
// written anywhere.
type memFile struct {
	buf []byte
	pos int64
	max int64
}

func newMemFile(maxBytes int64) *memFile { return &memFile{max: maxBytes} }

// newMemFileSized is a memFile whose buffer starts at size bytes of capacity (at most maxBytes): a download of a
// known length then never grows it by doubling.
func newMemFileSized(maxBytes, size int64) *memFile {
	return &memFile{max: maxBytes, buf: make([]byte, 0, max(0, min(size, maxBytes)))}
}

func (f *memFile) Read(p []byte) (int, error) {
	if f.pos >= int64(len(f.buf)) {
		return 0, io.EOF
	}
	n := copy(p, f.buf[f.pos:])
	f.pos += int64(n)
	return n, nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("worker: negative offset")
	}
	if off >= int64(len(f.buf)) {
		return 0, io.EOF
	}
	n := copy(p, f.buf[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) Write(p []byte) (int, error) {
	n, err := f.WriteAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *memFile) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("worker: negative offset")
	}
	if off > f.max || int64(len(p)) > f.max-off { // off+len(p) could overflow
		return 0, errCap
	}
	end := off + int64(len(p))
	if end > int64(len(f.buf)) {
		if end > int64(cap(f.buf)) {
			c := max(end, 2*int64(cap(f.buf)))
			c = min(c, f.max)
			nb := make([]byte, len(f.buf), c)
			copy(nb, f.buf)
			f.buf = nb
		}
		f.buf = f.buf[:end]
	}
	copy(f.buf[off:], p)
	return len(p), nil
}

func (f *memFile) Seek(offset int64, whence int) (int64, error) {
	var p int64
	switch whence {
	case io.SeekStart:
		p = offset
	case io.SeekCurrent:
		p = f.pos + offset
	case io.SeekEnd:
		p = int64(len(f.buf)) + offset
	default:
		return 0, errors.New("worker: bad whence")
	}
	if p < 0 {
		return 0, errors.New("worker: negative position")
	}
	f.pos = p
	return p, nil
}

func (f *memFile) Truncate(size int64) error {
	if size < 0 || size > f.max {
		return errCap
	}
	if size <= int64(len(f.buf)) {
		f.buf = f.buf[:size]
		return nil
	}
	_, err := f.WriteAt(make([]byte, size-int64(len(f.buf))), int64(len(f.buf)))
	return err
}

func (f *memFile) Stat() (os.FileInfo, error) { return memInfo{size: int64(len(f.buf))}, nil }

// Bytes answers the content.
func (f *memFile) Bytes() []byte { return f.buf }

type memInfo struct{ size int64 }

func (memInfo) Name() string       { return "download" }
func (i memInfo) Size() int64      { return i.size }
func (memInfo) Mode() fs.FileMode  { return 0o600 }
func (memInfo) ModTime() time.Time { return time.Time{} }
func (memInfo) IsDir() bool        { return false }
func (memInfo) Sys() any           { return nil }
