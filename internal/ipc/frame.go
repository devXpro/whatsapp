// Package ipc carries one person's account.Account between the main process and that person's worker process,
// over a connected stream socket.
//
// The wire is a sequence of frames: a 4-byte big-endian length, then that many bytes of JSON. The first frame
// from the main process is the account.WorkerParams hand-off (ReadParams, WriteParams); the worker answers with a
// ready frame once its Account is open (Serve); then the main process sends requests and the worker answers them,
// many at once, matched by request id. A request carries its deadline, and a cancel frame stops it on the worker.
//
// Errors cross as account.Error codes only. An error that is not an account error (or a context error) crosses as
// the generic code "internal": an internal error string can hold personal data, so it never leaves the worker.
package ipc

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// MaxFrame is the largest frame either side accepts or sends: the media answers are the large ones.
const MaxFrame = 16 << 20

// MaxMedia is the largest media item a client asks the worker for: its base64 in JSON stays below MaxFrame.
const MaxMedia = 11 << 20

// ErrFrameTooLarge is returned for a frame longer than the limit; the stream is unusable afterwards.
var ErrFrameTooLarge = errors.New("ipc: a frame is too large")

// errEmptyFrame is returned for a zero-length frame, which no sender writes.
var errEmptyFrame = errors.New("ipc: an empty frame")

// Frame kinds.
const (
	kindRequest  = "req"
	kindResponse = "res"
	kindCancel   = "cancel"
	kindReady    = "ready"
)

// frame is the envelope of every frame after the params.
type frame struct {
	Kind     string          `json:"k"`
	ID       uint64          `json:"id,omitempty"`
	Method   string          `json:"m,omitempty"`
	Deadline time.Time       `json:"dl,omitzero"`
	Body     json.RawMessage `json:"b,omitempty"`
	Err      string          `json:"e,omitempty"`
}

// readFrame reads one frame of at most limit bytes. It allocates only after the length is checked.
func readFrame(r io.Reader, limit uint32) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return nil, errEmptyFrame
	}
	if n > limit {
		return nil, ErrFrameTooLarge
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return buf, nil
}

// marshal is v as JSON without HTML escaping: json.Marshal writes each <, > and & as 6 bytes, so a text of them
// would grow sixfold on the wire (and RawMessage bodies are re-escaped the same way).
func marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// encodeFrame prefixes body with its length; it refuses a body over MaxFrame.
func encodeFrame(body []byte) ([]byte, error) {
	if len(body) == 0 {
		return nil, errEmptyFrame
	}
	if len(body) > MaxFrame {
		return nil, ErrFrameTooLarge
	}
	out := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(out, uint32(len(body))) //nolint:gosec // G115: bounded by MaxFrame above
	copy(out[4:], body)
	return out, nil
}

// decodeFrame parses an envelope; it never echoes the bytes in its error.
func decodeFrame(raw []byte) (frame, error) {
	var f frame
	if err := json.Unmarshal(raw, &f); err != nil {
		return frame{}, errors.New("ipc: a malformed frame")
	}
	switch f.Kind {
	case kindRequest, kindResponse, kindCancel, kindReady:
	default:
		return frame{}, fmt.Errorf("ipc: an unknown frame kind (%d bytes)", len(f.Kind))
	}
	return f, nil
}
