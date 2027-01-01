// Package ipc carries requests between the main process and one person's worker over connected streams, the worker's
// links. On the account link the main process asks (Client) and the worker serves the person's account.Account
// (Serve); on the records link the worker asks (Caller) for that person's sealed records and the main process answers
// (ServeCalls). Each link has one asking side, so neither can wait for itself.
//
// The wire is a sequence of frames: a 4-byte big-endian length, then that many bytes of JSON. The first frame on
// the account link, from the main process, is the account.WorkerParams hand-off (ReadParams, WriteParams). The
// answering side of a link sends a ready frame (the worker's, once its Account is open); then the asking side sends
// requests and the other answers them, many at once, matched by request id. A request carries its deadline, and a
// cancel frame stops it. An answering side that is told to stop says goodbye before it closes the link, so the other
// can tell that from a crash (Caller.SaidBye).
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

// maxAnswer is the largest answer to a request for anything but media.
const maxAnswer = 4 << 20

// answerLimit is the largest answer to a request of method.
func answerLimit(method string) int {
	if method == mMedia || method == mPreview {
		return MaxFrame
	}
	return maxAnswer
}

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
	kindBye      = "bye" // the answering side ends because it was told to, not because it broke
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
	n, err := readLength(r, limit)
	if err != nil {
		return nil, err
	}
	return readBody(r, n)
}

// readLength reads a frame's length prefix.
func readLength(r io.Reader, limit uint32) (uint32, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return 0, errEmptyFrame
	}
	if n > limit {
		return 0, ErrFrameTooLarge
	}
	return n, nil
}

// readBody reads the n bytes after the prefix.
func readBody(r io.Reader, n uint32) ([]byte, error) {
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
	case kindRequest, kindResponse, kindCancel, kindReady, kindBye:
	default:
		return frame{}, fmt.Errorf("ipc: an unknown frame kind (%d bytes)", len(f.Kind))
	}
	return f, nil
}
