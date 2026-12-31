package ipc

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"

	"github.com/devXpro/whatsapp/internal/account"
)

// maxParams is the limit of the params frame.
const maxParams = 64 << 10

// dataKeySize is the size of a person's data key (vault.KeySize).
const dataKeySize = 32

var nullKey = []byte(`"data_key":null`)

// WriteParams sends the worker its params: the first frame on a fresh socket. It then zeroes p.DataKey and the
// buffer it wrote (best effort), so the key does not linger in the main process. The key is base64-encoded into
// that buffer by hand, never through the JSON encoder's pooled buffers.
func WriteParams(w io.Writer, p *account.WorkerParams) error {
	defer clear(p.DataKey)
	if err := checkParams(p); err != nil {
		return err
	}
	q := *p
	q.DataKey = nil
	head, err := json.Marshal(q)
	if err != nil {
		return errors.New("ipc: the params do not encode")
	}
	i := bytes.Index(head, nullKey)
	if i < 0 {
		return errors.New("ipc: the params do not encode")
	}
	keyLen := base64.StdEncoding.EncodedLen(len(p.DataKey))
	n := len(head) - len(nullKey) + len(`"data_key":""`) + keyLen
	out := make([]byte, 4+n)
	defer clear(out)
	binary.BigEndian.PutUint32(out, uint32(n)) //nolint:gosec // G115: a few hundred bytes
	body := out[4:]
	k := copy(body, head[:i])
	k += copy(body[k:], `"data_key":"`)
	base64.StdEncoding.Encode(body[k:k+keyLen], p.DataKey)
	k += keyLen
	k += copy(body[k:], `"`)
	copy(body[k:], head[i+len(nullKey):])
	if _, err := w.Write(out); err != nil {
		return errors.New("ipc: the params cannot be sent")
	}
	return nil
}

// ReadParams reads the params frame on the worker side and zeroes the bytes it read (best effort).
func ReadParams(r io.Reader) (account.WorkerParams, error) {
	raw, err := readFrame(r, maxParams)
	if err != nil {
		return account.WorkerParams{}, errors.New("ipc: the params cannot be read")
	}
	defer clear(raw)
	var p account.WorkerParams
	if err := json.Unmarshal(raw, &p); err != nil {
		return account.WorkerParams{}, errors.New("ipc: the params do not decode")
	}
	if err := checkParams(&p); err != nil {
		clear(p.DataKey)
		return account.WorkerParams{}, err
	}
	return p, nil
}

func checkParams(p *account.WorkerParams) error {
	if p.Account == "" || p.Person == "" {
		return errors.New("ipc: the params name no person")
	}
	if len(p.DataKey) != dataKeySize {
		return errors.New("ipc: the params carry no valid data key")
	}
	return nil
}
