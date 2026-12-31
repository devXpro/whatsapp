package worker

import (
	"bytes"
	"compress/zlib"
	"testing"
)

// FuzzHistoryBlob: any inline payload is inflated within the cap and its header parsed without a panic.
func FuzzHistoryBlob(f *testing.F) {
	f.Add([]byte("x"))
	f.Add(zipF(make([]byte, 1<<16)))
	f.Fuzz(func(t *testing.T, data []byte) {
		raw, err := inflate(data, 1<<20)
		if err != nil {
			return
		}
		if len(raw) > 1<<20 {
			t.Fatalf("inflated %d bytes past the cap", len(raw))
		}
		_, _ = historyHeader(raw)
	})
}

func zipF(raw []byte) []byte {
	var b bytes.Buffer
	w := zlib.NewWriter(&b)
	_, _ = w.Write(raw)
	_ = w.Close()
	return b.Bytes()
}
