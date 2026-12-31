package vault

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWrap(t *testing.T) {
	kek := NewDataKey()
	dk := NewDataKey()
	w, err := Wrap(kek, dk, "acc_a", "per_1")
	require.NoError(t, err)
	assert.False(t, bytes.Contains(w, dk))

	got, err := Unwrap(kek, w, "acc_a", "per_1")
	require.NoError(t, err)
	assert.Equal(t, dk, got)
	_, err = Unwrap(kek, w, "acc_b", "per_1")
	require.ErrorIs(t, err, ErrOpen, "a key wrapped for one account does not open for another")
	_, err = Unwrap(kek, w, "acc_a", "per_2")
	require.ErrorIs(t, err, ErrOpen, "a key wrapped for one person does not open for another")
	_, err = Unwrap(NewDataKey(), w, "acc_a", "per_1")
	require.ErrorIs(t, err, ErrOpen)

}

func TestLoadKEK(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "kek")
	require.NoError(t, os.WriteFile(good, []byte(base64.StdEncoding.EncodeToString(NewDataKey())+"\n"), 0o600))
	k, err := LoadKEK(good)
	require.NoError(t, err)
	assert.Len(t, k, KeySize)

	bad := filepath.Join(dir, "bad")
	require.NoError(t, os.WriteFile(bad, []byte("c2hvcnQ="), 0o600))
	_, err = LoadKEK(bad)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "c2hvcnQ")
	_, err = LoadKEK(filepath.Join(dir, "missing"))
	require.Error(t, err)
}

func TestZero(t *testing.T) {
	b := []byte{1, 2, 3}
	Zero(b)
	assert.Equal(t, []byte{0, 0, 0}, b)
}
