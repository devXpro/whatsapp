package wastore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMemory(t *testing.T) {
	runSuite(t, func(*testing.T) harness {
		db := NewMemoryDB()
		return harness{open: func(t *testing.T, acc, sub string, key []byte) *Store {
			s, err := db.Open(acc, sub, key)
			require.NoError(t, err)
			return s
		}}
	})
}

func TestNewMemory(t *testing.T) {
	s, err := NewMemory("acc", "sub", newKey())
	require.NoError(t, err)
	require.NotNil(t, s)
	_, err = NewMemory("acc", "sub", make([]byte, 16))
	require.ErrorIs(t, err, ErrInvalidKey)
	_, err = NewMemory("", "sub", newKey())
	require.Error(t, err)
	_, err = NewMemory("acc", "", newKey())
	require.Error(t, err)
}

func TestDecodeRecordValidates(t *testing.T) {
	good, err := bson.Marshal(record{ID: "x", Acc: "a", Sub: "b", V: []byte{1}})
	require.NoError(t, err)
	r, err := decodeRecord(good)
	require.NoError(t, err)
	require.Equal(t, "x", r.ID)
	for _, bad := range [][]byte{nil, {5, 0, 0, 0}, good[:len(good)-3], append([]byte{0xff, 0xff, 0, 0}, good[4:]...)} {
		_, err := decodeRecord(bad)
		require.ErrorIs(t, err, errMalformed, "%x", bad)
	}
}
