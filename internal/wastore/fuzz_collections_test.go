package wastore

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestEveryCollectionIsPopulatedAndRead pins what the decode fuzzers stand on: populate writes at least one record
// to every collection and there is a reader for each, so a new collection cannot join without fuzz coverage.
func TestEveryCollectionIsPopulatedAndRead(t *testing.T) {
	s, err := NewMemoryDB().Open("acc", "sub", bytes.Repeat([]byte{9}, KeySize))
	require.NoError(t, err)
	populate(t, s)
	for _, c := range Collections() {
		rs, err := s.be.find(context.Background(), c, query{})
		require.NoError(t, err)
		require.NotEmpty(t, rs, "no record in %s", c)
		require.Contains(t, readers, c, "no reader for %s", c)
	}
}

// FuzzDecodeCollection seals arbitrary plaintext as the records of ONE collection (chosen by idx) of a populated
// store and reads it back through the store's methods, starting from that collection's own valid plaintext: errors
// are fine, a panic or a hang is not. FuzzDecode spreads one plaintext over every collection; this one mutates each
// collection's real shape.
func FuzzDecodeCollection(f *testing.F) {
	key := bytes.Repeat([]byte{9}, KeySize)
	db := NewMemoryDB()
	s, err := db.Open("acc", "sub", key)
	require.NoError(f, err)
	populate(f, s)
	ctx := context.Background()
	colls := Collections()
	for i, c := range colls {
		rs, err := s.be.find(ctx, c, query{})
		require.NoError(f, err)
		for _, r := range rs {
			plain, err := s.seal.aead.Open(nil, r.V[1:1+nonceSize], r.V[1+nonceSize:], s.seal.additional(c, lookupOf(s.prefix, r.ID)))
			require.NoError(f, err)
			f.Add(uint8(i), plain)
		}
	}
	f.Add(uint8(0), []byte{5, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, idx uint8, plain []byte) {
		c := colls[int(idx)%len(colls)]
		rs, err := s.be.find(ctx, c, query{})
		require.NoError(t, err)
		orig := make([][]byte, len(rs))
		ops := make([]op, len(rs))
		for i := range rs {
			orig[i] = rs[i].V
			rs[i].V = s.seal.sealRaw(c, lookupOf(s.prefix, rs[i].ID), plain)
			ops[i] = putOp(rs[i])
		}
		require.NoError(t, s.be.write(ctx, c, ops))
		fresh, err := db.Open("acc", "sub", key)
		require.NoError(t, err)
		_ = readers[c](ctx, fresh)
		_, _ = fresh.GetAllAppStateSyncKeys(ctx)
		_, _ = fresh.GetLatestAppStateSyncKeyID(ctx)
		_, _ = fresh.GetOrGenPreKeys(ctx, 2)
		_ = fresh.FillLIDCache(ctx)
		// Put the valid values back so every iteration starts from the same store.
		for i := range rs {
			rs[i].V = orig[i]
			ops[i] = putOp(rs[i])
		}
		require.NoError(t, s.be.write(ctx, c, ops))
	})
}
