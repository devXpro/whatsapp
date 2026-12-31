package wastore

import (
	"bytes"
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// FuzzOpen feeds arbitrary bytes to the unseal path: nothing panics, and nothing but the one valid value opens.
func FuzzOpen(f *testing.F) {
	s, err := NewMemory("acc", "sub", bytes.Repeat([]byte{7}, KeySize))
	if err != nil {
		f.Fatal(err)
	}
	valid, err := s.seal.seal(collNCTSalt, nctSaltLookup, nctSaltPayload{Salt: []byte("salt")})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid)
	f.Add(valid[:len(valid)-1])
	f.Add([]byte{sealVersion})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, sealed []byte) {
		// Each fuzz worker seals its own valid value (a fresh nonce), so what opens must be one of them: a seal of
		// "salt" by this key, never anything else.
		var p nctSaltPayload
		err := s.openRecord(collNCTSalt, record{ID: s.rid(nctSaltLookup), Acc: "acc", Sub: "sub", V: sealed}, &p)
		if err == nil && (string(p.Salt) != "salt" || len(sealed) != len(valid)) {
			t.Fatalf("a value that was not sealed here opened")
		}
		var d devicePayload
		_ = s.seal.open(collDevice, deviceLookup, sealed, &d)
	})
}

// FuzzDecode seals arbitrary plaintext as every record of a populated store (as if the format were wrong or a bug
// wrote it) and reads each through the store's own methods: errors are fine, a panic is not.
func FuzzDecode(f *testing.F) {
	key := bytes.Repeat([]byte{9}, KeySize)
	db := NewMemoryDB()
	s, err := db.Open("acc", "sub", key)
	if err != nil {
		f.Fatal(err)
	}
	populate(f, s)
	seeds := []any{
		devicePayload{JID: "1@s.whatsapp.net", NoiseKey: make([]byte, 32), IdentityKey: make([]byte, 32),
			SignedPreKey: make([]byte, 32), SignedPreKeySig: make([]byte, 64), FacebookUUID: make([]byte, 3)},
		devicePayload{JID: "1.2.3@s", NoiseKey: make([]byte, 32), IdentityKey: make([]byte, 32),
			SignedPreKey: make([]byte, 32), SignedPreKeySig: make([]byte, 64), RegistrationID: -1},
		preKeyPayload{ID: 1 << 30, Priv: make([]byte, 32)},
		appStateVersionPayload{Name: "x", Version: 0, Hash: make([]byte, 128)},
		contactPayload{JID: "a:b:c@x"},
		identityPayload{Key: make([]byte, 3)},
		msgSecretPayload{Sender: "1.x@s"},
		bson.D{{Key: "plaintext", Value: 5}},
	}
	for _, v := range seeds {
		b, err := bson.Marshal(v)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{5, 0, 0, 0, 0})
	f.Add([]byte("not bson at all"))
	ctx := context.Background()
	f.Fuzz(func(t *testing.T, plain []byte) {
		for _, c := range Collections() {
			rs, err := s.be.find(ctx, c, query{})
			if err != nil {
				t.Fatal(err)
			}
			for i := range rs {
				rs[i].V = s.seal.sealRaw(c, lookupOf(s.prefix, rs[i].ID), plain)
			}
			ops := make([]op, len(rs))
			for i := range rs {
				ops[i] = putOp(rs[i])
			}
			if err := s.be.write(ctx, c, ops); err != nil {
				t.Fatal(err)
			}
		}
		fresh, err := db.Open("acc", "sub", key)
		if err != nil {
			t.Fatal(err)
		}
		for _, read := range readers {
			_ = read(ctx, fresh)
		}
		_, _ = fresh.GetAllAppStateSyncKeys(ctx)
		_, _ = fresh.GetLatestAppStateSyncKeyID(ctx)
		_, _ = fresh.GetOrGenPreKeys(ctx, 2)
		_ = fresh.FillLIDCache(ctx)
	})
}
