package wastore

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// KeySize is the size of a person's data key.
const KeySize = 32

const (
	sealVersion = 1
	nonceSize   = 12
)

// Errors of the sealing layer. Neither ever carries a stored value.
var (
	// ErrInvalidKey is returned when a data key is not KeySize bytes.
	ErrInvalidKey = errors.New("wastore: a data key is 32 bytes")
	// ErrOpen is returned when a stored value does not open: another person's key, a value moved to another record,
	// or tampering. A value that does not open is never returned as something else.
	ErrOpen = errors.New("wastore: a stored value does not open")
)

// sealer seals and opens one person's values and computes their lookup keys.
type sealer struct {
	aead   cipher.AEAD
	lookup []byte // the HMAC-SHA256 key of lookups
	aad    string // "whatsapp/<acc>/<sub>/"
}

func newSealer(dataKey []byte, acc, sub string) (*sealer, error) {
	if len(dataKey) != KeySize {
		return nil, ErrInvalidKey
	}
	sealKey, err := hkdf.Key(sha256.New, dataKey, nil, "seal", KeySize)
	if err != nil {
		return nil, fmt.Errorf("wastore: deriving the seal key: %w", err)
	}
	lookupKey, err := hkdf.Key(sha256.New, dataKey, nil, "lookup", KeySize)
	if err != nil {
		return nil, fmt.Errorf("wastore: deriving the lookup key: %w", err)
	}
	block, err := aes.NewCipher(sealKey)
	if err != nil {
		return nil, fmt.Errorf("wastore: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("wastore: %w", err)
	}
	return &sealer{aead: aead, lookup: lookupKey, aad: "whatsapp/" + acc + "/" + sub + "/"}, nil
}

// key is the lookup of a record: HMAC-SHA256 of the collection, a tag that keeps the record key ("k") apart from
// the group keys ("g", "p"), and the parts, each length-prefixed so that no two part lists collide.
func (s *sealer) key(coll, tag string, parts ...string) []byte {
	m := hmac.New(sha256.New, s.lookup)
	var n [binary.MaxVarintLen64]byte
	for _, p := range append([]string{coll, tag}, parts...) {
		m.Write(n[:binary.PutUvarint(n[:], uint64(len(p)))])
		m.Write([]byte(p))
	}
	return m.Sum(nil)
}

// id is the lookup of a record as it appears in the record's _id.
func (s *sealer) id(coll string, parts ...string) string {
	return hex.EncodeToString(s.key(coll, "k", parts...))
}

// group is a group lookup ("g" or "p"): the records that share it are found or deleted together.
func (s *sealer) group(coll, tag string, parts ...string) []byte { return s.key(coll, tag, parts...) }

func (s *sealer) additional(coll, lookup string) []byte {
	return []byte(s.aad + coll + "/" + lookup)
}

// seal encodes v as BSON and seals it for the record lookup of coll.
func (s *sealer) seal(coll, lookup string, v any) ([]byte, error) {
	plain, err := bson.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("wastore: encoding a %s value: %w", coll, err)
	}
	return s.sealRaw(coll, lookup, plain), nil
}

// sealRaw seals plain for the record lookup of coll: the version byte, a fresh nonce, the ciphertext and its tag.
func (s *sealer) sealRaw(coll, lookup string, plain []byte) []byte {
	out := make([]byte, 1+nonceSize, 1+nonceSize+len(plain)+s.aead.Overhead())
	out[0] = sealVersion
	_, _ = rand.Read(out[1:]) // crypto/rand.Read never fails
	return s.aead.Seal(out, out[1:], plain, s.additional(coll, lookup))
}

// open opens a value seal made for the same record of coll and decodes it into v.
func (s *sealer) open(coll, lookup string, sealed []byte, v any) error {
	if len(sealed) < 1+nonceSize+s.aead.Overhead() || sealed[0] != sealVersion {
		return fmt.Errorf("wastore: %s: %w", coll, ErrOpen)
	}
	plain, err := s.aead.Open(nil, sealed[1:1+nonceSize], sealed[1+nonceSize:], s.additional(coll, lookup))
	if err != nil {
		return fmt.Errorf("wastore: %s: %w", coll, ErrOpen)
	}
	// Validate first: mongo-driver v2.10.1 can loop forever decoding malformed BSON into a struct (FuzzDecode).
	if err := bson.Raw(plain).Validate(); err != nil {
		return fmt.Errorf("wastore: decoding a %s value: %w", coll, ErrInvalidValue)
	}
	if err := bson.Unmarshal(plain, v); err != nil {
		return fmt.Errorf("wastore: decoding a %s value: %w", coll, ErrInvalidValue)
	}
	return nil
}

// ErrInvalidValue is returned when a value opens but does not hold what its collection keeps (it can only come
// from a bug or an older format: tampering is caught by ErrOpen first).
var ErrInvalidValue = errors.New("wastore: a stored value is not valid")

// lookupOf is the lookup part of a record id "<acc>/<sub>/<lookup>", or "" when the id is not the person's.
func lookupOf(prefix, id string) string {
	l, ok := strings.CutPrefix(id, prefix)
	if !ok {
		return ""
	}
	return l
}
