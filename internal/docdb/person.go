package docdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Limits of what a worker may ask for in one request. A request or an answer with all of them at once still fits a
// frame of the records link.
const (
	// MaxValue is the largest sealed value.
	MaxValue = 2 << 20
	// MaxPage and MaxPageBytes bound the records of one page of a listing and the sum of their values. One value is
	// never more than MaxPageBytes, so every page holds at least one record.
	MaxPage      = 500
	MaxPageBytes = MaxValue
	// MaxKeys is how many ids, or group lookups, one filter may name.
	MaxKeys = 500
	// maxID bounds an account's or a person's id, and the lookup part of a record's id.
	maxID = 128
	// maxElements bounds the JSON elements of a request, so that a frame of empty ones does not decode into a
	// hundred times its size.
	maxElements = 20_000
)

// Person is whose documents a caller may touch: the hub's account and person ids.
type Person struct{ Acc, Sub string }

// Valid tells whether both ids are usable. A slash is refused: it separates the parts of a record's id, and with one
// inside, two people could share a prefix.
func (p Person) Valid() bool {
	for _, id := range []string{p.Acc, p.Sub} {
		if id == "" || len(id) > maxID || strings.Contains(id, "/") {
			return false
		}
	}
	return true
}

// Tag names the person in the log without their ids, as internal/supervisor does.
func (p Person) Tag() string {
	h := sha256.Sum256([]byte(p.Acc + "/" + p.Sub))
	return hex.EncodeToString(h[:4])
}

// Prefix is the start of every record id of the person.
func (p Person) Prefix() string { return p.Acc + "/" + p.Sub + "/" }

// End is past every record id of the person: "0" follows "/".
func (p Person) End() string { return p.Acc + "/" + p.Sub + "0" }

// Owns tells whether id is a record id of the person: the prefix, then a lookup.
func (p Person) Owns(id string) bool {
	lookup, ok := strings.CutPrefix(id, p.Prefix())
	return ok && ValidLookup(lookup)
}

// ValidLookup tells whether s can be a lookup of ours: a hex HMAC or a fixed name.
func ValidLookup(s string) bool {
	return s != "" && len(s) <= maxID && strings.IndexFunc(s, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_'
	}) < 0
}

// Filter selects every document of the person; the callers add to it.
func (p Person) Filter() bson.D {
	return bson.D{{Key: "acc", Value: p.Acc}, {Key: "sub", Value: p.Sub}}
}

// ByID selects one document, only if it is the person's.
func (p Person) ByID(id string) bson.D {
	return append(bson.D{{Key: "_id", Value: id}}, p.Filter()...)
}

// ByIDAlone selects the document a write replaces or inserts; the caller has checked that the id is the person's
// (Owns). It must not name the person too: of two writes that both insert the document, MongoDB runs the second again
// by itself only when the filter is the _id alone, and fails it with a duplicate key otherwise.
func ByIDAlone(id string) bson.D { return bson.D{{Key: "_id", Value: id}} }

// ErrRefused is the answer to a request no worker of ours makes: another person's record, an unknown collection, a
// value over its limit. It crosses the link as "internal".
var ErrRefused = errors.New("docdb: a request was refused")

// Decode reads a request's body into v.
func Decode(body []byte, v any) error {
	// Every element but the first of a list or an object follows a comma.
	if bytes.Count(body, []byte{','}) > maxElements || json.Unmarshal(body, v) != nil {
		return ErrRefused
	}
	return nil
}

// Spend asks for room for n more bytes of a person's records (Cost), before they are written; an error refuses them.
type Spend func(ctx context.Context, n int64) error

// MinCost is what a document counts for at least: with its indexes even an empty one takes about that much.
const MinCost = 1 << 10

// Cost is what a document with a value of size bytes counts for.
func Cost(size int) int64 { return int64(size) + MinCost }

// Page is a part of a listing, as it crosses the link.
type Page[T any] struct {
	Records []T `json:"r"`
	// More says that the listing goes on after the last record.
	More bool `json:"more,omitempty"`

	size int
}

// Add appends r, whose value has size bytes, and tells whether it fitted; when it did not, More is set.
func (p *Page[T]) Add(r T, size int) bool {
	if len(p.Records) == MaxPage || (len(p.Records) > 0 && p.size+size > MaxPageBytes) {
		p.More = true
		return false
	}
	p.Records = append(p.Records, r)
	p.size += size
	return true
}

// MaxPageDocs bounds the sum of a page's documents: their values, and up to half a KiB for the rest of each.
const MaxPageDocs = MaxPageBytes + MaxPage<<9

// PageLimit is how many documents to ask the database for when limit are wanted (0: all): one more than a page holds
// tells that there is more.
func PageLimit(limit int) int {
	if limit <= 0 || limit > MaxPage {
		return MaxPage + 1
	}
	return limit
}
