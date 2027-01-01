package wastore

import (
	"context"
	"errors"
	"slices"

	"github.com/devXpro/whatsapp/internal/docdb"
)

// The collections of the store, one per upstream table. Every record carries the person's acc and sub.
const (
	collDevice        = "wa_device"
	collIdentities    = "wa_identities"
	collSessions      = "wa_sessions"
	collPreKeys       = "wa_prekeys"
	collSenderKeys    = "wa_sender_keys"
	collAppStateKeys  = "wa_appstate_sync_keys"
	collAppStateVers  = "wa_appstate_versions"
	collAppStateMACs  = "wa_appstate_mutation_macs"
	collContacts      = "wa_contacts"
	collChatSettings  = "wa_chat_settings"
	collMsgSecrets    = "wa_msg_secrets" //nolint:gosec // G101: a collection name, not a credential
	collPrivacyTokens = "wa_privacy_tokens"
	collNCTSalt       = "wa_nct_salt"
	collLIDMap        = "wa_lid_map"
	collEventBuffer   = "wa_event_buffer"
	collRetryBuffer   = "wa_retry_buffer"
)

// collection is a collection and the plain fields its queries use (each gets an index).
type collection struct {
	name    string
	g, p, n bool
}

// Collections lists every collection the store writes, so a caller can check that a person left nothing behind.
func Collections() []string {
	out := make([]string, len(collections))
	for i, c := range collections {
		out[i] = c.name
	}
	return out
}

var collections = []collection{
	{name: collDevice},
	{name: collIdentities, g: true},
	{name: collSessions, g: true},
	{name: collPreKeys, n: true},
	{name: collSenderKeys, g: true},
	{name: collAppStateKeys, n: true},
	{name: collAppStateVers},
	{name: collAppStateMACs, g: true, p: true},
	{name: collContacts},
	{name: collChatSettings},
	{name: collMsgSecrets},
	{name: collPrivacyTokens, n: true},
	{name: collNCTSalt},
	{name: collLIDMap, g: true},
	{name: collEventBuffer, n: true},
	{name: collRetryBuffer, n: true},
}

// record is a stored document. ID is "<acc>/<sub>/<lookup>": the lookup is the hex HMAC of the record's key (or a
// fixed name for a person's single records), and it is the record part of the sealed value's associated data.
type record struct {
	ID  string `bson:"_id" json:"id"`
	Acc string `bson:"acc" json:"-"` // never crosses the link: each side knows whose records these are
	Sub string `bson:"sub" json:"-"`
	G   []byte `bson:"g,omitempty" json:"g,omitzero"` // group lookup: the records deleted or migrated together (e.g. one phone's sessions)
	P   []byte `bson:"p,omitempty" json:"p,omitzero"` // parent lookup: the records deleted with their parent (an app-state collection's MACs)
	N   int64  `bson:"n" json:"n,omitempty"`          // a plain number the queries sort or compare by; 0 when unused
	F   bool   `bson:"f" json:"f,omitempty"`          // a plain flag (a prekey's uploaded mark)
	V   []byte `bson:"v" json:"v"`                    // the sealed value
}

// filter selects some of the person's records of a collection; the zero filter selects all of them.
type filter struct {
	IDs   []string `json:"ids,omitzero"` // any of these record ids
	G     [][]byte `json:"g,omitzero"`   // any of these group lookups
	P     []byte   `json:"p,omitzero"`
	NLt   *int64   `json:"lt,omitempty"`  // n < NLt
	NLte  *int64   `json:"lte,omitempty"` // n <= NLte
	F     *bool    `json:"f,omitempty"`
	NotID string   `json:"not,omitempty"`
}

// query is a filter with an order (by n, then by id) and a limit (0: none).
type query struct {
	filter
	Sort  int `json:"sort,omitempty"` // 1 ascending, -1 descending, 0 by id
	Limit int `json:"limit,omitempty"`
	// After is the last record of the page before; nil for the first page. A page starts from a record's place in the
	// order, never from a count, so records that come or go meanwhile neither repeat nor hide others.
	After *place `json:"after,omitempty"`
}

// place is a record's place in a query's order.
type place struct {
	N  int64  `json:"n"`
	ID string `json:"id"`
}

type opKind int

const (
	opPut         opKind = iota // insert or replace the record with the id
	opPutIfAbsent               // insert the record unless one with the id exists
	opDelete                    // delete the record with the id
	opDeleteWhere               // delete the records matching the filter
	opSetFlag                   // set the flag of the records matching the filter
)

// op is one write of an ordered batch.
type op struct {
	Kind opKind `json:"k"`
	Rec  record `json:"r,omitzero"`
	ID   string `json:"id,omitempty"`
	F    filter `json:"f,omitzero"`
	Flag bool   `json:"flag,omitempty"`
}

func putOp(r record) op                { return op{Kind: opPut, Rec: r} }
func putIfAbsentOp(r record) op        { return op{Kind: opPutIfAbsent, Rec: r} }
func deleteOp(id string) op            { return op{Kind: opDelete, ID: id} }
func deleteWhereOp(f filter) op        { return op{Kind: opDeleteWhere, F: f} }
func setFlagOp(f filter, flag bool) op { return op{Kind: opSetFlag, F: f, Flag: flag} }

// errExists is a backend's answer to insert when the id is taken.
var errExists = errors.New("wastore: the record exists")

// backend keeps one person's records; every method is scoped to that person. Implementations: the main
// process over the records link (a worker's), Mongo and memory (the main process's).
type backend interface {
	// get answers the record with the id, or nil.
	get(ctx context.Context, coll, id string) (*record, error)
	// page answers the next records of q after q.After, as many as one page holds.
	page(ctx context.Context, coll string, q query) (*docdb.Page[record], error)
	count(ctx context.Context, coll string, f filter) (int64, error)
	// insert adds a record, answering errExists when the id is taken.
	insert(ctx context.Context, coll string, r record) error
	// write runs the ops in order and stops at the first that fails.
	write(ctx context.Context, coll string, ops []op) error
	deleteWhere(ctx context.Context, coll string, f filter) (int64, error)
	// wipe deletes every record of the person in every collection.
	wipe(ctx context.Context) error
}

// batch is the size of the chunks for lookups by many ids or group keys.
const batch = docdb.MaxKeys

// paged is a backend with the reads that take several pages.
type paged struct{ backend }

// find answers every record that q selects, in q's order.
func (b paged) find(ctx context.Context, coll string, q query) ([]record, error) {
	var out []record
	for {
		p, err := b.page(ctx, coll, q)
		if err != nil {
			return nil, err
		}
		out = append(out, p.Records...)
		if !p.More || len(p.Records) == 0 {
			return out, nil
		}
		if q.Limit > 0 {
			if q.Limit -= len(p.Records); q.Limit <= 0 {
				return out, nil
			}
		}
		last := p.Records[len(p.Records)-1]
		q.After = &place{N: last.N, ID: last.ID}
	}
}

// getMany answers the records with these ids that exist, in no particular order.
func (b paged) getMany(ctx context.Context, coll string, ids []string) ([]record, error) {
	var out []record
	for part := range slices.Chunk(ids, batch) {
		rs, err := b.find(ctx, coll, query{filter: filter{IDs: part}})
		if err != nil {
			return nil, err
		}
		out = append(out, rs...)
	}
	return out, nil
}
