package wastore

import (
	"context"
	"errors"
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
	ID  string `bson:"_id"`
	Acc string `bson:"acc"`
	Sub string `bson:"sub"`
	G   []byte `bson:"g,omitempty"` // group lookup: the records deleted or migrated together (e.g. one phone's sessions)
	P   []byte `bson:"p,omitempty"` // parent lookup: the records deleted with their parent (an app-state collection's MACs)
	N   int64  `bson:"n"`           // a plain number the queries sort or compare by; 0 when unused
	F   bool   `bson:"f"`           // a plain flag (a prekey's uploaded mark)
	V   []byte `bson:"v"`           // the sealed value
}

// filter selects some of the person's records of a collection; the zero filter selects all of them.
type filter struct {
	G     [][]byte // any of these group lookups
	P     []byte
	NLt   *int64 // n < NLt
	NLte  *int64 // n <= NLte
	F     *bool
	NotID string
}

// query is a filter with an order (by n, then by id) and a limit (0: none).
type query struct {
	filter
	sort  int // 1 ascending, -1 descending, 0 by id
	limit int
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
	kind opKind
	rec  record
	id   string
	f    filter
	flag bool
}

func putOp(r record) op                { return op{kind: opPut, rec: r} }
func putIfAbsentOp(r record) op        { return op{kind: opPutIfAbsent, rec: r} }
func deleteOp(id string) op            { return op{kind: opDelete, id: id} }
func deleteWhereOp(f filter) op        { return op{kind: opDeleteWhere, f: f} }
func setFlagOp(f filter, flag bool) op { return op{kind: opSetFlag, f: f, flag: flag} }

// errExists is a backend's answer to insert when the id is taken.
var errExists = errors.New("wastore: the record exists")

// backend keeps one person's records; every method is scoped to that person. Implementations: Mongo and memory.
type backend interface {
	// get answers the record with the id, or nil.
	get(ctx context.Context, coll, id string) (*record, error)
	// getMany answers the records with these ids that exist, in no particular order.
	getMany(ctx context.Context, coll string, ids []string) ([]record, error)
	find(ctx context.Context, coll string, q query) ([]record, error)
	count(ctx context.Context, coll string, f filter) (int64, error)
	// insert adds a record, answering errExists when the id is taken.
	insert(ctx context.Context, coll string, r record) error
	// write runs the ops in order and stops at the first that fails.
	write(ctx context.Context, coll string, ops []op) error
	deleteWhere(ctx context.Context, coll string, f filter) (int64, error)
	// wipe deletes every record of the person in every collection.
	wipe(ctx context.Context) error
	// raw answers every document of every collection of the database (all people) as BSON by collection, for
	// tests that look for what must never be stored or must be gone.
	raw(ctx context.Context) (map[string][][]byte, error)
}

// batch is the size of the chunks for lookups by many ids or group keys.
const batch = 500
