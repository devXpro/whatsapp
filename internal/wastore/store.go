package wastore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// Store is one person's whatsmeow store: the container of their one device, every session-specific store and
// their LID map. Every method is safe for concurrent use.
type Store struct {
	acc, sub string
	prefix   string // "<acc>/<sub>/", the start of every record id of the person
	be       paged
	seal     *sealer

	txn chan struct{}    // DoDecryptionTxn's lock: one decryption at a time
	now func() time.Time // the clock of the event buffers (tests move it)

	mu       sync.Mutex // read-modify-write of single records: device, app-state keys, chat settings, tokens, buffers
	preKeyMu sync.Mutex // prekey id allocation

	contactMu sync.Mutex
	contacts  map[string]*types.ContactInfo // by JID string, as sqlstore's contact cache

	migrateMu sync.Mutex
	migrated  map[string]struct{} // phone signal users already migrated to their LID in this process

	lidMu     sync.RWMutex
	pnToLID   map[string]string // phone user → LID user; "" caches a miss
	lidToPN   map[string]string
	lidFilled bool
}

var (
	_ store.AllSessionSpecificStores = (*Store)(nil)
	_ store.LIDStore                 = (*Store)(nil)
	_ store.DeviceContainer          = (*Store)(nil)
)

func newStore(be backend, acc, sub string, dataKey []byte) (*Store, error) {
	if acc == "" || sub == "" {
		return nil, errors.New("wastore: a person needs an account and a person id")
	}
	s, err := newSealer(dataKey, acc, sub)
	if err != nil {
		return nil, err
	}
	st := &Store{acc: acc, sub: sub, prefix: acc + "/" + sub + "/", be: paged{be}, seal: s, txn: make(chan struct{}, 1),
		now: time.Now}
	st.resetCaches()
	return st, nil
}

func (s *Store) resetCaches() {
	s.contactMu.Lock()
	s.contacts = map[string]*types.ContactInfo{}
	s.contactMu.Unlock()
	s.migrateMu.Lock()
	s.migrated = map[string]struct{}{}
	s.migrateMu.Unlock()
	s.resetLIDCache()
}

// WipeAll deletes every record of the person in every collection of the store and empties the in-memory caches.
// The store stays usable (a new device can be paired); the person's messages (msgstore) are not its business.
func (s *Store) WipeAll(ctx context.Context) error {
	if err := s.be.wipe(ctx); err != nil {
		return err
	}
	s.resetCaches()
	return nil
}

// rid is the record id of a lookup.
func (s *Store) rid(lookup string) string { return s.prefix + lookup }

// newRecord seals v for the record lookup of coll.
func (s *Store) newRecord(coll, lookup string, v any) (record, error) {
	sealed, err := s.seal.seal(coll, lookup, v)
	if err != nil {
		return record{}, err
	}
	return record{ID: s.rid(lookup), Acc: s.acc, Sub: s.sub, V: sealed}, nil
}

// openRecord opens a record of coll into v; the record's own id is the lookup of the associated data, so a value
// moved to another record does not open.
func (s *Store) openRecord(coll string, r record, v any) error {
	lookup := lookupOf(s.prefix, r.ID)
	if lookup == "" || r.Acc != s.acc || r.Sub != s.sub {
		return fmt.Errorf("wastore: %s: %w", coll, ErrOpen)
	}
	return s.seal.open(coll, lookup, r.V, v)
}

// load reads the record lookup of coll into v; false when there is none.
func (s *Store) load(ctx context.Context, coll, lookup string, v any) (bool, error) {
	r, err := s.be.get(ctx, coll, s.rid(lookup))
	if err != nil || r == nil {
		return false, err
	}
	return true, s.openRecord(coll, *r, v)
}

// save writes v as the record lookup of coll, replacing what was there.
func (s *Store) save(ctx context.Context, coll, lookup string, v any) error {
	r, err := s.newRecord(coll, lookup, v)
	if err != nil {
		return err
	}
	return s.be.write(ctx, coll, []op{putOp(r)})
}

func (s *Store) remove(ctx context.Context, coll, lookup string) error {
	return s.be.write(ctx, coll, []op{deleteOp(s.rid(lookup))})
}

// all reads and opens every record of coll that q selects, in q's order.
func all[T any](ctx context.Context, s *Store, coll string, q query) ([]T, error) {
	rs, err := s.be.find(ctx, coll, q)
	if err != nil {
		return nil, err
	}
	out := make([]T, 0, len(rs))
	for _, r := range rs {
		var v T
		if err := s.openRecord(coll, r, &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// ErrNotFound is GetOutgoingEvent's answer when no message is buffered (sqlstore answers sql.ErrNoRows).
var ErrNotFound = errors.New("wastore: not found")

// jidString is the stored form of a JID; jidOf parses it back.
func jidString(j types.JID) string { return j.String() }

func jidOf(s string) (types.JID, error) {
	if s == "" {
		return types.EmptyJID, nil
	}
	j, err := types.ParseJID(s)
	if err != nil {
		return types.EmptyJID, ErrInvalidValue
	}
	return j, nil
}
