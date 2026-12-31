package wastore

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"

	"go.mau.fi/whatsmeow/store"
)

type appStateKeyPayload struct {
	ID          []byte `bson:"id"`
	Data        []byte `bson:"data"`
	Fingerprint []byte `bson:"fingerprint"`
	Timestamp   int64  `bson:"ts"`
}

func (s *Store) appStateKeyLookup(id []byte) string { return s.seal.id(collAppStateKeys, string(id)) }

// PutAppStateSyncKey implements store.AppStateSyncKeyStore: as sqlstore, a key that is stored already is replaced
// only by a newer one (a later timestamp).
func (s *Store) PutAppStateSyncKey(ctx context.Context, id []byte, key store.AppStateSyncKey) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	lookup := s.appStateKeyLookup(id)
	var old appStateKeyPayload
	found, err := s.load(ctx, collAppStateKeys, lookup, &old)
	if err != nil {
		return err
	}
	if found && key.Timestamp <= old.Timestamp {
		return nil
	}
	r, err := s.newRecord(collAppStateKeys, lookup, appStateKeyPayload{ID: id, Data: key.Data,
		Fingerprint: key.Fingerprint, Timestamp: key.Timestamp})
	if err != nil {
		return err
	}
	r.N = key.Timestamp
	return s.be.write(ctx, collAppStateKeys, []op{putOp(r)})
}

func (p *appStateKeyPayload) key() *store.AppStateSyncKey {
	return &store.AppStateSyncKey{Data: p.Data, Fingerprint: p.Fingerprint, Timestamp: p.Timestamp}
}

// GetAppStateSyncKey implements store.AppStateSyncKeyStore; nil when there is none.
func (s *Store) GetAppStateSyncKey(ctx context.Context, id []byte) (*store.AppStateSyncKey, error) {
	var p appStateKeyPayload
	found, err := s.load(ctx, collAppStateKeys, s.appStateKeyLookup(id), &p)
	if err != nil || !found {
		return nil, err
	}
	return p.key(), nil
}

// GetLatestAppStateSyncKeyID implements store.AppStateSyncKeyStore: the id of the newest key; nil when there is none.
func (s *Store) GetLatestAppStateSyncKeyID(ctx context.Context) ([]byte, error) {
	ps, err := all[appStateKeyPayload](ctx, s, collAppStateKeys, query{sort: -1, limit: 1})
	if err != nil || len(ps) == 0 {
		return nil, err
	}
	return ps[0].ID, nil
}

// GetAllAppStateSyncKeys implements store.AppStateSyncKeyStore: newest first.
func (s *Store) GetAllAppStateSyncKeys(ctx context.Context) ([]*store.AppStateSyncKey, error) {
	ps, err := all[appStateKeyPayload](ctx, s, collAppStateKeys, query{sort: -1})
	if err != nil {
		return nil, err
	}
	out := make([]*store.AppStateSyncKey, len(ps))
	for i := range ps {
		out[i] = ps[i].key()
	}
	return out, nil
}

type appStateVersionPayload struct {
	Name    string `bson:"name"`
	Version int64  `bson:"version"`
	Hash    []byte `bson:"hash"`
}

// errVersionRange is returned for an app-state version above what sqlstore's BIGINT column holds.
var errVersionRange = errors.New("wastore: an app-state version is out of range")

// PutAppStateVersion implements store.AppStateStore.
func (s *Store) PutAppStateVersion(ctx context.Context, name string, version uint64, hash [128]byte) error {
	if version > math.MaxInt64 {
		return errVersionRange
	}
	return s.save(ctx, collAppStateVers, s.seal.id(collAppStateVers, name),
		appStateVersionPayload{Name: name, Version: int64(version), Hash: hash[:]})
}

// GetAppStateVersion implements store.AppStateStore: version 0 and an empty hash when there is none.
func (s *Store) GetAppStateVersion(ctx context.Context, name string) (uint64, [128]byte, error) {
	var p appStateVersionPayload
	found, err := s.load(ctx, collAppStateVers, s.seal.id(collAppStateVers, name), &p)
	switch {
	case err != nil || !found:
		return 0, [128]byte{}, err
	case len(p.Hash) != 128:
		return 0, [128]byte{}, ErrInvalidLength
	case p.Version <= 0:
		return 0, [128]byte{}, errors.New("wastore: an app-state version of 0 is stored")
	}
	return uint64(p.Version), [128]byte(p.Hash), nil
}

// DeleteAppStateVersion implements store.AppStateStore; the collection's mutation MACs go with it, as sqlstore's
// cascade does.
func (s *Store) DeleteAppStateVersion(ctx context.Context, name string) error {
	if err := s.be.write(ctx, collAppStateMACs, []op{
		deleteWhereOp(filter{P: s.seal.group(collAppStateMACs, "p", name)}),
	}); err != nil {
		return err
	}
	return s.remove(ctx, collAppStateVers, s.seal.id(collAppStateVers, name))
}

type mutationMACPayload struct {
	ValueMAC []byte `bson:"value_mac"`
}

func (s *Store) macGroup(name string, indexMAC []byte) []byte {
	return s.seal.group(collAppStateMACs, "g", name, string(indexMAC))
}

// PutAppStateMutationMACs implements store.AppStateStore in one bulk write. A MAC that is stored already for the
// same version is replaced (sqlstore's plain insert would fail the whole batch).
func (s *Store) PutAppStateMutationMACs(ctx context.Context, name string, version uint64,
	mutations []store.AppStateMutationMAC) error {
	if len(mutations) == 0 {
		return nil
	}
	if version > math.MaxInt64 {
		return errVersionRange
	}
	parent := s.seal.group(collAppStateMACs, "p", name)
	v := strconv.FormatUint(version, 10)
	ops := make([]op, 0, len(mutations))
	for _, m := range mutations {
		if len(m.IndexMAC) != 32 || len(m.ValueMAC) != 32 {
			return ErrInvalidLength
		}
		r, err := s.newRecord(collAppStateMACs, s.seal.id(collAppStateMACs, name, string(m.IndexMAC), v),
			mutationMACPayload{ValueMAC: m.ValueMAC})
		if err != nil {
			return err
		}
		r.G, r.P, r.N = s.macGroup(name, m.IndexMAC), parent, int64(version)
		ops = append(ops, putOp(r))
	}
	return s.be.write(ctx, collAppStateMACs, ops)
}

// DeleteAppStateMutationMACs implements store.AppStateStore: every version of these index MACs.
func (s *Store) DeleteAppStateMutationMACs(ctx context.Context, name string, indexMACs [][]byte) error {
	if len(indexMACs) == 0 {
		return nil
	}
	ops := []op{}
	for part := range slices.Chunk(indexMACs, batch) {
		groups := make([][]byte, len(part))
		for i, m := range part {
			groups[i] = s.macGroup(name, m)
		}
		ops = append(ops, deleteWhereOp(filter{G: groups}))
	}
	return s.be.write(ctx, collAppStateMACs, ops)
}

// GetAppStateMutationMAC implements store.AppStateStore: the value MAC of the newest version; nil when none.
func (s *Store) GetAppStateMutationMAC(ctx context.Context, name string, indexMAC []byte) ([]byte, error) {
	ps, err := all[mutationMACPayload](ctx, s, collAppStateMACs,
		query{filter: filter{G: [][]byte{s.macGroup(name, indexMAC)}}, sort: -1, limit: 1})
	if err != nil || len(ps) == 0 {
		return nil, err
	}
	return ps[0].ValueMAC, nil
}
