package wastore

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
)

// signalUser is the user part of a Signal address "<user>:<device>": what sqlstore's LIKE '<phone>:%' matches.
// An address without a colon belongs to no user.
func signalUser(address string) (string, bool) {
	user, _, ok := strings.Cut(address, ":")
	return user, ok
}

// addressRecord seals a value under an address and groups it by the address's user.
func (s *Store) addressRecord(coll, address string, v any) (record, error) {
	r, err := s.newRecord(coll, s.seal.id(coll, address), v)
	if err != nil {
		return record{}, err
	}
	if user, ok := signalUser(address); ok {
		r.G = s.seal.group(coll, "g", user)
	}
	return r, nil
}

type identityPayload struct {
	Address string `bson:"addr"`
	Key     []byte `bson:"key"`
}

// PutIdentity implements store.IdentityStore.
func (s *Store) PutIdentity(ctx context.Context, address string, key [32]byte) error {
	r, err := s.addressRecord(collIdentities, address, identityPayload{Address: address, Key: key[:]})
	if err != nil {
		return err
	}
	return s.be.write(ctx, collIdentities, []op{putOp(r)})
}

// DeleteAllIdentities implements store.IdentityStore: every identity of the addresses "<phone>:<device>".
func (s *Store) DeleteAllIdentities(ctx context.Context, phone string) error {
	return s.deleteUser(ctx, collIdentities, phone)
}

func (s *Store) deleteUser(ctx context.Context, coll, user string) error {
	return s.be.write(ctx, coll, []op{deleteWhereOp(filter{G: [][]byte{s.seal.group(coll, "g", user)}})})
}

// DeleteIdentity implements store.IdentityStore.
func (s *Store) DeleteIdentity(ctx context.Context, address string) error {
	return s.remove(ctx, collIdentities, s.seal.id(collIdentities, address))
}

// IsTrustedIdentity implements store.IdentityStore: an unknown identity is trusted (it is saved later), a known one
// only when it is the same key.
func (s *Store) IsTrustedIdentity(ctx context.Context, address string, key [32]byte) (bool, error) {
	var p identityPayload
	found, err := s.load(ctx, collIdentities, s.seal.id(collIdentities, address), &p)
	switch {
	case err != nil:
		return false, err
	case !found:
		return true, nil
	case len(p.Key) != 32:
		return false, ErrInvalidLength
	}
	return [32]byte(p.Key) == key, nil
}

type sessionPayload struct {
	Address string `bson:"addr"`
	Session []byte `bson:"session"`
}

// GetSession implements store.SessionStore; nil when there is none.
func (s *Store) GetSession(ctx context.Context, address string) ([]byte, error) {
	var p sessionPayload
	if _, err := s.load(ctx, collSessions, s.seal.id(collSessions, address), &p); err != nil {
		return nil, err
	}
	return p.Session, nil
}

// HasSession implements store.SessionStore.
func (s *Store) HasSession(ctx context.Context, address string) (bool, error) {
	r, err := s.be.get(ctx, collSessions, s.rid(s.seal.id(collSessions, address)))
	return r != nil, err
}

// GetManySessions implements store.SessionStore: every address is in the answer, with nil when it has no session.
func (s *Store) GetManySessions(ctx context.Context, addresses []string) (map[string][]byte, error) {
	if len(addresses) == 0 {
		return nil, nil
	}
	ids := make([]string, len(addresses))
	for i, a := range addresses {
		ids[i] = s.rid(s.seal.id(collSessions, a))
	}
	rs, err := s.be.getMany(ctx, collSessions, ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]byte, len(addresses))
	for _, a := range addresses {
		out[a] = nil
	}
	for _, r := range rs {
		var p sessionPayload
		if err := s.openRecord(collSessions, r, &p); err != nil {
			return nil, err
		}
		out[p.Address] = p.Session
	}
	return out, nil
}

// PutSession implements store.SessionStore.
func (s *Store) PutSession(ctx context.Context, address string, session []byte) error {
	return s.PutManySessions(ctx, map[string][]byte{address: session})
}

// PutManySessions implements store.SessionStore in one ordered bulk write.
func (s *Store) PutManySessions(ctx context.Context, sessions map[string][]byte) error {
	ops := make([]op, 0, len(sessions))
	for addr, sess := range sessions {
		r, err := s.addressRecord(collSessions, addr, sessionPayload{Address: addr, Session: sess})
		if err != nil {
			return err
		}
		ops = append(ops, putOp(r))
	}
	return s.be.write(ctx, collSessions, ops)
}

// DeleteAllSessions implements store.SessionStore: every session of the addresses "<phone>:<device>".
func (s *Store) DeleteAllSessions(ctx context.Context, phone string) error {
	return s.deleteUser(ctx, collSessions, phone)
}

// DeleteSession implements store.SessionStore.
func (s *Store) DeleteSession(ctx context.Context, address string) error {
	return s.remove(ctx, collSessions, s.seal.id(collSessions, address))
}

// MigratePNToLID implements store.SessionStore: the sessions, identities and sender keys of the phone number's
// devices move to the same devices of the LID (overwriting what the LID has), once per phone number and process,
// as sqlstore does. A migration that fails is tried again on the next call.
func (s *Store) MigratePNToLID(ctx context.Context, pn, lid types.JID) error {
	pnUser, lidUser := pn.SignalAddressUser(), lid.SignalAddressUser()
	s.migrateMu.Lock()
	defer s.migrateMu.Unlock()
	if _, done := s.migrated[pnUser]; done {
		return nil
	}
	if err := migrateAddresses(ctx, s, collSessions, pnUser, lidUser, func(p *sessionPayload) *string {
		return &p.Address
	}); err != nil {
		return err
	}
	if err := migrateAddresses(ctx, s, collIdentities, pnUser, lidUser, func(p *identityPayload) *string {
		return &p.Address
	}); err != nil {
		return err
	}
	if err := migrateAddresses(ctx, s, collSenderKeys, pnUser, lidUser, func(p *senderKeyPayload) *string {
		return &p.User
	}); err != nil {
		return err
	}
	s.migrated[pnUser] = struct{}{}
	return nil
}

// migrateAddresses rewrites the records of coll whose address (the field addr points at) belongs to the user from:
// each gets the same address under the user to, then the old records go, in one ordered bulk write.
func migrateAddresses[T any](ctx context.Context, s *Store, coll, from, to string, addr func(*T) *string) error {
	g := s.seal.group(coll, "g", from)
	ps, err := all[T](ctx, s, coll, query{filter: filter{G: [][]byte{g}}})
	if err != nil || len(ps) == 0 {
		return err
	}
	ops := make([]op, 0, len(ps)+1)
	for i := range ps {
		a := addr(&ps[i])
		rest, ok := strings.CutPrefix(*a, from+":")
		if !ok {
			return ErrInvalidValue
		}
		*a = to + ":" + rest
		r, err := s.migratedRecord(coll, &ps[i])
		if err != nil {
			return err
		}
		ops = append(ops, putOp(r))
	}
	ops = append(ops, deleteWhereOp(filter{G: [][]byte{g}}))
	return s.be.write(ctx, coll, ops)
}

func (s *Store) migratedRecord(coll string, v any) (record, error) {
	switch p := v.(type) {
	case *sessionPayload:
		return s.addressRecord(coll, p.Address, p)
	case *identityPayload:
		return s.addressRecord(coll, p.Address, p)
	case *senderKeyPayload:
		return s.senderKeyRecord(p)
	}
	return record{}, errors.New("wastore: nothing to migrate in " + coll)
}

// maxPreKeyID is the bound of sqlstore's key_id check: prekey ids are 24-bit.
const maxPreKeyID = 1 << 24

type preKeyPayload struct {
	ID   int64  `bson:"id"`
	Priv []byte `bson:"priv"`
}

func (s *Store) preKeyRecord(key *keys.PreKey, uploaded bool) (record, error) {
	r, err := s.newRecord(collPreKeys, s.seal.id(collPreKeys, strconv.FormatUint(uint64(key.KeyID), 10)),
		preKeyPayload{ID: int64(key.KeyID), Priv: key.Priv[:]})
	r.N, r.F = int64(key.KeyID), uploaded
	return r, err
}

func (p *preKeyPayload) key() (*keys.PreKey, error) {
	if len(p.Priv) != 32 {
		return nil, ErrInvalidLength
	}
	if p.ID < 0 || p.ID >= maxPreKeyID {
		return nil, ErrInvalidValue
	}
	return &keys.PreKey{KeyPair: *keys.NewKeyPairFromPrivateKey([32]byte(p.Priv)), KeyID: uint32(p.ID)}, nil
}

// nextPreKeyID is one more than the highest stored prekey id (sqlstore's MAX(key_id)+1).
func (s *Store) nextPreKeyID(ctx context.Context) (uint32, error) {
	rs, err := s.be.find(ctx, collPreKeys, query{Sort: -1, Limit: 1})
	if err != nil || len(rs) == 0 {
		return 1, err
	}
	last := rs[0].N
	if last < 0 || last >= maxPreKeyID-1 {
		return 0, errors.New("wastore: the prekey ids are used up")
	}
	return uint32(last) + 1, nil
}

// GenOnePreKey implements store.PreKeyStore: a new prekey, stored as uploaded.
func (s *Store) GenOnePreKey(ctx context.Context) (*keys.PreKey, error) {
	s.preKeyMu.Lock()
	defer s.preKeyMu.Unlock()
	id, err := s.nextPreKeyID(ctx)
	if err != nil {
		return nil, err
	}
	key := keys.NewPreKey(id)
	r, err := s.preKeyRecord(key, true)
	if err != nil {
		return nil, err
	}
	return key, s.be.write(ctx, collPreKeys, []op{putOp(r)})
}

// GetOrGenPreKeys implements store.PreKeyStore: the first count prekeys not uploaded yet, generating (and storing,
// in one bulk write) what is missing.
func (s *Store) GetOrGenPreKeys(ctx context.Context, count uint32) ([]*keys.PreKey, error) {
	if count == 0 {
		return []*keys.PreKey{}, nil
	}
	s.preKeyMu.Lock()
	defer s.preKeyMu.Unlock()
	notUploaded := false
	ps, err := all[preKeyPayload](ctx, s, collPreKeys, query{filter: filter{F: &notUploaded}, Sort: 1, Limit: int(count)})
	if err != nil {
		return nil, err
	}
	out := make([]*keys.PreKey, 0, count)
	for i := range ps {
		k, err := ps[i].key()
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	want := int(count)
	if len(out) >= want {
		return out[:want], nil
	}
	next, err := s.nextPreKeyID(ctx)
	if err != nil {
		return nil, err
	}
	if int(next)+want-len(out) > maxPreKeyID {
		return nil, errors.New("wastore: the prekey ids are used up")
	}
	ops := make([]op, 0, want-len(out))
	for len(out) < want {
		key := keys.NewPreKey(next)
		r, err := s.preKeyRecord(key, false)
		if err != nil {
			return nil, err
		}
		ops = append(ops, putOp(r))
		out = append(out, key)
		next++
	}
	if err := s.be.write(ctx, collPreKeys, ops); err != nil {
		return nil, err
	}
	return out, nil
}

// GetPreKey implements store.PreKeyStore; nil when there is none.
func (s *Store) GetPreKey(ctx context.Context, id uint32) (*keys.PreKey, error) {
	var p preKeyPayload
	found, err := s.load(ctx, collPreKeys, s.seal.id(collPreKeys, strconv.FormatUint(uint64(id), 10)), &p)
	if err != nil || !found {
		return nil, err
	}
	if p.ID != int64(id) {
		return nil, ErrInvalidValue
	}
	return p.key()
}

// RemovePreKey implements store.PreKeyStore.
func (s *Store) RemovePreKey(ctx context.Context, id uint32) error {
	return s.remove(ctx, collPreKeys, s.seal.id(collPreKeys, strconv.FormatUint(uint64(id), 10)))
}

// MarkPreKeysAsUploaded implements store.PreKeyStore: every prekey up to the id.
func (s *Store) MarkPreKeysAsUploaded(ctx context.Context, upToID uint32) error {
	upTo := int64(upToID)
	return s.be.write(ctx, collPreKeys, []op{setFlagOp(filter{NLte: &upTo}, true)})
}

// UploadedPreKeyCount implements store.PreKeyStore.
func (s *Store) UploadedPreKeyCount(ctx context.Context) (int, error) {
	uploaded := true
	n, err := s.be.count(ctx, collPreKeys, filter{F: &uploaded})
	return int(n), err
}

type senderKeyPayload struct {
	Group string `bson:"group"`
	User  string `bson:"user"`
	Key   []byte `bson:"key"`
}

func (s *Store) senderKeyRecord(p *senderKeyPayload) (record, error) {
	r, err := s.newRecord(collSenderKeys, s.seal.id(collSenderKeys, p.Group, p.User), p)
	if err != nil {
		return record{}, err
	}
	if user, ok := signalUser(p.User); ok {
		r.G = s.seal.group(collSenderKeys, "g", user)
	}
	return r, nil
}

// PutSenderKey implements store.SenderKeyStore.
func (s *Store) PutSenderKey(ctx context.Context, group, user string, session []byte) error {
	r, err := s.senderKeyRecord(&senderKeyPayload{Group: group, User: user, Key: session})
	if err != nil {
		return err
	}
	return s.be.write(ctx, collSenderKeys, []op{putOp(r)})
}

// GetSenderKey implements store.SenderKeyStore; nil when there is none.
func (s *Store) GetSenderKey(ctx context.Context, group, user string) ([]byte, error) {
	var p senderKeyPayload
	if _, err := s.load(ctx, collSenderKeys, s.seal.id(collSenderKeys, group, user), &p); err != nil {
		return nil, err
	}
	return p.Key, nil
}
