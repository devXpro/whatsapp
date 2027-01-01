package wastore

import (
	"context"
	"errors"
	"slices"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// errLIDServer is the answer to a LID map call with a JID of the wrong kind. Unlike sqlstore's, it never names the
// JID.
var errLIDServer = errors.New("wastore: a LID map call needs a LID and a phone-number JID")

// The person's LID map: one record per LID user, grouped by its phone-number user. Unlike sqlstore's global table,
// it belongs to the person and goes with them. It keeps sqlstore's CachedLIDMap cache: both directions, misses
// included, until FillLIDCache has read everything.

type lidPayload struct {
	LID string `bson:"lid"` // the user part of the LID
	PN  string `bson:"pn"`  // the user part of the phone-number JID
}

func (s *Store) lidLookup(lidUser string) string { return s.seal.id(collLIDMap, lidUser) }
func (s *Store) pnGroup(pnUser string) []byte    { return s.seal.group(collLIDMap, "g", pnUser) }

func (s *Store) resetLIDCache() {
	s.lidMu.Lock()
	s.pnToLID, s.lidToPN, s.lidFilled = map[string]string{}, map[string]string{}, false
	s.lidMu.Unlock()
}

// FillLIDCache reads the person's whole LID map into the cache; afterwards lookups never read the database.
func (s *Store) FillLIDCache(ctx context.Context) error {
	s.lidMu.Lock()
	defer s.lidMu.Unlock()
	ps, err := all[lidPayload](ctx, s, collLIDMap, query{})
	if err != nil {
		return err
	}
	for _, p := range ps {
		s.pnToLID[p.PN] = p.LID
		s.lidToPN[p.LID] = p.PN
	}
	s.lidFilled = true
	return nil
}

// lidMaps is the cache in the direction of a lookup. The caller holds lidMu.
func (s *Store) lidMaps(byLID bool) (sourceToTarget, targetToSource map[string]string) {
	if byLID {
		return s.lidToPN, s.pnToLID
	}
	return s.pnToLID, s.lidToPN
}

// lidMapping is sqlstore's getLIDMapping: the cache, else one read (a miss is cached too).
func (s *Store) lidMapping(ctx context.Context, source types.JID, targetServer string, byLID bool) (types.JID, error) {
	s.lidMu.RLock()
	sourceToTarget, _ := s.lidMaps(byLID)
	target, ok := sourceToTarget[source.User]
	filled := s.lidFilled
	s.lidMu.RUnlock()
	if ok || filled {
		if target == "" {
			return types.JID{}, nil
		}
		return types.JID{User: target, Device: source.Device, Server: targetServer}, nil
	}
	s.lidMu.Lock()
	defer s.lidMu.Unlock()
	var ps []lidPayload
	var err error
	if byLID {
		var p lidPayload
		var found bool
		if found, err = s.load(ctx, collLIDMap, s.lidLookup(source.User), &p); found {
			ps = append(ps, p)
		}
	} else {
		ps, err = all[lidPayload](ctx, s, collLIDMap, query{filter: filter{G: [][]byte{s.pnGroup(source.User)}},
			Limit: 1})
	}
	if err != nil {
		return types.JID{}, err
	}
	target = ""
	if len(ps) > 0 {
		target = ps[0].PN
		if !byLID {
			target = ps[0].LID
		}
	}
	sourceToTarget, targetToSource := s.lidMaps(byLID)
	sourceToTarget[source.User] = target
	if target == "" {
		return types.JID{}, nil
	}
	targetToSource[target] = source.User
	return types.JID{User: target, Device: source.Device, Server: targetServer}, nil
}

// GetLIDForPN implements store.LIDStore: the LID of a phone-number JID, with the same device; empty when unknown.
func (s *Store) GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error) {
	if pn.Server != types.DefaultUserServer {
		return types.JID{}, errLIDServer
	}
	return s.lidMapping(ctx, pn, types.HiddenUserServer, false)
}

// GetPNForLID implements store.LIDStore: the phone-number JID of a LID, with the same device; empty when unknown.
func (s *Store) GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error) {
	if lid.Server != types.HiddenUserServer {
		return types.JID{}, errLIDServer
	}
	return s.lidMapping(ctx, lid, types.DefaultUserServer, true)
}

// GetManyLIDsForPNs implements store.LIDStore: the LIDs of the phone-number JIDs that have one, each with the
// device of its JID; other JIDs are left out.
func (s *Store) GetManyLIDsForPNs(ctx context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	if len(pns) == 0 {
		return nil, nil
	}
	result := make(map[types.JID]types.JID, len(pns))
	var missing []string
	devices := map[string][]types.JID{}
	s.lidMu.RLock()
	for _, pn := range pns {
		if pn.Server != types.DefaultUserServer {
			continue
		}
		if lid, ok := s.pnToLID[pn.User]; ok && lid != "" {
			result[pn] = types.JID{User: lid, Device: pn.Device, Server: types.HiddenUserServer}
		} else if !s.lidFilled {
			if _, seen := devices[pn.User]; !seen {
				missing = append(missing, pn.User)
			}
			devices[pn.User] = append(devices[pn.User], pn)
		}
	}
	s.lidMu.RUnlock()
	if len(missing) == 0 {
		return result, nil
	}
	s.lidMu.Lock()
	defer s.lidMu.Unlock()
	for part := range slices.Chunk(missing, batch) {
		groups := make([][]byte, len(part))
		for i, u := range part {
			groups[i] = s.pnGroup(u)
		}
		ps, err := all[lidPayload](ctx, s, collLIDMap, query{filter: filter{G: groups}})
		if err != nil {
			return nil, err
		}
		for _, p := range ps {
			s.pnToLID[p.PN] = p.LID
			s.lidToPN[p.LID] = p.PN
			for _, dev := range devices[p.PN] {
				lidDev := dev
				lidDev.Server = types.HiddenUserServer
				lidDev.User = p.LID
				result[dev] = lidDev
			}
		}
	}
	return result, nil
}

// lidOps is the write of one mapping: any other LID of the phone number goes, then the LID maps to it.
func (s *Store) lidOps(lidUser, pnUser string) ([]op, error) {
	lookup := s.lidLookup(lidUser)
	r, err := s.newRecord(collLIDMap, lookup, lidPayload{LID: lidUser, PN: pnUser})
	if err != nil {
		return nil, err
	}
	r.G = s.pnGroup(pnUser)
	return []op{deleteWhereOp(filter{G: [][]byte{r.G}, NotID: r.ID}), putOp(r)}, nil
}

// cacheLID is sqlstore's cache update after a mapping is written. The caller holds lidMu.
func (s *Store) cacheLID(lidUser, pnUser string) {
	oldLID, oldPN := s.pnToLID[pnUser], s.lidToPN[lidUser]
	s.pnToLID[pnUser] = lidUser
	s.lidToPN[lidUser] = pnUser
	if oldPN != "" && oldPN != pnUser && s.pnToLID[oldPN] == lidUser {
		delete(s.pnToLID, oldPN)
	}
	if oldLID != "" && oldLID != lidUser && s.lidToPN[oldLID] == pnUser {
		delete(s.lidToPN, oldLID)
	}
}

// PutLIDMapping implements store.LIDStore; a mapping of the wrong kind is an error.
func (s *Store) PutLIDMapping(ctx context.Context, lid, pn types.JID) error {
	return s.putLIDMappings(ctx, []store.LIDMapping{{LID: lid, PN: pn}}, true)
}

// PutManyLIDMappings implements store.LIDStore in one ordered bulk write, skipping mappings of the wrong kind,
// repeated ones and those the cache already has. When the write fails, the cache is emptied so that it never
// answers what is not stored.
func (s *Store) PutManyLIDMappings(ctx context.Context, mappings []store.LIDMapping) error {
	return s.putLIDMappings(ctx, mappings, false)
}

func (s *Store) putLIDMappings(ctx context.Context, mappings []store.LIDMapping, strict bool) error {
	s.lidMu.Lock()
	defer s.lidMu.Unlock()
	type pair struct{ lid, pn string }
	var todo []pair
	seen := map[pair]bool{}
	for _, m := range mappings {
		if m.LID.Server != types.HiddenUserServer || m.PN.Server != types.DefaultUserServer {
			if strict {
				return errLIDServer
			}
			continue
		}
		p := pair{m.LID.User, m.PN.User}
		if cached, ok := s.pnToLID[p.pn]; (ok && cached == p.lid) || seen[p] {
			continue
		}
		seen[p] = true
		todo = append(todo, p)
	}
	if len(todo) == 0 {
		return nil
	}
	var ops []op
	for _, p := range todo {
		o, err := s.lidOps(p.lid, p.pn)
		if err != nil {
			return err
		}
		ops = append(ops, o...)
	}
	if err := s.be.write(ctx, collLIDMap, ops); err != nil {
		s.pnToLID, s.lidToPN, s.lidFilled = map[string]string{}, map[string]string{}, false
		return err
	}
	for _, p := range todo {
		s.cacheLID(p.lid, p.pn)
	}
	return nil
}
