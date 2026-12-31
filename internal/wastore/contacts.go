package wastore

import (
	"context"
	"slices"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

type contactPayload struct {
	JID           string `bson:"jid"`
	FirstName     string `bson:"first"`
	FullName      string `bson:"full"`
	PushName      string `bson:"push"`
	BusinessName  string `bson:"business"`
	RedactedPhone string `bson:"redacted_phone"`
}

func (p *contactPayload) info() *types.ContactInfo {
	return &types.ContactInfo{Found: true, FirstName: p.FirstName, FullName: p.FullName, PushName: p.PushName,
		BusinessName: p.BusinessName, RedactedPhone: p.RedactedPhone}
}

func contactOf(jid string, info *types.ContactInfo) contactPayload {
	return contactPayload{JID: jid, FirstName: info.FirstName, FullName: info.FullName, PushName: info.PushName,
		BusinessName: info.BusinessName, RedactedPhone: info.RedactedPhone}
}

func (s *Store) contactLookup(jid string) string { return s.seal.id(collContacts, jid) }

// contact answers the cached contact, reading it on a miss (a contact that is not stored is cached as not found).
// The caller holds contactMu.
func (s *Store) contact(ctx context.Context, jid string) (*types.ContactInfo, error) {
	if c, ok := s.contacts[jid]; ok {
		return c, nil
	}
	var p contactPayload
	found, err := s.load(ctx, collContacts, s.contactLookup(jid), &p)
	if err != nil {
		return nil, err
	}
	info := &types.ContactInfo{}
	if found {
		info = p.info()
	}
	s.contacts[jid] = info
	return info, nil
}

// putContact writes the whole contact (one sealed value holds all of its names). The caller holds contactMu.
func (s *Store) putContact(ctx context.Context, jid string, info *types.ContactInfo) error {
	return s.save(ctx, collContacts, s.contactLookup(jid), contactOf(jid, info))
}

// updateContact changes one name of a contact when it differs, answering whether it changed and the old value.
func (s *Store) updateContact(ctx context.Context, user types.JID, field func(*types.ContactInfo) *string,
	value string) (bool, string, error) {
	s.contactMu.Lock()
	defer s.contactMu.Unlock()
	jid := jidString(user)
	cached, err := s.contact(ctx, jid)
	if err != nil {
		return false, "", err
	}
	if *field(cached) == value {
		return false, "", nil
	}
	next := *cached
	old := *field(&next)
	*field(&next) = value
	next.Found = true
	if err := s.putContact(ctx, jid, &next); err != nil {
		return false, "", err
	}
	*cached = next
	return true, old, nil
}

// PutPushName implements store.ContactStore.
func (s *Store) PutPushName(ctx context.Context, user types.JID, pushName string) (bool, string, error) {
	return s.updateContact(ctx, user, func(c *types.ContactInfo) *string { return &c.PushName }, pushName)
}

// PutBusinessName implements store.ContactStore.
func (s *Store) PutBusinessName(ctx context.Context, user types.JID, businessName string) (bool, string, error) {
	return s.updateContact(ctx, user, func(c *types.ContactInfo) *string { return &c.BusinessName }, businessName)
}

// PutContactName implements store.ContactStore. The names come in sqlstore's order, first then full (whatsmeow
// calls it so; the interface's parameter names are swapped).
func (s *Store) PutContactName(ctx context.Context, user types.JID, firstName, fullName string) error {
	s.contactMu.Lock()
	defer s.contactMu.Unlock()
	jid := jidString(user)
	cached, err := s.contact(ctx, jid)
	if err != nil {
		return err
	}
	if cached.FirstName == firstName && cached.FullName == fullName {
		return nil
	}
	next := *cached
	next.FirstName, next.FullName, next.Found = firstName, fullName, true
	if err := s.putContact(ctx, jid, &next); err != nil {
		return err
	}
	*cached = next
	return nil
}

// mergeContacts reads the stored contacts of jids, lets apply change each (stored or new), and writes them all in
// one bulk write. The caller holds contactMu.
func (s *Store) mergeContacts(ctx context.Context, jids []string, apply func(i int, c *contactPayload)) error {
	stored := make(map[string]contactPayload, len(jids))
	for part := range slices.Chunk(jids, batch) {
		ids := make([]string, len(part))
		for i, j := range part {
			ids[i] = s.rid(s.contactLookup(j))
		}
		rs, err := s.be.getMany(ctx, collContacts, ids)
		if err != nil {
			return err
		}
		for _, r := range rs {
			var p contactPayload
			if err := s.openRecord(collContacts, r, &p); err != nil {
				return err
			}
			stored[p.JID] = p
		}
	}
	ops := make([]op, 0, len(jids))
	for i, j := range jids {
		p, ok := stored[j]
		if !ok {
			p = contactPayload{JID: j}
		}
		apply(i, &p)
		r, err := s.newRecord(collContacts, s.contactLookup(j), p)
		if err != nil {
			return err
		}
		ops = append(ops, putOp(r))
	}
	return s.be.write(ctx, collContacts, ops)
}

// PutAllContactNames implements store.ContactStore: the first and full names of many contacts in one bulk write,
// keeping their other names. Of duplicates the last one wins (sqlstore reverses the caller's slice to get that;
// this one leaves it alone). The contact cache is emptied, as sqlstore does.
func (s *Store) PutAllContactNames(ctx context.Context, contacts []store.ContactEntry) error {
	if len(contacts) == 0 {
		return nil
	}
	last := map[string]int{}
	for i, c := range contacts {
		last[jidString(c.JID)] = i
	}
	jids := make([]string, 0, len(last))
	entries := make([]store.ContactEntry, 0, len(last))
	for i, c := range contacts {
		if j := jidString(c.JID); last[j] == i {
			jids = append(jids, j)
			entries = append(entries, c)
		}
	}
	s.contactMu.Lock()
	defer s.contactMu.Unlock()
	if err := s.mergeContacts(ctx, jids, func(i int, c *contactPayload) {
		c.FirstName, c.FullName = entries[i].FirstName, entries[i].FullName
	}); err != nil {
		return err
	}
	s.contacts = map[string]*types.ContactInfo{}
	return nil
}

// PutManyRedactedPhones implements store.ContactStore: the redacted phones of many contacts in one bulk write. Of
// duplicates the first one wins, as in sqlstore. Cached contacts whose redacted phone changed are dropped from the
// cache.
func (s *Store) PutManyRedactedPhones(ctx context.Context, entries []store.RedactedPhoneEntry) error {
	if len(entries) == 0 {
		return nil
	}
	seen := map[string]bool{}
	jids := make([]string, 0, len(entries))
	phones := make([]string, 0, len(entries))
	for _, e := range entries {
		if j := jidString(e.JID); !seen[j] {
			seen[j] = true
			jids = append(jids, j)
			phones = append(phones, e.RedactedPhone)
		}
	}
	s.contactMu.Lock()
	defer s.contactMu.Unlock()
	if err := s.mergeContacts(ctx, jids, func(i int, c *contactPayload) { c.RedactedPhone = phones[i] }); err != nil {
		return err
	}
	for i, j := range jids {
		if cached, ok := s.contacts[j]; !ok || cached.RedactedPhone != phones[i] {
			delete(s.contacts, j)
		}
	}
	return nil
}

// GetContact implements store.ContactStore; Found is false for a contact that is not stored.
func (s *Store) GetContact(ctx context.Context, user types.JID) (types.ContactInfo, error) {
	s.contactMu.Lock()
	defer s.contactMu.Unlock()
	info, err := s.contact(ctx, jidString(user))
	if err != nil {
		return types.ContactInfo{}, err
	}
	return *info, nil
}

// GetAllContacts implements store.ContactStore, refreshing the cache.
func (s *Store) GetAllContacts(ctx context.Context) (map[types.JID]types.ContactInfo, error) {
	s.contactMu.Lock()
	defer s.contactMu.Unlock()
	ps, err := all[contactPayload](ctx, s, collContacts, query{})
	if err != nil {
		return nil, err
	}
	out := make(map[types.JID]types.ContactInfo, len(ps))
	for i := range ps {
		jid, err := jidOf(ps[i].JID)
		if err != nil {
			return nil, err
		}
		info := ps[i].info()
		out[jid] = *info
		s.contacts[ps[i].JID] = info
	}
	return out, nil
}
