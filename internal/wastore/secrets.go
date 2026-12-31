package wastore

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

type msgSecretPayload struct {
	Chat   string `bson:"chat"`
	Sender string `bson:"sender"`
	ID     string `bson:"id"`
	Secret []byte `bson:"secret"`
}

func (s *Store) msgSecretLookup(chat, sender, id string) string {
	return s.seal.id(collMsgSecrets, chat, sender, id)
}

func (s *Store) msgSecretOps(inserts []store.MessageSecretInsert, skipEmpty bool) ([]op, error) {
	ops := make([]op, 0, len(inserts))
	for _, in := range inserts {
		if skipEmpty && (in.Chat.IsEmpty() || in.Sender.IsEmpty() || in.ID == "" || len(in.Secret) == 0) {
			continue
		}
		chat, sender := jidString(in.Chat.ToNonAD()), jidString(in.Sender.ToNonAD())
		r, err := s.newRecord(collMsgSecrets, s.msgSecretLookup(chat, sender, in.ID),
			msgSecretPayload{Chat: chat, Sender: sender, ID: in.ID, Secret: in.Secret})
		if err != nil {
			return nil, err
		}
		ops = append(ops, putIfAbsentOp(r))
	}
	return ops, nil
}

// PutMessageSecrets implements store.MsgSecretStore in one bulk write: entries with an empty chat, sender, id or
// secret are skipped, and a secret that is stored already is kept (sqlstore's ON CONFLICT DO NOTHING).
func (s *Store) PutMessageSecrets(ctx context.Context, inserts []store.MessageSecretInsert) error {
	ops, err := s.msgSecretOps(inserts, true)
	if err != nil {
		return err
	}
	return s.be.write(ctx, collMsgSecrets, ops)
}

// PutMessageSecret implements store.MsgSecretStore; a secret that is stored already is kept.
func (s *Store) PutMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID, secret []byte) error {
	ops, err := s.msgSecretOps([]store.MessageSecretInsert{{Chat: chat, Sender: sender, ID: id, Secret: secret}}, false)
	if err != nil {
		return err
	}
	return s.be.write(ctx, collMsgSecrets, ops)
}

// altJID is the other form of a user JID through the person's LID map (LID ↔ phone number); empty when there is
// none or the JID is neither.
func (s *Store) altJID(ctx context.Context, jid types.JID) (types.JID, error) {
	switch jid.Server {
	case types.HiddenUserServer:
		return s.GetPNForLID(ctx, jid)
	case types.DefaultUserServer:
		return s.GetLIDForPN(ctx, jid)
	}
	return types.EmptyJID, nil
}

// forms is a non-AD JID and its other form, as sqlstore's lookups by either.
func (s *Store) forms(ctx context.Context, jid types.JID) ([]string, error) {
	jid = jid.ToNonAD()
	alt, err := s.altJID(ctx, jid)
	if err != nil {
		return nil, err
	}
	out := []string{jidString(jid)}
	if !alt.IsEmpty() {
		out = append(out, jidString(alt.ToNonAD()))
	}
	return out, nil
}

// GetMessageSecret implements store.MsgSecretStore: the secret of the message, finding the chat and the sender in
// their phone-number or LID form, and the sender as it was stored. Nil when there is none.
func (s *Store) GetMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID) ([]byte,
	types.JID, error) {
	chats, err := s.forms(ctx, chat)
	if err != nil {
		return nil, types.EmptyJID, err
	}
	senders, err := s.forms(ctx, sender)
	if err != nil {
		return nil, types.EmptyJID, err
	}
	// In order of preference: the forms asked for first.
	var ids []string
	for _, c := range chats {
		for _, snd := range senders {
			ids = append(ids, s.rid(s.msgSecretLookup(c, snd, id)))
		}
	}
	rs, err := s.be.getMany(ctx, collMsgSecrets, ids)
	if err != nil || len(rs) == 0 {
		return nil, types.EmptyJID, err
	}
	best := -1
	var found msgSecretPayload
	for _, r := range rs {
		var p msgSecretPayload
		if err := s.openRecord(collMsgSecrets, r, &p); err != nil {
			return nil, types.EmptyJID, err
		}
		for i, want := range ids {
			if want == r.ID && (best < 0 || i < best) {
				best, found = i, p
			}
		}
	}
	realSender, err := jidOf(found.Sender)
	if err != nil {
		return nil, types.EmptyJID, err
	}
	return found.Secret, realSender, nil
}

type privacyTokenPayload struct {
	User            string `bson:"user"`
	Token           []byte `bson:"token"`
	Timestamp       int64  `bson:"ts"`
	SenderTimestamp *int64 `bson:"sender_ts"`
}

func (s *Store) tokenLookup(user string) string { return s.seal.id(collPrivacyTokens, user) }

// PutPrivacyTokens implements store.PrivacyTokenStore: as sqlstore, a token replaces a stored one only when it is
// not older, and keeps the stored sender timestamp when it has none. Times are kept to the second.
func (s *Store) PutPrivacyTokens(ctx context.Context, tokens ...store.PrivacyToken) error {
	if len(tokens) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// The stored tokens, and those written earlier in this call.
	current := map[string]*privacyTokenPayload{}
	users := make([]string, len(tokens))
	ids := make([]string, 0, len(tokens))
	for i, t := range tokens {
		users[i] = jidString(t.User.ToNonAD())
		ids = append(ids, s.rid(s.tokenLookup(users[i])))
	}
	rs, err := s.be.getMany(ctx, collPrivacyTokens, ids)
	if err != nil {
		return err
	}
	for _, r := range rs {
		var p privacyTokenPayload
		if err := s.openRecord(collPrivacyTokens, r, &p); err != nil {
			return err
		}
		current[p.User] = &p
	}
	ops := make([]op, 0, len(tokens))
	for i, t := range tokens {
		next := &privacyTokenPayload{User: users[i], Token: t.Token, Timestamp: t.Timestamp.Unix()}
		if !t.SenderTimestamp.IsZero() {
			ts := t.SenderTimestamp.Unix()
			next.SenderTimestamp = &ts
		}
		if old := current[users[i]]; old != nil {
			if next.Timestamp < old.Timestamp {
				continue
			}
			if next.SenderTimestamp == nil {
				next.SenderTimestamp = old.SenderTimestamp
			}
		}
		r, err := s.newRecord(collPrivacyTokens, s.tokenLookup(users[i]), next)
		if err != nil {
			return err
		}
		r.N = next.Timestamp
		ops = append(ops, putOp(r))
		current[users[i]] = next
	}
	return s.be.write(ctx, collPrivacyTokens, ops)
}

// GetPrivacyToken implements store.PrivacyTokenStore: the newest token of the user in its phone-number or LID form;
// nil when there is none.
func (s *Store) GetPrivacyToken(ctx context.Context, user types.JID) (*store.PrivacyToken, error) {
	forms, err := s.forms(ctx, user)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(forms))
	for i, f := range forms {
		ids[i] = s.rid(s.tokenLookup(f))
	}
	rs, err := s.be.getMany(ctx, collPrivacyTokens, ids)
	if err != nil || len(rs) == 0 {
		return nil, err
	}
	var best *privacyTokenPayload
	for _, r := range rs {
		var p privacyTokenPayload
		if err := s.openRecord(collPrivacyTokens, r, &p); err != nil {
			return nil, err
		}
		if best == nil || p.Timestamp > best.Timestamp || (p.Timestamp == best.Timestamp && p.User == forms[0]) {
			best = &p
		}
	}
	out := &store.PrivacyToken{User: user.ToNonAD(), Token: best.Token, Timestamp: time.Unix(best.Timestamp, 0)}
	if best.SenderTimestamp != nil {
		out.SenderTimestamp = time.Unix(*best.SenderTimestamp, 0)
	}
	return out, nil
}

// DeleteExpiredPrivacyTokens implements store.PrivacyTokenStore: the tokens older than cutoff (to the second).
func (s *Store) DeleteExpiredPrivacyTokens(ctx context.Context, cutoff time.Time) (int64, error) {
	c := cutoff.Unix()
	return s.be.deleteWhere(ctx, collPrivacyTokens, filter{NLt: &c})
}

// nctSaltLookup is the lookup of the person's one NCT salt record.
const nctSaltLookup = "nct_salt"

type nctSaltPayload struct {
	Salt []byte `bson:"salt"`
}

// PutNCTSalt implements store.NCTSaltStore.
func (s *Store) PutNCTSalt(ctx context.Context, salt []byte) error {
	return s.save(ctx, collNCTSalt, nctSaltLookup, nctSaltPayload{Salt: salt})
}

// GetNCTSalt implements store.NCTSaltStore; nil when there is none.
func (s *Store) GetNCTSalt(ctx context.Context) ([]byte, error) {
	var p nctSaltPayload
	if _, err := s.load(ctx, collNCTSalt, nctSaltLookup, &p); err != nil {
		return nil, err
	}
	return p.Salt, nil
}

// DeleteNCTSalt implements store.NCTSaltStore.
func (s *Store) DeleteNCTSalt(ctx context.Context) error {
	return s.remove(ctx, collNCTSalt, nctSaltLookup)
}
