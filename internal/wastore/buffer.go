package wastore

import (
	"context"
	"encoding/hex"
	"errors"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// The retention of the event buffers, as sqlstore: the server keeps events for 14 days, retries go after 7.
const (
	bufferedEventRetention = 14 * 24 * time.Hour
	outgoingEventRetention = 7 * 24 * time.Hour
)

// ErrExists is PutBufferedEvent's answer for an event that is buffered already (sqlstore's insert fails too).
var ErrExists = errors.New("wastore: the event is buffered already")

type bufferedEventPayload struct {
	Plaintext    []byte `bson:"plaintext"`
	HasPlaintext bool   `bson:"has_plaintext"`
	ServerTime   int64  `bson:"server_ts"` // Unix seconds
	InsertTime   int64  `bson:"insert_ts"` // Unix milliseconds
}

func (s *Store) eventLookup(hash [32]byte) string {
	return s.seal.id(collEventBuffer, hex.EncodeToString(hash[:]))
}

// GetBufferedEvent implements store.EventBuffer; nil when the event is not buffered, a nil Plaintext when it was
// handled.
func (s *Store) GetBufferedEvent(ctx context.Context, ciphertextHash [32]byte) (*store.BufferedEvent, error) {
	var p bufferedEventPayload
	found, err := s.load(ctx, collEventBuffer, s.eventLookup(ciphertextHash), &p)
	if err != nil || !found {
		return nil, err
	}
	out := &store.BufferedEvent{ServerTime: time.Unix(p.ServerTime, 0), InsertTime: time.UnixMilli(p.InsertTime)}
	if p.HasPlaintext {
		out.Plaintext = p.Plaintext
		if out.Plaintext == nil {
			out.Plaintext = []byte{}
		}
	}
	return out, nil
}

// PutBufferedEvent implements store.EventBuffer, sealing the plaintext like every other value. The module keeps
// whatsmeow's decrypted-event buffer off; this is here for the interface.
func (s *Store) PutBufferedEvent(ctx context.Context, ciphertextHash [32]byte, plaintext []byte,
	serverTimestamp time.Time) error {
	at := s.now().UnixMilli()
	lookup := s.eventLookup(ciphertextHash)
	r, err := s.newRecord(collEventBuffer, lookup, bufferedEventPayload{Plaintext: plaintext,
		HasPlaintext: plaintext != nil, ServerTime: serverTimestamp.Unix(), InsertTime: at})
	if err != nil {
		return err
	}
	r.N = at
	if err := s.be.insert(ctx, collEventBuffer, r); errors.Is(err, errExists) {
		return ErrExists
	} else if err != nil {
		return err
	}
	return nil
}

// ClearBufferedEventPlaintext implements store.EventBuffer: the event stays known as handled.
func (s *Store) ClearBufferedEventPlaintext(ctx context.Context, ciphertextHash [32]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	lookup := s.eventLookup(ciphertextHash)
	var p bufferedEventPayload
	found, err := s.load(ctx, collEventBuffer, lookup, &p)
	if err != nil || !found {
		return err
	}
	p.Plaintext, p.HasPlaintext = nil, false
	r, err := s.newRecord(collEventBuffer, lookup, p)
	if err != nil {
		return err
	}
	r.N = p.InsertTime
	return s.be.write(ctx, collEventBuffer, []op{putOp(r)})
}

// DeleteOldBufferedHashes implements store.EventBuffer: the events buffered more than 14 days ago.
func (s *Store) DeleteOldBufferedHashes(ctx context.Context) error {
	cutoff := s.now().Add(-bufferedEventRetention).UnixMilli()
	_, err := s.be.deleteWhere(ctx, collEventBuffer, filter{NLt: &cutoff})
	return err
}

type txnKey struct{ s *Store }

// DoDecryptionTxn implements store.EventBuffer. Mongo has no transactions here (no replica set), so a decryption
// holds the person's decryption lock and its writes happen one after the other, in order; the person's one worker
// decrypts serially anyway. A call inside the function runs inside the same lock. Waiting for the lock ends with
// the context.
func (s *Store) DoDecryptionTxn(ctx context.Context, fn func(context.Context) error) error {
	if ctx.Value(txnKey{s}) != nil {
		return fn(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case s.txn <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.txn }()
	return fn(context.WithValue(ctx, txnKey{s}, true))
}

type outgoingEventPayload struct {
	Chat      string `bson:"chat"`
	ID        string `bson:"id"`
	Format    string `bson:"format"`
	Plaintext []byte `bson:"plaintext"`
}

func (s *Store) outgoingLookup(chat, id string) string { return s.seal.id(collRetryBuffer, chat, id) }

// GetOutgoingEvent implements store.EventBuffer: the buffered message in either chat; ErrNotFound when there is none.
func (s *Store) GetOutgoingEvent(ctx context.Context, chatJID, altChatJID types.JID, id types.MessageID) (string,
	[]byte, error) {
	ids := []string{s.rid(s.outgoingLookup(jidString(chatJID), id))}
	if !altChatJID.IsEmpty() {
		ids = append(ids, s.rid(s.outgoingLookup(jidString(altChatJID), id)))
	}
	rs, err := s.be.getMany(ctx, collRetryBuffer, ids)
	if err != nil {
		return "", nil, err
	}
	if len(rs) == 0 {
		return "", nil, ErrNotFound
	}
	r := rs[0]
	for _, c := range rs {
		if c.ID == ids[0] {
			r = c
		}
	}
	var p outgoingEventPayload
	if err := s.openRecord(collRetryBuffer, r, &p); err != nil {
		return "", nil, err
	}
	return p.Format, p.Plaintext, nil
}

// AddOutgoingEvent implements store.EventBuffer, sealing the plaintext like every other value. The module keeps
// whatsmeow's retry store off; this is here for the interface.
func (s *Store) AddOutgoingEvent(ctx context.Context, chatJID types.JID, id types.MessageID, format string,
	plaintext []byte) error {
	chat := jidString(chatJID)
	r, err := s.newRecord(collRetryBuffer, s.outgoingLookup(chat, id),
		outgoingEventPayload{Chat: chat, ID: id, Format: format, Plaintext: plaintext})
	if err != nil {
		return err
	}
	r.N = s.now().UnixMilli()
	return s.be.write(ctx, collRetryBuffer, []op{putOp(r)})
}

// DeleteOldOutgoingEvents implements store.EventBuffer: the messages buffered more than 7 days ago.
func (s *Store) DeleteOldOutgoingEvents(ctx context.Context) error {
	cutoff := s.now().Add(-outgoingEventRetention).UnixMilli()
	_, err := s.be.deleteWhere(ctx, collRetryBuffer, filter{NLt: &cutoff})
	return err
}
