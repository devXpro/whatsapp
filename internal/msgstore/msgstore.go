// Package msgstore keeps one person's WhatsApp messages, chats and sent-message receipts, sealed under the person's
// data key (PLAN §3, D4). A linked device only gets messages while it is connected, so the worker keeps them here.
//
// Every value is AES-256-GCM sealed with a subkey derived from the person's data key (HKDF-SHA256, label
// "whatsapp msg-seal v1"), with a fresh nonce per write. The associated data names the person, the collection and the
// document ("whatsapp/<acc>/<sub>/<collection>/<lookup>"), so a value cannot be moved to another document, collection
// or person unnoticed. Lookups never use a JID: a document's id is HMAC-SHA256 under a second subkey ("whatsapp
// msg-lookup v1") of the chat JID and the message id, and a message's chat field is the HMAC of the chat JID. Only
// the hub's opaque acc and sub, the message time and the expiry are plain; a TTL index on expires_at drops a message
// after the retention window.
package msgstore

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/docdb"
)

// The collections of the store.
const (
	CollMessages = "wa_messages"
	CollChats    = "wa_chats"
	CollSent     = "wa_sent"
	CollState    = "wa_state"
)

// Collections lists every collection the store writes, for wipes and scans.
var Collections = []string{CollMessages, CollChats, CollSent, CollState}

// SentRetention is how long a send receipt (the idempotency record of a draft key) is kept.
const SentRetention = 7 * 24 * time.Hour

// The errors of the store. They never hold personal data.
var (
	ErrNotFound = errors.New("msgstore: not found")
	ErrExpired  = errors.New("msgstore: older than the retention window")
	ErrOpen     = errors.New("msgstore: a sealed value does not open")
	ErrBackend  = errors.New("msgstore: the database failed")
)

// MediaKeys is what a later download of an attachment needs (whatsmeow's DownloadableMessage).
type MediaKeys struct {
	// Type is "image", "video", "audio", "document" or "sticker".
	Type          string `json:"t"`
	DirectPath    string `json:"p"`
	MediaKey      []byte `json:"k,omitempty"`
	FileSHA256    []byte `json:"s,omitempty"`
	FileEncSHA256 []byte `json:"e,omitempty"`
	FileLength    uint64 `json:"l,omitempty"`
}

// Record is one stored message.
type Record struct {
	Msg account.Message `json:"m"`
	// SenderJID is the sender's JID (for reply context and read receipts); empty for the person's own messages.
	SenderJID string `json:"sj,omitempty"`
	// Keys are the attachment's download keys.
	Keys *MediaKeys `json:"mk,omitempty"`
	// Raw is a message of the kind MsgOther as WhatsApp sent it, for a later version that can read it; bounded by the
	// worker, and absent from records of versions before 1.2.1.
	Raw []byte `json:"raw,omitempty"`
	// Twin is set on another version of a picture or video (its HD copy) that is shown because the original is not
	// stored: the original's id or, when the message did not name it, "?" and the kind of the version ("?" alone in
	// versions before 1.2.3).
	Twin string `json:"tw,omitempty"`
	// Twins are the other versions of this picture or video that are left out for it: the id of one by its kind.
	Twins map[string]string `json:"tws,omitempty"`
	// Asked is the last way the person's phone was asked to send the message again (internal/worker, askedAround and
	// askedNewest). It is not asked twice in one way.
	Asked int `json:"ask,omitempty"`
}

// Chat is one stored chat. Its name parts are kept apart so a later source does not overwrite a better one.
type Chat struct {
	JID         string           `json:"j"`
	Kind        account.ChatKind `json:"k"`
	ContactName string           `json:"cn,omitempty"` // the name the person saved
	PushName    string           `json:"pn,omitempty"` // the name the contact set
	GroupName   string           `json:"gn,omitempty"` // a group's subject
	// Phone is "+44…", a person chat's number when known, else "lid:<digits>" for a chat known only by its LID.
	Phone      string `json:"ph,omitempty"`
	Unread     int    `json:"u,omitempty"`
	Muted      bool   `json:"mu,omitempty"`
	Archived   bool   `json:"ar,omitempty"`
	Member     bool   `json:"me,omitempty"`
	HasHistory bool   `json:"hh,omitempty"`
	// Admins are a group's current admins (JIDs, by phone and by LID when known), for revokes by an admin.
	Admins []string `json:"ad,omitempty"`
	// IdentityChanged is when the contact's security code last changed (zero: never seen).
	IdentityChanged time.Time `json:"ic,omitzero"`
	// LastAt is the newest activity; it is also kept plain for sorting.
	LastAt time.Time `json:"la,omitzero"`
	// Since is the time from which every message the phone has is stored; zero while that is not known.
	Since time.Time `json:"si,omitzero"`
	// Silent is how many requests for the messages before the stored ones in a row the phone left without an answer.
	Silent int `json:"sl,omitempty"`
	// Link is when the device was linked (Unix milliseconds) whose phone Since and Silent are about.
	Link int64 `json:"lk,omitempty"`
}

// PushMark prefixes a name the contact chose (a push or business name), as WhatsApp shows it ("~Mama"), so it never
// looks like a name the person saved.
const PushMark = "~"

// Name is the chat's display name: the saved contact name, else the push name marked with PushMark, else the
// number (or the LID marker); a group's subject.
func (c Chat) Name() string {
	switch {
	case c.Kind == account.KindGroup:
		return c.GroupName
	case c.ContactName != "":
		return c.ContactName
	case c.PushName != "":
		return PushMark + c.PushName
	default:
		return c.Phone
	}
}

// Caps of the strings a contact controls, at store time.
const (
	MaxText = 16 << 10 // a text or caption
	MaxName = 1 << 10  // a name or file name
)

// cleanText makes s valid UTF-8 without control characters (but \n and \t when lines is set; else they become
// spaces), at most n bytes cut at a rune boundary.
func cleanText(s string, n int, lines bool) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if strings.IndexFunc(s, unicode.IsControl) >= 0 {
		s = strings.Map(func(r rune) rune {
			switch {
			case r == '\n' || r == '\t':
				if lines {
					return r
				}
				return ' '
			case unicode.IsControl(r):
				return -1
			}
			return r
		}, s)
	}
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}

// CleanName answers a name as the store keeps one: on one line, without control characters and within MaxName.
func CleanName(s string) string { return cleanText(s, MaxName, false) }

// Clean answers r as the store keeps it: texts and names without control characters and within MaxText and
// MaxName. PutMessage cleans every record itself; callers that keep a copy (a search index) use this.
func Clean(r Record) Record {
	r.Msg.Text = cleanText(r.Msg.Text, MaxText, true)
	r.Msg.From = cleanText(r.Msg.From, MaxName, false)
	if r.Msg.Media != nil {
		m := *r.Msg.Media
		m.FileName = cleanText(m.FileName, MaxName, false)
		m.Mime = cleanText(m.Mime, MaxName, false)
		r.Msg.Media = &m
	}
	return r
}

func cleanChat(c Chat) Chat {
	c.ContactName = cleanText(c.ContactName, MaxName, false)
	c.PushName = cleanText(c.PushName, MaxName, false)
	c.GroupName = cleanText(c.GroupName, MaxName, false)
	return c
}

// Sent is the receipt of a draft key: the message id the send used and, once WhatsApp acknowledged it, its time.
type Sent struct {
	ID   string    `json:"id"`
	Chat string    `json:"c"`
	Time time.Time `json:"t,omitzero"`
	Done bool      `json:"d,omitempty"`
}

// doc is a stored document as the backend keeps it.
type doc struct {
	ID        string     `bson:"_id" json:"id"`
	Acc       string     `bson:"acc" json:"-"` // never crosses the link: each side knows whose documents these are
	Sub       string     `bson:"sub" json:"-"`
	Chat      string     `bson:"chat,omitempty" json:"c,omitempty"`
	TS        int64      `bson:"ts" json:"ts,omitempty"`
	ExpiresAt *time.Time `bson:"expires_at,omitempty" json:"x,omitzero"`
	Blob      []byte     `bson:"blob,omitempty" json:"b,omitempty"`
}

// listQuery selects documents of the person in a collection, newest first, then by id.
type listQuery struct {
	Chat   string `json:"c,omitempty"`      // "" for any
	Before int64  `json:"before,omitempty"` // only ts < Before; 0 for no bound
	Now    int64  `json:"now"`              // documents expired at Now (Unix milliseconds) are left out
	Limit  int    `json:"limit,omitempty"`  // 0 for no limit
	// After is the last document of the page before; nil for the first page. A page starts from a document's place in
	// the order, never from a count, so documents that come or expire meanwhile neither repeat nor hide others.
	After *place `json:"after,omitempty"`
}

// place is a document's place in a listing.
type place struct {
	TS int64  `json:"ts"`
	ID string `json:"id"`
}

// backend keeps one person's documents; every method is scoped to that person, and get and page leave out documents
// expired at now (Unix milliseconds). Implementations: the main process over the records link (a worker's), Mongo and
// memory (the main process's).
type backend interface {
	put(ctx context.Context, coll string, d doc) error
	// get answers the document with the id, or ErrNotFound.
	get(ctx context.Context, coll, id string, now int64) (doc, error)
	// page answers the next documents of q after q.After, as many as one page holds.
	page(ctx context.Context, coll string, q listQuery) (*docdb.Page[doc], error)
	del(ctx context.Context, coll, id string) error
	wipe(ctx context.Context) error
}

// Store is one person's message store. It is safe for concurrent use; read-modify-write sequences are the
// caller's to serialise.
type Store struct {
	b         backend
	acc, sub  string
	aead      cipher.AEAD
	lookupKey []byte
	retention time.Duration
	now       func() time.Time
}

// Options tune a Store.
type Options struct {
	// Retention is how long a message is kept after its time; 0 keeps it forever (tests only).
	Retention time.Duration
	// Now is the clock; nil uses time.Now.
	Now func() time.Time
}

// KeySize is the size of a person's data key.
const KeySize = 32

func newStore(b backend, acc, sub string, key []byte, o Options) (*Store, error) {
	if len(key) != KeySize {
		return nil, errors.New("msgstore: a data key is 32 bytes")
	}
	if acc == "" || sub == "" {
		return nil, errors.New("msgstore: the person is not named")
	}
	info := "/" + acc + "/" + sub
	sealKey, err := hkdf.Key(sha256.New, key, nil, "whatsapp msg-seal v1"+info, 32)
	if err != nil {
		return nil, err
	}
	lookupKey, err := hkdf.Key(sha256.New, key, nil, "whatsapp msg-lookup v1"+info, 32)
	if err != nil {
		return nil, err
	}
	c, err := aes.NewCipher(sealKey)
	if err != nil {
		return nil, err
	}
	g, err := cipher.NewGCM(c)
	if err != nil {
		return nil, err
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &Store{b: b, acc: acc, sub: sub, aead: g, lookupKey: lookupKey, retention: o.Retention, now: now}, nil
}

// lookup is the hex HMAC of parts under the lookup subkey; parts are joined with a NUL so no two lists collide.
func (s *Store) lookup(parts ...string) string {
	m := hmac.New(sha256.New, s.lookupKey)
	for i, p := range parts {
		if i > 0 {
			m.Write([]byte{0})
		}
		m.Write([]byte(p))
	}
	return hex.EncodeToString(m.Sum(nil))
}

func (s *Store) docID(lookup string) string { return s.acc + "/" + s.sub + "/" + lookup }

func (s *Store) aad(coll, lookup string) []byte {
	return []byte("whatsapp/" + s.acc + "/" + s.sub + "/" + coll + "/" + lookup)
}

const sealVersion = 1

func (s *Store) seal(coll, lookup string, v any) ([]byte, error) {
	plain, err := json.Marshal(v)
	if err != nil {
		return nil, errors.New("msgstore: a value does not encode")
	}
	ns := s.aead.NonceSize()
	out := make([]byte, 1+ns, 1+ns+len(plain)+s.aead.Overhead())
	out[0] = sealVersion
	_, _ = rand.Read(out[1:])
	out = s.aead.Seal(out, out[1:1+ns], plain, s.aad(coll, lookup)) //nolint:gosec // G407: the nonce is random (rand.Read above)
	clear(plain)
	return out, nil
}

func (s *Store) open(coll, lookup string, sealed []byte, v any) error {
	ns := s.aead.NonceSize()
	if len(sealed) < 1+ns+s.aead.Overhead() || sealed[0] != sealVersion {
		return ErrOpen
	}
	plain, err := s.aead.Open(nil, sealed[1:1+ns], sealed[1+ns:], s.aad(coll, lookup))
	if err != nil {
		return ErrOpen
	}
	defer clear(plain)
	if err := json.Unmarshal(plain, v); err != nil {
		return ErrOpen
	}
	return nil
}

// lookupOf recovers the lookup part of a document id, refusing a document of another person.
func (s *Store) lookupOf(d doc) (string, error) {
	prefix := s.acc + "/" + s.sub + "/"
	if d.Acc != s.acc || d.Sub != s.sub || len(d.ID) <= len(prefix) || d.ID[:len(prefix)] != prefix {
		return "", ErrOpen
	}
	return d.ID[len(prefix):], nil
}

func (s *Store) openDoc(coll string, d doc, v any) error {
	l, err := s.lookupOf(d)
	if err != nil {
		return err
	}
	return s.open(coll, l, d.Blob, v)
}

// list calls fn with every document q selects, in its order, until fn answers an error.
func (s *Store) list(ctx context.Context, coll string, q listQuery, fn func(doc) error) error {
	q.Now = s.now().UnixMilli()
	for {
		p, err := s.b.page(ctx, coll, q)
		if err != nil {
			return err
		}
		for _, d := range p.Records {
			if err := fn(d); err != nil {
				return err
			}
		}
		if !p.More || len(p.Records) == 0 {
			return nil
		}
		if q.Limit > 0 {
			if q.Limit -= len(p.Records); q.Limit <= 0 {
				return nil
			}
		}
		last := p.Records[len(p.Records)-1]
		q.After = &place{TS: last.TS, ID: last.ID}
	}
}

func backendErr(err error) error {
	if errors.Is(err, ErrNotFound) {
		return ErrNotFound
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return ErrBackend
}

// PutMessage stores or replaces a message (by chat and id). A message older than the retention window is not
// stored (ErrExpired).
func (s *Store) PutMessage(ctx context.Context, r Record) error {
	if r.Msg.Chat == "" || r.Msg.ID == "" {
		return errors.New("msgstore: a message needs a chat and an id")
	}
	var exp *time.Time
	if s.retention > 0 {
		now := s.now()
		e := r.Msg.Time.Add(s.retention)
		if !e.After(now) {
			return ErrExpired
		}
		if last := now.Add(s.retention); e.After(last) { // a message from a clock that is ahead
			e = last
		}
		exp = &e
	}
	r = Clean(r)
	l := s.lookup("msg", r.Msg.Chat, r.Msg.ID)
	blob, err := s.seal(CollMessages, l, r)
	if err != nil {
		return err
	}
	d := doc{ID: s.docID(l), Acc: s.acc, Sub: s.sub, Chat: s.lookup("chat", r.Msg.Chat), TS: r.Msg.Time.UnixMilli(),
		ExpiresAt: exp, Blob: blob}
	if err := s.b.put(ctx, CollMessages, d); err != nil {
		return backendErr(err)
	}
	return nil
}

// GetMessage answers one message, or ErrNotFound.
func (s *Store) GetMessage(ctx context.Context, chat, id string) (Record, error) {
	l := s.lookup("msg", chat, id)
	d, err := s.b.get(ctx, CollMessages, s.docID(l), s.now().UnixMilli())
	if err != nil {
		return Record{}, backendErr(err)
	}
	var r Record
	if err := s.openDoc(CollMessages, d, &r); err != nil {
		return Record{}, err
	}
	if r.Msg.Chat != chat || r.Msg.ID != id {
		return Record{}, ErrOpen
	}
	return r, nil
}

// DeleteMessage removes one message, if it is stored.
func (s *Store) DeleteMessage(ctx context.Context, chat, id string) error {
	if err := s.b.del(ctx, CollMessages, s.docID(s.lookup("msg", chat, id))); err != nil {
		return backendErr(err)
	}
	return nil
}

// Messages answers a chat's messages, newest first: at most limit (0: all), only older than before when set.
func (s *Store) Messages(ctx context.Context, chat string, before time.Time, limit int) ([]Record, error) {
	q := listQuery{Chat: s.lookup("chat", chat), Limit: limit}
	if !before.IsZero() {
		q.Before = before.UnixMilli()
	}
	var out []Record
	err := s.list(ctx, CollMessages, q, func(d doc) error {
		var r Record
		if err := s.openDoc(CollMessages, d, &r); err != nil {
			return err
		}
		if r.Msg.Chat != chat {
			return ErrOpen
		}
		out = append(out, r)
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrOpen) {
			return nil, ErrOpen
		}
		return nil, backendErr(err)
	}
	return out, nil
}

// Scan calls fn with every stored message of the person, newest first, until fn answers an error.
func (s *Store) Scan(ctx context.Context, fn func(Record) error) error {
	var fnErr error
	err := s.list(ctx, CollMessages, listQuery{}, func(d doc) error {
		var r Record
		if err := s.openDoc(CollMessages, d, &r); err != nil {
			return err
		}
		if err := fn(r); err != nil {
			fnErr = err
			return err
		}
		return nil
	})
	switch {
	case fnErr != nil:
		return fnErr
	case errors.Is(err, ErrOpen):
		return ErrOpen
	case err != nil:
		return backendErr(err)
	}
	return nil
}

// PutChat stores or replaces a chat.
func (s *Store) PutChat(ctx context.Context, c Chat) error {
	if c.JID == "" {
		return errors.New("msgstore: a chat needs a JID")
	}
	c = cleanChat(c)
	l := s.lookup("chat", c.JID)
	blob, err := s.seal(CollChats, l, c)
	if err != nil {
		return err
	}
	var ts int64
	if !c.LastAt.IsZero() {
		ts = c.LastAt.UnixMilli()
	}
	if err := s.b.put(ctx, CollChats, doc{ID: s.docID(l), Acc: s.acc, Sub: s.sub, TS: ts, Blob: blob}); err != nil {
		return backendErr(err)
	}
	return nil
}

// GetChat answers one chat, or ErrNotFound.
func (s *Store) GetChat(ctx context.Context, jid string) (Chat, error) {
	l := s.lookup("chat", jid)
	d, err := s.b.get(ctx, CollChats, s.docID(l), s.now().UnixMilli())
	if err != nil {
		return Chat{}, backendErr(err)
	}
	var c Chat
	if err := s.openDoc(CollChats, d, &c); err != nil {
		return Chat{}, err
	}
	if c.JID != jid {
		return Chat{}, ErrOpen
	}
	return c, nil
}

// Chats answers every chat, newest activity first.
func (s *Store) Chats(ctx context.Context) ([]Chat, error) {
	var out []Chat
	err := s.list(ctx, CollChats, listQuery{}, func(d doc) error {
		var c Chat
		if err := s.openDoc(CollChats, d, &c); err != nil {
			return err
		}
		out = append(out, c)
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrOpen) {
			return nil, ErrOpen
		}
		return nil, backendErr(err)
	}
	return out, nil
}

// GetSent answers the receipt of a draft key, or ErrNotFound.
func (s *Store) GetSent(ctx context.Context, key string) (Sent, error) {
	l := s.lookup("sent", key)
	d, err := s.b.get(ctx, CollSent, s.docID(l), s.now().UnixMilli())
	if err != nil {
		return Sent{}, backendErr(err)
	}
	var v Sent
	if err := s.openDoc(CollSent, d, &v); err != nil {
		return Sent{}, err
	}
	return v, nil
}

// PutSent stores the receipt of a draft key for SentRetention.
func (s *Store) PutSent(ctx context.Context, key string, v Sent) error {
	if key == "" {
		return errors.New("msgstore: a send needs a key")
	}
	l := s.lookup("sent", key)
	blob, err := s.seal(CollSent, l, v)
	if err != nil {
		return err
	}
	now := s.now()
	exp := now.Add(SentRetention)
	d := doc{ID: s.docID(l), Acc: s.acc, Sub: s.sub, TS: now.UnixMilli(), ExpiresAt: &exp, Blob: blob}
	if err := s.b.put(ctx, CollSent, d); err != nil {
		return backendErr(err)
	}
	return nil
}

// state is the person's plain state record.
const stateLookup = "state"

// PairedAt answers when the device was linked (zero when it is not).
func (s *Store) PairedAt(ctx context.Context) (time.Time, error) {
	d, err := s.b.get(ctx, CollState, s.docID(stateLookup), s.now().UnixMilli())
	if errors.Is(err, ErrNotFound) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, backendErr(err)
	}
	if d.Acc != s.acc || d.Sub != s.sub || d.TS == 0 {
		return time.Time{}, nil
	}
	return time.UnixMilli(d.TS), nil
}

// SetPairedAt records when the device was linked; the zero time clears it.
func (s *Store) SetPairedAt(ctx context.Context, t time.Time) error {
	if t.IsZero() {
		if err := s.b.del(ctx, CollState, s.docID(stateLookup)); err != nil {
			return backendErr(err)
		}
		return nil
	}
	if err := s.b.put(ctx, CollState, doc{ID: s.docID(stateLookup), Acc: s.acc, Sub: s.sub, TS: t.UnixMilli()}); err != nil {
		return backendErr(err)
	}
	return nil
}

// ownerLookup is the record of whose WhatsApp account the stored chats are.
const ownerLookup = "owner"

// Owner tells whether jid (the linked account's own JID, "<number>@s.whatsapp.net") is the account the stored chats
// belong to. known is false when no owner is recorded. Only an HMAC of the JID is kept.
func (s *Store) Owner(ctx context.Context, jid string) (same, known bool, err error) {
	d, err := s.b.get(ctx, CollState, s.docID(ownerLookup), s.now().UnixMilli())
	if errors.Is(err, ErrNotFound) {
		return false, false, nil
	}
	if err != nil {
		return false, false, backendErr(err)
	}
	var h string
	if err := s.openDoc(CollState, d, &h); err != nil {
		return false, false, err
	}
	return hmac.Equal([]byte(h), []byte(s.lookup("owner", jid))), true, nil
}

// SetOwner records jid as the account the stored chats belong to.
func (s *Store) SetOwner(ctx context.Context, jid string) error {
	if jid == "" {
		return errors.New("msgstore: an owner needs a JID")
	}
	blob, err := s.seal(CollState, ownerLookup, s.lookup("owner", jid))
	if err != nil {
		return err
	}
	if err := s.b.put(ctx, CollState, doc{ID: s.docID(ownerLookup), Acc: s.acc, Sub: s.sub, Blob: blob}); err != nil {
		return backendErr(err)
	}
	return nil
}

// Wipe deletes every document of the person in every collection.
func (s *Store) Wipe(ctx context.Context) error {
	if err := s.b.wipe(ctx); err != nil {
		return backendErr(err)
	}
	return nil
}
