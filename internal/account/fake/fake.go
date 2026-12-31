// Package fake is an in-memory account.Account and account.Manager for tests: chats, groups with membership,
// messages, media, pairing that completes on a test hook, every state, injected errors and a record of what was
// sent and marked read. It is deterministic: ids, codes and times come from counters and the clock it is given.
//
// The fake follows the rules of the account package: Chats, Chat, Messages and Search work from the stored data in
// every paired state; Media, Preview, Send, MarkRead and StartPairing need a connection and answer the state's error
// otherwise; nothing works before pairing (account.ErrNotPaired) or after a logout of the phone
// (account.ErrLoggedOut); an Account that was logged out by Logout or forgotten answers account.ErrUnavailable.
package fake

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/preview"
)

// PairingTTL is how long a fake pairing code is shown.
const PairingTTL = 3 * time.Minute

// The Account's methods, for SetErr.
const (
	MethodStatus       = "Status"
	MethodStartPairing = "StartPairing"
	MethodChats        = "Chats"
	MethodChat         = "Chat"
	MethodMessages     = "Messages"
	MethodSearch       = "Search"
	MethodMedia        = "Media"
	MethodPreview      = "Preview"
	MethodProbeURL     = "ProbeURL"
	MethodSend         = "Send"
	MethodMarkRead     = "MarkRead"
	MethodLogout       = "Logout"
)

// Clock is the fake's time source; nil is time.Now.
type Clock func() time.Time

type key struct{ acc, sub string }

// Manager is an in-memory account.Manager. Its extra methods Peek and People are the optional extensions the core
// uses (core.Peeker, core.Lister).
type Manager struct {
	now Clock

	mu       sync.Mutex
	accounts map[key]*Account
	getErr   error
	forgot   []string
	closed   bool
}

var _ account.Manager = (*Manager)(nil)

// NewManager returns an empty Manager with the clock now (nil: time.Now).
func NewManager(now Clock) *Manager {
	if now == nil {
		now = time.Now
	}
	return &Manager{now: now, accounts: map[key]*Account{}}
}

// SetGetErr makes Get (and Peek) answer err until it is set to nil, as a supervisor that cannot start a worker.
func (m *Manager) SetGetErr(err error) {
	m.mu.Lock()
	m.getErr = err
	m.mu.Unlock()
}

// Account is the test's handle on the person's fake Account, made (unpaired) on first use. It does not count as a
// Get.
func (m *Manager) Account(acc, sub string) *Account {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.account(acc, sub)
}

func (m *Manager) account(acc, sub string) *Account {
	k := key{acc, sub}
	a, ok := m.accounts[k]
	if !ok {
		a = New(m.now)
		m.accounts[k] = a
	}
	return a
}

// Get implements account.Manager: a person without an Account gets a new, unpaired one.
func (m *Manager) Get(_ context.Context, acc, sub string) (account.Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, account.ErrUnavailable
	}
	if m.getErr != nil {
		return nil, m.getErr
	}
	return m.account(acc, sub), nil
}

// Peek answers the person's Account only when they have one already; it never makes one.
func (m *Manager) Peek(_ context.Context, acc, sub string) (account.Account, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false, account.ErrUnavailable
	}
	if m.getErr != nil {
		return nil, false, m.getErr
	}
	a, ok := m.accounts[key{acc, sub}]
	if !ok {
		return nil, false, nil
	}
	return a, true, nil
}

// People lists the persons of account acc that have an Account, sorted.
func (m *Manager) People(_ context.Context, acc string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for k := range m.accounts {
		if k.acc == acc {
			out = append(out, k.sub)
		}
	}
	slices.Sort(out)
	return out, nil
}

// Forget implements account.Manager: the person's Account is logged out and dropped; a person without one is fine.
func (m *Manager) Forget(ctx context.Context, acc, sub string) error {
	m.mu.Lock()
	a := m.accounts[key{acc, sub}]
	delete(m.accounts, key{acc, sub})
	m.forgot = append(m.forgot, acc+"/"+sub)
	m.mu.Unlock()
	if a != nil {
		_ = a.Logout(ctx)
	}
	return nil
}

// Forgotten lists the "acc/sub" of every Forget, in order.
func (m *Manager) Forgotten() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.forgot)
}

// Close implements account.Manager.
func (m *Manager) Close(context.Context) error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	return nil
}

// chatData is a chat with its messages, oldest first.
type chatData struct {
	chat     account.Chat
	messages []account.Message
}

// Account is an in-memory account.Account.
type Account struct {
	now Clock

	mu      sync.Mutex
	status  account.Status
	phone   string // the number of the last StartPairing
	chats   map[string]*chatData
	media   map[string]account.Media
	urls    map[string][]byte // what a link holds, for ProbeURL and Send
	errs    map[string]error
	sent    []account.SendRequest
	byKey   map[string]account.Sent
	sends   int // Send calls, refused ones included
	marked  []string
	pairs   int // StartPairing calls that made a code
	nextID  int
	gone    bool // logged out by Logout: unusable
	logouts int
}

var _ account.Account = (*Account)(nil)

// New returns an unpaired Account with the clock now (nil: time.Now).
func New(now Clock) *Account {
	if now == nil {
		now = time.Now
	}
	return &Account{now: now, status: account.Status{State: account.StateNotPaired, Since: now()},
		chats: map[string]*chatData{}, media: map[string]account.Media{}, urls: map[string][]byte{}, errs: map[string]error{},
		byKey: map[string]account.Sent{}}
}

// SetErr makes method (one of the Method* names) answer err until it is set to nil.
func (a *Account) SetErr(method string, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err == nil {
		delete(a.errs, method)
		return
	}
	a.errs[method] = err
}

// SetStatus replaces the status as it is.
func (a *Account) SetStatus(st account.Status) {
	a.mu.Lock()
	a.status = st
	a.mu.Unlock()
}

// Connect makes the Account paired and connected now, linked at pairedAt.
func (a *Account) Connect(pairedAt time.Time) {
	a.mu.Lock()
	a.status = account.Status{State: account.StateConnected, Since: a.now(), PairedAt: pairedAt}
	a.mu.Unlock()
}

// CompletePairing is the phone accepting the pending code: the Account is connected, linked now, with Syncing set.
// It reports false when no code is pending.
func (a *Account) CompletePairing() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.status.State != account.StatePairing {
		return false
	}
	now := a.now()
	a.status = account.Status{State: account.StateConnected, Since: now, PairedAt: now, Syncing: true}
	return true
}

// PairedPhone is the number of the last StartPairing that made a code.
func (a *Account) PairedPhone() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.phone
}

// Pairings counts the StartPairing calls that made a code.
func (a *Account) Pairings() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.pairs
}

// AddChat adds or replaces a chat (its messages stay). Sendable, HasHistory, Last and LastAt are worked out by the
// fake: a person chat with history, or a group the person is a member of.
func (a *Account) AddChat(c account.Chat) {
	a.mu.Lock()
	defer a.mu.Unlock()
	d, ok := a.chats[c.Ref]
	if !ok {
		d = &chatData{}
		a.chats[c.Ref] = d
	}
	d.chat = c
}

// AddMessage stores m in its chat (m.Chat), which must exist. A message with no ID gets one; with no Time, now.
func (a *Account) AddMessage(m account.Message) account.Message {
	a.mu.Lock()
	defer a.mu.Unlock()
	d := a.chats[m.Chat]
	if d == nil {
		panic("fake: AddMessage into a chat that was not added: " + m.Chat)
	}
	if m.ID == "" {
		m.ID = a.id("M")
	}
	if m.Time.IsZero() {
		m.Time = a.now()
	}
	d.messages = append(d.messages, m)
	slices.SortStableFunc(d.messages, func(x, y account.Message) int { return x.Time.Compare(y.Time) })
	return m
}

// AddMedia makes ref downloadable with md.
func (a *Account) AddMedia(ref string, md account.Media) {
	a.mu.Lock()
	a.media[ref] = md
	a.mu.Unlock()
}

// SetURL makes link hold data (for ProbeURL and a Send of the link); nil data removes it. Change it between a probe
// and a send to play a link whose bytes changed.
func (a *Account) SetURL(link string, data []byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if data == nil {
		delete(a.urls, link)
		return
	}
	a.urls[link] = slices.Clone(data)
}

// Sent lists every send that went out, in order (a repeated key is listed once).
func (a *Account) Sent() []account.SendRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.sent)
}

// SendCalls counts every Send call, refused ones and repeats included.
func (a *Account) SendCalls() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.sends
}

// MarkedRead lists the chats MarkRead marked, in order.
func (a *Account) MarkedRead() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.marked)
}

// Logouts counts the Logout calls.
func (a *Account) Logouts() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.logouts
}

func (a *Account) id(prefix string) string {
	a.nextID++
	return fmt.Sprintf("%s%04d", prefix, a.nextID)
}

// injected answers the injected error of method; call with a.mu held.
func (a *Account) injected(method string) error {
	if a.gone {
		return account.ErrUnavailable
	}
	return a.errs[method]
}

// readable answers why the stored data cannot be read now; call with a.mu held.
func (a *Account) readable(method string) error {
	if err := a.injected(method); err != nil {
		return err
	}
	switch a.status.State {
	case account.StateNotPaired, account.StatePairing:
		return account.ErrNotPaired
	case account.StateLoggedOut:
		return account.ErrLoggedOut
	}
	return nil
}

// online answers why a call that needs the connection cannot run now; call with a.mu held.
func (a *Account) online(method string) error {
	if err := a.readable(method); err != nil {
		return err
	}
	switch a.status.State {
	case account.StateConnected:
		return nil
	case account.StateBanned:
		return account.ErrBanned
	case account.StateOutdated:
		return account.ErrOutdated
	}
	return account.ErrUnavailable
}

// Status implements account.Account. A pending code that expired is dropped (back to not paired).
func (a *Account) Status(context.Context) (account.Status, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.injected(MethodStatus); err != nil {
		return account.Status{}, err
	}
	a.expire()
	st := a.status
	if st.Pairing != nil {
		p := *st.Pairing
		st.Pairing = &p
	}
	return st, nil
}

// expire drops a pending code past its time; call with a.mu held.
func (a *Account) expire() {
	if a.status.State == account.StatePairing && a.status.Pairing != nil && !a.now().Before(a.status.Pairing.Expires) {
		a.status = account.Status{State: account.StateNotPaired, Since: a.now()}
	}
}

// StartPairing implements account.Account: a number of 8 to 15 digits after "+" gets a code, valid PairingTTL.
func (a *Account) StartPairing(_ context.Context, phone string) (account.Pairing, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.injected(MethodStartPairing); err != nil {
		return account.Pairing{}, err
	}
	a.expire()
	switch a.status.State {
	case account.StateNotPaired, account.StatePairing, account.StateLoggedOut:
	case account.StateBanned:
		return account.Pairing{}, account.ErrBanned
	case account.StateOutdated:
		return account.Pairing{}, account.ErrOutdated
	default:
		return account.Pairing{}, account.ErrAlreadyPaired
	}
	digits := strings.TrimPrefix(phone, "+")
	if !strings.HasPrefix(phone, "+") || len(digits) < 8 || len(digits) > 15 ||
		strings.Trim(digits, "0123456789") != "" {
		return account.Pairing{}, account.ErrInvalidPhone
	}
	a.pairs++
	letters := "ABCDEFGHJKLMNPQRSTVWXYZ"
	code := make([]byte, 0, 9)
	for i := range 8 {
		if i == 4 {
			code = append(code, '-')
		}
		code = append(code, letters[(a.pairs*7+i*3)%len(letters)])
	}
	now := a.now()
	p := account.Pairing{Code: string(code), Expires: now.Add(PairingTTL)}
	a.phone = phone
	a.chats, a.media = map[string]*chatData{}, map[string]account.Media{}
	a.status = account.Status{State: account.StatePairing, Since: now, Pairing: &p}
	return p, nil
}

// chatOf is d's chat with the fields the fake works out; call with a.mu held.
func chatOf(d *chatData) account.Chat {
	c := d.chat
	if n := len(d.messages); n > 0 {
		last := d.messages[n-1]
		c.Last = &last
		c.LastAt = last.Time
		c.HasHistory = true
	}
	c.Sendable = c.Kind == account.KindPerson && c.HasHistory || c.Kind == account.KindGroup && c.Member
	return c
}

// Chats implements account.Account: newest activity first.
func (a *Account) Chats(_ context.Context, f account.ChatFilter) ([]account.Chat, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.readable(MethodChats); err != nil {
		return nil, err
	}
	name := strings.ToLower(f.Name)
	var out []account.Chat
	for _, d := range a.chats {
		c := chatOf(d)
		if f.UnreadOnly && c.Unread == 0 || f.Kind != "" && c.Kind != f.Kind || name != "" &&
			!strings.Contains(strings.ToLower(c.Name), name) && !strings.Contains(c.Phone, name) {
			continue
		}
		out = append(out, c)
	}
	slices.SortFunc(out, func(x, y account.Chat) int {
		return cmp.Or(y.LastAt.Compare(x.LastAt), strings.Compare(x.Ref, y.Ref))
	})
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

// Chat implements account.Account.
func (a *Account) Chat(_ context.Context, ref string) (account.Chat, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.readable(MethodChat); err != nil {
		return account.Chat{}, err
	}
	d := a.chats[ref]
	if d == nil {
		return account.Chat{}, account.ErrNotFound
	}
	return chatOf(d), nil
}

// Messages implements account.Account: newest first, at most Limit (default 30), only older than Before.
func (a *Account) Messages(_ context.Context, q account.MessagesQuery) ([]account.Message, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.readable(MethodMessages); err != nil {
		return nil, err
	}
	d := a.chats[q.Chat]
	if d == nil {
		return nil, account.ErrNotFound
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 30
	}
	var out []account.Message
	for _, m := range slices.Backward(d.messages) {
		if !q.Before.IsZero() && !m.Time.Before(q.Before) {
			continue
		}
		out = append(out, m)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// Search implements account.Account: text or caption holding q.Text in any case, newest first, at most Limit
// (default 20).
func (a *Account) Search(_ context.Context, q account.SearchQuery) ([]account.Message, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.readable(MethodSearch); err != nil {
		return nil, err
	}
	if q.Chat != "" && a.chats[q.Chat] == nil {
		return nil, account.ErrNotFound
	}
	want := strings.ToLower(q.Text)
	var out []account.Message
	for ref, d := range a.chats {
		if q.Chat != "" && ref != q.Chat {
			continue
		}
		for _, m := range d.messages {
			if want != "" && strings.Contains(strings.ToLower(m.Text), want) {
				out = append(out, m)
			}
		}
	}
	slices.SortFunc(out, func(x, y account.Message) int {
		return cmp.Or(y.Time.Compare(x.Time), strings.Compare(x.ID, y.ID))
	})
	limit := q.Limit
	if limit <= 0 {
		limit = 20
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Media implements account.Account.
func (a *Account) Media(_ context.Context, ref string, maxBytes int64) (account.Media, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.online(MethodMedia); err != nil {
		return account.Media{}, err
	}
	md, ok := a.media[ref]
	switch {
	case !ok:
		return account.Media{}, account.ErrNotFound
	case int64(len(md.Data)) > maxBytes:
		return account.Media{}, account.ErrTooLarge
	}
	md.Data = slices.Clone(md.Data)
	return md, nil
}

// Preview implements account.Account with the worker's own decoder (internal/preview), in this process.
func (a *Account) Preview(ctx context.Context, ref string, maxSide int) (account.Media, error) {
	a.mu.Lock()
	err := a.online(MethodPreview)
	md, ok := a.media[ref]
	a.mu.Unlock()
	switch {
	case err != nil:
		return account.Media{}, err
	case !ok:
		return account.Media{}, account.ErrNotFound
	}
	p, err := preview.Image(ctx, md.Data, maxSide)
	switch {
	case errors.Is(err, preview.ErrTooLarge):
		return account.Media{}, account.ErrTooLarge
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return account.Media{}, err
	case err != nil:
		return account.Media{}, account.ErrNotAllowed
	}
	return account.Media{Mime: p.Mime, FileName: md.FileName, Data: slices.Clone(p.Data)}, nil
}

// ProbeURL implements account.Account from the links SetURL made: a link it does not know answers
// account.ErrNotFound, an empty one account.ErrNotAllowed.
func (a *Account) ProbeURL(_ context.Context, link string) (account.URLInfo, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.readable(MethodProbeURL); err != nil {
		return account.URLInfo{}, err
	}
	data, ok := a.urls[link]
	switch {
	case !ok:
		return account.URLInfo{}, account.ErrNotFound
	case len(data) == 0:
		return account.URLInfo{}, account.ErrNotAllowed
	case len(data) > account.MaxAttachURL:
		return account.URLInfo{}, account.ErrTooLarge
	}
	mime := preview.Sniff(data)
	return account.URLInfo{Size: int64(len(data)), Mime: mime, SHA256: sumOf(data),
		Image: mime == "image/jpeg" || mime == "image/png" || mime == "image/webp"}, nil
}

// ErrURLChanged is the refusal of a link whose bytes differ from its Attachment.SHA256 (the worker's code).
var ErrURLChanged error = &account.Error{Code: "url_changed"}

func sumOf(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// Send implements account.Account: the same Key is sent once and answers the first result; the recipient must be
// Sendable.
func (a *Account) Send(_ context.Context, r account.SendRequest) (account.Sent, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sends++
	if err := a.online(MethodSend); err != nil {
		return account.Sent{}, err
	}
	if s, ok := a.byKey[r.Key]; ok && r.Key != "" {
		return s, nil
	}
	d := a.chats[r.Chat]
	if d == nil {
		return account.Sent{}, account.ErrNotFound
	}
	if !chatOf(d).Sendable {
		return account.Sent{}, account.ErrNotAllowed
	}
	m := account.Message{Chat: r.Chat, Kind: account.MsgText, FromMe: true, Text: r.Text, ReplyTo: r.ReplyTo,
		Ack: "sent"}
	if at := r.Attach; at != nil {
		sources := 0
		for _, set := range []bool{at.Data != nil, at.URL != "", at.MediaRef != ""} {
			if set {
				sources++
			}
		}
		switch {
		case sources != 1 || at.Kind != account.AttachImage && at.Kind != account.AttachDocument:
			return account.Sent{}, account.ErrNotAllowed
		case len(at.Data) > account.MaxAttachInline:
			return account.Sent{}, account.ErrTooLarge
		case at.MediaRef != "":
			if _, ok := a.media[at.MediaRef]; !ok {
				return account.Sent{}, account.ErrNotFound
			}
		case at.URL != "":
			data, ok := a.urls[at.URL]
			switch {
			case len(at.SHA256) != 2*sha256.Size:
				return account.Sent{}, account.ErrNotAllowed
			case !ok:
				return account.Sent{}, account.ErrNotFound
			case sumOf(data) != at.SHA256:
				return account.Sent{}, ErrURLChanged
			}
		}
		m.Kind = account.MsgDocument
		if at.Kind == account.AttachImage {
			m.Kind = account.MsgImage
		}
		m.Media = &account.MediaInfo{Ref: "sent:" + r.Key, Mime: at.Mime, Size: int64(len(at.Data)),
			FileName: at.FileName}
		a.media[m.Media.Ref] = account.Media{Mime: at.Mime, FileName: at.FileName, Data: slices.Clone(at.Data)}
	}
	s := account.Sent{ID: a.id("S"), Time: a.now()}
	m.ID, m.Time = s.ID, s.Time
	d.messages = append(d.messages, m)
	if r.Attach != nil { // the record is the fake's own copy
		at := *r.Attach
		at.Data = slices.Clone(at.Data)
		r.Attach = &at
	}
	a.sent = append(a.sent, r)
	if r.Key != "" {
		a.byKey[r.Key] = s
	}
	return s, nil
}

// MarkRead implements account.Account.
func (a *Account) MarkRead(_ context.Context, ref string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.online(MethodMarkRead); err != nil {
		return err
	}
	d := a.chats[ref]
	if d == nil {
		return account.ErrNotFound
	}
	d.chat.Unread = 0
	a.marked = append(a.marked, ref)
	return nil
}

// Logout implements account.Account: everything is wiped and the Account is unusable afterwards.
func (a *Account) Logout(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.logouts++
	if err := a.errs[MethodLogout]; err != nil {
		return err
	}
	a.gone = true
	a.chats, a.media = map[string]*chatData{}, map[string]account.Media{}
	a.status = account.Status{State: account.StateNotPaired, Since: a.now()}
	return nil
}
