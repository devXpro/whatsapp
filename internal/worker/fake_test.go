package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

var (
	ownPN  = types.NewJID("447700900001", types.DefaultUserServer)
	ownLID = types.NewJID("111111111111111", types.HiddenUserServer)
)

type sentCall struct {
	to  types.JID
	msg *waE2E.Message
	id  types.MessageID
}

type pageAsk struct {
	chat   types.JID
	before string // "" for the newest messages
	fromMe bool
	at     time.Time
	count  int
	mode   bool
}

type markCall struct {
	ids    []types.MessageID
	chat   types.JID
	sender types.JID
}

// fakeClient is a whatsmeow stand-in: it records calls and lets tests emit events. It never touches a network.
type fakeClient struct {
	mu       sync.Mutex
	handlers []func(any)

	connectErr  error
	connects    int
	loggedIn    bool
	onConnect   func(f *fakeClient)
	disconnects int
	resets      int

	pairCode  string
	pairErr   error
	pairCalls []bool // push flags

	sendErr error
	sendAt  time.Time
	sent    []sentCall
	nextID  int

	marked  []markCall
	markErr error

	logouts int

	downloads   map[string][]byte // by direct path
	downloadErr error
	dlCalls     int
	uploads     [][]byte
	uploadTypes []whatsmeow.MediaType

	groups    []*types.GroupInfo
	contacts  map[types.JID]types.ContactInfo
	lids      map[types.JID]types.JID
	updateErr error
	updates   int
	stored    int
	parts     []histPart
	deleted   int

	panicOnPN any // PNForLID panics with this value when set

	pages     []pageAsk // RequestHistory calls
	askErr    error     // of every request to the phone
	newestErr error     // of one for the newest messages
	failAfter int       // after so many requests the next fails; 0: none

	uploadAsks []types.MessageInfo     // RequestUpload calls
	onUpload   func(types.MessageInfo) // the phone's answer to one

	parser *whatsmeow.Client
}

func newFakeClient() *fakeClient {
	id := ownPN
	id.Device = 3
	return &fakeClient{pairCode: "ABCD-EFGH", downloads: map[string][]byte{}, contacts: map[types.JID]types.ContactInfo{},
		lids: map[types.JID]types.JID{}, sendAt: time.Now(),
		parser: whatsmeow.NewClient(&store.Device{ID: &id, LID: ownLID}, nil)}
}

func (f *fakeClient) emit(evt any) {
	f.mu.Lock()
	hs := append([]func(any){}, f.handlers...)
	f.mu.Unlock()
	for _, h := range hs {
		h(evt)
	}
}

func (f *fakeClient) AddEventHandler(h func(any)) {
	f.mu.Lock()
	f.handlers = append(f.handlers, h)
	f.mu.Unlock()
}

func (f *fakeClient) Connect(context.Context) error {
	f.mu.Lock()
	f.connects++
	err := f.connectErr
	cb := f.onConnect
	f.mu.Unlock()
	if err == nil && cb != nil {
		go cb(f)
	}
	return err
}

func (f *fakeClient) Disconnect() {
	f.mu.Lock()
	f.disconnects++
	f.loggedIn = false
	f.mu.Unlock()
}

func (f *fakeClient) ResetConnection() {
	f.mu.Lock()
	f.resets++
	f.mu.Unlock()
}

func (f *fakeClient) IsLoggedIn() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.loggedIn }

func (f *fakeClient) PairPhone(_ context.Context, _ string, push bool) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pairCalls = append(f.pairCalls, push)
	return f.pairCode, f.pairErr
}

func (f *fakeClient) GenerateMessageID() types.MessageID {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	return fmt.Sprintf("3EB0FAKE%04d", f.nextID)
}

func (f *fakeClient) SendMessage(_ context.Context, to types.JID, msg *waE2E.Message, id types.MessageID) (whatsmeow.SendResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, sentCall{to: to, msg: msg, id: id})
	if f.sendErr != nil {
		return whatsmeow.SendResponse{}, f.sendErr
	}
	return whatsmeow.SendResponse{ID: id, Timestamp: f.sendAt}, nil
}

func (f *fakeClient) MarkRead(_ context.Context, ids []types.MessageID, _ time.Time, chat, sender types.JID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked = append(f.marked, markCall{ids: ids, chat: chat, sender: sender})
	return f.markErr
}

func (f *fakeClient) Logout(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logouts++
	return nil
}

func (f *fakeClient) Upload(_ context.Context, data []byte, mt whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploads = append(f.uploads, data)
	f.uploadTypes = append(f.uploadTypes, mt)
	return whatsmeow.UploadResponse{DirectPath: "/v/uploaded", MediaKey: []byte("k"), FileSHA256: []byte("s"),
		FileEncSHA256: []byte("e"), FileLength: uint64(len(data))}, nil
}

// Download writes the stored bytes in chunks, as whatsmeow's io.Copy does, so the file's cap bites.
func (f *fakeClient) Download(_ context.Context, msg whatsmeow.DownloadableMessage, file whatsmeow.File) error {
	f.mu.Lock()
	f.dlCalls++
	data, ok := f.downloads[msg.GetDirectPath()]
	err := f.downloadErr
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if !ok {
		return whatsmeow.ErrMediaDownloadFailedWith404
	}
	for len(data) > 0 {
		n := min(len(data), 32<<10)
		if _, err := file.Write(data[:n]); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func (f *fakeClient) DeleteHistoryBlob(context.Context, *waE2E.HistorySyncNotification) error {
	f.mu.Lock()
	f.deleted++
	f.mu.Unlock()
	return nil
}

// histPart is what the fake notes of a StoreHistory call (not the call's messages: the worker may reuse them).
type histPart struct {
	salt                string
	mappings, pushnames int
	convs               []string // "id:messages:tc token"
}

// StoreHistory counts the blobs (their header part) in stored and notes every part in parts.
func (f *fakeClient) StoreHistory(_ context.Context, hs *waHistorySync.HistorySync) {
	p := histPart{salt: string(hs.GetNctSalt()), mappings: len(hs.GetPhoneNumberToLidMappings()),
		pushnames: len(hs.GetPushnames())}
	for _, c := range hs.GetConversations() {
		p.convs = append(p.convs, fmt.Sprintf("%s:%d:%s", c.GetID(), len(c.GetMessages()), c.GetTcToken()))
	}
	f.mu.Lock()
	if p.mappings+p.pushnames+len(p.convs) == 0 {
		f.stored++
	}
	f.parts = append(f.parts, p)
	f.mu.Unlock()
}

func (f *fakeClient) ParseWebMessage(chat types.JID, m *waWeb.WebMessageInfo) (*events.Message, error) {
	return f.parser.ParseWebMessage(chat, m)
}

func (f *fakeClient) JoinedGroups(context.Context) ([]*types.GroupInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.groups, nil
}

func (f *fakeClient) Own() (types.JID, types.JID) { return ownPN, ownLID }

func (f *fakeClient) Contact(_ context.Context, j types.JID) (types.ContactInfo, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ci, ok := f.contacts[j]
	return ci, ok
}

func (f *fakeClient) ContactSaved(ctx context.Context, j types.JID, first, full string) {
	other, ok := f.LIDForPN(ctx, j)
	if j.Server == types.HiddenUserServer {
		other, ok = f.PNForLID(ctx, j)
	}
	if !ok {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	ci := f.contacts[other]
	ci.Found, ci.FirstName, ci.FullName = true, first, full
	f.contacts[other] = ci
}

func (f *fakeClient) PNForLID(_ context.Context, l types.JID) (types.JID, bool) {
	f.mu.Lock()
	p := f.panicOnPN
	pn, ok := f.lids[l]
	f.mu.Unlock()
	if p != nil {
		panic(p)
	}
	return pn, ok
}

func (f *fakeClient) LIDForPN(_ context.Context, pn types.JID) (types.JID, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for l, p := range f.lids {
		if p == pn {
			return l, true
		}
	}
	return types.EmptyJID, false
}

func (f *fakeClient) RequestHistory(_ context.Context, before *types.MessageInfo, count int, mode bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pages = append(f.pages, pageAsk{chat: before.Chat, before: before.ID, fromMe: before.IsFromMe, at: before.Timestamp,
		count: count, mode: mode})
	if f.failAfter > 0 && len(f.pages) > f.failAfter {
		return errBoom
	}
	if before.ID == "" && f.newestErr != nil {
		return f.newestErr
	}
	return f.askErr
}

func (f *fakeClient) RequestUpload(_ context.Context, m *types.MessageInfo, _ []byte) error {
	f.mu.Lock()
	f.uploadAsks = append(f.uploadAsks, *m)
	cb, err := f.onUpload, f.askErr
	f.mu.Unlock()
	if cb != nil {
		go cb(*m)
	}
	return err
}

func (f *fakeClient) UpdateVersion(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates++
	return f.updateErr
}

func (f *fakeClient) count(p *int) int { f.mu.Lock(); defer f.mu.Unlock(); return *p }

// fakeDevices is the device store stand-in.
type fakeDevices struct {
	mu    sync.Mutex
	dev   *store.Device
	wipes int
	news  int
}

func (d *fakeDevices) GetDevice(context.Context) (*store.Device, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dev, nil
}

func (d *fakeDevices) NewDevice() *store.Device {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.news++
	return &store.Device{}
}

func (d *fakeDevices) WipeAll(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.wipes++
	d.dev = nil
	return nil
}

// harness is an Account over fakes.
type harness struct {
	t     *testing.T
	a     *Account
	devs  *fakeDevices
	mem   *msgstore.Memory
	ms    *msgstore.Store
	mu    sync.Mutex
	fakes []*fakeClient
	next  func() *fakeClient
}

func (h *harness) fake() *fakeClient {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.fakes) == 0 {
		h.t.Fatal("no client made")
	}
	return h.fakes[len(h.fakes)-1]
}

type opt func(*Deps)

func newHarness(t *testing.T, paired bool, opts ...opt) *harness {
	t.Helper()
	h := &harness{t: t, devs: &fakeDevices{}, mem: msgstore.NewMemoryBackend(), next: newFakeClient}
	if paired {
		id := ownPN
		id.Device = 3
		h.devs.dev = &store.Device{ID: &id}
	}
	ms, err := h.mem.Open("acc", "sub", make([]byte, 32), msgstore.Options{Retention: 180 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	h.ms = ms
	d := Deps{Account: "acc", Person: "sub", Devices: h.devs, Messages: ms, Retention: 180 * 24 * time.Hour,
		Backoff: func(int) time.Duration { return time.Millisecond },
		NewClient: func(*store.Device, waLog.Logger) Client {
			f := h.next()
			h.mu.Lock()
			h.fakes = append(h.fakes, f)
			h.mu.Unlock()
			return f
		},
		Limits: Limits{QRWait: 2 * time.Second, SyncIdle: time.Hour, UploadWait: 50 * time.Millisecond}}
	for _, o := range opts {
		o(&d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	a, err := New(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	h.a = a
	return h
}

func withLog(l *zap.Logger) opt           { return func(d *Deps) { d.Log = l } }
func withLimits(l Limits) opt             { return func(d *Deps) { d.Limits = l } }
func withRetry(r time.Duration) opt       { return func(d *Deps) { d.Retry = r } }
func withFetch(f func(*Deps)) opt         { return f }
func (h *harness) status() account.Status { st, _ := h.a.Status(context.Background()); return st }

// connected makes a paired harness online.
func connected(t *testing.T, opts ...opt) *harness {
	t.Helper()
	h := newHarness(t, true, opts...)
	f := h.fake()
	f.mu.Lock()
	f.loggedIn = true
	f.mu.Unlock()
	f.emit(&events.Connected{})
	eventually(t, func() bool { return h.status().State == account.StateConnected })
	return h
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

var errBoom = errors.New("boom")
