// Package worker is one person's WhatsApp inside that person's worker process: an account.Account over a
// whatsmeow client and the person's sealed message store.
//
// It keeps every mitigation of SEC1 §10 that lives in our code: whatsmeow logs only through logx (no Debug, no
// Recv/Send dumps, no arguments), every HTTP and websocket path goes through netguard, history is downloaded and
// decompressed by the worker with caps, media only through a capped in-memory DownloadToFile, nothing makes the
// person visible (no presence, no typing, no read receipt except Account.MarkRead), and the device shows as
// "Chrome (Mac OS)". Every goroutine of its own recovers and logs a line without content.
package worker

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/netguard"
	"github.com/devXpro/whatsapp/internal/wastore"
)

// DeviceStore is the person's sealed whatsmeow store (internal/wastore): one device at most.
type DeviceStore interface {
	// GetDevice answers the person's device, or nil when none is stored.
	GetDevice(ctx context.Context) (*store.Device, error)
	// NewDevice makes a fresh device (new keys) whose saves go to this store.
	NewDevice() *store.Device
	// WipeAll deletes every document of the person.
	WipeAll(ctx context.Context) error
}

var _ DeviceStore = (*wastore.Store)(nil)

// Limits bound what a server or a contact can make the worker hold.
type Limits struct {
	HistoryCompressed int64         // a history blob as downloaded (64 MiB)
	HistoryRaw        int64         // a history blob decompressed (64 MiB)
	HistoryPerChat    int           // messages kept per conversation of one blob (the newest 2000)
	HistoryChats      int           // conversations read from one blob (5000)
	HistoryNames      int           // push names, and LID mappings, read from one blob (50000 each)
	IndexBytes        int64         // the search index's texts; past it, searches scan the store
	PairingTTL        time.Duration // how long a pairing code is shown
	QRWait            time.Duration // how long the pairing waits for the socket to be ready
	SyncIdle          time.Duration // Syncing ends after this long without a history blob
	AttachURL         int64         // an attachment fetched from a link (account.MaxAttachURL)
	FetchTimeout      time.Duration // the whole fetch of an attachment link
	AskWait           time.Duration // before the phone is asked for missing messages
	AskPace           time.Duration // between two requests to the phone
	AskAnswer         time.Duration // for the phone's answer to one
	AskBurst          int           // requests for history in one go (300)
	AskLater          time.Duration // before the next go
	UploadWait        time.Duration // for a file the phone is asked to upload again
}

// DefaultLimits are the production limits.
var DefaultLimits = Limits{
	HistoryCompressed: 64 << 20,
	HistoryRaw:        64 << 20,
	HistoryPerChat:    2000,
	HistoryChats:      5000,
	HistoryNames:      50000,
	IndexBytes:        32 << 20,
	PairingTTL:        3 * time.Minute,
	QRWait:            30 * time.Second,
	SyncIdle:          2 * time.Minute,
	AttachURL:         account.MaxAttachURL,
	FetchTimeout:      2 * time.Minute,
	AskWait:           time.Minute,
	AskPace:           2 * time.Second,
	AskAnswer:         20 * time.Second,
	AskBurst:          300,
	AskLater:          time.Hour,
	UploadWait:        25 * time.Second,
}

// Deps is what New needs; tests pass fakes.
type Deps struct {
	Account, Person string
	Devices         DeviceStore
	Messages        *msgstore.Store
	// NewClient makes the whatsmeow client of a device.
	NewClient ClientFactory
	// Log is the base logger; nil logs nothing.
	Log       *zap.Logger
	Now       func() time.Time
	Retention time.Duration
	// Limits; a zero field takes DefaultLimits'.
	Limits Limits
	// Backoff is the delay before reconnect attempt n (0 for the first); nil is exponential, 1 s to 5 min, jitter.
	Backoff func(attempt int) time.Duration
	// Fetch downloads attachment links; nil is netguard.PublicClient (public addresses only).
	Fetch *http.Client
	// Retry is the delay before a reconnect after a ban of unknown end; nil is 15 minutes.
	Retry time.Duration
}

// Account is one person's WhatsApp.
type Account struct {
	d   Deps
	lim Limits
	log *zap.Logger
	ctx context.Context // the worker's life, with logx's zerolog in it
	end <-chan struct{} // closed when the worker ends

	mu            sync.Mutex
	st            account.Status
	cli           Client
	gen           int // bumps when cli changes; events of an older client are dropped
	closed        bool
	pairing       *pairState
	outdatedTried bool
	reconnecting  bool
	attempt       int
	reachoutUntil time.Time
	syncTimer     *time.Timer
	retryTimer    *time.Timer
	burstAt       time.Time // mayAsk: when the requests for history are counted from, and how many there were
	burst         int

	writeMu sync.Mutex // serialises read-modify-write of messages and chats
	sendMu  sync.Mutex // serialises sends (idempotency by key)

	hist chan histJob
	idx  *index
	// bulk is held by the one download of a link or of a media item to send again that runs (up to AttachURL each).
	bulk chan struct{}
	// again is held by the one request to the phone for a file (reupload) that runs; uploads brings the answers.
	again   chan struct{}
	uploads chan *events.MediaRetry
	// pages brings the phone's answers to askPhone.
	pages chan sentPage

	groupEvents atomic.Int64 // group membership events seen, so a group refresh never undoes a newer one
	asked       atomic.Int64 // the client generation askPhone runs or is through for; one cut off starts anew
	asking      atomic.Int64 // how many askPhone run
	deaf        atomic.Int64 // requests for the newest messages of a chat in a row the phone did not answer (newestSilent)

	// paged are twins that pages of older history brought and that are shown: their originals may come with the next page.
	// Only the history loop touches it.
	paged map[string]bool
}

var _ account.Account = (*Account)(nil)

// NewOpener returns the account.Opener of the worker process: it opens the person's message store (msgstore) and
// sealed whatsmeow store (wastore) over the records link and starts the Account.
func NewOpener(log *zap.Logger) account.Opener {
	return func(ctx context.Context, p account.WorkerParams, rec account.Records) (account.Account, error) {
		ms, err := msgstore.OpenRemote(rec, p.Account, p.Person, p.DataKey, msgstore.Options{Retention: p.Retention})
		if err != nil {
			return nil, errors.New("worker: the message store does not open")
		}
		devs, err := wastore.OpenRemote(rec, p.Account, p.Person, p.DataKey)
		if err != nil {
			return nil, errors.New("worker: the device store does not open")
		}
		if err := devs.FillLIDCache(ctx); err != nil {
			return nil, errors.New("worker: the device store cannot be read")
		}
		a, err := New(ctx, Deps{Account: p.Account, Person: p.Person, Devices: devs, Messages: ms, Log: log,
			Retention: p.Retention, NewClient: NewWhatsmeowClient(logx.WithZerolog(context.WithoutCancel(ctx), orNop(log)),
				netguard.NewHTTPClient())})
		if err != nil {
			return nil, err
		}
		return a, nil
	}
}

func orNop(l *zap.Logger) *zap.Logger {
	if l == nil {
		return zap.NewNop()
	}
	return l
}

// New starts a person's Account: it loads the device and, when one is paired, connects.
func New(ctx context.Context, d Deps) (*Account, error) {
	if d.Devices == nil || d.Messages == nil || d.NewClient == nil {
		return nil, errors.New("worker: missing dependencies")
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Retry == 0 {
		d.Retry = 15 * time.Minute
	}
	lim := DefaultLimits
	if d.Limits.HistoryCompressed > 0 {
		lim.HistoryCompressed = d.Limits.HistoryCompressed
	}
	if d.Limits.HistoryRaw > 0 {
		lim.HistoryRaw = d.Limits.HistoryRaw
	}
	if d.Limits.HistoryPerChat > 0 {
		lim.HistoryPerChat = d.Limits.HistoryPerChat
	}
	if d.Limits.HistoryChats > 0 {
		lim.HistoryChats = d.Limits.HistoryChats
	}
	if d.Limits.HistoryNames > 0 {
		lim.HistoryNames = d.Limits.HistoryNames
	}
	if d.Limits.IndexBytes > 0 {
		lim.IndexBytes = d.Limits.IndexBytes
	}
	if d.Limits.PairingTTL > 0 {
		lim.PairingTTL = d.Limits.PairingTTL
	}
	if d.Limits.QRWait > 0 {
		lim.QRWait = d.Limits.QRWait
	}
	if d.Limits.SyncIdle > 0 {
		lim.SyncIdle = d.Limits.SyncIdle
	}
	if d.Limits.AttachURL > 0 {
		lim.AttachURL = d.Limits.AttachURL
	}
	if d.Limits.FetchTimeout > 0 {
		lim.FetchTimeout = d.Limits.FetchTimeout
	}
	if d.Limits.AskWait > 0 {
		lim.AskWait = d.Limits.AskWait
	}
	if d.Limits.AskPace > 0 {
		lim.AskPace = d.Limits.AskPace
	}
	if d.Limits.AskAnswer > 0 {
		lim.AskAnswer = d.Limits.AskAnswer
	}
	if d.Limits.AskBurst > 0 {
		lim.AskBurst = d.Limits.AskBurst
	}
	if d.Limits.AskLater > 0 {
		lim.AskLater = d.Limits.AskLater
	}
	if d.Limits.UploadWait > 0 {
		lim.UploadWait = d.Limits.UploadWait
	}
	if d.Fetch == nil {
		d.Fetch = netguard.PublicClient(nil, lim.FetchTimeout)
	}
	setGlobals(d.Retention)
	log := orNop(d.Log)
	a := &Account{d: d, lim: lim, log: log, ctx: logx.WithZerolog(context.WithoutCancel(ctx), log), end: ctx.Done(),
		hist: make(chan histJob, 64), idx: newIndex(lim.IndexBytes), bulk: make(chan struct{}, 1),
		again: make(chan struct{}, 1), uploads: make(chan *events.MediaRetry, 8), pages: make(chan sentPage, 8), paged: map[string]bool{}}

	dev, err := d.Devices.GetDevice(ctx)
	if err != nil {
		return nil, errors.New("worker: the device store cannot be read")
	}
	pairedAt, err := d.Messages.PairedAt(ctx)
	if err != nil {
		return nil, errors.New("worker: the message store cannot be read")
	}
	// The stored chats of an account the phone unlinked outlive its device: such a person is logged out, not "not
	// paired", so they keep their sign-out (and nothing takes them for a person who never linked).
	_, owned, err := d.Messages.Owner(ctx, "")
	if err != nil {
		return nil, errors.New("worker: the message store cannot be read")
	}
	now := d.Now()
	switch {
	case dev != nil && dev.ID != nil:
		a.st = account.Status{State: account.StateConnecting, Since: now, PairedAt: pairedAt, PhoneTail: phoneTail(*dev.ID)}
		a.attachLocked(dev)
	case owned:
		a.st = account.Status{State: account.StateLoggedOut, Since: now, Detail: "logged_out"}
	default:
		a.st = account.Status{State: account.StateNotPaired, Since: now}
	}
	go a.historyLoop()
	go func() {
		<-ctx.Done()
		a.shutdown()
	}()
	if a.cli != nil {
		a.reconnect()
	}
	return a, nil
}

// attachLocked makes the client of dev the current one. a.mu is held.
func (a *Account) attachLocked(dev *store.Device) Client {
	a.gen++
	gen := a.gen
	cli := a.d.NewClient(dev, logx.WA(a.log))
	cli.AddEventHandler(func(evt any) { a.handle(gen, evt) })
	a.cli = cli
	return cli
}

// detachLocked drops the current client and answers it for a Disconnect outside the lock.
func (a *Account) detachLocked() Client {
	cli := a.cli
	a.cli = nil
	a.gen++
	return cli
}

func (a *Account) shutdown() {
	a.mu.Lock()
	a.closed = true
	cli := a.detachLocked()
	a.stopTimersLocked()
	a.clearPairingLocked()
	a.mu.Unlock()
	if cli != nil {
		cli.Disconnect()
	}
}

func (a *Account) stopTimersLocked() {
	for _, t := range []*time.Timer{a.syncTimer, a.retryTimer} {
		if t != nil {
			t.Stop()
		}
	}
	a.syncTimer, a.retryTimer = nil, nil
}

// setStateLocked moves the account to s; Since changes only with the state.
func (a *Account) setStateLocked(s account.State, detail string) {
	if a.st.State != s {
		a.st.State = s
		a.st.Since = a.d.Now()
	}
	a.st.Detail = detail
	if s != account.StateBanned {
		a.st.BanExpires = time.Time{}
	}
	if s != account.StatePairing {
		a.st.Pairing = nil
	}
	switch s {
	case account.StateNotPaired, account.StatePairing, account.StateLoggedOut:
		a.st.PhoneTail = "" // no number is linked
	}
}

// streamReplacedHold is how long the account stays down after another session took its stream over; the first
// Status call after it (the tab, a tool) reconnects. Nothing reconnects by itself.
const streamReplacedHold = time.Hour

// Status implements account.Account.
func (a *Account) Status(context.Context) (account.Status, error) {
	a.mu.Lock()
	resume := a.st.State == account.StateError && a.st.Detail == "stream_replaced" && a.cli != nil && !a.closed &&
		!a.d.Now().Before(a.st.Since.Add(streamReplacedHold))
	if resume {
		a.setStateLocked(account.StateConnecting, "")
		a.attempt = 0
	}
	st := a.st
	if st.Pairing != nil {
		p := *st.Pairing
		st.Pairing = &p
	}
	a.mu.Unlock()
	if resume {
		a.reconnect()
	}
	return st, nil
}

// recovered logs a panic of the worker's own code without its content.
func (a *Account) recovered(where string) {
	if r := recover(); r != nil {
		a.log.Error("worker: recovered from a panic", zap.String("where", where))
	}
}

// backoff is the delay before reconnect attempt n.
func (a *Account) backoff(n int) time.Duration {
	if a.d.Backoff != nil {
		return a.d.Backoff(n)
	}
	if n <= 0 {
		return 0
	}
	d := time.Second << min(n-1, 9)
	d = min(d, 5*time.Minute)
	j := time.Duration(rand.Int64N(int64(d) / 5)) //nolint:gosec // G404: jitter, not a secret
	return d - d/10 + j
}

// connectable tells whether a state reconnects by itself.
func connectable(s account.State) bool {
	return s == account.StateConnecting || s == account.StateConnected
}

// reconnect starts the reconnect loop unless one runs.
func (a *Account) reconnect() {
	a.mu.Lock()
	if a.reconnecting || a.closed || a.cli == nil || !connectable(a.st.State) {
		a.mu.Unlock()
		return
	}
	a.reconnecting = true
	gen := a.gen
	a.mu.Unlock()
	go a.reconnectLoop(gen)
}

func (a *Account) reconnectLoop(gen int) {
	defer a.recovered("reconnect")
	defer func() {
		a.mu.Lock()
		a.reconnecting = false
		a.mu.Unlock()
	}()
	for {
		a.mu.Lock()
		if a.closed || gen != a.gen || !connectable(a.st.State) {
			a.mu.Unlock()
			return
		}
		delay := a.backoff(a.attempt)
		a.attempt++
		cli := a.cli
		a.mu.Unlock()
		if delay > 0 {
			select {
			case <-a.ctx.Done():
				return
			case <-time.After(delay):
			}
		}
		a.mu.Lock()
		ok := !a.closed && gen == a.gen && connectable(a.st.State)
		a.mu.Unlock()
		if !ok || cli.IsLoggedIn() {
			return
		}
		if err := cli.Connect(a.ctx); err == nil || errors.Is(err, whatsmeow.ErrAlreadyConnected) {
			return
		}
		a.log.Warn("worker: connecting failed, retrying")
	}
}

// retryAfterLocked reconnects after d, from a state that does not reconnect by itself.
func (a *Account) retryAfterLocked(d time.Duration) {
	if a.retryTimer != nil {
		a.retryTimer.Stop()
	}
	gen := a.gen
	a.retryTimer = time.AfterFunc(d, func() {
		a.mu.Lock()
		if a.closed || gen != a.gen || a.cli == nil {
			a.mu.Unlock()
			return
		}
		a.setStateLocked(account.StateConnecting, "")
		a.attempt = 0
		a.mu.Unlock()
		a.reconnect()
	})
}

// syncingLocked marks history as arriving and (re)arms the idle timer that ends it.
func (a *Account) syncingLocked() {
	a.st.Syncing = true
	if a.syncTimer != nil {
		a.syncTimer.Stop()
	}
	a.syncTimer = time.AfterFunc(a.lim.SyncIdle, func() {
		a.mu.Lock()
		a.st.Syncing = false
		a.mu.Unlock()
	})
}

// needConnected answers the client when the account is online, else the error of its state.
func (a *Account) needConnected() (Client, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, account.ErrUnavailable
	}
	if err := stateErr(a.st.State); err != nil {
		return nil, err
	}
	if a.st.State != account.StateConnected || a.cli == nil {
		return nil, account.ErrUnavailable
	}
	return a.cli, nil
}

// readable answers the error of a state that has nothing to read.
func (a *Account) readable() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return account.ErrUnavailable
	}
	switch a.st.State {
	case account.StateNotPaired, account.StatePairing:
		return account.ErrNotPaired
	}
	return nil
}

func stateErr(s account.State) error {
	switch s {
	case account.StateNotPaired, account.StatePairing:
		return account.ErrNotPaired
	case account.StateLoggedOut:
		return account.ErrLoggedOut
	case account.StateBanned:
		return account.ErrBanned
	case account.StateOutdated:
		return account.ErrOutdated
	}
	return nil
}

// histJob is one history notification to process.
type histJob struct {
	cli Client
	gen int
	n   *waE2E.HistorySyncNotification
}
