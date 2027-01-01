// Package core is the module's logic in the main process: the MCP tools over a person's WhatsApp, the drafts and
// the send guard, the person's setup in the hub (linking by a pairing code), the hub's status, and the erasure of a
// person or a family.
//
// Each person reaches only their own WhatsApp: everything is keyed by the verified identity of the request (account
// and person), never by a parameter. A person's WhatsApp is an account.Account behind the account.Manager (the
// person's worker process); this package never sees a WhatsApp key or the store of messages. What it keeps in memory
// only: the drafts (DraftTTL) and when the last pairing code runs out. What it stores (Store): the times of each
// person's recent sends and pairing codes, so the send cap (a rolling 24 hours), the gap between sends and the cap of
// pairing codes per hour hold across restarts.
//
// Nothing personal is logged: no text, name, number, chat ref, pairing code, and no error string of an Account (an
// error is logged by its account code or Go type only, see errKind).
package core

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
	_ "time/tzdata" // the image has no zoneinfo: times are shown in Europe/Warsaw

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
)

// Defaults of a Service.
const (
	DefaultDraftTTL = 30 * time.Minute // a draft lives this long
	DefaultWarmUp   = 24 * time.Hour   // no sends this long after the device was linked (PLAN §4.6)
	DefaultDailyCap = 100              // sends per person in any 24 hours (PLAN Q3), a rolling window
	DefaultSendGap  = 5 * time.Second  // the least time between two sends of a person
	// DefaultPairingsPerHour bounds the pairing codes a person asks for in an hour: each one is a request to
	// WhatsApp, and many in a row look like abuse.
	DefaultPairingsPerHour = 5

	// ModuleID is the manifest's id.
	ModuleID = "whatsapp"

	sendWindow  = 24 * time.Hour // DailyCap counts in it
	sweepEvery  = time.Minute
	callTimeout = 30 * time.Second // one tool call's work in the worker
	fileTimeout = 2 * time.Minute  // a call that downloads media
	maxDrafts   = 20               // drafts kept per person; the oldest goes first
)

// Caller is the person a request is for: only ever the verified identity of the request.
type Caller struct{ Acc, Sub string }

// Error is a refusal the assistant (or the hub's apps) passes on to the person: a stable code and the words to say.
type Error struct {
	Code  string
	Words string
}

func (e *Error) Error() string { return e.Code + ": " + e.Words }

// Peeker is an optional extension of account.Manager: the Account of a person only when they have one already, so
// that looking (the hub's status, the setup, a tool) never makes a data key or starts a worker for someone who never
// connected. Without it the Service uses Get.
type Peeker interface {
	Peek(ctx context.Context, acc, sub string) (account.Account, bool, error)
}

// Lister is an optional extension of account.Manager that a family's deletion needs: the persons of account acc that
// have an Account (a data key). Without it DeleteAccount fails.
type Lister interface {
	People(ctx context.Context, acc string) ([]string, error)
}

// Config is what a Service needs.
type Config struct {
	Manager account.Manager
	Store   Store
	Log     *zap.Logger
	// Issuer is the hub's URL ($HUB_ISSUER), named in the answers that send the person to the hub's Setup.
	Issuer string
	Now    func() time.Time

	// Zero values take the defaults.
	DraftTTL, WarmUp, SendGap time.Duration
	DailyCap, PairingsPerHour int
}

// Service is the module's logic.
type Service struct {
	cfg    Config
	mgr    account.Manager
	st     Store
	log    *zap.Logger
	now    func() time.Time
	warsaw *time.Location

	mu     sync.Mutex
	people map[Caller]*person
	// erased are the persons, and the families (no Sub), that were deleted lately and when: a setup call that was on
	// its way then starts nothing for them any more (begin).
	erased map[Caller]time.Time
}

// erasedKept is how long a deletion is remembered: longer than any call that was on its way can take.
const erasedKept = 10 * time.Minute

// person is what the module holds in memory for one person. Lock order: Service.mu, then person.mu.
type person struct {
	// send lets one send of the person run at a time, so a draft sent twice at once goes out once.
	send sync.Mutex
	// media holds a value per media slot of the module that the person has.
	media chan struct{}

	mu     sync.Mutex
	drafts map[string]*draft
	// codeUntil is when the last pairing code shown runs out: past it, the setup says the code expired.
	codeUntil time.Time
}

// New returns a Service.
func New(cfg Config) (*Service, error) {
	if cfg.Manager == nil || cfg.Store == nil {
		return nil, errors.New("core: a manager and a store are required")
	}
	if cfg.Log == nil {
		cfg.Log = zap.NewNop()
	}
	cfg.Issuer = strings.TrimRight(cfg.Issuer, "/")
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.DraftTTL <= 0 {
		cfg.DraftTTL = DefaultDraftTTL
	}
	if cfg.WarmUp <= 0 {
		cfg.WarmUp = DefaultWarmUp
	}
	if cfg.DailyCap <= 0 {
		cfg.DailyCap = DefaultDailyCap
	}
	if cfg.SendGap <= 0 {
		cfg.SendGap = DefaultSendGap
	}
	if cfg.PairingsPerHour <= 0 {
		cfg.PairingsPerHour = DefaultPairingsPerHour
	}
	warsaw, err := time.LoadLocation("Europe/Warsaw")
	if err != nil {
		return nil, err
	}
	return &Service{cfg: cfg, mgr: cfg.Manager, st: cfg.Store, log: cfg.Log, now: cfg.Now, warsaw: warsaw,
		people: map[Caller]*person{}, erased: map[Caller]time.Time{}}, nil
}

// person returns the in-memory record of c, made on first use.
func (s *Service) person(c Caller) *person {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.people[c]
	if !ok {
		p = &person{drafts: map[string]*draft{}, media: make(chan struct{}, maxPersonMedia)}
		s.people[c] = p
	}
	return p
}

// erasedAt notes that c (or, with no Sub, every person of the family) is being deleted now.
func (s *Service) erasedAt(c Caller) {
	s.mu.Lock()
	s.erased[c] = s.now()
	s.mu.Unlock()
}

var errErased = errors.New("core: the person was deleted meanwhile")

// begin is the Manager's Get for a call of c that came at since, or errErased when c was deleted after that. Both are
// one step: a worker that begins is either there when the deletion looks for it, or does not begin.
func (s *Service) begin(ctx context.Context, c Caller, since time.Time) (account.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, gone := range []Caller{c, {Acc: c.Acc}} {
		if at, ok := s.erased[gone]; ok && !since.After(at) {
			return nil, errErased
		}
	}
	return s.mgr.Get(ctx, c.Acc, c.Sub)
}

// drop forgets everything of c in memory.
func (s *Service) drop(c Caller) {
	s.mu.Lock()
	delete(s.people, c)
	s.mu.Unlock()
}

// Healthy checks the store.
func (s *Service) Healthy(ctx context.Context) error { return s.st.Ping(ctx) }

// Usage is the bytes the database keeps for each account and the bytes of no account (Store.Usage).
func (s *Service) Usage(ctx context.Context) (map[string]int64, int64, error) { return s.st.Usage(ctx) }

// Run sweeps until ctx ends.
func (s *Service) Run(ctx context.Context) {
	t := time.NewTicker(sweepEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.Sweep()
		}
	}
}

// Sweep drops what outlived its time: old drafts, and people with nothing left in memory (no draft, and no code
// that ran out in the last hour).
func (s *Service) Sweep() {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for c, at := range s.erased {
		if now.Sub(at) >= erasedKept {
			delete(s.erased, c)
		}
	}
	for c, p := range s.people {
		p.mu.Lock()
		for id, d := range p.drafts {
			if now.Sub(d.made) >= s.cfg.DraftTTL {
				delete(p.drafts, id)
			}
		}
		empty := len(p.drafts) == 0 && now.Sub(p.codeUntil) >= time.Hour && len(p.media) == 0
		p.mu.Unlock()
		if empty && p.send.TryLock() { // nobody sends right now
			delete(s.people, c)
			p.send.Unlock()
		}
	}
}

// peek is c's Account when c has one, through Peeker when the Manager has it; nil, nil when c has none.
func (s *Service) peek(ctx context.Context, c Caller) (account.Account, error) {
	if p, ok := s.mgr.(Peeker); ok {
		a, found, err := p.Peek(ctx, c.Acc, c.Sub)
		if err != nil || !found {
			return nil, err
		}
		return a, nil
	}
	return s.mgr.Get(ctx, c.Acc, c.Sub)
}

// open is c's Account for a tool: a refusal in the person's words when there is none or it cannot be reached.
func (s *Service) open(ctx context.Context, c Caller) (account.Account, error) {
	a, err := s.peek(ctx, c)
	switch {
	case err != nil:
		return nil, s.refuse(ctx, nil, err)
	case a == nil:
		return nil, s.notConnected()
	}
	return a, nil
}

// errKind names err for a log line without its words: an account error's code, a context error, or its Go type. An
// Account's error string could carry what a worker saw; it is never logged.
func errKind(err error) string {
	var e *account.Error
	switch {
	case err == nil:
		return ""
	case errors.As(err, &e):
		return e.Code
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	var t *Error
	if errors.As(err, &t) {
		return "refusal:" + t.Code
	}
	return "other"
}
