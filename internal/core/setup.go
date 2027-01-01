package core

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/devXpro/family-hub/pkg/contract"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
)

// The setup: each person links their own WhatsApp in the hub's Setup (setup_scope person, family-hub
// docs/CONTRACT.md "Personal setup", "Setup steps", "Setup codes"), in two steps. At the step "phone" the person
// types the number of their WhatsApp phone; the module asks WhatsApp for a pairing code and answers the step "code"
// with it (SetupState.Codes), which the person types in WhatsApp on that phone. The apps read the setup again while
// the code is shown; once the phone accepts it, the setup is configured. A PUT with the phone "" is the disconnect.
// Everything is about the person of the request; the phone and the code are never logged.
const (
	StepPhone  = "phone"
	StepCode   = "code"
	FieldPhone = "phone"
	FieldCode  = "code"
)

// The setup's error codes (SetupState.Error). The manifest's setup_errors hold the words the person reads.
const (
	SetupInvalidPhone = "invalid_phone"  // not a number with + and the country code, or WhatsApp refused it
	SetupCodeExpired  = "code_expired"   // the code was not typed in time
	SetupTooManyCodes = "too_many_codes" // the module's own cap of codes per hour (Config.PairingsPerHour)
	SetupRateLimited  = "rate_limited"   // WhatsApp asks to wait before another code
	SetupBanned       = "banned"         // WhatsApp restricts the account for now
	SetupOutdated     = "outdated"       // WhatsApp refuses this version of the module
	SetupLoggedOut    = "logged_out"     // the phone unlinked the device (or 14 days offline): link again
	SetupUnavailable  = "unavailable"    // the person's worker cannot be reached now
	SetupFull         = "full"           // the hub runs as many of the module's workers as its admin allows
	SetupFailed       = "failed"         // anything else
)

// SetupErrors are every error code the setup answers, for the manifest's setup_errors.
var SetupErrors = []string{SetupInvalidPhone, SetupCodeExpired, SetupTooManyCodes, SetupRateLimited, SetupBanned,
	SetupOutdated, SetupLoggedOut, SetupUnavailable, SetupFull, SetupFailed}

// A person's worker is a container that the hub may have to start first: that takes 1 to 3 seconds, a slow one 15. The
// hub waits 10 s for a GET of the setup and 90 s for a PUT (family-hub internal/gateway/caller.go), so a GET only
// waits a little and a PUT waits for the start; both answer in time whatever happens.
const (
	getTimeout   = 8 * time.Second
	putTimeout   = 80 * time.Second
	startTimeout = 30 * time.Second
)

// SetupRefusal is a setup PUT the module does not take (the hub answers it 400 invalid): a key that is not the
// phone. The code is the module's to show, never one to send.
type SetupRefusal struct{ Message string }

func (e *SetupRefusal) Error() string { return "invalid: " + e.Message }

// Setup is the setup of c as it is now. It never makes an Account.
func (s *Service) Setup(ctx context.Context, c Caller) contract.SetupState {
	return s.setupOf(c, s.look(ctx, c, getTimeout), "")
}

// PutSetup takes a setup PUT of c: no phone re-reads the setup (the step "code" asks this while the phone is being
// linked), the phone "" disconnects, and a number at the step "phone" asks WhatsApp for a pairing code. A phone sent
// at another step (a stale screen) changes nothing and answers the setup as it is. A refusal of the number or of
// WhatsApp is the step "phone" with an error code.
func (s *Service) PutSetup(ctx context.Context, c Caller, values map[string]string) (contract.SetupState, error) {
	for k := range values {
		if k != FieldPhone {
			return contract.SetupState{}, &SetupRefusal{Message: "Only the phone is set here."}
		}
	}
	came := s.now()
	ctx, cancel := context.WithTimeout(ctx, putTimeout)
	defer cancel()
	raw, ok := values[FieldPhone]
	switch {
	case !ok:
		return s.Setup(ctx, c), nil
	case raw == "":
		if err := s.Disconnect(ctx, c); err != nil {
			s.log.Error("a person's WhatsApp could not be disconnected", zap.String("kind", errKind(err)))
			return s.setupOf(c, s.look(ctx, c, getTimeout), SetupUnavailable), nil
		}
		return s.Setup(ctx, c), nil
	}
	v := s.look(ctx, c, startTimeout)
	if v.down != nil || (v.st.State != account.StateNotPaired && v.st.State != account.StateLoggedOut) {
		return s.setupOf(c, v, ""), nil
	}
	phone, ok := normalizePhone(strings.TrimSpace(raw))
	if !ok {
		return s.setupOf(c, v, SetupInvalidPhone), nil
	}
	at := s.now()
	switch ok, err := s.st.TakePairing(ctx, c.Acc, c.Sub, at, s.cfg.PairingsPerHour); {
	case err != nil:
		s.log.Warn("a pairing code cannot be counted", zap.String("kind", errKind(err)))
		return s.setupOf(c, v, SetupUnavailable), nil
	case !ok:
		return s.setupOf(c, v, SetupTooManyCodes), nil
	}
	a, err := s.started(ctx, c, came)
	if err != nil { // no worker for the person now (the hub is full, a slow start): WhatsApp was not asked
		s.log.Warn("a person's worker cannot be had for a pairing", zap.String("kind", errKind(err)))
		if errors.Is(err, errErased) { // not even the count stays
			if err := s.st.DeletePerson(ctx, c.Acc, c.Sub); err != nil {
				s.log.Warn("the count of a deleted person was not deleted; it expires", zap.String("kind", errKind(err)))
			}
		} else {
			s.giveBackPairing(ctx, c, at)
		}
		code := SetupUnavailable
		if errors.Is(err, account.ErrFull) {
			code = SetupFull
		}
		return s.setupOf(c, s.look(ctx, c, getTimeout), code), nil
	}
	p, err := s.pair(ctx, a, phone)
	if err != nil {
		if errors.Is(err, account.ErrAlreadyPaired) {
			s.giveBackPairing(ctx, c, at)
		}
		code := s.pairError(err)
		return s.setupOf(c, s.look(ctx, c, getTimeout), code), nil
	}
	// The answer is the code WhatsApp just gave: a re-read could already see the phone accept it.
	return s.setupOf(c, view{st: account.Status{State: account.StatePairing, Pairing: &p}}, ""), nil
}

// setupOf is the setup of c in state v; errCode, when not empty, is the error of the call that answers it. A
// person who may hold a device or chats (linked, logged out, or not readable now) is configured, so that the apps
// offer the sign-out that erases them.
func (s *Service) setupOf(c Caller, v view, errCode string) contract.SetupState {
	st := contract.SetupState{Fields: map[string]bool{FieldPhone: false, FieldCode: false}, Step: StepPhone}
	switch {
	case v.down != nil: // perhaps linked: the person can still disconnect
		st.Configured, st.Fields[FieldPhone] = true, true
		switch {
		case errCode != "":
		case errors.Is(v.down, account.ErrFull):
			errCode = SetupFull
		default:
			errCode = SetupUnavailable
		}
	case v.st.State == account.StatePairing:
		if code := v.st.Pairing.Code; contract.ValidSetupCode(code) {
			s.codeShown(c, v.st.Pairing.Expires)
			st.Step, st.Fields[FieldPhone] = StepCode, true // a code is shown, never "set"
			st.Codes = map[string]string{FieldCode: code}
			break
		}
		s.log.Warn("a pairing code is not of the form the hub shows")
		errCode = SetupFailed
	case v.st.State == account.StateNotPaired:
		if errCode == "" && s.codeExpired(c) {
			errCode = SetupCodeExpired
		}
	case v.st.State == account.StateLoggedOut: // the chats of the ended link stay until the person signs out
		st.Configured, st.Fields[FieldPhone] = true, true
		if errCode == "" {
			errCode = SetupLoggedOut
		}
	default: // linked: connecting, connected, banned, outdated, or a worker in trouble (Status says which)
		st.Configured, st.Fields[FieldPhone] = true, true
	}
	st.Error = errCode
	return st
}

// codeShown notes that a code of c, valid until expires, was shown, so that the setup can say it expired.
func (s *Service) codeShown(c Caller, expires time.Time) {
	p := s.person(c)
	p.mu.Lock()
	p.codeUntil = expires
	p.mu.Unlock()
}

// codeExpired reports whether the last code shown to c ran out (and nothing came after it). It makes no record.
func (s *Service) codeExpired(c Caller) bool {
	s.mu.Lock()
	p, ok := s.people[c]
	s.mu.Unlock()
	if !ok {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.codeUntil.IsZero() && !s.now().Before(p.codeUntil)
}

// Disconnect forgets c's WhatsApp: the device is unlinked (best effort) and everything of c in the worker and the
// drafts in memory are gone. It runs to its end even when ctx ends first (the person left the page, the hub's
// timeout): the Manager bounds it. The send times and the pairing codes of the last hour stay in the Store: neither
// a reconnect nor starting the setup over resets a cap.
func (s *Service) Disconnect(ctx context.Context, c Caller) error {
	s.drop(c)
	if err := s.mgr.Forget(context.WithoutCancel(ctx), c.Acc, c.Sub); err != nil {
		return err
	}
	s.log.Info("a person disconnected their WhatsApp")
	return nil
}

// started is c's Account once its worker is up, started for this call, which came at came, if need be.
func (s *Service) started(ctx context.Context, c Caller, came time.Time) (account.Account, error) {
	a, err := s.begin(ctx, c, came)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()
	_, err = a.Status(ctx)
	return a, err
}

// pair asks WhatsApp for a pairing code of phone on a.
func (s *Service) pair(ctx context.Context, a account.Account, phone string) (account.Pairing, error) {
	cctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	p, err := a.StartPairing(cctx, phone)
	if err != nil {
		return account.Pairing{}, err
	}
	s.log.Info("a pairing code was asked for")
	return p, nil
}

// pairError is the setup's error code of a failed pairing. An account that is linked already has none: the setup
// shows it configured.
func (s *Service) pairError(err error) string {
	switch {
	case errors.Is(err, account.ErrInvalidPhone):
		return SetupInvalidPhone
	case errors.Is(err, account.ErrAlreadyPaired):
		return ""
	case errors.Is(err, account.ErrBanned):
		return SetupBanned
	case errors.Is(err, account.ErrOutdated):
		return SetupOutdated
	case errors.Is(err, account.ErrRateLimited):
		return SetupRateLimited
	case errors.Is(err, account.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		return SetupUnavailable
	}
	s.log.Warn("a pairing failed", zap.String("kind", errKind(err)))
	return SetupFailed
}

// giveBackPairing un-counts c's pairing code taken at at, which WhatsApp was never asked for.
func (s *Service) giveBackPairing(ctx context.Context, c Caller, at time.Time) {
	if err := s.st.GiveBackPairing(ctx, c.Acc, c.Sub, at); err != nil {
		s.log.Warn("a pairing code cannot be given back", zap.String("kind", errKind(err)))
	}
}

// normalizePhone reads a number as people type it ("+44 7700-900-000", "0044 7700 900 000", "+44 (7700) 900 000") into
// international form "+447700900000": 8 to 15 digits after the plus. A number without its country code is refused.
func normalizePhone(raw string) (string, bool) {
	var b strings.Builder
	for i, r := range raw {
		switch {
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '+' && i == 0:
		case r == ' ', r == '-', r == '.', r == '(', r == ')', r == '\u00a0':
		default:
			return "", false
		}
	}
	digits := b.String()
	switch {
	case strings.HasPrefix(raw, "+"):
	case strings.HasPrefix(digits, "00"):
		digits = digits[2:]
	default:
		return "", false
	}
	if len(digits) < 8 || len(digits) > 15 || digits[0] == '0' {
		return "", false
	}
	return "+" + digits, true
}

// view is what the person has: their Account and its status, or why there is none to show.
type view struct {
	a  account.Account // nil: never connected
	st account.Status
	// down is why the Account or its status cannot be read now (the worker restarts, the hub has no room for it).
	down error
}

// look reads c's view without making an Account for them. It waits at most wait for a worker that starts.
func (s *Service) look(ctx context.Context, c Caller, wait time.Duration) view {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	a, err := s.peek(ctx, c)
	if err != nil {
		s.log.Warn("a person's WhatsApp cannot be looked at", zap.String("kind", errKind(err)))
		return view{down: err}
	}
	if a == nil {
		return view{st: account.Status{State: account.StateNotPaired}}
	}
	st, err := a.Status(ctx)
	if err != nil {
		s.log.Warn("a WhatsApp status cannot be read", zap.String("kind", errKind(err)))
		return view{a: a, down: err}
	}
	if st.State == account.StatePairing && (st.Pairing == nil || !s.now().Before(st.Pairing.Expires)) {
		st = account.Status{State: account.StateNotPaired, Since: st.Since} // a code past its time is no code
	}
	return view{a: a, st: st}
}

// The Status details: the apps show them to the person, so they are short plain sentences, never a state code.
const (
	DetailConnecting  = "Connecting to WhatsApp."
	DetailLoggedOut   = "The phone unlinked this device. Sign out, then link it again."
	DetailBanned      = "WhatsApp restricts this account for now."
	DetailOutdated    = "WhatsApp refuses this version; the hub's admin has to update it."
	DetailTrouble     = "WhatsApp is not working here right now; it retries by itself."
	DetailUnavailable = "WhatsApp is not reachable on the hub right now."
	DetailFull        = "The hub runs as many WhatsApp accounts as it may; its admin can allow more."
	DetailNoDatabase  = "The database does not answer."
)

// Status is the hub's status of the person who looks (sub is the viewer): configured once they linked a device,
// healthy while it is connected or (re)connecting. Detail is a short sentence for the person, never personal data,
// and empty while nothing is linked (the hub's "needs setup" says it all). It never makes an Account.
func (s *Service) Status(ctx context.Context, c Caller) contract.Status {
	if err := s.st.Ping(ctx); err != nil {
		return contract.Status{Detail: DetailNoDatabase}
	}
	v := s.look(ctx, c, getTimeout)
	switch {
	case errors.Is(v.down, account.ErrFull):
		return contract.Status{Configured: true, Detail: DetailFull}
	case v.down != nil:
		return contract.Status{Configured: true, Detail: DetailUnavailable}
	case v.st.State == account.StateNotPaired, v.st.State == account.StatePairing:
		return contract.Status{}
	case v.st.State == account.StateLoggedOut:
		return contract.Status{Detail: DetailLoggedOut}
	case v.st.State == account.StateConnected:
		return contract.Status{Configured: true, Healthy: true}
	case v.st.State == account.StateConnecting: // every reconnect passes through it: no flapping card
		return contract.Status{Configured: true, Healthy: true, Detail: DetailConnecting}
	case v.st.State == account.StateBanned:
		return contract.Status{Configured: true, Detail: DetailBanned}
	case v.st.State == account.StateOutdated:
		return contract.Status{Configured: true, Detail: DetailOutdated}
	}
	return contract.Status{Configured: true, Detail: DetailTrouble}
}
