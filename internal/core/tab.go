package core

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/devXpro/family-hub/pkg/contract"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
)

// The tab: one section with one row, the person's WhatsApp, whose page shows the details (the pairing code as a QR
// block's caption, the steps on the phone, the facts of a connection). The row's actions connect (the form "pair")
// and disconnect (account.Manager.Forget, after the hub's confirm question). Everything is about the person who
// looks, and only actions their state offers are taken.
const (
	SectionID  = "whatsapp"
	RowID      = "account"
	FormPair   = "pair"
	FieldPhone = "phone"

	actionConnect    = "connect"
	actionDisconnect = "disconnect"
	actionCopy       = "copy_code"
)

// TabRefusal is a refusal of a tab call: an HTTP status, a code and the sentence the hub shows.
type TabRefusal struct {
	Status  int
	Code    string
	Message string
}

func (e *TabRefusal) Error() string { return e.Code + ": " + e.Message }

// FormRefusal is a refusal of a form: as TabRefusal, and the field the apps mark ("" for none).
type FormRefusal struct {
	Status  int
	Code    string
	Message string
	Field   string
}

func (e *FormRefusal) Error() string { return e.Code + ": " + e.Message }

// view is what the person who looks has: their Account and its status, or why there is none to show.
type view struct {
	a  account.Account // nil: never connected
	st account.Status
	// down is set when the Account or its status cannot be read now (the worker restarts).
	down bool
}

// look reads c's view without making an Account for them.
func (s *Service) look(ctx context.Context, c Caller) view {
	a, err := s.peek(ctx, c)
	if err != nil {
		s.log.Warn("a person's WhatsApp cannot be looked at", zap.String("kind", errKind(err)))
		return view{down: true}
	}
	if a == nil {
		return view{st: account.Status{State: account.StateNotPaired}}
	}
	st, err := a.Status(ctx)
	if err != nil {
		s.log.Warn("a WhatsApp status cannot be read", zap.String("kind", errKind(err)))
		return view{a: a, down: true}
	}
	if st.State == account.StatePairing && (st.Pairing == nil || !s.now().Before(st.Pairing.Expires)) {
		st = account.Status{State: account.StateNotPaired, Since: st.Since} // a code past its time is no code
	}
	return view{a: a, st: st}
}

// offers lists the actions of the row in state v, in order.
func (v view) offers() []string {
	if v.down {
		return []string{actionDisconnect}
	}
	switch v.st.State {
	case account.StateNotPaired:
		if v.a == nil {
			return []string{actionConnect}
		}
		return []string{actionConnect, actionDisconnect}
	case account.StatePairing, account.StateLoggedOut:
		return []string{actionConnect, actionDisconnect}
	}
	return []string{actionDisconnect}
}

// row is the person's WhatsApp row in the words of x.
func (s *Service) row(v view, x *texts) contract.TabRow {
	r := contract.TabRow{ID: RowID, Page: true}
	set := func(title, sub, badge, tone, symbol string) {
		r.Title, r.Subtitle = title, sub
		r.Badge = &contract.TabBadge{Text: badge, Tone: tone}
		r.Lead = &contract.TabLead{Symbol: symbol, Tone: tone}
	}
	st := v.st
	switch {
	case v.down:
		set(x.unreachable, x.unreachableSub, x.badgeProblem, contract.ToneWarning, "attention")
	case st.State == account.StateNotPaired:
		set(x.notPaired, x.notPairedSub, x.badgeOff, contract.ToneNeutral, "link")
	case st.State == account.StatePairing:
		set(x.pairing, fmt.Sprintf(x.pairingSub, s.hm(st.Pairing.Expires)), x.badgeWait, contract.ToneWarning,
			"waiting")
		r.Detail = st.Pairing.Code
	case st.State == account.StateConnecting:
		set(x.connecting, "", x.badgeWait, contract.ToneNeutral, "waiting")
	case st.State == account.StateConnected:
		sub := fmt.Sprintf(x.connectedSub, s.clock(st.Since))
		if st.Syncing {
			sub += " " + x.syncing
		}
		if open := st.PairedAt.Add(s.cfg.WarmUp); s.now().Before(open) {
			sub += " " + fmt.Sprintf(x.warmUp, s.clock(open))
		}
		set(x.connected, sub, x.badgeOn, contract.ToneSuccess, "done")
	case st.State == account.StateLoggedOut:
		set(x.loggedOut, x.loggedOutSub, x.badgeOff, contract.ToneWarning, "attention")
	case st.State == account.StateBanned:
		sub := x.bannedUnknown
		if !st.BanExpires.IsZero() {
			sub = fmt.Sprintf(x.bannedUntil, s.clock(st.BanExpires))
		}
		set(x.banned, sub, x.badgeProblem, contract.ToneDanger, "failed")
	case st.State == account.StateOutdated:
		set(x.outdated, x.outdatedSub, x.badgeProblem, contract.ToneDanger, "failed")
	default: // StateError and any state of a newer worker
		set(x.failing, x.failingSub, x.badgeProblem, contract.ToneDanger, "failed")
	}
	r.Emoji = "💬"
	r.Actions = s.actions(v, x)
	return r
}

// actions are the row's (and its page's) actions in state v.
func (s *Service) actions(v view, x *texts) []contract.TabAction {
	var out []contract.TabAction
	for _, id := range v.offers() {
		switch id {
		case actionConnect:
			title, icon := x.connect, "link"
			if v.st.State == account.StatePairing {
				title, icon = x.newCode, "reset"
			}
			out = append(out, contract.TabAction{ID: actionConnect, Title: title, Form: FormPair, Icon: icon})
		case actionDisconnect:
			title := x.disconnect
			if v.st.State == account.StatePairing || v.st.State == account.StateNotPaired {
				title = x.cancel
			}
			out = append(out, contract.TabAction{ID: actionDisconnect, Title: title, Style: contract.ActionDestructive,
				Confirm: x.confirmDisconnect, Icon: "disconnect"})
		}
	}
	return out
}

// hm is a time of day in Europe/Warsaw.
func (s *Service) hm(t time.Time) string { return t.In(s.warsaw).Format("15:04") }

// Tab is the person's tab in the language of Accept-Language.
func (s *Service) Tab(ctx context.Context, c Caller, lang string) contract.TabDocument {
	return s.document(s.look(ctx, c), textsFor(lang))
}

func (s *Service) document(v view, x *texts) contract.TabDocument {
	doc := contract.TabDocument{Version: contract.TabDocumentVersion, Sections: []contract.TabSection{{
		ID: SectionID, Rows: []contract.TabRow{s.row(v, x)}, Footer: fmt.Sprintf(x.footer, s.cfg.DailyCap)}}}
	switch {
	case v.down:
		doc.RefreshAfter = 60
	case v.st.State == account.StatePairing:
		doc.RefreshAfter = 15
		doc.Attention = &contract.TabAttention{Title: fmt.Sprintf(x.attention, v.st.Pairing.Code),
			Subtitle: x.attentionSub, Tone: contract.ToneWarning,
			Action: contract.TabAction{ID: actionCopy, Title: x.copyCode, Copy: v.st.Pairing.Code, Icon: "copy"}}
	case v.st.State == account.StateConnecting, v.st.State == account.StateConnected && v.st.Syncing:
		doc.RefreshAfter = 30
	}
	return doc
}

// Page is the page of the person's WhatsApp row; a TabRefusal 404 gone for any other row.
func (s *Service) Page(ctx context.Context, c Caller, lang, section, row string) (contract.TabPage, error) {
	x := textsFor(lang)
	if section != SectionID || row != RowID {
		return contract.TabPage{}, &TabRefusal{Status: http.StatusNotFound, Code: "gone", Message: x.gone}
	}
	v := s.look(ctx, c)
	r := s.row(v, x)
	page := contract.TabPage{Version: contract.TabDocumentVersion, Emoji: r.Emoji, Lead: r.Lead, Title: r.Title,
		Subtitle: r.Subtitle, Badge: r.Badge, Actions: r.Actions}
	steps := contract.TabBlock{Type: contract.BlockSteps, Title: x.pageSteps, Steps: x.steps}
	about := contract.TabBlock{Type: contract.BlockText, Title: x.pageAbout, Text: x.about}
	st := v.st
	switch {
	case v.down:
		page.Blocks = []contract.TabBlock{about}
	case st.State == account.StatePairing:
		page.Blocks = []contract.TabBlock{
			{Type: contract.BlockQR, Title: x.pageCode, Text: st.Pairing.Code, Caption: st.Pairing.Code},
			steps,
			{Type: contract.BlockFacts, Title: x.pageFacts, Facts: []contract.TabFact{
				{Label: x.factExpires, Value: s.hm(st.Pairing.Expires)}}},
		}
	case st.State == account.StateNotPaired, st.State == account.StateLoggedOut:
		page.Blocks = []contract.TabBlock{about, steps}
	default:
		page.Blocks = []contract.TabBlock{s.facts(ctx, c, st, x), about}
	}
	return page, nil
}

// facts are the details of a paired account.
func (s *Service) facts(ctx context.Context, c Caller, st account.Status, x *texts) contract.TabBlock {
	var facts []contract.TabFact
	add := func(label, value string) {
		if value != "" {
			facts = append(facts, contract.TabFact{Label: label, Value: value})
		}
	}
	if st.State == account.StateConnected {
		add(x.factSince, s.clock(st.Since))
	}
	add(x.factLinked, s.clock(st.PairedAt))
	if tail := st.PhoneTail; len(tail) > 0 && len(tail) <= 4 && strings.Trim(tail, "0123456789") == "" {
		add(x.factNumber, fmt.Sprintf(x.numberTail, tail)) // which number is linked: a stranger's link stands out
	}
	if st.State == account.StateBanned {
		add(x.factUntil, s.clock(st.BanExpires))
	}
	if st.State == account.StateConnected {
		sending := x.sendingOn
		if open := st.PairedAt.Add(s.cfg.WarmUp); s.now().Before(open) {
			sending = s.clock(open)
		}
		add(x.factSending, sending)
	}
	if n, err := s.st.Sends(ctx, c.Acc, c.Sub, s.now().Add(-sendWindow)); err == nil {
		add(x.factSent, fmt.Sprintf(x.sentOf, n, s.cfg.DailyCap))
	}
	return contract.TabBlock{Type: contract.BlockFacts, Title: x.pageFacts, Facts: facts}
}

// offered refuses an action of the tab that the person's state does not offer now (or that is not theirs).
func offered(v view, req contract.TabActionRequest, x *texts) error {
	if req.Section != SectionID || req.Row != RowID {
		return &TabRefusal{Status: http.StatusNotFound, Code: "gone", Message: x.gone}
	}
	if !slices.Contains(v.offers(), req.Action) {
		return &TabRefusal{Status: http.StatusConflict, Code: "not_offered", Message: x.notOffered}
	}
	return nil
}

// TabAction runs an action of the person's row: disconnect. Connect opens the form "pair" in the apps; an app that
// posts it is told to update.
func (s *Service) TabAction(ctx context.Context, c Caller, lang string, req contract.TabActionRequest) (contract.TabActionResult, error) {
	x := textsFor(lang)
	v := s.look(ctx, c)
	if err := offered(v, req, x); err != nil {
		return contract.TabActionResult{}, err
	}
	if req.Action == actionConnect {
		return contract.TabActionResult{}, &TabRefusal{Status: http.StatusBadRequest, Code: "update_app",
			Message: x.updateApp}
	}
	if err := s.Disconnect(ctx, c); err != nil {
		s.log.Error("a person's WhatsApp could not be disconnected", zap.String("kind", errKind(err)))
		return contract.TabActionResult{}, &TabRefusal{Status: http.StatusServiceUnavailable, Code: "failed",
			Message: x.failed}
	}
	doc := s.document(s.look(ctx, c), x)
	return contract.TabActionResult{Document: &doc, Toast: x.toastDisconnected}, nil
}

// Disconnect forgets c's WhatsApp: the device is unlinked (best effort) and everything of c in the worker and the
// drafts in memory are gone. The send times stay: a reconnect does not reset the cap.
func (s *Service) Disconnect(ctx context.Context, c Caller) error {
	s.drop(c)
	if err := s.mgr.Forget(ctx, c.Acc, c.Sub); err != nil {
		return err
	}
	s.log.Info("a person disconnected their WhatsApp")
	return nil
}

// formOpener refuses a form that is not "pair", or not opened by the row's connect action while the person's state
// offers it.
func formOpener(v view, form string, req contract.TabActionRequest, x *texts) error {
	if form != FormPair {
		return &FormRefusal{Status: http.StatusNotFound, Code: "gone", Message: x.gone}
	}
	if req.Action != actionConnect {
		return &FormRefusal{Status: http.StatusConflict, Code: "not_offered", Message: x.notOffered}
	}
	if err := offered(v, req, x); err != nil {
		var r *TabRefusal
		errors.As(err, &r)
		return &FormRefusal{Status: r.Status, Code: r.Code, Message: r.Message}
	}
	return nil
}

// Form is what the form "pair" needs now: nothing but the manifest's fields.
func (s *Service) Form(ctx context.Context, c Caller, lang, form string, req contract.TabActionRequest) (contract.FormState, error) {
	x := textsFor(lang)
	if err := formOpener(s.look(ctx, c), form, req, x); err != nil {
		return contract.FormState{}, err
	}
	return contract.FormState{}, nil
}

// FormSubmit takes the form "pair": the person's number, then a pairing code from WhatsApp, shown in the tab.
func (s *Service) FormSubmit(ctx context.Context, c Caller, lang, form string, req contract.FormRequest) (contract.TabActionResult, error) {
	x := textsFor(lang)
	if err := formOpener(s.look(ctx, c), form, contract.TabActionRequest{Section: req.Section, Row: req.Row,
		Action: req.Action}, x); err != nil {
		return contract.TabActionResult{}, err
	}
	for k := range req.Values {
		if k != FieldPhone {
			return contract.TabActionResult{}, &FormRefusal{Status: http.StatusBadRequest, Code: "invalid",
				Message: x.failed}
		}
	}
	raw := strings.TrimSpace(req.Values[FieldPhone])
	if raw == "" {
		return contract.TabActionResult{}, &FormRefusal{Status: http.StatusBadRequest, Code: "required",
			Message: x.noPhone, Field: FieldPhone}
	}
	phone, ok := normalizePhone(raw)
	if !ok {
		return contract.TabActionResult{}, &FormRefusal{Status: http.StatusBadRequest, Code: "invalid_phone",
			Message: x.badPhone, Field: FieldPhone}
	}
	if !s.pairingTurn(c) {
		return contract.TabActionResult{}, &FormRefusal{Status: http.StatusTooManyRequests, Code: "too_many_codes",
			Message: x.busyPairing}
	}
	p, err := s.pair(ctx, c, phone)
	if err != nil {
		return contract.TabActionResult{}, s.pairRefusal(err, x)
	}
	doc := s.document(s.look(ctx, c), x)
	return contract.TabActionResult{Document: &doc, Toast: fmt.Sprintf(x.toastCode, p.Code)}, nil
}

// pair asks WhatsApp for a pairing code of phone for c, making c's Account when they have none.
func (s *Service) pair(ctx context.Context, c Caller, phone string) (account.Pairing, error) {
	a, err := s.mgr.Get(ctx, c.Acc, c.Sub)
	if err != nil {
		return account.Pairing{}, err
	}
	cctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	p, err := a.StartPairing(cctx, phone)
	if err != nil {
		return account.Pairing{}, err
	}
	s.log.Info("a pairing code was asked for")
	return p, nil
}

// pairRefusal is the form's refusal of a failed pairing.
func (s *Service) pairRefusal(err error, x *texts) error {
	r := func(status int, code, msg, field string) error {
		return &FormRefusal{Status: status, Code: code, Message: msg, Field: field}
	}
	switch {
	case errors.Is(err, account.ErrInvalidPhone):
		return r(http.StatusBadRequest, "invalid_phone", x.badPhone, FieldPhone)
	case errors.Is(err, account.ErrAlreadyPaired):
		return r(http.StatusConflict, "already_paired", x.alreadyPaired, "")
	case errors.Is(err, account.ErrBanned):
		return r(http.StatusConflict, "banned", x.pairBanned, "")
	case errors.Is(err, account.ErrOutdated):
		return r(http.StatusConflict, "outdated", x.pairOutdated, "")
	case errors.Is(err, account.ErrRateLimited):
		return r(http.StatusTooManyRequests, "rate_limited", x.pairRL, "")
	case errors.Is(err, account.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		return r(http.StatusServiceUnavailable, "unavailable", x.tryLater, "")
	}
	s.log.Warn("a pairing failed", zap.String("kind", errKind(err)))
	return r(http.StatusServiceUnavailable, "failed", x.failed, "")
}

// pairingTurn counts a pairing code of c against PairingsPerHour; false when the hour's are used up.
func (s *Service) pairingTurn(c Caller) bool {
	p := s.person(c)
	p.mu.Lock()
	defer p.mu.Unlock()
	now := s.now()
	p.pairings = lastHour(p.pairings, now)
	if len(p.pairings) >= s.cfg.PairingsPerHour {
		return false
	}
	p.pairings = append(p.pairings, now)
	return true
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
		case r == ' ', r == '-', r == '.', r == '(', r == ')', r == ' ':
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

// Status is the hub's status of the person who looks (sub is the viewer): configured once they linked a device,
// healthy while it is connected. Detail is a state code, never personal data. It never makes an Account.
func (s *Service) Status(ctx context.Context, c Caller) contract.Status {
	if err := s.st.Ping(ctx); err != nil {
		return contract.Status{Detail: "the database does not answer"}
	}
	v := s.look(ctx, c)
	switch {
	case v.down:
		return contract.Status{Configured: true, Detail: "unavailable"}
	case v.st.State == account.StateNotPaired, v.st.State == account.StatePairing:
		return contract.Status{Healthy: true, Detail: string(v.st.State)}
	case v.st.State == account.StateConnected:
		return contract.Status{Configured: true, Healthy: true}
	case v.st.State == account.StateConnecting:
		return contract.Status{Configured: true, Healthy: true, Detail: "connecting"}
	}
	return contract.Status{Configured: true, Detail: string(v.st.State)}
}
