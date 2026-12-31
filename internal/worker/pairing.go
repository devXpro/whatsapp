package worker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"github.com/devXpro/whatsapp/internal/account"
)

// pairState is a pending phone-code link. The phone and the code live only here, in RAM, until the link ends.
type pairState struct {
	phone   string // digits, international, no "+"
	code    string
	expires time.Time
	ready   chan struct{} // closed on the first QR event: the socket is up and the server waits for a link
	once    sync.Once
	timer   *time.Timer
	// from is the state the link started from (not paired, or logged out with detail fromDetail): a link that ends
	// without a device goes back there, so a logged-out person keeps their archive and their sign-out.
	from       account.State
	fromDetail string
}

func (p *pairState) markReady() { p.once.Do(func() { close(p.ready) }) }

// normalizePhone answers the digits of an international number ("+44 7700-900-222" → "447700900222"), or false.
func normalizePhone(phone string) (string, bool) {
	s := strings.TrimSpace(phone)
	s = strings.TrimPrefix(s, "+")
	s = strings.TrimPrefix(s, "00")
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == ' ' || r == '-' || r == '(' || r == ')' || r == '.':
		default:
			return "", false
		}
	}
	d := b.String()
	if len(d) < 8 || len(d) > 15 || d[0] == '0' {
		return "", false
	}
	return d, true
}

// StartPairing implements account.Account: a fresh device, a connection, then whatsmeow's PairPhone with the
// Chrome client type and the "Chrome (Mac OS)" label (pair-code.go:93).
func (a *Account) StartPairing(ctx context.Context, phone string) (account.Pairing, error) {
	digits, ok := normalizePhone(phone)
	if !ok {
		return account.Pairing{}, account.ErrInvalidPhone
	}
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return account.Pairing{}, account.ErrUnavailable
	}
	switch a.st.State {
	case account.StateNotPaired, account.StatePairing, account.StateLoggedOut:
	default:
		a.mu.Unlock()
		return account.Pairing{}, account.ErrAlreadyPaired
	}
	p := &pairState{phone: digits, ready: make(chan struct{})}
	p.from, p.fromDetail = a.originLocked()
	a.clearPairingLocked()
	old := a.detachLocked()
	a.pairing = p
	cli := a.attachLocked(a.d.Devices.NewDevice())
	gen := a.gen
	a.setStateLocked(account.StatePairing, "")
	a.mu.Unlock()
	if old != nil {
		old.Disconnect()
	}

	if err := cli.Connect(a.ctx); err != nil {
		a.abortPairing(gen, "connect_failure")
		return account.Pairing{}, account.ErrUnavailable
	}
	if a.genNow() != gen {
		// Superseded (or stopped) while connecting: whoever detached this client could not close a socket that was
		// not there yet, so it is closed here.
		cli.Disconnect()
		return account.Pairing{}, account.ErrUnavailable
	}
	wait := time.NewTimer(a.lim.QRWait)
	defer wait.Stop()
	select {
	case <-p.ready:
	case <-wait.C:
		a.abortPairing(gen, "connect_failure")
		return account.Pairing{}, account.ErrUnavailable
	case <-ctx.Done():
		a.abortPairing(gen, "")
		return account.Pairing{}, ctx.Err()
	}
	code, err := cli.PairPhone(ctx, digits, true)
	if err != nil {
		a.abortPairing(gen, "pair_failed")
		return account.Pairing{}, pairErr(err)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.pairing != p || gen != a.gen {
		return account.Pairing{}, account.ErrUnavailable // superseded or already linked
	}
	a.setCodeLocked(p, code, gen)
	return *a.st.Pairing, nil
}

// pairErr is the account error of a refused PairPhone: a number WhatsApp does not take, WhatsApp's own limit of
// codes (IQ 429), or anything else as unavailable.
func pairErr(err error) error {
	var iq *whatsmeow.IQError
	switch {
	case errors.Is(err, whatsmeow.ErrPhoneNumberTooShort), errors.Is(err, whatsmeow.ErrPhoneNumberIsNotInternational):
		return account.ErrInvalidPhone
	case errors.Is(err, whatsmeow.ErrIQRateOverLimit), errors.As(err, &iq) && iq.Code == 429:
		return account.ErrRateLimited
	}
	return account.ErrUnavailable
}

// originLocked is the state (and its detail) a new link starts from: logged out, the state of the pending link it
// replaces, or not paired.
func (a *Account) originLocked() (account.State, string) {
	switch {
	case a.st.State == account.StateLoggedOut:
		return account.StateLoggedOut, a.st.Detail
	case a.st.State == account.StatePairing && a.pairing != nil:
		return a.pairing.from, a.pairing.fromDetail
	}
	return account.StateNotPaired, ""
}

// setCodeLocked shows a code until it expires.
func (a *Account) setCodeLocked(p *pairState, code string, gen int) {
	p.code = code
	p.expires = a.d.Now().Add(a.lim.PairingTTL)
	if p.timer != nil {
		p.timer.Stop()
	}
	p.timer = time.AfterFunc(a.lim.PairingTTL, func() { a.expirePairing(p, gen) })
	a.st.Pairing = &account.Pairing{Code: code, Expires: p.expires}
}

// clearPairingLocked forgets a pending link: its timer, code and phone.
func (a *Account) clearPairingLocked() {
	if p := a.pairing; p != nil {
		if p.timer != nil {
			p.timer.Stop()
		}
		p.phone, p.code = "", ""
		a.pairing = nil
	}
	a.st.Pairing = nil
}

// abortPairing ends a pending link of client generation gen: the socket closes and the account is not paired, or
// logged out again when the link started there.
func (a *Account) abortPairing(gen int, detail string) {
	a.mu.Lock()
	if gen != a.gen || a.pairing == nil {
		a.mu.Unlock()
		return
	}
	state := account.StateNotPaired
	if a.pairing.from == account.StateLoggedOut {
		state, detail = account.StateLoggedOut, a.pairing.fromDetail
	}
	a.clearPairingLocked()
	cli := a.detachLocked()
	a.setStateLocked(state, detail)
	a.mu.Unlock()
	if cli != nil {
		cli.Disconnect()
	}
}

func (a *Account) expirePairing(p *pairState, gen int) {
	a.mu.Lock()
	current := a.pairing == p
	a.mu.Unlock()
	if current {
		a.abortPairing(gen, "pairing_expired")
	}
}

func (a *Account) onQR() {
	a.mu.Lock()
	p := a.pairing
	a.mu.Unlock()
	if p != nil {
		p.markReady() // the QR codes themselves are never kept
	}
}

// onPairCodeRefresh asks for a new code when the phone asks for one (pair-code.go:170).
func (a *Account) onPairCodeRefresh(gen int, manual bool) {
	a.mu.Lock()
	p, cli := a.pairing, a.cli
	phone := ""
	if p != nil {
		phone = p.phone
	}
	a.mu.Unlock()
	if p == nil || cli == nil || gen != a.genNow() {
		return
	}
	if manual {
		a.abortPairing(gen, "pairing_expired")
		return
	}
	go func() {
		defer a.recovered("pair refresh")
		ctx, cancel := context.WithTimeout(a.ctx, 30*time.Second)
		defer cancel()
		code, err := cli.PairPhone(ctx, phone, false)
		if err != nil {
			a.abortPairing(gen, "pair_failed")
			return
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.pairing == p && gen == a.gen {
			a.setCodeLocked(p, code, gen)
		}
	}()
}

func (a *Account) genNow() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.gen
}

// onPairSuccess: whatsmeow has saved the device through the sealed store (pair.go:handlePair → Device.Save);
// the socket restarts on its own (code 515, connectionevents.go:26) and Connected follows.
func (a *Account) onPairSuccess(gen int, id types.JID) {
	a.mu.Lock()
	if gen != a.gen {
		a.mu.Unlock()
		return
	}
	a.clearPairingLocked()
	now := a.d.Now()
	a.st.PairedAt = now
	a.st.PhoneTail = phoneTail(id)
	a.setStateLocked(account.StateConnecting, "")
	a.attempt = 0
	a.syncingLocked()
	a.mu.Unlock()
	a.claimStore(id)
	if err := a.d.Messages.SetPairedAt(a.ctx, now); err != nil {
		a.log.Warn("worker: storing the pairing time failed")
	}
	// whatsmeow's own restart after 515 emits nothing when it fails; reconnect if it did not log in.
	time.AfterFunc(postPairCheck, a.reconnect)
}

// claimStore makes the message store the newly linked account's. A link of another number (or the first link)
// starts from an empty store, so "an existing chat" always means a chat of this account; a new link of the same
// number keeps its chats. The owner is kept as an HMAC of the account's JID. It runs in the PairSuccess handler,
// before the new link's history arrives; should a live message of the new link race it, the wipe takes that message
// too, never an old chat with it.
func (a *Account) claimStore(id types.JID) {
	own := id.ToNonAD().String()
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if same, _, err := a.d.Messages.Owner(a.ctx, own); err == nil && same {
		return
	}
	if err := a.d.Messages.Wipe(a.ctx); err != nil {
		a.log.Warn("worker: wiping the messages of another account failed")
	}
	a.idx.reset()
	if err := a.d.Messages.SetOwner(a.ctx, own); err != nil {
		a.log.Warn("worker: storing the account's owner failed")
	}
}

// phoneTail is the last 3 digits of a linked number, for the tab ("" when it has none).
func phoneTail(id types.JID) string {
	u := id.User
	if id.Server != types.DefaultUserServer || len(u) < 3 {
		return ""
	}
	for _, r := range u {
		if r < '0' || r > '9' {
			return ""
		}
	}
	return u[len(u)-3:]
}

// postPairCheck is how long the restart after a link may take before the worker reconnects itself.
var postPairCheck = 30 * time.Second
