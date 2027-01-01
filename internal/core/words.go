package core

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
)

// SetupPlace is where a person links their WhatsApp: the module's Setup in the hub's apps.
const SetupPlace = "the Family Hub: Services → WhatsApp → Setup"

// setupPlace is SetupPlace, with the hub's address when the module knows it.
func (s *Service) setupPlace() string {
	if s.cfg.Issuer == "" {
		return SetupPlace
	}
	return SetupPlace + " (in the app or at " + s.cfg.Issuer + ")"
}

func (s *Service) notConnected() error {
	return &Error{Code: "not_connected", Words: "Your WhatsApp is not connected. Tell the person to link WhatsApp " +
		"in " + s.setupPlace() + "."}
}

func (s *Service) loggedOut() error {
	return &Error{Code: "logged_out", Words: "Your WhatsApp was unlinked from this hub (on the phone, in Linked " +
		"devices, or by WhatsApp after 14 days without the phone online). Tell the person to link it again in " +
		s.setupPlace() + "."}
}

func (s *Service) banned(ctx context.Context, a account.Account) error {
	until := "WhatsApp did not say until when"
	if a != nil {
		if st, err := a.Status(ctx); err == nil && !st.BanExpires.IsZero() {
			until = "it ends " + s.clock(st.BanExpires) + " (Europe/Warsaw)"
		}
	}
	return &Error{Code: "banned", Words: "WhatsApp has temporarily restricted this account (" + until + "). " +
		"Nothing is sent through the assistant meanwhile; the person can still use WhatsApp on the phone."}
}

func outdated() error {
	return &Error{Code: "outdated", Words: "WhatsApp refuses this version of the module, so it is offline until the " +
		"hub's admin updates it. Nothing is lost on the phone."}
}

func unavailable() error {
	return &Error{Code: "unavailable", Words: "WhatsApp is not reachable on the hub right now (the module is " +
		"connecting or restarting). Try again in a minute."}
}

func full() error {
	return &Error{Code: "full", Words: "WhatsApp cannot start for this person: the hub already runs as many WhatsApp " +
		"accounts as it may. Tell the person to ask the hub's admin to raise \"Sessions at once\" for WhatsApp, and to " +
		"try again then. Nothing is lost meanwhile."}
}

func internal() error {
	return &Error{Code: "internal", Words: "Something went wrong on the hub; try again."}
}

// refuse turns what a call of a's failed with into the words the person hears. a may be nil (no Account yet). A
// refusal of the core passes as it is; anything unknown is logged by its kind only.
func (s *Service) refuse(ctx context.Context, a account.Account, err error) error {
	var e *Error
	switch {
	case errors.As(err, &e):
		return e
	case errors.Is(err, account.ErrNotPaired):
		return s.notConnected()
	case errors.Is(err, account.ErrLoggedOut):
		return s.loggedOut()
	case errors.Is(err, account.ErrBanned):
		return s.banned(ctx, a)
	case errors.Is(err, account.ErrOutdated):
		return outdated()
	case errors.Is(err, account.ErrFull):
		return full()
	case errors.Is(err, account.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		return unavailable()
	case errors.Is(err, account.ErrRateLimited):
		return &Error{Code: "rate_limited", Words: "WhatsApp is limiting this account right now and refused the " +
			"request. Nothing was done; try again later, and send less."}
	case errors.Is(err, account.ErrNotAllowed):
		return &Error{Code: "not_allowed", Words: "WhatsApp messages go only to an existing chat: a person you " +
			"already have messages with, or a group you are a member of now. Nothing was sent."}
	case errors.Is(err, account.ErrTooLarge):
		return &Error{Code: "too_large", Words: fmt.Sprintf("The file is too large: a link's file may have at most "+
			"%d MB. Nothing was sent.", account.MaxAttachURL>>20)}
	case errors.Is(err, account.ErrGone):
		return &Error{Code: "gone", Words: "WhatsApp's servers keep a photo or file for about two weeks. This one is " +
			"older, and the person's phone did not upload it again. Tell the person to open WhatsApp on the phone and " +
			"try once more; what was deleted from the phone is gone."}
	case errors.Is(err, account.ErrNotFound):
		return &Error{Code: "not_found", Words: "There is no such chat, message or media among your WhatsApp " +
			"chats. Take refs from whatsapp_chats, whatsapp_read or whatsapp_search."}
	}
	s.log.Warn("a WhatsApp call failed", zap.String("kind", errKind(err)))
	return internal()
}
