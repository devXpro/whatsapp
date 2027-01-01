package ipc

import (
	"context"
	"errors"

	"github.com/devXpro/whatsapp/internal/account"
)

// ErrInternal is the error a client answers for a worker error that is not an account error: its text stays in
// the worker.
var ErrInternal error = &account.Error{Code: "internal"}

const (
	codeCanceled = "canceled"
	codeDeadline = "deadline_exceeded"
)

// ErrURLChanged is the worker's refusal of a link whose bytes at send time are not the ones its draft showed (a
// refusal like account.ErrNotAllowed, with a code of its own). It matches any account.Error of its code.
var ErrURLChanged error = &account.Error{Code: "url_changed"}

// ErrStorageFull is the main process's refusal to keep more records of a person who has as many as one may
// (internal/records).
var ErrStorageFull error = &account.Error{Code: "storage_full"}

// known are the errors whose codes cross the socket; any other code is read as ErrInternal.
var known = func() map[string]error {
	m := map[string]error{
		codeCanceled: context.Canceled,
		codeDeadline: context.DeadlineExceeded,
	}
	for _, e := range []error{
		account.ErrNotPaired, account.ErrAlreadyPaired, account.ErrLoggedOut, account.ErrBanned,
		account.ErrOutdated, account.ErrNotFound, account.ErrNotAllowed, account.ErrTooLarge,
		account.ErrInvalidPhone, account.ErrRateLimited, account.ErrUnavailable, account.ErrGone, ErrInternal, ErrURLChanged, ErrStorageFull,
	} {
		var ae *account.Error
		errors.As(e, &ae)
		m[ae.Code] = e
	}
	return m
}()

// errorCode is the code that carries err: an account error's own code, a context error's, else "internal". Never
// the error's text.
func errorCode(err error) string {
	var ae *account.Error
	switch {
	case errors.As(err, &ae):
		if _, ok := known[ae.Code]; ok {
			return ae.Code
		}
	case errors.Is(err, context.Canceled):
		return codeCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return codeDeadline
	}
	return "internal"
}

// codeError is the error a code stands for; an unknown code is ErrInternal.
func codeError(code string) error {
	if e, ok := known[code]; ok {
		return e
	}
	return ErrInternal
}
