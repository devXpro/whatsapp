package core

import (
	"context"
	"errors"
)

// DeletePerson erases everything of person sub in account acc: their WhatsApp (the device unlinked, best effort,
// and every key and message in the worker), their drafts, and their send and pairing counts. A person the module
// never knew is fine, and so is a second call. Like Disconnect, it runs to its end even when ctx ends first.
func (s *Service) DeletePerson(ctx context.Context, acc, sub string) error {
	ctx = context.WithoutCancel(ctx)
	c := Caller{Acc: acc, Sub: sub}
	s.erasedAt(c)
	s.drop(c)
	if err := s.mgr.Forget(ctx, acc, sub); err != nil {
		return err
	}
	return s.st.DeletePerson(ctx, acc, sub)
}

// DeleteAccount erases everything of every person of account acc (the Manager must be a Lister), to its end even
// when ctx ends first.
func (s *Service) DeleteAccount(ctx context.Context, acc string) error {
	ctx = context.WithoutCancel(ctx)
	l, ok := s.mgr.(Lister)
	if !ok {
		return errors.New("core: the manager cannot list an account's people")
	}
	s.erasedAt(Caller{Acc: acc})
	people, err := l.People(ctx, acc)
	if err != nil {
		return err
	}
	s.mu.Lock()
	for c := range s.people {
		if c.Acc == acc {
			delete(s.people, c)
		}
	}
	s.mu.Unlock()
	for _, sub := range people {
		if err := s.mgr.Forget(ctx, acc, sub); err != nil {
			return err
		}
	}
	return s.st.DeleteAccount(ctx, acc)
}
