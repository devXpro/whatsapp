package core

import (
	"context"
	"errors"
)

// DeletePerson erases everything of person sub in account acc: their WhatsApp (the device unlinked, best effort,
// and every key and message in the worker), their drafts, and their send counts. A person the module never knew is
// fine, and so is a second call.
func (s *Service) DeletePerson(ctx context.Context, acc, sub string) error {
	c := Caller{Acc: acc, Sub: sub}
	s.drop(c)
	if err := s.mgr.Forget(ctx, acc, sub); err != nil {
		return err
	}
	return s.st.DeletePerson(ctx, acc, sub)
}

// DeleteAccount erases everything of every person of account acc (the Manager must be a Lister).
func (s *Service) DeleteAccount(ctx context.Context, acc string) error {
	l, ok := s.mgr.(Lister)
	if !ok {
		return errors.New("core: the manager cannot list an account's people")
	}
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
