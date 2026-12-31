package core

import "github.com/devXpro/whatsapp/internal/account"

// identityNote warns that a contact's security code changed (a new phone, a reinstall, or someone else's device),
// for whatsapp_read and drafts; "" when no change was seen. WhatsApp accepts the new code silently.
func (s *Service) identityNote(c account.Chat) string {
	if c.IdentityChanged.IsZero() {
		return ""
	}
	return "The contact's security code changed at " + s.clock(c.IdentityChanged) + " (Europe/Warsaw): a new phone " +
		"or a reinstall, or someone else's device. Before sending anything sensitive, the person should confirm it " +
		"with the contact another way."
}
