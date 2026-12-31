package wastore

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

type chatSettingsPayload struct {
	Chat             string `bson:"chat"`
	MutedUntil       int64  `bson:"muted_until"` // Unix seconds; -1 forever, 0 not muted (sqlstore's encoding)
	Pinned           bool   `bson:"pinned"`
	Archived         bool   `bson:"archived"`
	WASARootSecretID string `bson:"wasa_root_secret_id"`
}

// updateChat changes the settings of one chat, creating them when there are none (sqlstore's upsert of one column).
func (s *Store) updateChat(ctx context.Context, chat types.JID, change func(*chatSettingsPayload)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	jid := jidString(chat)
	lookup := s.seal.id(collChatSettings, jid)
	p := chatSettingsPayload{Chat: jid}
	if _, err := s.load(ctx, collChatSettings, lookup, &p); err != nil {
		return err
	}
	change(&p)
	return s.save(ctx, collChatSettings, lookup, &p)
}

// PutMutedUntil implements store.ChatSettingsStore, to the second.
func (s *Store) PutMutedUntil(ctx context.Context, chat types.JID, mutedUntil time.Time) error {
	var v int64
	if mutedUntil.Equal(store.MutedForever) {
		v = -1
	} else if !mutedUntil.IsZero() {
		v = mutedUntil.Unix()
	}
	return s.updateChat(ctx, chat, func(p *chatSettingsPayload) { p.MutedUntil = v })
}

// PutPinned implements store.ChatSettingsStore.
func (s *Store) PutPinned(ctx context.Context, chat types.JID, pinned bool) error {
	return s.updateChat(ctx, chat, func(p *chatSettingsPayload) { p.Pinned = pinned })
}

// PutArchived implements store.ChatSettingsStore.
func (s *Store) PutArchived(ctx context.Context, chat types.JID, archived bool) error {
	return s.updateChat(ctx, chat, func(p *chatSettingsPayload) { p.Archived = archived })
}

// PutWASARootSecretID implements store.ChatSettingsStore.
func (s *Store) PutWASARootSecretID(ctx context.Context, chat types.JID, id types.MessageID) error {
	return s.updateChat(ctx, chat, func(p *chatSettingsPayload) { p.WASARootSecretID = id })
}

func (s *Store) chatSettings(ctx context.Context, chat types.JID) (chatSettingsPayload, bool, error) {
	var p chatSettingsPayload
	found, err := s.load(ctx, collChatSettings, s.seal.id(collChatSettings, jidString(chat)), &p)
	return p, found, err
}

// GetWASARootSecretID implements store.ChatSettingsStore; "" when there is none.
func (s *Store) GetWASARootSecretID(ctx context.Context, chat types.JID) (types.MessageID, error) {
	p, _, err := s.chatSettings(ctx, chat)
	return p.WASARootSecretID, err
}

// GetChatSettings implements store.ChatSettingsStore; Found is false when the chat has no settings.
func (s *Store) GetChatSettings(ctx context.Context, chat types.JID) (types.LocalChatSettings, error) {
	p, found, err := s.chatSettings(ctx, chat)
	if err != nil || !found {
		return types.LocalChatSettings{}, err
	}
	out := types.LocalChatSettings{Found: true, Pinned: p.Pinned, Archived: p.Archived}
	if p.MutedUntil < 0 {
		out.MutedUntil = store.MutedForever
	} else if p.MutedUntil > 0 {
		out.MutedUntil = time.Unix(p.MutedUntil, 0)
	}
	return out, nil
}
