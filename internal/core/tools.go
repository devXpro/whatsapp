package core

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/devXpro/whatsapp/internal/account"
)

// Limits of the tools.
const (
	readDefault   = 30
	readMax       = 100
	searchDefault = 20
	searchMax     = 50
	chatsDefault  = 50
	chatsMax      = 200
	maxRef        = 256 // a chat, message or media ref
	maxQuery      = 200 // the words of a search
)

// run runs f with c's Account within timeout and turns what fails into the words the person hears.
func run[T any](ctx context.Context, s *Service, c Caller, timeout time.Duration,
	f func(ctx context.Context, a account.Account) (T, error),
) (T, error) {
	var zero T
	a, err := s.open(ctx, c)
	if err != nil {
		return zero, err
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := f(cctx, a)
	if err != nil {
		return zero, s.refuse(ctx, a, err)
	}
	return out, nil
}

// tooLarge words err as words when it is account.ErrTooLarge (the answer did not fit the worker's frame): each tool
// says what to ask for instead, never the words of an attachment.
func tooLarge(err error, words string) error {
	if errors.Is(err, account.ErrTooLarge) {
		return &Error{Code: "too_large", Words: words}
	}
	return err
}

func bound(n, def, maxN int) int {
	switch {
	case n <= 0:
		return def
	case n > maxN:
		return maxN
	}
	return n
}

// validRef reports whether ref has the shape of a ref the tools give: 1 to maxRef visible characters.
func validRef(ref string) bool {
	return ref != "" && len(ref) <= maxRef && strings.IndexFunc(ref, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r) || r == unicode.ReplacementChar
	}) < 0
}

func badChat() error {
	return &Error{Code: "bad_chat", Words: "chat is a chat's ref from whatsapp_chats, e.g. 447700900123@s.whatsapp.net."}
}

// state is the head's note on an account that is not plainly connected, "" when it is.
func (s *Service) state(ctx context.Context, a account.Account) string {
	st, err := a.Status(ctx)
	if err != nil {
		return ""
	}
	switch st.State {
	case account.StateConnected:
		if st.Syncing {
			return "the phone's history is still arriving: older chats and messages may be missing for now"
		}
		return ""
	case account.StateBanned:
		return "WhatsApp has temporarily restricted this account: reading works, sending is off"
	case account.StateOutdated:
		return "the module is offline until the hub's admin updates it: these are the messages stored before"
	}
	return "WhatsApp is not connected right now: these are the messages stored before"
}

// ChatsQuery filters whatsapp_chats.
type ChatsQuery struct {
	UnreadOnly bool
	Kind       string // "person", "group" or ""
	Name       string // a part of the chat's name or number, any case
	Limit      int
}

// Chats lists the person's chats, newest activity first, as JSON.
func (s *Service) Chats(ctx context.Context, c Caller, q ChatsQuery) (string, error) {
	switch account.ChatKind(q.Kind) {
	case "", account.KindPerson, account.KindGroup:
	default:
		return "", &Error{Code: "bad_kind", Words: "kind is person or group."}
	}
	limit := bound(q.Limit, chatsDefault, chatsMax)
	return run(ctx, s, c, callTimeout, func(ctx context.Context, a account.Account) (string, error) {
		list, err := a.Chats(ctx, account.ChatFilter{UnreadOnly: q.UnreadOnly, Kind: account.ChatKind(q.Kind),
			Name: strings.TrimSpace(q.Name), Limit: limit})
		if err != nil {
			return "", tooLarge(err, "The chat list is too large to answer at once: ask for fewer chats (a smaller "+
				"limit) or filter them by name, kind or unread.")
		}
		if len(list) > limit {
			list = list[:limit]
		}
		head := struct {
			Order  string `json:"order"`
			Times  string `json:"times"`
			Listed int    `json:"listed"`
			Note   string `json:"note,omitempty"`
		}{Order: "newest activity first", Times: "Europe/Warsaw", Listed: len(list), Note: s.state(ctx, a)}
		items := make([]chatItem, 0, len(list))
		for _, ch := range list {
			items = append(items, chatItem{chatRef: refOf(ch), Unread: ch.Unread, LastAt: s.clock(ch.LastAt),
				Last: s.preview(ch.Last), Member: ch.Member, Sendable: ch.Sendable, Muted: ch.Muted,
				Archived: ch.Archived})
		}
		return listing(head, "chats", items), nil
	})
}

// Read returns a chat's messages, oldest first: the latest limit, or the limit before the time before (as an earlier
// answer gives it). Reading never marks anything read.
func (s *Service) Read(ctx context.Context, c Caller, ref, before string, limit int) (string, error) {
	if !validRef(ref) {
		return "", badChat()
	}
	limit = bound(limit, readDefault, readMax)
	var older time.Time
	if before != "" {
		t, err := time.Parse(time.RFC3339Nano, before)
		if err != nil {
			return "", &Error{Code: "bad_before", Words: "before is the time an earlier whatsapp_read answer gives " +
				"in older, e.g. 2026-12-30T21:04:05.123+01:00."}
		}
		older = t
	}
	return run(ctx, s, c, callTimeout, func(ctx context.Context, a account.Account) (string, error) {
		ch, err := a.Chat(ctx, ref)
		if err != nil {
			return "", err
		}
		msgs, err := a.Messages(ctx, account.MessagesQuery{Chat: ref, Limit: limit, Before: older})
		if err != nil {
			return "", tooLarge(err, "These messages are too large to answer at once: read fewer at a time (a "+
				"smaller limit) and page back with before.")
		}
		if len(msgs) > limit {
			msgs = msgs[:limit]
		}
		head := struct {
			Chat       chatRef `json:"chat"`
			Order      string  `json:"order"`
			Times      string  `json:"times"`
			ReadStatus string  `json:"read_status"`
			Older      string  `json:"older,omitempty"`
			Note       string  `json:"note,omitempty"`
			Security   string  `json:"security_code,omitempty"`
		}{Chat: refOf(ch), Order: "oldest first", Times: "Europe/Warsaw",
			ReadStatus: "unchanged: reading does not mark messages read", Note: s.state(ctx, a),
			Security: s.identityNote(ch)}
		items := make([]message, 0, len(msgs))
		for _, m := range slices.Backward(msgs) {
			items = append(items, s.message(m))
		}
		switch {
		case len(msgs) == limit:
			head.Older = fmt.Sprintf("whatsapp_read with before=%s", s.stamp(msgs[len(msgs)-1].Time))
		case ch.Older == account.OlderComing:
			head.Older = "not here yet: they are being fetched from the person's phone, which has to be online; read again later"
		case ch.Older == account.OlderOnPhone:
			head.Older = "not here: if there are any, they are only in WhatsApp on the person's phone"
		}
		return listing(head, "messages", items), nil
	})
}

// Search finds messages holding query in one chat (ref) or in all the person's chats (ref "").
func (s *Service) Search(ctx context.Context, c Caller, query, ref string, limit int) (string, error) {
	query = strings.TrimSpace(query)
	switch {
	case query == "":
		return "", &Error{Code: "bad_query", Words: "Give the words to search for."}
	case len([]rune(query)) > maxQuery:
		return "", &Error{Code: "bad_query", Words: fmt.Sprintf("Search for at most %d characters.", maxQuery)}
	case ref != "" && !validRef(ref):
		return "", badChat()
	}
	limit = bound(limit, searchDefault, searchMax)
	return run(ctx, s, c, callTimeout, func(ctx context.Context, a account.Account) (string, error) {
		head := struct {
			In    string   `json:"in"`
			Chat  *chatRef `json:"chat,omitempty"`
			Order string   `json:"order"`
			Times string   `json:"times"`
			Note  string   `json:"note,omitempty"`
		}{In: "all chats", Order: "newest first", Times: "Europe/Warsaw", Note: s.state(ctx, a)}
		if ref != "" {
			ch, err := a.Chat(ctx, ref)
			if err != nil {
				return "", err
			}
			r := refOf(ch)
			head.In, head.Chat = "one chat", &r
		}
		msgs, err := a.Search(ctx, account.SearchQuery{Text: query, Chat: ref, Limit: limit})
		if err != nil {
			return "", tooLarge(err, "The messages found are too large to answer at once: search with a smaller "+
				"limit, in one chat, or with more words.")
		}
		if len(msgs) > limit {
			msgs = msgs[:limit]
		}
		names := map[string]*chatRef{}
		items := make([]message, 0, len(msgs))
		for _, m := range msgs {
			out := s.message(m)
			if ref == "" {
				out.Chat = s.chatOfMessage(ctx, a, m.Chat, names)
			}
			items = append(items, out)
		}
		return listing(head, "messages", items), nil
	})
}

// chatOfMessage names chat ref for a search of all chats, once per chat (names caches it); a chat that cannot be
// read is named by its ref.
func (s *Service) chatOfMessage(ctx context.Context, a account.Account, ref string, names map[string]*chatRef) *chatRef {
	if r, ok := names[ref]; ok {
		return r
	}
	r := &chatRef{Ref: ref, Name: ref}
	if ch, err := a.Chat(ctx, ref); err == nil {
		x := refOf(ch)
		r = &x
	}
	names[ref] = r
	return r
}

// MarkRead marks a chat read: the senders see the blue ticks.
func (s *Service) MarkRead(ctx context.Context, c Caller, ref string) (string, error) {
	if !validRef(ref) {
		return "", badChat()
	}
	return run(ctx, s, c, callTimeout, func(ctx context.Context, a account.Account) (string, error) {
		ch, err := a.Chat(ctx, ref)
		if err != nil {
			return "", err
		}
		if err := a.MarkRead(ctx, ref); err != nil {
			return "", err
		}
		return "Marked " + chatName(ch) + " (" + ch.Ref + ") read: the senders see their messages as read.", nil
	})
}
