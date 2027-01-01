package core

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/devXpro/whatsapp/internal/account"
)

// Bounds of what others wrote, in the answers.
const (
	previewRunes = 100     // the last message of a chat in whatsapp_chats
	maxShownText = 4 << 10 // a message's text or caption, in bytes as shown
	maxShownName = 512     // a name, a number or a file name, in bytes as shown
)

// shown is s, written by others, as an answer carries it: every character the person does not see in WhatsApp
// escaped as ⟦U+…⟧ (reveal), cut after limit bytes with a marker that says how much was left out.
func shown(s string, limit int) string {
	out, left := revealCut(s, limit)
	if left > 0 {
		out += fmt.Sprintf("…[cut, %d more characters]", left)
	}
	return out
}

// shownName is a name, a number or a file name written by others, on one line, as an answer carries it.
func shownName(s string) string { return shown(oneLine(s), maxShownName) }

// oneLine makes a name written by others (a contact's or a group's name, a sender's) safe for one line of an
// answer: line breaks (CR, LF, CR LF, VT, FF, NEL, U+2028, U+2029) become "⏎", a tab a space, and every other
// control character is dropped. Text that may hold lines (messages, captions, file names) is only ever answered
// inside JSON strings.
func oneLine(s string) string {
	var b strings.Builder
	cr := false
	for _, r := range s {
		switch {
		case r == '\n' && cr: // the LF of a CR LF
		case r == '\r', r == '\n', r == '\v', r == '\f', r == '\u0085', r == '\u2028', r == '\u2029':
			b.WriteString("⏎")
		case r == '\t':
			b.WriteByte(' ')
		case unicode.IsControl(r):
		default:
			b.WriteRune(r)
		}
		cr = r == '\r'
	}
	return b.String()
}

// clip shortens text to n characters on one line.
func clip(text string, n int) string {
	text = strings.Join(strings.Fields(text), " ")
	if utf8.RuneCountInString(text) <= n {
		return text
	}
	r := []rune(text)
	return string(r[:n]) + "…"
}

// clock is a time in Europe/Warsaw, to the minute.
func (s *Service) clock(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.In(s.warsaw).Format("2006-01-02 15:04")
}

// stamp is a time in Europe/Warsaw to the nanosecond, as whatsapp_read's before takes it back.
func (s *Service) stamp(t time.Time) string { return t.In(s.warsaw).Format(time.RFC3339Nano) }

// rawName is a chat's name on one line, not yet escaped: its own, else its number, else (a person known only by a
// WhatsApp LID) its ref, else its kind.
func rawName(c account.Chat) string {
	if n := strings.TrimSpace(oneLine(c.Name)); n != "" {
		return n
	}
	if c.Phone != "" {
		return oneLine(c.Phone)
	}
	if c.Kind == account.KindGroup {
		return "a group without a name"
	}
	if c.Ref != "" {
		return oneLine(c.Ref)
	}
	return "a person without a name"
}

// chatName is a chat's name for answers, escaped and bounded (shownName).
func chatName(c account.Chat) string { return shown(rawName(c), maxShownName) }

// pushName reports a person chat named by the name its owner chose in WhatsApp (the worker marks it "~Name", as
// WhatsApp shows it), not by a contact the person saved: anyone may choose any name.
func pushName(c account.Chat) bool {
	return c.Kind == account.KindPerson && strings.HasPrefix(c.Name, "~")
}

// chatRef names a chat in an answer.
type chatRef struct {
	Ref   string `json:"ref"`
	Kind  string `json:"kind,omitempty"`
	Name  string `json:"name"`
	Phone string `json:"phone,omitempty"`
}

func refOf(c account.Chat) chatRef {
	return chatRef{Ref: c.Ref, Kind: string(c.Kind), Name: chatName(c), Phone: shownName(c.Phone)}
}

// chatItem is one chat in the answer of whatsapp_chats.
type chatItem struct {
	chatRef
	Unread   int      `json:"unread,omitempty"`
	LastAt   string   `json:"last_at,omitempty"`
	Last     *message `json:"last,omitempty"`
	Member   bool     `json:"member,omitempty"`
	Sendable bool     `json:"sendable"`
	Muted    bool     `json:"muted,omitempty"`
	Archived bool     `json:"archived,omitempty"`
}

// message is one message in the JSON answers. Its strings, but the time, the ids, the refs, the kinds and raw types, are
// written by others: from (a name anyone can choose; "~Name" is the sender's own choice, not a saved contact), text
// and the media's file name. They are escaped (reveal) and bounded (shown). Only from_me marks the person's own
// messages.
type message struct {
	ID        string   `json:"id"`
	Time      string   `json:"time"`
	Chat      *chatRef `json:"chat,omitempty"` // in a search of all chats
	FromMe    bool     `json:"from_me,omitempty"`
	From      string   `json:"from,omitempty"`
	FromPhone string   `json:"from_phone,omitempty"`
	Kind      string   `json:"kind,omitempty"`     // absent for a plain text
	RawType   string   `json:"raw_type,omitempty"` // what a message of the kind "other" is, in WhatsApp's own field names
	ReplyTo   string   `json:"reply_to,omitempty"`
	Forwarded bool     `json:"forwarded,omitempty"`
	Edited    bool     `json:"edited,omitempty"`
	Deleted   bool     `json:"deleted,omitempty"`
	Media     *media   `json:"media,omitempty"`
	Text      string   `json:"text,omitempty"`
	// Ack is the delivery state of the person's own message: sent, delivered, read or played.
	Ack string `json:"ack,omitempty"`
}

// media is a message's attachment in the answers.
type media struct {
	Ref     string `json:"ref"`
	MIME    string `json:"mime,omitempty"`
	Size    int64  `json:"size,omitempty"`
	Name    string `json:"name,omitempty"`
	W       int    `json:"w,omitempty"`
	H       int    `json:"h,omitempty"`
	Seconds int    `json:"seconds,omitempty"`
}

// message makes the answer form of m.
func (s *Service) message(m account.Message) message {
	out := message{ID: m.ID, Time: s.clock(m.Time), FromMe: m.FromMe, ReplyTo: m.ReplyTo, Forwarded: m.Forwarded,
		Edited: m.Edited, Deleted: m.Deleted, Text: shown(m.Text, maxShownText)}
	if !m.FromMe {
		out.From, out.FromPhone = shownName(m.From), shownName(m.FromPhone)
		if out.From == "" {
			out.From = out.FromPhone
		}
	} else {
		out.Ack = m.Ack
	}
	if m.Kind != account.MsgText && m.Kind != "" {
		out.Kind = string(m.Kind)
	}
	out.RawType = shownName(m.RawType)
	if md := m.Media; md != nil && md.Ref != "" {
		out.Media = &media{Ref: md.Ref, MIME: shownName(md.Mime), Size: md.Size, Name: shownName(md.FileName), W: md.Width,
			H: md.Height, Seconds: md.Seconds}
	}
	return out
}

// preview is m shortened for a chat's last message.
func (s *Service) preview(m *account.Message) *message {
	if m == nil {
		return nil
	}
	out := s.message(*m)
	out.Text = reveal(clip(m.Text, previewRunes))
	out.Media = nil
	return &out
}

// encode is v as compact JSON. Every string in it is escaped: control characters, U+2028 and U+2029 by
// encoding/json, NEL here, so no text written by others can start a line of the answer.
func encode(v any) string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) // the answer types always encode
	return strings.ReplaceAll(strings.TrimSuffix(b.String(), "\n"), "\u0085", `\u0085`)
}

// listing is the JSON object head with items as its last member, key, one item per line.
func listing[T any](head any, key string, items []T) string {
	h := encode(head)
	var b strings.Builder
	b.WriteString(strings.TrimSuffix(h, "}"))
	if h != "{}" {
		b.WriteByte(',')
	}
	b.WriteString(strconv.Quote(key) + ":[")
	for i, it := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString("\n" + encode(it))
	}
	b.WriteString("\n]}")
	return b.String()
}
