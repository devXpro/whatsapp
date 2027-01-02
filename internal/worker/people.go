package worker

import (
	"regexp"
	"strings"

	"go.mau.fi/whatsmeow/types"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// people names people as they are known now, for one answer. What a message or a chat was stored with may be older: the
// contacts come after the first messages, and names change.
type people struct {
	a     *Account
	cli   Client // nil when no number is linked: everyone keeps the name that is stored
	names map[string]names
	left  int // the mentions still looked up
}

// names are a person's names: the one saved in the contacts and the one its owner chose. Either may be empty; known tells
// that the contacts have the person at all.
type names struct {
	saved, chosen string
	known         bool
}

// maxMentions bounds the mentions one answer looks up: who writes a message decides how many it has.
const maxMentions = 200

func (a *Account) people() *people {
	return &people{a: a, cli: a.current(), names: map[string]names{}, left: maxMentions}
}

// of answers j's names, kept under its phone JID, its LID or both.
func (p *people) of(j types.JID) names {
	n, ok := p.names[j.String()]
	if ok || p.cli == nil {
		return n
	}
	js := []types.JID{j}
	if j.Server == types.HiddenUserServer {
		if pn, ok := p.cli.PNForLID(p.a.ctx, j); ok {
			js = append(js, pn.ToNonAD())
		}
	} else if lid, ok := p.cli.LIDForPN(p.a.ctx, j); ok {
		js = append(js, lid.ToNonAD())
	}
	for _, x := range js {
		if ci, ok := p.cli.Contact(p.a.ctx, x); ok {
			n.known = true
			n.saved = firstNonEmpty(n.saved, msgstore.CleanName(ci.FullName), msgstore.CleanName(ci.FirstName))
			n.chosen = firstNonEmpty(n.chosen, msgstore.CleanName(ci.PushName), msgstore.CleanName(ci.BusinessName))
		}
	}
	p.names[j.String()] = n
	return n
}

// shown is the name as an answer gives it: the saved one, else the chosen one marked with msgstore.PushMark, else "".
func (n names) shown() string {
	if n.saved == "" && n.chosen != "" {
		return msgstore.PushMark + n.chosen
	}
	return n.saved
}

// phone answers j, by its phone JID when a LID's number is known.
func (p *people) phone(j types.JID) types.JID {
	if j.Server == types.HiddenUserServer && p.cli != nil {
		if pn, ok := p.cli.PNForLID(p.a.ctx, j); ok {
			return pn.ToNonAD()
		}
	}
	return j
}

// message answers a stored message with its sender and the people it mentions named as they are known now.
func (p *people) message(r msgstore.Record) account.Message {
	m := r.Msg
	m.Text = p.text(m.Text)
	j, err := types.ParseJID(r.SenderJID)
	if m.FromMe || r.SenderJID == "" || err != nil {
		return m
	}
	j = p.phone(j)
	n := p.of(j)
	switch {
	case n.shown() != "":
		m.From = n.shown()
	case m.From == m.FromPhone, n.known && !strings.HasPrefix(m.From, msgstore.PushMark): // or a contact removed since
		m.From = phoneOf(j)
	}
	m.FromPhone = phoneOf(j)
	return m
}

// chat answers a stored chat with its person named, and their number, as they are known now.
func (p *people) chat(c msgstore.Chat) msgstore.Chat {
	if j, err := types.ParseJID(c.JID); err == nil && c.Kind == account.KindPerson {
		n := p.of(j)
		if n.known {
			c.ContactName = n.saved
		}
		c.PushName = firstNonEmpty(n.chosen, c.PushName)
		if pn := p.phone(j); pn != j {
			c.Phone = phoneOf(pn)
		}
	}
	return c
}

// mention is how a text holds the mention of a person: the digits of their LID or number.
var mention = regexp.MustCompile(`@\d{5,20}`)

// text answers s with the people it mentions by name, or by number when they have none. One it does not know stays as it
// came, and so does a text that would grow past msgstore.MaxText.
func (p *people) text(s string) string {
	out := mention.ReplaceAllStringFunc(s, func(m string) string {
		lid, pn := types.NewJID(m[1:], types.HiddenUserServer), types.NewJID(m[1:], types.DefaultUserServer)
		if _, seen := p.names[lid.String()]; !seen {
			if p.cli == nil || p.left <= 0 {
				return m
			}
			p.left--
		}
		if n := p.of(lid).shown(); n != "" {
			return "@" + n
		}
		if j := p.phone(lid); j != lid {
			return "@" + phoneOf(j)
		}
		if n := p.of(pn).shown(); n != "" {
			return "@" + n
		}
		return m
	})
	if len(out) > msgstore.MaxText {
		return s
	}
	return out
}
