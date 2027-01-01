package core

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
)

// maxText bounds a message the assistant prepares. WhatsApp takes longer texts, but the person has to read the
// whole draft before saying yes.
const maxText = 4096

// replyWindow is how many of a chat's latest messages a reply may answer: the draft quotes the message replied to.
const replyWindow = 100

// Draft is a message to prepare: whatsapp_prepare_message.
type Draft struct {
	Chat    string // the chat's ref
	Text    string
	ReplyTo string // the id of a message of the chat it answers, "" for none
	// Attach is the attachment, nil for none; Text is then its caption.
	Attach *Attach
}

// draft is a message prepared for one person, sent only on their yes. In memory only, with its attachment.
type draft struct {
	id      string
	chat    account.Chat // the recipient: the send takes it from here, never from the call
	text    string
	replyTo string
	att     *attachment
	quote   string // the message replied to, shortened
	made    time.Time
	sent    *account.Sent // set once it went out: a second send answers this
}

// Confirm is what whatsapp_send_prepared takes: a draft id and, copied verbatim from the draft's answer, what the
// person says yes to. The client's approval dialog of that call shows them; the send refuses unless they are the
// draft's. Its JSON form is the send's arguments as the draft's answer gives them.
type Confirm struct {
	Draft string `json:"draft"`
	// Chat is the recipient's ref, To the recipient as the draft shows it.
	Chat string `json:"chat"`
	To   string `json:"to"`
	// Text is the text as the draft shows it: an invisible character as ⟦U+…⟧, a literal ⟦ as ⟦U+27E6⟧.
	Text    string `json:"text"`
	ReplyTo string `json:"reply_to,omitempty"`
	// Attachment is the attachment's identity (attachment.identity), "" for none.
	Attachment string `json:"attachment,omitempty"`
}

// recipient is how a draft names its chat, not yet escaped: a person's name and number, or a group's subject. A name
// the person did not save (the owner's own "~Name") says so, and a person known only by a LID says that no number is
// known.
func recipient(c account.Chat) string {
	name := rawName(c)
	if c.Kind == account.KindGroup {
		return name + " (group)"
	}
	var notes []string
	switch phone := oneLine(c.Phone); {
	case phone == "":
		if name != oneLine(c.Ref) {
			notes = append(notes, "no number known: "+oneLine(c.Ref))
		} else {
			notes = append(notes, "no number known")
		}
	case phone != name:
		notes = append(notes, phone)
	}
	if pushName(c) {
		notes = append(notes, "not in your contacts: a name they chose themselves")
	}
	if len(notes) == 0 {
		return name
	}
	return name + " (" + strings.Join(notes, ", ") + ")"
}

// confirm is the Confirm that sends d.
func (d *draft) confirm() Confirm {
	return Confirm{Draft: d.id, Chat: d.chat.Ref, To: reveal(recipient(d.chat)), Text: reveal(d.text),
		ReplyTo: d.replyTo, Attachment: d.att.identity()}
}

// sendArgs is d's Confirm as one line of JSON, the arguments of whatsapp_send_prepared.
func (d *draft) sendArgs() string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(d.confirm()) // strings only: it cannot fail
	return strings.TrimSuffix(b.String(), "\n")
}

// mismatch refuses a send whose arguments are not d's: the person said yes to what the call shows, so that is what
// must go out. Nil when they all match byte for byte.
func (d *draft) mismatch(in Confirm) error {
	want := d.confirm()
	var bad []string
	for _, f := range []struct{ name, got, want string }{{"chat", in.Chat, want.Chat}, {"to", in.To, want.To},
		{"text", in.Text, want.Text}, {"reply_to", in.ReplyTo, want.ReplyTo},
		{"attachment", in.Attachment, want.Attachment}} {
		if f.got != f.want {
			bad = append(bad, f.name)
		}
	}
	if len(bad) == 0 {
		return nil
	}
	verb := "is"
	if len(bad) > 1 {
		verb = "are"
	}
	words := fmt.Sprintf("Refused (mismatch): the %s of this call %s not draft %s's, so nothing was sent; the draft "+
		"stays. Copy chat, to, text, reply_to and attachment verbatim from the send arguments at the end of the draft's answer, "+
		"and send only what the person said yes to.", strings.Join(bad, ", "), verb, d.id)
	if in.Text != want.Text && in.Text == d.text {
		words += " The text was given with its raw characters: give it as the draft shows it, with its ⟦U+…⟧ escapes."
	}
	return &Error{Code: "mismatch", Words: words}
}

// draftText shows the person a draft: the recipient and the text exactly as they go out, and the send's arguments
// that carry them.
func (s *Service) draftText(d *draft) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Draft %s, not sent.\nTo: %s (%s, %s)\n", d.id, reveal(recipient(d.chat)), d.chat.Kind, d.chat.Ref)
	b.WriteString(hiddenWarning("the recipient's name", recipient(d.chat)))
	if note := s.identityNote(d.chat); note != "" {
		b.WriteString("Warning: " + note + "\n")
	}
	if d.replyTo != "" {
		fmt.Fprintf(&b, "As a reply to message %s: %s\n", d.replyTo, encode(d.quote))
	}
	what := "recipient and text"
	switch {
	case d.att != nil:
		what = "recipient, text and attachment"
		b.WriteString("Attachment: " + d.att.describe() + "\n")
		b.WriteString(d.att.warnings())
		b.WriteString(d.att.content())
		if d.text == "" {
			b.WriteString("Text: none, the attachment goes without a caption\n\n")
		} else {
			b.WriteString(hiddenWarning("the caption", d.text))
			b.WriteString("Text (the caption):\n" + reveal(d.text) + "\n\n")
		}
	default:
		b.WriteString(hiddenWarning("the text", d.text))
		b.WriteString("Text:\n" + reveal(d.text) + "\n\n")
	}
	fmt.Fprintf(&b, "Show the person this %s exactly. Only after their yes, call whatsapp_send_prepared with these "+
		"arguments, copied verbatim (the text as shown here, with its ⟦U+…⟧ escapes); the draft expires in %d "+
		"minutes:\n%s", what, int(s.cfg.DraftTTL.Minutes()), d.sendArgs())
	return b.String()
}

// notSendable says why chat c takes no message from the assistant.
func notSendable(c account.Chat) error {
	why := "the module writes only into an existing chat: a person you already have messages with, or a group " +
		"you are a member of now; it never starts a new chat"
	switch {
	case c.Kind == account.KindGroup && !c.Member:
		why = "you are not a member of this group now"
	case c.Kind == account.KindPerson && !c.HasHistory:
		why = "this chat has no messages yet, and the module never starts a new chat"
	}
	return &Error{Code: "not_sendable", Words: "No message can go to " + chatName(c) + " (" + c.Ref + "): " + why +
		". Nothing was prepared or sent."}
}

// Prepare makes a draft of a new message or a reply into one of the person's chats that may take one.
func (s *Service) Prepare(ctx context.Context, c Caller, in Draft) (string, error) {
	switch {
	case !validRef(in.Chat):
		return "", badChat()
	case in.Attach == nil && strings.TrimSpace(in.Text) == "":
		return "", &Error{Code: "empty", Words: "The message has no text."}
	case !utf8.ValidString(in.Text):
		return "", &Error{Code: "bad_text", Words: "The text is not valid UTF-8."}
	case utf8.RuneCountInString(in.Text) > maxText:
		return "", &Error{Code: "too_long", Words: fmt.Sprintf("A message the assistant prepares has at most %d "+
			"characters.", maxText)}
	case hasTags(in.Text):
		return "", tagsRefused("The text")
	case in.ReplyTo != "" && !validRef(in.ReplyTo):
		return "", &Error{Code: "bad_reply", Words: "reply_to is a message id from whatsapp_read."}
	}
	att, err := checkAttach(in.Attach)
	if err != nil {
		return "", err
	}
	timeout := callTimeout
	if att.remote() {
		timeout = fileTimeout // the worker downloads the link or the media first
	}
	return run(ctx, s, c, timeout, func(ctx context.Context, a account.Account) (string, error) {
		if err := s.guard(ctx, a); err != nil {
			return "", err
		}
		ch, err := a.Chat(ctx, in.Chat)
		if err != nil {
			return "", err
		}
		if !ch.Sendable {
			return "", notSendable(ch)
		}
		d := &draft{id: "d_" + strings.ToLower(rand.Text()[:10]), chat: ch, text: in.Text, replyTo: in.ReplyTo,
			att: att, made: s.now()}
		if err := s.resolve(ctx, c, a, att); err != nil {
			return "", err
		}
		if in.ReplyTo != "" {
			q, err := s.quote(ctx, a, ch, in.ReplyTo)
			if err != nil {
				return "", err
			}
			d.quote = q
		}
		s.person(c).keepDraft(d)
		return s.draftText(d), nil
	})
}

// quote is the message id of chat ch shortened, for a reply's draft; refused when it is not among the chat's latest
// replyWindow messages.
func (s *Service) quote(ctx context.Context, a account.Account, ch account.Chat, id string) (string, error) {
	msgs, err := a.Messages(ctx, account.MessagesQuery{Chat: ch.Ref, Limit: replyWindow})
	if err != nil {
		return "", err
	}
	for _, m := range msgs {
		if m.ID != id {
			continue
		}
		who := "you"
		if !m.FromMe {
			who = shownName(m.From)
		}
		text := reveal(clip(m.Text, previewRunes))
		if text == "" {
			text = "(" + string(m.Kind) + ")"
		}
		return who + ": " + text, nil
	}
	return "", &Error{Code: "no_message", Words: fmt.Sprintf("There is no message %s among the latest %d messages "+
		"of %s (%s): reply to one of them, by its id from whatsapp_read.", id, replyWindow, chatName(ch), ch.Ref)}
}

// keepDraft keeps d among p's drafts: the oldest goes first beyond maxDrafts, and beyond maxFileDrafts drafts that
// hold a file's bytes.
func (p *person) keepDraft(d *draft) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// evict drops the oldest of the drafts that match when limit of them are kept already.
	evict := func(limit int, match func(*draft) bool) {
		var o *draft
		n := 0
		for _, x := range p.drafts {
			if match(x) {
				n++
				if o == nil || x.made.Before(o.made) {
					o = x
				}
			}
		}
		if o != nil && n >= limit {
			delete(p.drafts, o.id)
		}
	}
	if d.att.holdsBytes() {
		evict(maxFileDrafts, func(x *draft) bool { return x.att.holdsBytes() })
	}
	evict(maxDrafts, func(*draft) bool { return true })
	p.drafts[d.id] = d
}

// draftOf finds p's draft id that lives (DraftTTL).
func (s *Service) draftOf(p *person, id string) (*draft, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	d := p.drafts[id]
	if d != nil && s.now().Sub(d.made) >= s.cfg.DraftTTL {
		delete(p.drafts, id)
		d = nil
	}
	if d == nil {
		return nil, &Error{Code: "no_draft", Words: fmt.Sprintf("There is no draft %s: drafts live %d minutes. "+
			"Prepare it again with whatsapp_prepare_message.", id, int(s.cfg.DraftTTL.Minutes()))}
	}
	return d, nil
}

func (p *person) dropDraft(id string) {
	p.mu.Lock()
	delete(p.drafts, id)
	p.mu.Unlock()
}

// definite reports whether a send's error means it did not go out and will not as it is: the send is given
// back. Any other failure (the worker down, a timeout, an unknown error) may have sent it: the count stays, and a
// retry of the same draft is sent once (its key).
func definite(err error) bool {
	for _, e := range []error{account.ErrNotAllowed, account.ErrNotFound, account.ErrNotPaired,
		account.ErrLoggedOut, account.ErrBanned, account.ErrOutdated, account.ErrRateLimited, account.ErrTooLarge,
		errURLChanged} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// Send sends a draft the person said yes to, once: only when the call's recipient, text and reply are the draft's
// (in), to the draft's recipient, through the send guard.
func (s *Service) Send(ctx context.Context, c Caller, in Confirm) (string, error) {
	p := s.person(c)
	p.send.Lock() // one send of the person at a time: the same draft sent twice at once goes out once
	defer p.send.Unlock()
	d, err := s.draftOf(p, in.Draft)
	if err != nil {
		return "", err
	}
	if err := d.mismatch(in); err != nil {
		return "", err
	}
	if d.sent != nil {
		return fmt.Sprintf("Draft %s was already sent to %s at %s (message %s); it is not sent again.", d.id,
			reveal(recipient(d.chat)), s.clock(d.sent.Time), d.sent.ID), nil
	}
	timeout := callTimeout
	if d.att != nil {
		timeout = fileTimeout // the worker may download a link or upload a file
	}
	return run(ctx, s, c, timeout, func(ctx context.Context, a account.Account) (string, error) {
		if err := s.guard(ctx, a); err != nil {
			return "", err
		}
		ch, err := a.Chat(ctx, d.chat.Ref)
		if err != nil {
			if definite(err) {
				p.dropDraft(d.id)
			}
			return "", err
		}
		if !ch.Sendable {
			p.dropDraft(d.id)
			return "", notSendable(ch)
		}
		at := s.now()
		take, err := s.st.TakeSend(ctx, c.Acc, c.Sub, at, SendLimits{Window: sendWindow, Cap: s.cfg.DailyCap,
			Gap: s.cfg.SendGap})
		switch {
		case err != nil:
			s.log.Error("a send could not be counted", zap.String("kind", errKind(err)))
			return "", internal()
		case !take.OK && take.Full:
			return "", &Error{Code: "daily_cap", Words: fmt.Sprintf("%d messages were sent through the assistant "+
				"in the last 24 hours, the most it sends in that time. Nothing was sent; the draft stays until it "+
				"expires. The next message may go at %s (Europe/Warsaw).", s.cfg.DailyCap, s.clock(take.Next))}
		case !take.OK:
			return "", &Error{Code: "too_fast", Words: fmt.Sprintf("The last message went out less than %d "+
				"seconds ago: the module waits at least %d seconds between two messages, so that WhatsApp does not "+
				"take the account for a bot. Nothing was sent; the draft stays: send it again in a few seconds.",
				int(s.cfg.SendGap.Seconds()), int(s.cfg.SendGap.Seconds()))}
		}
		sent, err := a.Send(ctx, account.SendRequest{Key: d.id, Chat: d.chat.Ref, Text: d.text, ReplyTo: d.replyTo,
			Attach: d.att.request()})
		if err != nil {
			if definite(err) {
				if gerr := s.st.GiveBackSend(context.WithoutCancel(ctx), c.Acc, c.Sub, at); gerr != nil {
					s.log.Error("a send that did not go out could not be given back", zap.String("kind", errKind(gerr)))
				}
				if errors.Is(err, account.ErrNotAllowed) || errors.Is(err, account.ErrNotFound) ||
					errors.Is(err, errURLChanged) {
					p.dropDraft(d.id) // this message will not go to that chat, or not with these bytes
				}
			}
			return "", linkRefusal(err)
		}
		p.mu.Lock()
		d.sent = &sent
		if d.att != nil {
			d.att.data = nil // gone out: its identity (the SHA-256) stays for a repeated call
		}
		p.mu.Unlock()
		s.log.Info("a message was sent")
		return fmt.Sprintf("Sent to %s (%s) at %s as message %s.", reveal(recipient(d.chat)), d.chat.Ref, s.clock(sent.Time),
			sent.ID), nil
	})
}

// guard refuses a send (or its draft) in a state that sends nothing: not connected, banned, outdated, or within the
// warm-up after linking.
func (s *Service) guard(ctx context.Context, a account.Account) error {
	st, err := a.Status(ctx)
	if err != nil {
		return err
	}
	switch st.State {
	case account.StateConnected:
	case account.StateNotPaired:
		return s.notConnected()
	case account.StatePairing:
		return &Error{Code: "pairing", Words: "Your WhatsApp is being linked right now: finish it on the phone with " +
			"the code shown in " + s.setupPlace() + ", then try again."}
	case account.StateLoggedOut:
		return s.loggedOut()
	case account.StateBanned:
		return s.banned(ctx, a)
	case account.StateOutdated:
		return outdated()
	default:
		return unavailable()
	}
	if st.PairedAt.IsZero() {
		return &Error{Code: "warming_up", Words: "The module does not know yet when this WhatsApp was linked, so it " +
			"sends nothing for now. Try again in a minute."}
	}
	if open := st.PairedAt.Add(s.cfg.WarmUp); s.now().Before(open) {
		return &Error{Code: "warming_up", Words: fmt.Sprintf("This WhatsApp was linked less than %d hours ago. To "+
			"keep the number safe, the module sends nothing in the first %d hours after linking: WhatsApp is wary "+
			"of a new device that writes at once. Sending opens %s (Europe/Warsaw); reading works now.",
			int(s.cfg.WarmUp.Hours()), int(s.cfg.WarmUp.Hours()), s.clock(open))}
	}
	return nil
}
