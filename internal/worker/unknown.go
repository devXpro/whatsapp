package worker

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// A message of a type this version cannot show (account.MsgOther) is stored with the name of what it is and its raw
// bytes, so that a later version can read it. Versions before 1.2.1 kept neither: those messages are lost here, but not
// on the person's phone, which is asked for them once (askAgain).

const (
	maxRaw     = 64 << 10 // the raw bytes kept of a message
	maxOutline = 480      // the outline of a message
)

// rawOf answers what e is made of (outline) and its bytes as WhatsApp sent them, nil when they are over maxRaw.
func rawOf(e *events.Message) (string, []byte) {
	m := e.RawMessage
	if m == nil {
		m = e.Message
	}
	raw, err := proto.MarshalOptions{AllowPartial: true}.Marshal(m)
	if err != nil || len(raw) > maxRaw {
		raw = nil
	}
	return outline(m), raw
}

// outline names the fields m sets, nested, those with content first, for example
// "templateMessage{hydratedTemplate{imageMessage hydratedButtons[2]{urlButton}}}". It names messages and enums with
// their values, and leaves out texts, numbers and keys. Every word is a name from WhatsApp's protobuf definitions, or
// "#" and the number of a field they do not know: nothing the sender wrote. It ends with "…" when it is cut.
func outline(m *waE2E.Message) string {
	b := describe(nil, m.ProtoReflect())
	if len(b) > maxOutline {
		return string(b[:maxOutline]) + "…"
	}
	return string(b)
}

// describe adds the outline of m to b and stops once b is over maxOutline.
func describe(b []byte, m protoreflect.Message) []byte {
	start := len(b)
	word := func(s string) {
		if len(b) > start {
			b = append(b, ' ')
		}
		b = append(b, s...)
	}
	fields := m.Descriptor().Fields()
	for _, service := range []bool{false, true} {
		for i := 0; i < fields.Len() && len(b) <= maxOutline; i++ {
			fd := fields.Get(i)
			if ignorable[fd.Name()] != service || !m.Has(fd) || fd.IsMap() {
				continue
			}
			v := m.Get(fd)
			if fd.Message() == nil && fd.Enum() == nil && fd.Name() != "conversation" {
				continue
			}
			word(string(fd.Name()))
			if fd.IsList() {
				if n := v.List().Len(); n > 1 {
					b = append(b, "["+strconv.Itoa(n)+"]"...)
				}
				v = v.List().Get(0)
			}
			switch {
			case fd.Enum() != nil:
				b = append(b, '=')
				if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
					b = append(b, ev.Name()...)
				} else {
					b = strconv.AppendInt(b, int64(v.Enum()), 10)
				}
			case fd.Message() != nil:
				at := len(b)
				if b = describe(append(b, '{'), v.Message()); len(b) > at+1 {
					b = append(b, '}')
				} else {
					b = b[:at] // nothing in it to name
				}
			}
		}
	}
	for u := m.GetUnknown(); len(u) > 0 && len(b) <= maxOutline; {
		num, _, n := protowire.ConsumeField(u)
		if n < 0 {
			break
		}
		word("#" + strconv.Itoa(int(num)))
		u = u[n:]
	}
	return b
}

// lost tells whether r is a message a version before 1.2.1 could not show: nothing of it is kept.
func lost(r msgstore.Record) bool {
	return r.Msg.Kind == account.MsgOther && r.Msg.RawType == "" && !r.Msg.Deleted
}

// fill completes a lost message with e, the copy the phone sent again; who sent it and when stay as they are stored. One
// that is not shown for itself (an album's parent, the twin of a stored picture) goes. A message that is not lost, or
// not stored at all, is left alone.
func (a *Account) fill(e *events.Message) {
	chat := a.infoChat(e.Info.MessageSource)
	cv := convertMessage(e.Message)
	if chat == "" || e.Info.ID == "" || (cv.act != actStore && cv.act != actHide) {
		return
	}
	n := a.record(e, chat, cv)
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	r, err := a.d.Messages.GetMessage(a.ctx, chat, e.Info.ID)
	if err != nil || !lost(r) {
		return
	}
	// With one person only the two of them write, under whatever address.
	if !a.sentBy(r, e.Info.MessageSource) && (kindOf(chat) != account.KindPerson || r.Msg.FromMe != e.Info.IsFromMe) {
		return
	}
	n.SenderJID, n.Msg.From, n.Msg.FromPhone = r.SenderJID, r.Msg.From, r.Msg.FromPhone
	n.Msg.Time, n.Msg.Ack = r.Msg.Time, r.Msg.Ack
	if cv.act == actHide || (cv.twin != "" && a.shown(chat, cv, e)) {
		n.Msg.Deleted = true // for the search index
		err = a.d.Messages.DeleteMessage(a.ctx, chat, e.Info.ID)
	} else {
		err = a.d.Messages.PutMessage(a.ctx, n)
	}
	if err == nil {
		a.idx.put(msgstore.Clean(n))
	}
}

const (
	// historyPage is how many messages of a chat one request asks for, as WhatsApp Web does.
	historyPage = 50
	askTimeout  = 30 * time.Second
)

// The ways to ask the phone for a lost message, in turn; msgstore.Record.Asked holds the last one tried. 2 was the message
// itself by its id, in 1.2.1: the phone did not answer that.
const (
	askedAround  = 1 // the history before a later message
	askedNewest  = 3 // the newest messages of its chat, as WhatsApp Web asks for a chat it holds nothing of
	askedInitial = 4 // the same in the protocol's own mode for it
)

// kept is a stored message as askAgain sees it.
type kept struct {
	id     string
	at     time.Time
	fromMe bool
	lost   bool // to be asked for
	asked  int  // the last way a lost one was asked for
}

// askAgain asks the person's own phone for the lost messages, each of them once in a way, the next way for what the one
// before did not bring. Nobody but the phone sees the requests; the answers go to fill.
func (a *Account) askAgain(gen int, cli Client) {
	defer a.recovered("ask again")
	if a.asked.Swap(int64(gen)) == int64(gen) {
		return
	}
	through := false
	defer func() {
		if !through {
			a.asked.CompareAndSwap(int64(gen), 0)
		}
	}()
	wait := true // for what WhatsApp kept while the worker was away, then for the answers
	for _, way := range []int{askedAround, askedNewest, askedInitial} {
		if (wait && !a.pause(a.lim.AskWait)) || a.client(gen) == nil {
			return
		}
		chats, lost, err := a.lostByChat()
		if err != nil {
			a.log.Warn("worker: looking for lost messages failed")
			return
		}
		if lost == 0 {
			break
		}
		sent := 0
		for chat, list := range chats {
			n, err := a.ask(cli, way, chat, list)
			if sent += n; err != nil {
				a.log.Warn("worker: asking the phone for lost messages failed")
				return
			}
		}
		a.log.Info("worker: asked the phone for lost messages", zap.Int("lost", lost), zap.Int("way", way), zap.Int("requests", sent))
		wait = sent > 0
	}
	through = true
}

// pause waits for d and tells whether the worker still runs.
func (a *Account) pause(d time.Duration) bool {
	select {
	case <-a.end:
		return false
	case <-time.After(d):
		return true
	}
}

// lostByChat answers every chat with a lost message the phone was not asked for in every way yet, its messages newest
// first, and how many are lost.
func (a *Account) lostByChat() (map[string][]kept, int, error) {
	chats, short, n := map[string][]kept{}, map[string]bool{}, 0
	err := a.d.Messages.Scan(a.ctx, func(r msgstore.Record) error {
		m := kept{id: r.Msg.ID, at: r.Msg.Time, fromMe: r.Msg.FromMe}
		if lost(r) && r.Asked < askedInitial {
			m.lost, m.asked, short[r.Msg.Chat] = true, r.Asked, true
			n++
		}
		chats[r.Msg.Chat] = append(chats[r.Msg.Chat], m)
		return nil
	})
	maps.DeleteFunc(chats, func(chat string, _ []kept) bool { return !short[chat] })
	return chats, n, err
}

// addresses answers the JIDs the phone may know a chat or a person by: the LID first, when one is known, and the phone
// JID.
func (a *Account) addresses(cli Client, ref string) []types.JID {
	j, err := types.ParseJID(ref)
	if err != nil {
		return nil
	}
	if j.Server == types.DefaultUserServer {
		if lid, ok := cli.LIDForPN(a.ctx, j); ok {
			return []types.JID{lid, j}
		}
	}
	return []types.JID{j}
}

// sources answers what the phone may know a message of chat as: under each address of the one it is with or, in a
// group, from. sender is empty for the person's own.
func (a *Account) sources(cli Client, chat, sender string) []types.MessageSource {
	group := kindOf(chat) == account.KindGroup
	own, _ := cli.Own()
	var out []types.MessageSource
	for _, c := range a.addresses(cli, chat) {
		from := []types.JID{c}
		switch {
		case sender == "":
			from = []types.JID{own}
		case group:
			from = a.addresses(cli, sender)
		}
		for _, s := range from {
			out = append(out, types.MessageSource{Chat: c, Sender: s, IsFromMe: sender == "", IsGroup: group})
		}
	}
	return out
}

// page is a request for history: the messages of a chat before one, or the newest when that has no id, and the ids of the
// lost ones it is for.
type page struct {
	before types.MessageInfo
	ids    []string
}

// stretches answers the pages of history that hold the lost messages of list (newest first) not asked for yet. A page
// ends before a stored message, so the newest message of a chat is in none, and neither are those past the end of a page
// that have no later message to start the next one from.
func stretches(list []kept) []page {
	var out []page
	from := -1 // the message the last page ends before
	for i, m := range list {
		if !m.lost || m.asked >= askedAround {
			continue
		}
		// The phone counts messages that are not stored here too: only half of a page is taken for granted.
		if from < 0 || i-from > historyPage/2 {
			at := i - 1
			for at >= 0 && !list[at].at.After(m.at) { // the order within one second is not the phone's
				at--
			}
			if at < 0 || at == from {
				continue
			}
			from = at
			out = append(out, page{before: types.MessageInfo{MessageSource: types.MessageSource{IsFromMe: list[at].fromMe},
				ID: list[at].id, Timestamp: list[at].at}})
		}
		out[len(out)-1].ids = append(out[len(out)-1].ids, m.id)
	}
	return out
}

// newestPage answers the one page of the newest messages, for every lost message of list not asked for in way yet.
func newestPage(list []kept, way int) []page {
	var p page
	for _, m := range list {
		if m.lost && m.asked < way {
			p.ids = append(p.ids, m.id)
		}
	}
	if len(p.ids) == 0 {
		return nil
	}
	return []page{p}
}

// ask asks for the lost messages of a chat (its messages, newest first) in one way, under each of its addresses, and
// answers how many requests it sent. What was asked for is recorded page by page, so a cut-off does not start over.
func (a *Account) ask(cli Client, way int, chat string, list []kept) (int, error) {
	pages := stretches(list)
	if way != askedAround {
		pages = newestPage(list, way)
	}
	sent := 0
	for _, p := range pages {
		for _, p.before.Chat = range a.addresses(cli, chat) {
			if err := a.request(func(ctx context.Context) error {
				return cli.RequestHistory(ctx, &p.before, historyPage, way == askedInitial)
			}); err != nil {
				return sent, err
			}
			sent++
		}
		for _, id := range p.ids {
			a.updateMessage(chat, id, func(r *msgstore.Record) bool {
				r.Asked = way
				return lost(*r)
			})
		}
	}
	return sent, nil
}

// request sends one request to the phone, AskPace after the one before.
func (a *Account) request(send func(context.Context) error) error {
	if !a.pause(a.lim.AskPace) {
		return errors.New("worker: closed")
	}
	ctx, cancel := context.WithTimeout(a.ctx, askTimeout)
	defer cancel()
	return send(ctx)
}
