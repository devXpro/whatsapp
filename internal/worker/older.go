package worker

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// To a device it links the phone sends the messages of about the last three months and, of a chat that was quiet since,
// only the newest one (seen on an iPhone). The rest of the retention window is asked of it afterwards, page by page before
// the oldest message of each chat, as WhatsApp Web asks when a chat is scrolled up. Pages only add messages: a stored one
// stays as it is (applyConversation).

const (
	// olderGoes is how many goes there are at most in one connection.
	olderGoes = 24
	// olderBackoff is how many times AskLater a phone that is away is left alone at most.
	olderBackoff = 4
	// olderSilent is how many requests about a chat in a row the phone may leave without an answer, while it gives one
	// about another chat, before the chat is left as it is.
	olderSilent = 2
	// newestSilent is the same for the requests for the newest messages, over all chats: a phone may not know them.
	newestSilent = 3
	// olderProofs is how many chats are asked about to learn whether the phone answers at all.
	olderProofs = 3
)

// whole is the msgstore.Chat.Since of a chat the phone has nothing older of.
var whole = time.Unix(0, 0)

// sentPage is a page of history the phone sent on demand.
type sentPage struct {
	chat   string
	server string            // of the address the phone was asked about the chat under
	oldest types.MessageInfo // its oldest message inside the retention window; no id when there is none
	past   bool              // it goes back past the window
	end    bool              // the phone has nothing before it
	added  int               // its messages that were not stored before
}

// answered hands a page to who waits for it, if anyone does.
func (a *Account) answered(got sentPage) {
	select {
	case a.pages <- got:
	default:
	}
}

// lastPage tells whether the phone said that it has, or gives, nothing before the messages of c.
func lastPage(c *waHistorySync.Conversation) bool {
	switch c.GetEndOfHistoryTransferType() {
	case waHistorySync.Conversation_COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY,
		waHistorySync.Conversation_COMPLETE_ON_DEMAND_SYNC_WITH_MORE_MSG_ON_PRIMARY_BUT_NO_ACCESS:
		return true
	}
	return false
}

// link names the link of now as msgstore.Chat.Link does.
func (a *Account) link() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.st.PairedAt.IsZero() {
		return 0
	}
	return a.st.PairedAt.UnixMilli()
}

// known answers Since and Silent of c when they are about the phone linked now.
func (a *Account) known(c msgstore.Chat) (since time.Time, silent int) {
	if c.Link != a.link() {
		return time.Time{}, 0
	}
	return c.Since, c.Silent
}

// note keeps Since and Silent of a chat.
func (a *Account) note(chat string, since time.Time, silent int) {
	link := a.link()
	a.updateChat(chat, func(c *msgstore.Chat) { c.Since, c.Silent, c.Link = since, silent, link })
}

// missing tells whether the phone is to be asked for older messages of c: not when all of the retention window are
// stored, as far as it has them, and not when it does not answer about c.
func (a *Account) missing(c msgstore.Chat) bool {
	since, silent := a.known(c)
	complete := !since.IsZero() && (a.d.Retention <= 0 || !since.After(a.d.Now().Add(-a.d.Retention)))
	return !complete && silent < olderSilent
}

// olderOf answers what is known of the messages of c before its stored ones; stored tells whether it has any.
func (a *Account) olderOf(c msgstore.Chat, stored bool) account.Older {
	switch since, _ := a.known(c); {
	case since.Equal(whole):
		return account.OlderNone
	case stored && a.asking.Load() > 0 && a.missing(c):
		return account.OlderComing
	}
	return account.OlderOnPhone
}

// gap is a chat with messages missing.
type gap struct {
	chat           string
	n              int               // messages stored
	oldest, newest types.MessageInfo // no id: none is stored
	lost           []string          // its newest messages while they are lost: there is no later one to ask before
	now            bool              // its newest messages are to be asked for first: they are lost, or none is stored
	silent         int               // msgstore.Chat.Silent
	server         string            // of the address the phone answered about it under
}

// rank orders the gaps: first the chats whose newest messages are lost, then the emptiest ones, and at the end those
// nothing is stored of.
func (g gap) rank() int {
	switch {
	case len(g.lost) > 0:
		return 0
	case g.n == 0:
		return math.MaxInt
	}
	return g.n
}

// gaps answers the chats with messages missing, in the order they are asked for, and the pager to ask with.
func (a *Account) gaps(cli Client) ([]gap, *pager, error) {
	p := &pager{a: a, cli: cli}
	chats, err := a.d.Messages.Chats(a.ctx)
	if err != nil {
		return nil, nil, err
	}
	by := make(map[string]*gap, len(chats))
	for _, c := range chats {
		_, silent := a.known(c)
		by[c.JID] = &gap{chat: c.JID, silent: silent}
	}
	err = a.d.Messages.Scan(a.ctx, func(r msgstore.Record) error { // newest first
		g := by[r.Msg.Chat]
		if g == nil {
			return nil
		}
		g.oldest = types.MessageInfo{ID: r.Msg.ID, MessageSource: types.MessageSource{IsFromMe: r.Msg.FromMe}, Timestamp: r.Msg.Time}
		if g.n == 0 {
			g.newest = g.oldest
		}
		if p.latest.ID == "" {
			p.latest = g.oldest
		}
		if lost(r) && r.Asked != askedNewest && len(g.lost) == g.n {
			g.lost = append(g.lost, r.Msg.ID)
		}
		g.n++
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	var list []gap
	for _, c := range chats {
		g := by[c.JID]
		if g.n > 1 {
			p.proofs = append(p.proofs, *g)
		}
		// The messages of a chat kept by a hidden id go to another chat once the number is known.
		if j, err := types.ParseJID(c.JID); err == nil && a.missing(c) && a.chatRef(j) == c.JID {
			g.now = g.n == 0 || len(g.lost) > 0
			list = append(list, *g)
		}
	}
	slices.SortStableFunc(p.proofs, func(x, y gap) int { return cmp.Compare(y.n, x.n) })
	p.proofs = p.proofs[:min(len(p.proofs), olderProofs)]
	slices.SortStableFunc(list, func(x, y gap) int { return cmp.Compare(x.rank(), y.rank()) })
	return list, p, nil
}

// pager asks the phone for pages of history, one at a time.
type pager struct {
	a      *Account
	cli    Client
	latest types.MessageInfo // the newest message stored, of whatever chat
	proofs []gap             // chats the phone has messages of before the newest one: if it is there, it answers
	server string            // of the address the phone last answered about a person under: that one is tried first
	sent   int
	added  int
	away   bool // it does not answer at all
}

// page asks for the messages of chat before a message and waits for them, under each address of the chat in turn or only
// under the one on server, when it is known to be the phone's. It answers false when none came.
func (p *pager) page(chat, server string, before types.MessageInfo) (sentPage, bool, error) {
	to := p.a.addresses(p.cli, chat)
	if len(to) > 1 && to[1].Server == cmp.Or(server, p.server) {
		slices.Reverse(to)
	}
	if len(to) > 1 && server != "" {
		to = to[:1]
	}
	for _, before.Chat = range to {
		for len(p.a.pages) > 0 {
			<-p.a.pages // it came after its time
		}
		if !p.a.mayAsk() {
			return sentPage{}, false, errAskedEnough
		}
		err := p.a.request(func(ctx context.Context) error { return p.cli.RequestHistory(ctx, &before, historyPage) })
		if err != nil {
			return sentPage{}, false, err
		}
		p.sent++
		if got, ok := p.a.await(chat, before); ok {
			if len(to) > 1 {
				p.server = before.Chat.Server
			}
			got.server = before.Chat.Server
			p.added += got.added
			p.proofs = []gap{{chat: chat, newest: before, server: got.server}} // it will answer this again
			return got, true, nil
		}
	}
	return sentPage{}, false, nil
}

// errAskedEnough ends a go: AskBurst requests were made within AskLater.
var errAskedEnough = errors.New("worker: the phone was asked enough for now")

// mayAsk counts a request for history, and answers false when AskBurst were made within AskLater, over all connections.
func (a *Account) mayAsk() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if now := a.d.Now(); now.Sub(a.burstAt) >= a.lim.AskLater {
		a.burstAt, a.burst = now, 0
	}
	if a.burst >= a.lim.AskBurst {
		return false
	}
	a.burst++
	return true
}

// await waits for the page of chat before a message. One that starts later answers an earlier request, and so does one
// that starts with the message itself: the phone answers every request, also one it was sent twice while it was away.
func (a *Account) await(chat string, before types.MessageInfo) (sentPage, bool) {
	wait := time.NewTimer(a.lim.AskAnswer)
	defer wait.Stop()
	for {
		select {
		case got := <-a.pages:
			if got.chat == chat && got.oldest.ID != before.ID && (got.oldest.ID == "" || !got.oldest.Timestamp.After(before.Timestamp)) {
				return got, true
			}
		case <-wait.C:
			return sentPage{}, false
		case <-a.end:
			return sentPage{}, false
		}
	}
}

// there tells whether the phone answers at all.
func (p *pager) there() (bool, error) {
	for _, g := range p.proofs {
		if _, ok, err := p.page(g.chat, g.server, g.newest); ok || err != nil {
			return ok, err
		}
	}
	return false, nil
}

// older asks the phone for what is missing of each chat, a page of every one in turn, so that no long chat holds up the
// others. It answers whether something is left for later: the phone is away or left something unanswered.
func (a *Account) older(gen int, p *pager, gaps []gap) (bool, error) {
	later := false
	for len(gaps) > 0 {
		var next []gap
		for _, g := range gaps {
			if a.client(gen) == nil {
				return true, nil
			}
			after, err := a.askFor(p, &g)
			if err != nil {
				return false, err
			}
			switch after {
			case goOn:
				next = append(next, g)
			case tryLater:
				later = true
			case phoneAway:
				p.away = true
				return true, nil
			}
		}
		gaps = next
	}
	return later, nil
}

// outcome is what follows a request about a chat.
type outcome int

const (
	isDone    outcome = iota // nothing more to ask for
	goOn                     // the page before this one
	tryLater                 // the phone did not answer
	phoneAway                // it does not answer at all
)

// askFor asks for one page of g and notes what came of it in g and in the stored chat.
func (a *Account) askFor(p *pager, g *gap) (outcome, error) {
	before, newest := g.oldest, g.now && a.deaf.Load() < newestSilent && p.latest.Timestamp.After(g.newest.Timestamp)
	g.now = false
	if newest { // no stored message of the chat comes after them, but one of another chat does
		before = p.latest
	}
	if before.ID == "" {
		return isDone, nil
	}
	got, ok, err := p.page(g.chat, g.server, before)
	if err != nil {
		return isDone, err
	}
	g.server = cmp.Or(got.server, g.server)
	if !ok {
		if len(p.proofs) == 0 {
			return tryLater, nil // nothing tells whether the phone is there
		}
		if there, err := p.there(); err != nil || !there {
			return phoneAway, err
		}
	}
	if newest {
		if ok = ok && (got.oldest.ID != "" || got.past); ok { // an empty page may only say that it does not have that message
			a.deaf.Store(math.MinInt64)
		} else {
			a.deaf.Add(1)
		}
		for _, id := range g.lost {
			a.updateMessage(g.chat, id, func(r *msgstore.Record) bool { r.Asked = askedNewest; return lost(*r) })
		}
		switch {
		case !ok && g.oldest.ID != "":
			return goOn, nil // with what is stored
		case !ok && a.deaf.Load() >= 0:
			return isDone, nil // it may not know such requests: nothing is learnt about the chat
		}
	}
	if !ok {
		g.silent++
		a.note(g.chat, time.Time{}, g.silent)
		if g.silent < olderSilent {
			return tryLater, nil
		}
		return isDone, nil
	}
	since := time.Time{}
	switch {
	case got.past:
		since = a.d.Now().Add(-a.d.Retention)
	case got.end || got.oldest.ID == "":
		since = whole
	}
	if !since.IsZero() || g.silent > 0 {
		g.silent = 0
		a.note(g.chat, since, 0)
	}
	if !since.IsZero() {
		return isDone, nil
	}
	if g.oldest.ID == "" || !got.oldest.Timestamp.After(g.oldest.Timestamp) {
		g.oldest = got.oldest
	}
	return goOn, nil
}

// askPhone asks the person's own phone for what is missing here: the lost messages (around), then the older ones. Nobody
// but the phone sees the requests.
func (a *Account) askPhone(gen int, cli Client) {
	defer a.recovered("ask the phone")
	if a.asked.Swap(int64(gen)) == int64(gen) {
		return
	}
	a.asking.Add(1)
	defer a.asking.Add(-1)
	through := false
	defer func() {
		if !through { // the next connection goes on
			a.asked.CompareAndSwap(int64(gen), 0)
		}
	}()
	// First comes what WhatsApp kept while the worker was away and, after linking, what the phone sends by itself.
	for first := true; first || a.syncing(); first = false {
		if !a.pause(a.lim.AskWait) || a.client(gen) == nil {
			return
		}
	}
	wait := a.lim.AskLater
	for range olderGoes {
		gaps, p, err := a.gaps(cli)
		if err != nil {
			a.log.Warn("worker: looking for missing messages failed")
			return
		}
		left, err := a.around(p)
		if err == nil && !left {
			left, err = a.older(gen, p, gaps)
		}
		if errors.Is(err, errAskedEnough) {
			left, err = true, nil
		}
		if p.sent > 0 {
			a.log.Info("worker: asked the phone for missing messages", zap.Int("chats", len(gaps)), zap.Int("requests", p.sent),
				zap.Int("messages", p.added), zap.Bool("left", left || err != nil), zap.Bool("away", p.away))
		}
		if err != nil {
			a.log.Warn("worker: asking the phone for missing messages failed")
		}
		if err == nil && !left {
			through = true
			return
		}
		if a.client(gen) == nil || (err != nil && !cli.IsLoggedIn()) || !a.pause(wait) || a.client(gen) == nil {
			return
		}
		wait = a.nextWait(wait, p.away)
	}
}

// nextWait is the wait after the next go: AskLater, and longer and longer for a phone that is away, because it answers
// every request it was sent when it is back.
func (a *Account) nextWait(last time.Duration, away bool) time.Duration {
	if !away {
		return a.lim.AskLater
	}
	return min(2*last, olderBackoff*a.lim.AskLater)
}

// syncing tells whether the phone still sends the history of a new link.
func (a *Account) syncing() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.st.Syncing
}
