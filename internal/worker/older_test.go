package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

const day = 24 * time.Hour

var carol = types.NewJID("447700900666", types.DefaultUserServer)

// fakePhone answers the requests for history as the person's phone does: with the messages before the one named or, when
// it does not have that one, before its time.
type fakePhone struct {
	t     *testing.T
	f     *fakeClient
	mu    sync.Mutex
	chats map[types.JID][]*waHistorySync.HistorySyncMsg // oldest first, by the address it knows the chat under
	away  bool                                          // it answers nothing
	exact bool                                          // it does not answer about a message it does not have
	blank bool                                          // or with an empty page
	twice time.Duration                                 // it answers every request again after this time
	mute  map[types.JID]bool                            // the chats it does not answer about
}

// withPhone gives the client of h a phone.
func (h *harness) withPhone() *fakePhone {
	f := h.fake()
	p := &fakePhone{t: h.t, f: f, chats: map[types.JID][]*waHistorySync.HistorySyncMsg{}, mute: map[types.JID]bool{}}
	f.mu.Lock()
	f.onAsk = p.answer
	f.mu.Unlock()
	return p
}

func (p *fakePhone) answer(ask pageAsk) {
	p.mu.Lock()
	msgs, known := p.chats[ask.chat]
	at := slices.IndexFunc(msgs, func(m *waHistorySync.HistorySyncMsg) bool { return m.GetMessage().GetKey().GetID() == ask.before })
	has := at >= 0
	silent := p.away || !known || p.mute[ask.chat] || (!has && p.exact)
	if !has {
		for at = 0; at < len(msgs) && msgs[at].GetMessage().GetMessageTimestamp() <= unix(ask.at); {
			at++
		}
	}
	page := slices.Clone(msgs[max(0, at-ask.count):at])
	if !has && p.blank {
		page = nil
	}
	twice := p.twice
	p.mu.Unlock()
	if silent {
		return
	}
	slices.Reverse(page)
	p.f.emit(answer(p.t, ask.chat, page...))
	if twice > 0 {
		time.Sleep(twice)
		p.f.emit(answer(p.t, ask.chat, page...))
	}
}

func (p *fakePhone) set(fn func()) { p.mu.Lock(); fn(); p.mu.Unlock() }

// run is n texts of a chat as the phone has them, oldest first, step apart, the last one at last.
func run(chat types.JID, sender, prefix string, n int, last time.Time, step time.Duration) []*waHistorySync.HistorySyncMsg {
	out := make([]*waHistorySync.HistorySyncMsg, n)
	for i := range out {
		id := prefix + strconv.Itoa(i)
		out[i] = webMsg(chat, id, false, last.Add(-time.Duration(n-1-i)*step), sender, text("phone "+id))
	}
	return out
}

// chat stores a chat without messages.
func (h *harness) chat(c msgstore.Chat) {
	h.t.Helper()
	if c.Kind = account.KindPerson; strings.HasSuffix(c.JID, types.GroupServer) {
		c.Kind = account.KindGroup
	}
	if err := h.ms.PutChat(context.Background(), c); err != nil {
		h.t.Fatal(err)
	}
}

// messages answers every stored message as it is stored, by chat and id.
func (h *harness) messages() map[string]string {
	h.t.Helper()
	out := map[string]string{}
	err := h.ms.Scan(context.Background(), func(r msgstore.Record) error {
		b, err := json.Marshal(r)
		out[r.Msg.Chat+"/"+r.Msg.ID] = string(b)
		return err
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return out
}

func (h *harness) chats() map[string]msgstore.Chat {
	h.t.Helper()
	cs, err := h.ms.Chats(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	out := map[string]msgstore.Chat{}
	for _, c := range cs {
		out[c.JID] = c
	}
	return out
}

// through waits until nothing is left to ask the phone for.
func (h *harness) through() {
	h.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		gaps, _, err := h.a.gaps(nil)
		if err == nil && len(gaps) == 0 {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("still missing: %+v %v; asked %+v", gaps, err, h.fake().asked())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// complete waits until the chats are complete.
func (h *harness) complete(chats ...types.JID) {
	h.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for _, j := range chats {
		for h.chats()[j.String()].Since.IsZero() {
			if time.Now().After(deadline) {
				h.t.Fatalf("%s is not complete; asked %q", j, about(h.fake().asked()))
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// restarted is a new worker on the store of h.
func (h *harness) restarted(opts ...opt) *harness {
	again := newHarness(h.t, true, append([]opt{askFast, func(d *Deps) { d.Messages = h.ms }}, opts...)...)
	again.ms = h.ms
	return again
}

// quietFor makes a phone that does not answer known after d, and asks it again soon.
func quietFor(d time.Duration) opt {
	return func(x *Deps) { x.Limits.AskAnswer, x.Limits.AskLater = d, 50*time.Millisecond }
}

func about(asks []pageAsk) []string {
	out := make([]string, len(asks))
	for i, x := range asks {
		out[i] = x.chat.User + " " + x.before
	}
	return out
}

// What a phone leaves out when it links a device comes page by page, every chat in turn and the emptiest first, up to
// the retention window; what was stored stays exactly as it was, and so do the chats.
func TestOlderMessagesComeFromThePhone(t *testing.T) {
	h := newHarness(t, true, askFast)
	f := h.fake()
	f.mu.Lock()
	f.lids[lidOfAlice] = alice
	f.groups = []*types.GroupInfo{{JID: group, GroupName: types.GroupName{Name: "Class"}}}
	f.mu.Unlock()
	phone := h.withPhone()
	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Alice was quiet for a hundred days: only her newest message came. She had another name back then.
	phone.chats[lidOfAlice] = run(lidOfAlice, "", "A", 120, now.Add(-100*day), day)
	for _, m := range phone.chats[lidOfAlice] {
		m.Message.PushName = proto.String("Alice of then")
	}
	h.chat(msgstore.Chat{JID: alice.String(), ContactName: "Alice", PushName: "Alice of now", HasHistory: true, LastAt: now.Add(-100 * day), Unread: 1})
	h.stored(alice, alice, "A119", now.Add(-100*day), account.MsgText)
	// The group has its newest sixty messages, some of them changed since, Bob has all of his, and of Carol nothing came.
	phone.chats[group] = run(group, bob.String(), "G", 100, now.Add(-time.Hour), time.Hour)
	h.chat(msgstore.Chat{JID: group.String(), GroupName: "Class", Unread: 7, Muted: true, Member: true, HasHistory: true, LastAt: now.Add(-time.Hour)})
	for i := 40; i < 100; i++ {
		h.stored(group, bob, "G"+strconv.Itoa(i), now.Add(-time.Duration(100-i)*time.Hour), []account.MessageKind{account.MsgText, account.MsgImage}[i%2])
	}
	phone.chats[bob] = run(bob, "", "B", 3, now.Add(-2*day), time.Minute)
	h.chat(msgstore.Chat{JID: bob.String(), HasHistory: true, LastAt: now.Add(-2 * day)})
	for i := range 3 {
		h.stored(bob, bob, "B"+strconv.Itoa(i), now.Add(-2*day-time.Duration(2-i)*time.Minute), account.MsgText)
	}
	phone.chats[carol] = run(carol, "", "C", 2, now.Add(-9*day), day)
	h.chat(msgstore.Chat{JID: carol.String(), Unread: 3})
	before, chatsBefore := h.messages(), h.chats()

	f.online()
	h.through()
	after, chatsAfter := h.messages(), h.chats()
	for k, v := range before {
		if after[k] != v {
			t.Errorf("%s changed:\n%s\n%s", k, v, after[k])
		}
	}
	// 80 of Alice's are inside the 180 days; the hundred of the group, Bob's three and Carol's two.
	if want := 80 + 100 + 3 + 2; len(after) != want {
		t.Errorf("%d messages are stored, want %d", len(after), want)
	}
	for _, id := range []string{alice.String() + "/A40", group.String() + "/G0", carol.String() + "/C0"} {
		if !strings.Contains(after[id], "phone "+id[strings.LastIndexByte(id, '/')+1:]) {
			t.Errorf("%s: %q", id, after[id])
		}
	}
	for jid, c := range chatsAfter {
		was := chatsBefore[jid]
		if jid == carol.String() { // it has messages now
			was.HasHistory, was.LastAt = true, now.Add(-9*day)
		}
		if c.Since.IsZero() {
			t.Errorf("%s is not complete", jid)
		}
		if c.LastAt.Equal(was.LastAt) {
			c.LastAt = was.LastAt
		}
		if c.Since = was.Since; fmt.Sprint(c) != fmt.Sprint(was) {
			t.Errorf("the chat changed:\n%+v\n%+v", was, c)
		}
	}
	if got := about(f.asked()); !slices.Equal(got, []string{
		lidOfAlice.User + " A119", bob.User + " B0", group.User + " G40", carol.User + " G99",
		lidOfAlice.User + " A69", group.User + " G0", carol.User + " C0"}) {
		t.Errorf("asked: %q", got)
	}
	for _, x := range f.asked() {
		if x.count != historyPage || x.fromMe {
			t.Errorf("%+v", x)
		}
	}
	if h.status().Syncing {
		t.Error("pages count as the phone's own history")
	}
	// The tools find and read what came, and are told what is not here: older than the window, or nothing.
	if ms, err := h.a.Search(ctx, account.SearchQuery{Text: "phone a40"}); err != nil || len(ms) != 1 {
		t.Errorf("search: %+v %v", ms, err)
	}
	for jid, want := range map[types.JID]account.Older{alice: account.OlderOnPhone, bob: account.OlderNone, group: account.OlderNone} {
		if c, _ := h.a.Chat(ctx, jid.String()); c.Older != want {
			t.Errorf("%s: %q, want %q", jid, c.Older, want)
		}
	}

	again := h.restarted()
	again.withPhone()
	again.fake().online()
	eventually(t, func() bool { return again.a.asked.Load() != 0 })
	time.Sleep(100 * time.Millisecond)
	if got := again.fake().asked(); len(got) != 0 {
		t.Errorf("a restarted worker asked again: %+v", got)
	}
}

// A phone that is away costs no chat its messages: they are asked for later.
func TestThePhoneIsAway(t *testing.T) {
	h := newHarness(t, true, askFast, quietFor(400*time.Millisecond), func(d *Deps) { d.Limits.AskLater = 300 * time.Millisecond })
	phone := h.withPhone()
	now := time.Now().Truncate(time.Second)
	phone.away = true
	phone.chats[alice] = run(alice, "", "A", 30, now.Add(-100*day), day)
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: now.Add(-100 * day)})
	h.stored(alice, alice, "A29", now.Add(-100*day), account.MsgText)
	phone.chats[bob] = run(bob, "", "B", 2, now.Add(-day), time.Minute)
	h.chat(msgstore.Chat{JID: bob.String(), HasHistory: true, LastAt: now.Add(-day)})
	h.stored(bob, bob, "B0", now.Add(-day-time.Minute), account.MsgText)
	h.stored(bob, bob, "B1", now.Add(-day), account.MsgText)

	h.fake().online()
	eventually(t, func() bool { return len(h.fake().asked()) >= 2 })
	// Alice's page, then Bob's newest message, which the phone surely has something before.
	if got := about(h.fake().asked()[:2]); !slices.Equal(got, []string{alice.User + " A29", bob.User + " B1"}) {
		t.Errorf("asked: %q", got)
	}
	time.Sleep(450 * time.Millisecond) // the second one is given up
	if c := h.chats()[alice.String()]; c.Silent != 0 || !c.Since.IsZero() {
		t.Errorf("%+v", c)
	}
	phone.set(func() { phone.away = false })
	h.through()
	if n := len(h.messages()); n != 32 {
		t.Errorf("%d messages", n)
	}
}

// A chat the phone never answers about, while it does about others, is given up after two goes and said to be on the
// phone.
func TestAChatThePhoneIsSilentAbout(t *testing.T) {
	h := newHarness(t, true, askFast, quietFor(500*time.Millisecond), func(d *Deps) { d.Limits.AskLater = 20 * time.Millisecond })
	phone := h.withPhone()
	now := time.Now().Truncate(time.Second)
	phone.mute[bob] = true
	h.chat(msgstore.Chat{JID: bob.String(), HasHistory: true, LastAt: now.Add(-100 * day)})
	h.stored(bob, bob, "B9", now.Add(-100*day), account.MsgText)
	phone.chats[group] = run(group, alice.String(), "G", 60, now.Add(-time.Hour), time.Hour)
	h.chat(msgstore.Chat{JID: group.String(), HasHistory: true, LastAt: now.Add(-time.Hour)})
	for i := 50; i < 60; i++ {
		h.stored(group, alice, "G"+strconv.Itoa(i), now.Add(-time.Duration(60-i)*time.Hour), account.MsgText)
	}
	h.fake().online()
	h.through()
	eventually(t, func() bool { return h.chats()[bob.String()].Silent == olderSilent })
	n := 0
	for _, x := range h.fake().asked() {
		if x.chat == bob {
			n++
		}
	}
	if n != olderSilent || len(h.messages()) != 61 {
		t.Errorf("%d requests about Bob, %d messages", n, len(h.messages()))
	}
	if c, _ := h.a.Chat(context.Background(), bob.String()); c.Older != account.OlderOnPhone {
		t.Errorf("%q", c.Older)
	}
	if c := h.chats()[group.String()]; !c.Since.Equal(whole) || c.Silent != 0 {
		t.Errorf("%+v", c)
	}
}

// The newest message of a chat, when it is lost, has no later one to ask before: one of another chat is named, by whose
// time the phone finds it. An HD copy goes once its picture came.
func TestNewestLostMessages(t *testing.T) {
	h := newHarness(t, true, askFast)
	phone := h.withPhone()
	now := time.Now().Truncate(time.Second)
	last := now.Add(-143 * day)
	phone.chats[alice] = append(run(alice, "", "A", 10, last.Add(-time.Hour), time.Minute),
		webMsg(alice, "PHOTO", false, last.Add(-time.Second), "", photo("/v/sd")), webMsg(alice, "HD", false, last, "", twinOf("/v/hd", "")))
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: last})
	h.stored(alice, alice, "HD", last, account.MsgOther)
	phone.chats[bob] = []*waHistorySync.HistorySyncMsg{webMsg(bob, "TICKET", false, last, "", qrTicket("/v/qr"))}
	h.chat(msgstore.Chat{JID: bob.String(), HasHistory: true, LastAt: last})
	h.stored(bob, bob, "TICKET", last, account.MsgOther)
	phone.chats[group] = run(group, bob.String(), "G", 1, now, time.Minute)
	h.chat(msgstore.Chat{JID: group.String(), HasHistory: true, LastAt: now})
	h.stored(group, bob, "G0", now, account.MsgText)
	h.fake().online()
	h.through()
	got := h.shownIn(alice)
	slices.Sort(got)
	if want := []string{"A0", "A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "PHOTO"}; !slices.Equal(got, want) {
		t.Errorf("Alice: %q", got)
	}
	if r, err := h.ms.GetMessage(context.Background(), bob.String(), "TICKET"); err != nil || r.Msg.Kind != account.MsgImage || r.Msg.From != "As stored" {
		t.Errorf("the ticket: %+v %v", r, err)
	}
	if got := about(h.fake().asked()); !slices.Equal(got, []string{
		alice.User + " G0", bob.User + " G0", group.User + " G0", alice.User + " A0", bob.User + " TICKET"}) {
		t.Errorf("asked: %q", got)
	}
}

// A phone that does not answer about a message it does not have is not asked that again and again. What is older comes
// all the same, and the lost message as soon as a later one is stored.
func TestAPhoneThatKnowsNoNewest(t *testing.T) {
	h := newHarness(t, true, askFast, quietFor(400*time.Millisecond))
	phone := h.withPhone()
	phone.exact = true
	now := time.Now().Truncate(time.Second)
	last := now.Add(-100 * day)
	ctx := context.Background()
	people := make([]types.JID, 5)
	for i := range people {
		people[i] = types.NewJID("44770090030"+strconv.Itoa(i), types.DefaultUserServer)
		phone.chats[people[i]] = append(run(people[i], "", "T", 3, last.Add(-time.Hour), time.Minute), webMsg(people[i], "LOST", false, last, "", text("found")))
		h.chat(msgstore.Chat{JID: people[i].String(), HasHistory: true, LastAt: last.Add(-time.Duration(i) * time.Second)})
		h.stored(people[i], people[i], "LOST", last, account.MsgOther)
	}
	h.chat(msgstore.Chat{JID: carol.String()}) // nothing is stored of her, and nothing tells what to ask before
	phone.chats[group] = run(group, bob.String(), "G", 2, now, time.Minute)
	h.chat(msgstore.Chat{JID: group.String(), HasHistory: true, LastAt: now})
	h.stored(group, bob, "G0", now.Add(-time.Minute), account.MsgText)
	h.stored(group, bob, "G1", now, account.MsgText)

	h.fake().online()
	h.complete(append(slices.Clone(people), group)...)
	newest := 0
	for _, x := range about(h.fake().asked()) {
		if strings.HasSuffix(x, " G1") && !strings.HasPrefix(x, group.User) {
			newest++
		}
	}
	if newest != newestSilent {
		t.Errorf("%d requests for the newest messages: %q", newest, about(h.fake().asked()))
	}
	asked := 0
	for _, j := range people {
		if c := h.chats()[j.String()]; !c.Since.Equal(whole) || c.Silent != 0 {
			t.Errorf("%+v", c)
		}
		if _, err := h.ms.GetMessage(ctx, j.String(), "T0"); err != nil {
			t.Errorf("%s: %v", j, err)
		}
		r, err := h.ms.GetMessage(ctx, j.String(), "LOST")
		if err != nil || !lost(r) {
			t.Errorf("%+v %v", r, err)
		}
		if r.Asked == askedNewest {
			asked++
		}
	}
	if asked != newestSilent {
		t.Errorf("%d are marked as asked for", asked)
	}
	if c, _ := h.a.Chat(ctx, carol.String()); c.Older != account.OlderOnPhone {
		t.Errorf("Carol: %q", c.Older)
	}

	// The first of them writes again.
	h.fake().emit(evt(people[0], people[0], "LATER", false, now, text("hello")))
	phone.set(func() {
		phone.chats[people[0]] = append(phone.chats[people[0]], webMsg(people[0], "LATER", false, now, "", text("hello")))
	})
	again := h.restarted()
	p := again.withPhone()
	p.chats, p.exact = phone.chats, true
	again.fake().online()
	eventually(t, func() bool {
		r, _ := h.ms.GetMessage(ctx, people[0].String(), "LOST")
		return r.Msg.Text == "found" && r.Msg.From == "As stored"
	})
	if got := about(again.fake().asked()[:1]); got[0] != people[0].User+" LATER" {
		t.Errorf("asked: %q", got)
	}
}

// A chat whose newest message, the only one stored, is a lost HD copy, and a phone that does not answer about the newest: the
// page before it brings the picture, which takes its place.
func TestThePictureBehindALostCopy(t *testing.T) {
	h := newHarness(t, true, askFast, quietFor(400*time.Millisecond))
	phone := h.withPhone()
	phone.exact = true
	last := time.Now().Add(-143 * day).Truncate(time.Second)
	phone.chats[alice] = append(run(alice, "", "A", 30, last.Add(-time.Hour), time.Minute),
		webMsg(alice, "PHOTO", false, last.Add(-time.Second), "", originalOf("/v/sd")), webMsg(alice, "HD", false, last, "", twinOf("/v/hd", "")))
	h.chat(msgstore.Chat{JID: alice.String(), ContactName: "Alice", HasHistory: true, LastAt: last})
	h.stored(alice, alice, "HD", last, account.MsgOther)
	h.chat(msgstore.Chat{JID: bob.String(), HasHistory: true, LastAt: last.Add(time.Hour)})
	h.stored(bob, bob, "B0", last.Add(59*time.Minute), account.MsgText)
	h.stored(bob, bob, "B1", last.Add(time.Hour), account.MsgText)
	phone.chats[bob] = run(bob, "", "B", 2, last.Add(time.Hour), time.Minute)
	h.fake().online()
	h.through()
	got := h.shownIn(alice)
	if len(got) != 31 || got[30] != "PHOTO" {
		t.Errorf("shown: %q", got)
	}
	c, err := h.a.Chat(context.Background(), alice.String())
	if err != nil || c.Last == nil || c.Last.ID != "PHOTO" || c.Last.Media == nil || c.Older != account.OlderNone {
		t.Errorf("%+v %v", c, err)
	}
	if ms, _ := h.a.Search(context.Background(), account.SearchQuery{Text: "unsupported"}); len(ms) != 0 {
		t.Errorf("%+v", ms)
	}
}

// Asking that was cut off goes on with the next connection, and one go ends after so many requests.
func TestAskingIsCutOffAndGoesOn(t *testing.T) {
	h := newHarness(t, true, askFast, func(d *Deps) { d.Limits.AskBurst, d.Limits.AskLater = 2, 10*time.Millisecond })
	f := h.fake()
	phone := h.withPhone()
	now := time.Now().Truncate(time.Second)
	phone.chats[group] = run(group, bob.String(), "G", 230, now.Add(-time.Hour), time.Hour)
	h.chat(msgstore.Chat{JID: group.String(), HasHistory: true, LastAt: now.Add(-time.Hour)})
	h.stored(group, bob, "G229", now.Add(-time.Hour), account.MsgText)
	h.a.asked.Store(999) // an earlier link still waits to ask
	f.mu.Lock()
	f.failAfter, f.loggedIn = 3, false // the connection goes with the fourth request
	f.mu.Unlock()
	f.emit(&events.Connected{})
	eventually(t, func() bool { return len(f.asked()) == 4 && h.a.asked.Load() == 0 })
	if n := len(h.messages()); n != 151 {
		t.Errorf("%d messages before the cut-off", n)
	}
	f.mu.Lock()
	f.failAfter, f.loggedIn = 0, true
	f.mu.Unlock()
	f.emit(&events.Connected{})
	h.through()
	if n := len(h.messages()); n != 230 {
		t.Errorf("%d messages", n)
	}
	if got := about(f.asked()); !slices.Equal(got, []string{group.User + " G229", group.User + " G179", group.User + " G129",
		group.User + " G79", group.User + " G79", group.User + " G29", group.User + " G0"}) {
		t.Errorf("asked: %q", got)
	}
}

// A page that starts after the message asked about answers an earlier request.
func TestALatePageIsNotTakenForAnother(t *testing.T) {
	h := connected(t, func(d *Deps) { d.Limits.AskAnswer = 50 * time.Millisecond })
	at := time.Now()
	page := func(chat string, oldest time.Time) sentPage {
		return sentPage{chat: chat, oldest: types.MessageInfo{ID: "X", Timestamp: oldest}}
	}
	before := types.MessageInfo{ID: "ASKED", Timestamp: at}
	again := page("a", at) // what brought the message asked about
	again.oldest.ID = before.ID
	h.a.answered(page("a", at.Add(time.Second)))
	h.a.answered(page("b", at))
	h.a.answered(again)
	if got, ok := h.a.await("a", before); ok {
		t.Errorf("%+v", got)
	}
	h.a.answered(page("a", at.Add(time.Second)))
	h.a.answered(page("a", at.Add(-time.Second)))
	if got, ok := h.a.await("a", before); !ok || !got.oldest.Timestamp.Equal(at.Add(-time.Second)) {
		t.Errorf("%+v %v", got, ok)
	}
	h.a.answered(sentPage{chat: "a"}) // an empty one
	if _, ok := h.a.await("a", before); !ok {
		t.Error("an empty page is no answer")
	}
	for range 2 * cap(h.a.pages) { // nobody waits
		h.a.answered(page("a", at))
	}
}

// What is known of a chat's older messages holds for the window and the link it was learnt for: a longer window and a new
// link ask for the rest.
func TestWhatIsMissing(t *testing.T) {
	h := connected(t)
	now := time.Now()
	linked := now.Add(-time.Hour)
	h.a.mu.Lock()
	h.a.st.PairedAt = linked
	h.a.mu.Unlock()
	of := linked.UnixMilli()
	for name, tc := range map[string]struct {
		c       msgstore.Chat
		missing bool
		older   account.Older // after the asking
	}{
		"never asked":                 {msgstore.Chat{}, true, account.OlderOnPhone},
		"to the window":               {msgstore.Chat{Since: now.Add(-180 * day), Link: of}, false, account.OlderOnPhone},
		"to a shorter window":         {msgstore.Chat{Since: now.Add(-90 * day), Link: of}, true, account.OlderOnPhone},
		"to the chat's start":         {msgstore.Chat{Since: whole, Link: of}, false, account.OlderNone},
		"to its start, another link":  {msgstore.Chat{Since: whole, Link: of - 1}, true, account.OlderOnPhone},
		"silent once":                 {msgstore.Chat{Silent: 1, Link: of}, true, account.OlderOnPhone},
		"silent twice":                {msgstore.Chat{Silent: 2, Link: of}, false, account.OlderOnPhone},
		"silent twice, another link":  {msgstore.Chat{Silent: 2, Link: of - 1}, true, account.OlderOnPhone},
		"silent twice, no link noted": {msgstore.Chat{Silent: 2}, true, account.OlderOnPhone},
	} {
		if got := h.a.missing(tc.c); got != tc.missing {
			t.Errorf("%s: missing %v", name, got)
		}
		eventually(t, func() bool { return h.a.asked.Load() == int64(h.a.gen) })
		h.a.asking.Store(0)
		if got := h.a.olderOf(tc.c, true); got != tc.older {
			t.Errorf("%s: %q, want %q", name, got, tc.older)
		}
		h.a.asking.Store(1)
		want := tc.older
		if tc.missing {
			want = account.OlderComing
		}
		if got := h.a.olderOf(tc.c, true); got != want {
			t.Errorf("%s, asking: %q, want %q", name, got, want)
		}
		if got := h.a.olderOf(tc.c, false); got == account.OlderComing {
			t.Errorf("%s: nothing stored, and it is said to come", name)
		}
	}
}

// A phone that was away answers every request it was sent, the same one twice too. The second answer ends nothing.
func TestAnswersThatComeTwice(t *testing.T) {
	h := newHarness(t, true, askFast, func(d *Deps) { d.Limits.AskPace = 20 * time.Millisecond })
	phone := h.withPhone()
	phone.twice = 8 * time.Millisecond // while the next request waits for its turn
	last := time.Now().Add(-100 * day).Truncate(time.Second)
	phone.chats[alice] = run(alice, "", "A", 170, last, time.Minute)
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: last})
	h.stored(alice, alice, "A169", last, account.MsgText)
	h.fake().online()
	h.through()
	if n := len(h.messages()); n != 170 {
		t.Errorf("%d messages; asked %q", n, about(h.fake().asked()))
	}
}

// An empty page about a message the phone does not have says nothing about the chat.
func TestAnEmptyAnswerAboutTheNewest(t *testing.T) {
	h := newHarness(t, true, askFast)
	phone := h.withPhone()
	phone.blank = true
	now := time.Now().Truncate(time.Second)
	last := now.Add(-100 * day)
	phone.chats[alice] = append(run(alice, "", "A", 20, last.Add(-time.Hour), time.Minute), webMsg(alice, "LOST", false, last, "", invite()))
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: last})
	h.stored(alice, alice, "LOST", last, account.MsgOther)
	phone.chats[group] = run(group, bob.String(), "G", 1, now, time.Minute)
	h.chat(msgstore.Chat{JID: group.String(), HasHistory: true, LastAt: now})
	h.stored(group, bob, "G0", now, account.MsgText)
	empty := make([]types.JID, 5) // nothing is stored of them
	for i := range empty {
		empty[i] = types.NewJID("44770090040"+strconv.Itoa(i), types.DefaultUserServer)
		phone.chats[empty[i]] = run(empty[i], "", "E", 2, last, time.Minute)
		h.chat(msgstore.Chat{JID: empty[i].String()})
	}
	h.fake().online()
	h.complete(alice, group)
	eventually(t, func() bool { return h.a.deaf.Load() == newestSilent })
	if n := len(h.messages()); n != 22 {
		t.Errorf("%d messages; asked %q", n, about(h.fake().asked()))
	}
	for _, j := range empty {
		if c := h.chats()[j.String()]; !c.Since.IsZero() || c.Silent != 0 {
			t.Errorf("%+v", c)
		}
	}
}

// An edit that comes as a message of its own counts in a page too, whatever page its message comes with.
func TestEditsInPages(t *testing.T) {
	h := newHarness(t, true, askFast)
	phone := h.withPhone()
	last := time.Now().Add(-100 * day).Truncate(time.Second)
	edit := func(id, to string, at time.Time) *waHistorySync.HistorySyncMsg {
		return webMsg(alice, "E-"+id, false, at, "", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: &waCommon.MessageKey{ID: proto.String(id)}, EditedMessage: text(to)}})
	}
	msgs := run(alice, "", "A", 60, last.Add(-time.Hour), time.Minute)
	msgs = append(msgs, edit("A58", "same page", last.Add(-2*time.Minute)), edit("A0", "earlier page", last.Add(-time.Minute)))
	phone.chats[alice] = append(msgs, webMsg(alice, "LAST", false, last, "", text("hi")))
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: last})
	h.stored(alice, alice, "LAST", last, account.MsgText)
	h.fake().online()
	h.through()
	for id, want := range map[string]string{"A58": "same page", "A0": "earlier page", "A57": "phone A57", "LAST": "as stored"} {
		if r, err := h.ms.GetMessage(context.Background(), alice.String(), id); err != nil || r.Msg.Text != want {
			t.Errorf("%s: %q %v, want %q", id, r.Msg.Text, err, want)
		}
	}
	if n := len(h.messages()); n != 61 {
		t.Errorf("%d messages", n)
	}
}

// A contact that only old messages name is named by them; and a chat kept under a hidden id whose number is known by now
// is not asked about: its messages would go to another chat.
func TestNamesAndHiddenIDsInPages(t *testing.T) {
	h := newHarness(t, true, askFast)
	f := h.fake()
	f.mu.Lock()
	f.lids[lidOfBob] = bob
	f.mu.Unlock()
	phone := h.withPhone()
	last := time.Now().Add(-100 * day).Truncate(time.Second)
	phone.chats[alice] = run(alice, "", "A", 3, last.Add(-time.Hour), time.Minute)
	for _, m := range phone.chats[alice] {
		m.Message.PushName = proto.String("Alice of then")
	}
	phone.chats[alice] = append(phone.chats[alice], webMsg(alice, "MINE", true, last, "", text("hi")))
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: last})
	h.stored(alice, ownPN, "MINE", last, account.MsgText)
	phone.chats[lidOfBob] = run(lidOfBob, "", "B", 5, last, time.Minute)
	h.chat(msgstore.Chat{JID: lidOfBob.String(), HasHistory: true, LastAt: last})
	h.stored(lidOfBob, lidOfBob, "B4", last, account.MsgText)
	f.online()
	h.through()
	if c := h.chats()[alice.String()]; c.PushName != "Alice of then" {
		t.Errorf("%+v", c)
	}
	if cs := h.chats(); len(cs) != 2 || cs[lidOfBob.String()].Silent != 0 {
		t.Errorf("%+v", cs)
	}
	for _, x := range f.asked() {
		if x.chat == lidOfBob || x.chat == bob {
			t.Errorf("asked about the hidden one: %+v", x)
		}
	}
}

// A request that fails on a connection that stays up is made again later, and no more than AskBurst are made in a while,
// over all connections.
func TestAskingGoesOnByItself(t *testing.T) {
	h := newHarness(t, true, askFast, func(d *Deps) { d.Limits.AskLater = 30 * time.Millisecond })
	f := h.fake()
	phone := h.withPhone()
	last := time.Now().Add(-100 * day).Truncate(time.Second)
	phone.chats[alice] = run(alice, "", "A", 70, last, time.Minute)
	h.chat(msgstore.Chat{JID: alice.String(), HasHistory: true, LastAt: last})
	h.stored(alice, alice, "A69", last, account.MsgText)
	f.mu.Lock()
	f.askErr = errBoom
	f.mu.Unlock()
	f.online()
	eventually(t, func() bool { return len(f.asked()) >= 2 })
	if c, _ := h.a.Chat(context.Background(), alice.String()); c.Older != account.OlderComing {
		t.Errorf("%q", c.Older)
	}
	f.mu.Lock()
	f.askErr = nil
	f.mu.Unlock()
	h.through() // without another connection
	if n := len(h.messages()); n != 70 {
		t.Errorf("%d messages", n)
	}

	h.a.lim.AskBurst, h.a.lim.AskLater = 3, time.Hour
	h.a.mu.Lock()
	h.a.burstAt, h.a.burst = time.Time{}, 0
	h.a.mu.Unlock()
	for i := range 5 {
		if got := h.a.mayAsk(); got != (i < 3) {
			t.Errorf("request %d: %v", i, got)
		}
	}
}

// A phone that is away is left alone for longer and longer, one that answers is not.
func TestNextWait(t *testing.T) {
	h := connected(t)
	var got []time.Duration
	wait := h.a.lim.AskLater
	for _, away := range []bool{true, true, true, true, false, true} {
		wait = h.a.nextWait(wait, away)
		got = append(got, wait/h.a.lim.AskLater)
	}
	if !slices.Equal(got, []time.Duration{2, 4, 4, 4, 1, 2}) {
		t.Errorf("%v", got)
	}
}

// A person is asked about under the address the phone knows: the other one is tried until an answer came, and only then
// not any more.
func TestTheAddressThePhoneKnows(t *testing.T) {
	h := newHarness(t, true, askFast, quietFor(400*time.Millisecond))
	f := h.fake()
	f.mu.Lock()
	f.lids[lidOfAlice], f.lids[lidOfBob] = alice, bob
	f.mu.Unlock()
	phone := h.withPhone()
	last := time.Now().Add(-100 * day).Truncate(time.Second)
	for i, j := range []types.JID{alice, bob} {
		id := []string{"A", "B"}[i]
		phone.chats[j] = run(j, "", id, 60, last, time.Minute) // by number, not by the hidden id that is tried first
		h.chat(msgstore.Chat{JID: j.String(), HasHistory: true, LastAt: last.Add(-time.Duration(i) * time.Second)})
		h.stored(j, j, id+"59", last, account.MsgText)
	}
	f.online()
	h.through()
	if got := about(f.asked()); !slices.Equal(got, []string{lidOfAlice.User + " A59", alice.User + " A59", bob.User + " B59",
		alice.User + " A9", bob.User + " B9", alice.User + " A0", bob.User + " B0"}) {
		t.Errorf("asked: %q", got)
	}
}

// Once nothing more is asked for, a chat that began since is not said to have messages on their way. A phone that was away
// for all goes is asked again with the next connection, and after signing out nothing is.
func TestWhenAskingEnds(t *testing.T) {
	h := newHarness(t, true, askFast, func(d *Deps) { d.Limits.AskAnswer, d.Limits.AskLater = 2*time.Millisecond, time.Microsecond })
	f := h.fake()
	phone := h.withPhone()
	phone.away = true
	last := time.Now().Add(-100 * day).Truncate(time.Second)
	phone.chats[bob] = run(bob, "", "B", 60, last, time.Minute)
	h.chat(msgstore.Chat{JID: bob.String(), HasHistory: true, LastAt: last})
	h.stored(bob, bob, "B58", last.Add(-time.Minute), account.MsgText)
	h.stored(bob, bob, "B59", last, account.MsgText)
	f.online()
	eventually(t, func() bool { return h.a.asked.Load() == 0 && h.a.asking.Load() == 0 && len(f.asked()) >= olderGoes })
	if c := h.chats()[bob.String()]; c.Silent != 0 {
		t.Errorf("%+v", c)
	}
	phone.set(func() { phone.away = false })
	h.a.lim.AskAnswer = time.Second
	f.emit(&events.Connected{})
	h.through()
	eventually(t, func() bool { return h.a.asking.Load() == 0 })
	f.emit(evt(alice, alice, "NEW", false, time.Now(), text("hello")))
	if c, err := h.a.Chat(context.Background(), alice.String()); err != nil || c.Older != account.OlderOnPhone {
		t.Errorf("%+v %v", c, err)
	}

	h.a.lim.AskPace = 20 * time.Millisecond
	phone.chats[alice] = run(alice, "", "A", 500, time.Now().Add(-time.Hour), time.Minute)
	h.a.asked.Store(0)
	f.emit(&events.Connected{})
	eventually(t, func() bool { return len(h.messages()) > 100 })
	if err := h.a.Logout(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return h.a.asking.Load() == 0 })
	n := len(f.asked())
	time.Sleep(60 * time.Millisecond)
	if got := len(f.asked()); got != n {
		t.Errorf("%d requests after signing out", got-n)
	}
}

// What the phone says about the end of a chat is taken at its word.
func TestLastPage(t *testing.T) {
	for v, want := range map[waHistorySync.Conversation_EndOfHistoryTransferType]bool{
		waHistorySync.Conversation_COMPLETE_BUT_MORE_MESSAGES_REMAIN_ON_PRIMARY:                   false,
		waHistorySync.Conversation_COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY:                 true,
		waHistorySync.Conversation_COMPLETE_ON_DEMAND_SYNC_BUT_MORE_MSG_REMAIN_ON_PRIMARY:         false,
		waHistorySync.Conversation_COMPLETE_ON_DEMAND_SYNC_WITH_MORE_MSG_ON_PRIMARY_BUT_NO_ACCESS: true,
	} {
		if got := lastPage(&waHistorySync.Conversation{EndOfHistoryTransferType: v.Enum()}); got != want {
			t.Errorf("%s: %v", v, got)
		}
	}
	if lastPage(&waHistorySync.Conversation{}) {
		t.Error("nothing said is an end")
	}
}

// originalOf is a picture that says its HD copy follows, as an iPhone sends it.
func originalOf(path string) *waE2E.Message {
	p := picture(path)
	p.ContextInfo = &waE2E.ContextInfo{PairedMediaType: waE2E.ContextInfo_SD_IMAGE_PARENT.Enum()}
	return &waE2E.Message{ImageMessage: p}
}

// A page that ends amid a run of pictures and their HD copies brings copies without their pictures; these come with the
// next page and take the copies' places.
func TestPagesThatCutARunOfPictures(t *testing.T) {
	for name, original := range map[string]func(string) *waE2E.Message{"marked": originalOf, "not marked": photo} {
		t.Run(name, func(t *testing.T) { cutRun(t, original) })
	}
}

func cutRun(t *testing.T, original func(path string) *waE2E.Message) {
	t.Helper()
	h := newHarness(t, true, askFast)
	phone := h.withPhone()
	last := time.Now().Add(-100 * day).Truncate(time.Second)
	at := func(s int) time.Time { return last.Add(time.Duration(s-1000) * time.Second) }
	msgs := run(group, alice.String(), "T", 10, at(0), time.Second)
	for i := range 25 {
		msgs = append(msgs, webMsg(group, "P"+strconv.Itoa(i), false, at(10+i/6), alice.String(), original("/v/"+strconv.Itoa(i))))
	}
	for i := range 25 {
		msgs = append(msgs, webMsg(group, "H"+strconv.Itoa(i), false, at(14+i/6), alice.String(), twinOf("/v/hd"+strconv.Itoa(i), "")))
	}
	msgs = append(msgs, webMsg(group, "BOB", false, at(20), bob.String(), twinOf("/v/b", ""))) // a copy whose picture is gone
	msgs = append(msgs, run(group, alice.String(), "U", 36, at(900), time.Second)...)
	phone.chats[group] = append(msgs, webMsg(group, "LAST", false, last, bob.String(), text("hi")))
	h.chat(msgstore.Chat{JID: group.String(), HasHistory: true, LastAt: last})
	h.stored(group, bob, "LAST", last, account.MsgText)
	h.fake().online()
	h.through()
	got := h.shownIn(group)
	want := []string{"BOB", "LAST"}
	for prefix, n := range map[string]int{"T": 10, "P": 25, "U": 36} {
		for i := range n {
			want = append(want, prefix+strconv.Itoa(i))
		}
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("shown: %q", got)
	}
	if asked := about(h.fake().asked()); !slices.Equal(asked, []string{
		group.User + " LAST", group.User + " H12", group.User + " T0"}) { // 13 copies came before their pictures
		t.Errorf("asked: %q", asked)
	}
	if ms, _ := h.a.Search(context.Background(), account.SearchQuery{Text: "phone t", Limit: 100}); len(ms) != 10 {
		t.Errorf("%d texts are found", len(ms))
	}
}

// What goes for a picture that comes late: its own copies, named or not, one of a kind, and a lost message right after
// it when it says that a copy follows; nothing else.
func TestClaim(t *testing.T) {
	at := time.Now().Add(-time.Hour).Truncate(time.Second)
	twin := func(h *harness, id string, by types.JID, s int, kind account.MessageKind, of string) {
		h.stored(group, by, id, at.Add(time.Duration(s)*time.Second), kind)
		h.a.updateMessage(group.String(), id, func(r *msgstore.Record) bool { r.Twin = of; return true })
	}
	for name, tc := range map[string]struct {
		paired bool
		before func(h *harness)
		want   []string
	}{
		"its copy": {true, func(h *harness) { twin(h, "H", bob, 2, account.MsgImage, "?HD_IMAGE_CHILD") }, []string{"P"}},
		"a copy the pages brought": {false, func(h *harness) {
			twin(h, "H", bob, 2, account.MsgImage, "?HD_IMAGE_CHILD")
			h.a.paged[ikey(group.String(), "H")] = true
		}, []string{"P"}},
		"a copy seen before, and the picture says nothing": {false, func(h *harness) { twin(h, "H", bob, 2, account.MsgImage, "?HD_IMAGE_CHILD") },
			[]string{"P", "H"}},
		"one of a kind": {true, func(h *harness) {
			twin(h, "H1", bob, 2, account.MsgImage, "?HD_IMAGE_CHILD")
			twin(h, "H2", bob, 3, account.MsgImage, "?HD_IMAGE_CHILD")
			twin(h, "V", bob, 4, account.MsgVideo, "?MOTION_PHOTO_CHILD")
		}, []string{"P", "H2"}},
		"of a version that noted no kind": {true, func(h *harness) {
			twin(h, "H1", bob, 2, account.MsgImage, "?")
			twin(h, "H2", bob, 3, account.MsgImage, "?")
		}, []string{"P", "H2"}},
		"named": {false, func(h *harness) {
			twin(h, "H1", bob, 2, account.MsgImage, "P")
			twin(h, "H2", bob, 3, account.MsgImage, "OTHER")
		}, []string{"P", "H2"}},
		"another sender's": {true, func(h *harness) { twin(h, "H", alice, 2, account.MsgImage, "?HD_IMAGE_CHILD") }, []string{"P", "H"}},
		"long after":       {true, func(h *harness) { twin(h, "H", bob, 602, account.MsgImage, "?HD_IMAGE_CHILD") }, []string{"P", "H"}},
		"from before":      {true, func(h *harness) { twin(h, "H", bob, -2, account.MsgImage, "?HD_IMAGE_CHILD") }, []string{"H", "P"}},
		"a picture":        {true, func(h *harness) { h.stored(group, bob, "Q", at.Add(time.Second), account.MsgImage) }, []string{"P", "Q"}},
		"lost, right after": {true, func(h *harness) { h.stored(group, bob, "L", at.Add(time.Second), account.MsgOther) },
			[]string{"P"}},
		"lost, but none follows": {false, func(h *harness) { h.stored(group, bob, "L", at.Add(time.Second), account.MsgOther) },
			[]string{"P", "L"}},
		"lost, after another": {true, func(h *harness) {
			h.stored(group, bob, "T", at.Add(time.Second), account.MsgText)
			h.stored(group, bob, "L", at.Add(2*time.Second), account.MsgOther)
		}, []string{"P", "T", "L"}},
		"lost, another sender's": {true, func(h *harness) { h.stored(group, alice, "L", at.Add(time.Second), account.MsgOther) },
			[]string{"P", "L"}},
	} {
		t.Run(name, func(t *testing.T) {
			h := connected(t)
			h.chat(msgstore.Chat{JID: group.String(), HasHistory: true, LastAt: at})
			tc.before(h)
			e := evt(group, bob, "P", false, at, photo("/v/p"))
			h.a.storeEvent(e, false)
			for range 2 { // again changes nothing
				h.a.claim(group.String(), original{info: e.Info, paired: tc.paired})
				if got := h.shownIn(group); !slices.Equal(got, tc.want) {
					t.Errorf("shown: %q, want %q", got, tc.want)
				}
			}
		})
	}
	for name, tc := range map[string]struct {
		m                *waE2E.Message
		is, twin, paired bool
	}{
		"picture": {photo("/v/p"), true, false, false}, "paired": {originalOf("/v/p"), true, false, true},
		"copy": {twinOf("/v/p", ""), true, true, false}, "text": {text("hi"), false, false, false}, "nothing": {nil, false, false, false},
	} {
		if is, twin, paired := isPicture(tc.m); is != tc.is || twin != tc.twin || paired != tc.paired {
			t.Errorf("%s: %v %v %v", name, is, twin, paired)
		}
	}
}
