package worker

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// keepAliveLimit is the number of failed keepalives after which the socket is dropped and reconnected.
const keepAliveLimit = 3

// handle is the event handler of client generation gen. whatsmeow recovers panics of handlers itself
// (client.go:1034), but its log line would print the panic value; ours never does.
func (a *Account) handle(gen int, evt any) {
	defer a.recovered("event")
	a.mu.Lock()
	stale := gen != a.gen || a.closed
	a.mu.Unlock()
	if stale {
		return
	}
	switch e := evt.(type) {
	case *events.QR:
		a.onQR()
	case *events.PairSuccess:
		a.onPairSuccess(gen, e.ID)
	case *events.PairError:
		a.abortPairing(gen, "pair_failed")
	case *events.PairCodeRefresh:
		a.onPairCodeRefresh(gen, e.ForceManualRefresh)
	case *events.Connected:
		a.onConnected(gen)
	case *events.Disconnected:
		a.onDisconnected(gen)
	case *events.KeepAliveTimeout:
		if e.ErrorCount >= keepAliveLimit {
			a.mu.Lock()
			cli := a.cli
			a.mu.Unlock()
			if cli != nil {
				cli.ResetConnection()
			}
		}
	case *events.LoggedOut:
		a.onLoggedOut(gen, e.Reason)
	case *events.StreamReplaced:
		// Another session took the device over (a stolen session, or a second module instance): alert, do not fight
		// it. Only a Status call (the tab, a tool) after streamReplacedHold reconnects.
		a.mu.Lock()
		a.setStateLocked(account.StateError, "stream_replaced")
		a.mu.Unlock()
	case *events.TemporaryBan:
		a.onTemporaryBan(e)
	case *events.ClientOutdated:
		a.onClientOutdated(gen)
	case *events.ConnectFailure:
		a.mu.Lock()
		a.setStateLocked(account.StateConnecting, "connect_failure")
		a.mu.Unlock()
		a.reconnect()
	case *events.CATRefreshError:
		a.mu.Lock()
		a.setStateLocked(account.StateConnecting, "connect_failure")
		a.mu.Unlock()
		a.reconnect()
	case *events.NotifyAccountReachoutTimelock:
		a.mu.Lock()
		if e.IsActive {
			until := e.TimeEnforcementEnds.Time
			if until.IsZero() || until.Before(a.d.Now()) {
				until = a.d.Now().Add(24 * time.Hour)
			}
			a.reachoutUntil = until
		} else {
			a.reachoutUntil = time.Time{}
		}
		a.mu.Unlock()
	case *events.Message:
		a.onMessage(gen, e)
	case *events.Receipt:
		a.onReceipt(e)
	case *events.MediaRetry:
		select {
		case a.uploads <- e:
		default: // nobody waits for it
		}
	case *events.Contact:
		first, full := e.Action.GetFirstName(), e.Action.GetFullName() // empty when the contact was removed
		if cli := a.client(gen); cli != nil {
			cli.ContactSaved(a.ctx, e.JID.ToNonAD(), first, full)
		}
		a.updateChat(a.personRef(e.JID), func(c *msgstore.Chat) { c.ContactName = clip(firstNonEmpty(full, first)) })
	case *events.PushName:
		a.updateChat(a.personRef(e.JID), func(c *msgstore.Chat) { c.PushName = clip(e.NewPushName) })
	case *events.IdentityChange:
		at := e.Timestamp
		if at.IsZero() {
			at = a.d.Now()
		}
		a.updateChat(a.personRef(e.JID), func(c *msgstore.Chat) {
			if at.After(c.IdentityChanged) {
				c.IdentityChanged = at
			}
		})
	case *events.Mute:
		a.updateChat(a.chatRef(e.JID), func(c *msgstore.Chat) { c.Muted = e.Action.GetMuted() })
	case *events.Archive:
		a.updateChat(a.chatRef(e.JID), func(c *msgstore.Chat) { c.Archived = e.Action.GetArchived() })
	case *events.MarkChatAsRead:
		read := e.Action.GetRead()
		a.updateChat(a.chatRef(e.JID), func(c *msgstore.Chat) {
			if read {
				c.Unread = 0
			} else if c.Unread == 0 {
				c.Unread = 1
			}
		})
	case *events.JoinedGroup:
		a.groupEvents.Add(1)
		a.upsertGroup(e.JID, e.Name, true, a.adminsOf(&e.GroupInfo))
	case *events.GroupInfo:
		a.groupEvents.Add(1)
		a.onGroupInfo(e)
	}
}

func (a *Account) onConnected(gen int) {
	a.mu.Lock()
	if gen != a.gen {
		a.mu.Unlock()
		return
	}
	a.setStateLocked(account.StateConnected, "")
	a.attempt = 0
	a.outdatedTried = false
	cli := a.cli
	a.mu.Unlock()
	go a.refreshGroups(gen, cli)
	go a.askPhone(gen, cli)
}

func (a *Account) onDisconnected(gen int) {
	a.mu.Lock()
	if gen != a.gen {
		a.mu.Unlock()
		return
	}
	switch a.st.State {
	case account.StatePairing:
		a.mu.Unlock()
		a.abortPairing(gen, "pairing_closed")
		return
	case account.StateConnected, account.StateConnecting:
		a.setStateLocked(account.StateConnecting, "")
	}
	a.mu.Unlock()
	a.reconnect()
}

func (a *Account) onLoggedOut(gen int, reason events.ConnectFailureReason) {
	a.mu.Lock()
	if gen != a.gen {
		a.mu.Unlock()
		return
	}
	detail := "logged_out"
	switch reason {
	case events.ConnectFailureMainDeviceGone:
		detail = "logged_out_phone_gone"
	case events.ConnectFailureUnknownLogout:
		detail = "logged_out_unknown"
	}
	cli := a.detachLocked()
	a.setStateLocked(account.StateLoggedOut, detail)
	a.st.PairedAt = time.Time{}
	a.mu.Unlock()
	if cli != nil {
		cli.Disconnect()
	}
	if err := a.d.Messages.SetPairedAt(a.ctx, time.Time{}); err != nil {
		a.log.Warn("worker: clearing the pairing time failed")
	}
}

func (a *Account) onTemporaryBan(e *events.TemporaryBan) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.setStateLocked(account.StateBanned, "temporary_ban")
	retry := a.d.Retry
	if e.Expire > 0 {
		a.st.BanExpires = a.d.Now().Add(e.Expire)
		retry = e.Expire
	}
	a.retryAfterLocked(retry)
}

// onClientOutdated tries once to announce the current WhatsApp Web version and reconnect; a second refusal means
// the module needs an update.
func (a *Account) onClientOutdated(gen int) {
	a.mu.Lock()
	if gen != a.gen {
		a.mu.Unlock()
		return
	}
	if a.outdatedTried || a.cli == nil {
		a.setStateLocked(account.StateOutdated, "")
		a.mu.Unlock()
		return
	}
	a.outdatedTried = true
	a.setStateLocked(account.StateConnecting, "updating_version")
	cli := a.cli
	a.mu.Unlock()
	go func() {
		defer a.recovered("version")
		ctx, cancel := context.WithTimeout(a.ctx, 30*time.Second)
		defer cancel()
		if err := cli.UpdateVersion(ctx); err != nil {
			a.mu.Lock()
			if gen == a.gen {
				a.setStateLocked(account.StateOutdated, "")
			}
			a.mu.Unlock()
			return
		}
		a.mu.Lock()
		a.attempt = 0
		a.mu.Unlock()
		a.reconnect()
	}()
}

// client answers the current client when gen is still current.
func (a *Account) client(gen int) Client {
	a.mu.Lock()
	defer a.mu.Unlock()
	if gen != a.gen {
		return nil
	}
	return a.cli
}

func (a *Account) current() Client {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cli
}

func (a *Account) onMessage(gen int, e *events.Message) {
	if e.UnavailableRequestID != "" {
		a.fill(e) // a late answer to what 1.2.1 asked for by its id
		return
	}
	if n := e.Message.GetProtocolMessage().GetHistorySyncNotification(); n != nil {
		if !e.Info.IsFromMe {
			return // history comes only from the person's own phone (message.go:954)
		}
		cli := a.client(gen)
		if cli == nil {
			return
		}
		if n.GetSyncType() != waE2E.HistorySyncType_ON_DEMAND { // that is an answer to askPhone
			a.mu.Lock()
			a.syncingLocked()
			a.mu.Unlock()
		}
		select {
		case a.hist <- histJob{cli: cli, gen: gen, n: n}:
		default:
			a.log.Warn("worker: the history queue is full, a blob is dropped")
		}
		return
	}
	a.storeEvent(e, true)
}

// chatRef answers the stored ref of a chat JID: groups as they are, people by their phone JID when one is known;
// broadcasts, statuses, newsletters and bots answer "".
func (a *Account) chatRef(j types.JID) string {
	switch j.Server {
	case types.GroupServer:
		return okRef(j.ToNonAD().String())
	case types.DefaultUserServer, types.HiddenUserServer:
		return a.personRef(j)
	}
	return ""
}

// okRef answers ref when it is valid UTF-8, else "": a ref that a sealed JSON round trip would change could be listed
// but never read back (its lookup is of the original bytes). Real JIDs are ASCII; this is for hostile ones.
func okRef(ref string) string {
	if !utf8.ValidString(ref) {
		return ""
	}
	return ref
}

// personRef answers a person's ref: the phone JID, or the LID when no phone is known.
func (a *Account) personRef(j types.JID) string {
	j = j.ToNonAD()
	switch j.Server {
	case types.DefaultUserServer:
		return okRef(j.String())
	case types.HiddenUserServer:
		if cli := a.current(); cli != nil {
			if pn, ok := cli.PNForLID(a.ctx, j); ok {
				return okRef(pn.ToNonAD().String())
			}
		}
		return okRef(j.String())
	}
	return ""
}

// infoChat answers the chat ref of a message, preferring the phone JID a LID-addressed message carries.
func (a *Account) infoChat(info types.MessageSource) string {
	c := info.Chat.ToNonAD()
	if c.Server == types.HiddenUserServer {
		alt := info.SenderAlt
		if info.IsFromMe {
			alt = info.RecipientAlt
		}
		if alt.Server == types.DefaultUserServer {
			return okRef(alt.ToNonAD().String())
		}
	}
	return a.chatRef(c)
}

// sender answers a message sender's JID, by phone when known.
func (a *Account) sender(info types.MessageSource) types.JID {
	s := info.Sender.ToNonAD()
	if s.Server == types.HiddenUserServer {
		if info.SenderAlt.Server == types.DefaultUserServer {
			return info.SenderAlt.ToNonAD()
		}
		if cli := a.current(); cli != nil {
			if pn, ok := cli.PNForLID(a.ctx, s); ok {
				return pn.ToNonAD()
			}
		}
	}
	return s
}

// lidMark prefixes the LID of a person known by no number, in the place of the number ("lid:123…"): never a "+",
// so it cannot pass for one.
const lidMark = "lid:"

// phoneOf answers a person's number ("+44…"), or the LID marker of a person known only by a LID.
func phoneOf(j types.JID) string {
	switch {
	case j.User == "":
		return ""
	case j.Server == types.DefaultUserServer:
		return "+" + j.User
	case j.Server == types.HiddenUserServer:
		return lidMark + j.User
	}
	return ""
}

// displayName answers a sender's name: the saved contact name, else the name the sender chose (push or business
// name) marked with msgstore.PushMark, else the number.
func (a *Account) displayName(j types.JID, push string) string {
	if cli := a.current(); cli != nil {
		if ci, ok := cli.Contact(a.ctx, j); ok {
			if n := firstNonEmpty(ci.FullName, ci.FirstName); n != "" {
				return clip(n)
			}
			if n := firstNonEmpty(ci.PushName, ci.BusinessName); n != "" {
				return msgstore.PushMark + clip(n)
			}
		}
	}
	if push != "" && push != "-" {
		return msgstore.PushMark + clip(push)
	}
	return phoneOf(j)
}

func kindOf(ref string) account.ChatKind {
	if j, err := types.ParseJID(ref); err == nil && j.Server == types.GroupServer {
		return account.KindGroup
	}
	return account.KindPerson
}

// mediaRef is the ref of a message's attachment for Account.Media.
func mediaRef(chat, id string) string { return chat + "/" + id }

// storeEvent keeps a message event (live or from history).
func (a *Account) storeEvent(e *events.Message, live bool) {
	chat := a.infoChat(e.Info.MessageSource)
	if chat == "" || e.Info.ID == "" {
		return
	}
	cv := convertMessage(e.Message)
	if cv.twin != "" {
		a.writeMu.Lock()
		shown := a.shown(chat, cv, e)
		a.writeMu.Unlock()
		if shown {
			return
		}
	}
	switch cv.act {
	case actSkip, actHide:
		return
	case actRevoke:
		for _, id := range a.shownFor(chat, cv.target) {
			a.updateMessage(chat, id, func(r *msgstore.Record) bool {
				text := ""
				if !a.sentBy(*r, e.Info.MessageSource) {
					if !a.groupAdmin(chat, e.Info.MessageSource) {
						return false
					}
					text = deletedByAdmin
				}
				r.Msg.Deleted, r.Msg.Text, r.Msg.Media, r.Keys = true, text, nil, nil
				r.Msg.RawType, r.Raw = "", nil
				return true
			})
		}
		return
	case actEdit:
		a.updateMessage(chat, cv.target, func(r *msgstore.Record) bool {
			if !a.sentBy(*r, e.Info.MessageSource) || r.Msg.Deleted {
				return false
			}
			r.Msg.Text, r.Msg.Edited = cv.c.text, true
			return true
		})
		return
	}
	r := a.record(e, chat, cv)
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	// A message id is the sender's choice: another sender's message with the same id never replaces the stored one.
	if old, err := a.d.Messages.GetMessage(a.ctx, chat, r.Msg.ID); err == nil {
		if !a.sentBy(old, e.Info.MessageSource) {
			return
		}
	} else if !errors.Is(err, msgstore.ErrNotFound) {
		a.log.Warn("worker: reading a stored message failed")
		return
	}
	if err := a.d.Messages.PutMessage(a.ctx, r); err != nil {
		if !errors.Is(err, msgstore.ErrExpired) {
			a.log.Warn("worker: storing a message failed")
		}
		return
	}
	a.idx.put(r)
	c := a.loadChatLocked(chat)
	c.HasHistory = true
	if r.Msg.Time.After(c.LastAt) {
		c.LastAt = r.Msg.Time
	}
	if live {
		if r.Msg.FromMe {
			c.Unread = 0
		} else {
			c.Unread++
		}
	}
	if c.Kind == account.KindPerson && !r.Msg.FromMe && e.Info.PushName != "" && e.Info.PushName != "-" &&
		(live || c.PushName == "" || !r.Msg.Time.Before(c.LastAt)) { // an older message of the history has the name of then
		c.PushName = clip(e.Info.PushName)
	}
	a.putChatLocked(c)
}

const (
	twinWindow = 10 * time.Minute // how long before its twin an original is looked for: the HD copy takes its time to upload
	twinScan   = 200              // in at most so many messages
	maxPaged   = 10_000           // Account.paged
	unnamed    = "?"              // before its kind: msgstore.Record.Twin of a twin that does not name its original
)

// shown tells whether the picture or video that the twin e is another version of is stored: the message it names or,
// when it names none, one its sender sent shortly before. One such picture stands for one twin of a kind, which it
// remembers, so a twin whose own original is missing is not taken for another's. writeMu is held.
func (a *Account) shown(chat string, cv converted, e *events.Message) bool {
	original := func(r msgstore.Record) bool {
		return (r.Msg.Kind == account.MsgImage || r.Msg.Kind == account.MsgVideo) && r.Twin == "" &&
			r.Msg.ID != e.Info.ID && a.sentBy(r, e.Info.MessageSource)
	}
	if cv.target != "" {
		r, err := a.d.Messages.GetMessage(a.ctx, chat, cv.target)
		return err == nil && original(r)
	}
	rs, err := a.d.Messages.Messages(a.ctx, chat, e.Info.Timestamp.Add(time.Second), twinScan)
	if err != nil {
		return false
	}
	for _, r := range slices.Backward(rs) { // twins follow in the order of their originals
		by := r.Twins[cv.twin]
		if !original(r) || e.Info.Timestamp.Sub(r.Msg.Time) > twinWindow || (by != "" && by != e.Info.ID) ||
			(r.Msg.Kind == cv.c.kind && !alike(r.Msg.Media, cv.c.media)) {
			continue
		}
		if by == "" {
			if r.Twins == nil {
				r.Twins = map[string]string{}
			}
			r.Twins[cv.twin] = e.Info.ID
			if err := a.d.Messages.PutMessage(a.ctx, r); err != nil {
				return false
			}
		}
		return true
	}
	return false
}

// original is a picture or video that a page of older history brought.
type original struct {
	info   types.MessageInfo
	paired bool // it says that another version of it follows
}

// claim is shown the other way round, for an original that came after its twins: those shown in its place go, one of a
// kind. So does a lost message right after it when it says that a twin follows. A twin that does not name its original and
// was shown before the pages came goes only for an original that says so: its own may be gone from the phone.
func (a *Account) claim(chat string, o original) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	r, err := a.d.Messages.GetMessage(a.ctx, chat, o.info.ID)
	if err != nil || r.Twin != "" {
		return
	}
	rs, err := a.d.Messages.Messages(a.ctx, chat, r.Msg.Time.Add(twinWindow+time.Second), twinScan)
	if err != nil {
		return
	}
	var gone []msgstore.Record
	next := false                           // the message before this one is r
	for _, w := range slices.Backward(rs) { // twins follow in the order of their originals
		after := next
		next = w.Msg.ID == r.Msg.ID
		if next || w.Msg.Time.Before(r.Msg.Time) || !a.sentBy(w, o.info.MessageSource) {
			continue
		}
		kind, free := strings.CutPrefix(w.Twin, unnamed)
		switch {
		case lost(w):
			if !after || !o.paired || len(r.Twins) > 0 {
				continue
			}
		case !free:
			if w.Twin != r.Msg.ID { // it is no twin, or another's
				continue
			}
		case !o.paired && !a.paged[ikey(chat, w.Msg.ID)]:
			continue
		default:
			if kind == "" && len(r.Twins) == 0 { // of a version that did not note it
				kind = string(w.Msg.Kind)
			}
			if kind == "" || r.Twins[kind] != "" || (w.Msg.Kind == r.Msg.Kind && !alike(w.Msg.Media, r.Msg.Media)) {
				continue
			}
			if r.Twins == nil {
				r.Twins = map[string]string{}
			}
			r.Twins[kind] = w.Msg.ID
		}
		gone = append(gone, w)
	}
	if len(gone) == 0 || a.d.Messages.PutMessage(a.ctx, r) != nil {
		return
	}
	for _, w := range gone {
		if a.d.Messages.DeleteMessage(a.ctx, chat, w.Msg.ID) == nil {
			w.Msg.Deleted = true // for the search index
			a.idx.put(msgstore.Clean(w))
		}
	}
}

// alike tells whether two pictures may be versions of one: WhatsApp scales them and keeps their proportions. A size
// that is not known fits any.
func alike(x, y *account.MediaInfo) bool {
	if x == nil || y == nil || x.Width <= 0 || x.Height <= 0 || y.Width <= 0 || y.Height <= 0 {
		return true
	}
	p, q := float64(x.Width)/float64(x.Height), float64(y.Width)/float64(y.Height)
	return math.Abs(p-q) <= q/50
}

// shownFor answers the ids of the messages that show what the message id is: itself or, when it is not stored, the
// twins that are shown in its place.
func (a *Account) shownFor(chat, id string) []string {
	if _, err := a.d.Messages.GetMessage(a.ctx, chat, id); !errors.Is(err, msgstore.ErrNotFound) {
		return []string{id}
	}
	rs, err := a.d.Messages.Messages(a.ctx, chat, time.Time{}, twinScan)
	if err != nil {
		return nil
	}
	var ids []string
	for _, r := range rs {
		if r.Twin == id {
			ids = append(ids, r.Msg.ID)
		}
	}
	return ids
}

// record builds the stored record of a message.
func (a *Account) record(e *events.Message, chat string, cv converted) msgstore.Record {
	c := cv.c
	m := account.Message{ID: e.Info.ID, Chat: chat, Kind: c.kind, FromMe: e.Info.IsFromMe, Time: e.Info.Timestamp,
		Text: c.text, Edited: e.IsEdit}
	if m.Time.IsZero() {
		m.Time = a.d.Now()
	}
	if c.ci != nil {
		m.ReplyTo = short(c.ci.GetStanzaID(), maxStanza)
		m.Forwarded = c.ci.GetIsForwarded()
	}
	if c.media != nil {
		mi := *c.media
		mi.Ref = mediaRef(chat, m.ID)
		m.Media = &mi
	}
	r := msgstore.Record{Msg: m, Keys: c.keys}
	if cv.twin != "" {
		r.Twin = firstNonEmpty(cv.target, unnamed+cv.twin)
	}
	if m.Kind == account.MsgOther {
		r.Msg.RawType, r.Raw = rawOf(e)
	}
	if m.FromMe {
		r.Msg.Ack = "sent"
	} else {
		s := a.sender(e.Info.MessageSource)
		r.SenderJID = s.String()
		r.Msg.From = a.displayName(s, e.Info.PushName)
		r.Msg.FromPhone = phoneOf(s)
	}
	return msgstore.Clean(r)
}

// deletedByAdmin is the text of a group message a group admin deleted (not its sender).
const deletedByAdmin = "deleted by a group admin"

// senders answers every JID the sender of a message may be stored under: by phone when known, as it came, and its
// alternative address.
func (a *Account) senders(info types.MessageSource) []string {
	out := []string{a.sender(info).String(), info.Sender.ToNonAD().String()}
	if !info.SenderAlt.IsEmpty() {
		out = append(out, info.SenderAlt.ToNonAD().String())
	}
	return out
}

// sentBy tells whether the stored message r came from the sender of info: the person's own messages only from the
// person's own devices, anyone else's only from that same sender. An edit or a revoke applies only then.
func (a *Account) sentBy(r msgstore.Record, info types.MessageSource) bool {
	if info.IsFromMe || r.Msg.FromMe {
		return info.IsFromMe && r.Msg.FromMe
	}
	return r.SenderJID != "" && slices.Contains(a.senders(info), r.SenderJID)
}

// groupAdmin tells whether the sender of info is a current admin of the group chat. writeMu is held.
func (a *Account) groupAdmin(chat string, info types.MessageSource) bool {
	if kindOf(chat) != account.KindGroup {
		return false
	}
	c, err := a.d.Messages.GetChat(a.ctx, chat)
	if err != nil {
		return false
	}
	for _, s := range a.senders(info) {
		if slices.Contains(c.Admins, s) {
			return true
		}
	}
	return false
}

// updateMessage applies fn to a stored message, if it is stored, and keeps it when fn answers true.
func (a *Account) updateMessage(chat, id string, fn func(*msgstore.Record) bool) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	r, err := a.d.Messages.GetMessage(a.ctx, chat, id)
	if err != nil {
		return
	}
	if !fn(&r) {
		return
	}
	if err := a.d.Messages.PutMessage(a.ctx, r); err != nil {
		return
	}
	a.idx.put(msgstore.Clean(r))
}

// loadChatLocked answers the stored chat or a new one. writeMu is held.
func (a *Account) loadChatLocked(ref string) msgstore.Chat {
	c, err := a.d.Messages.GetChat(a.ctx, ref)
	if err != nil {
		c = msgstore.Chat{JID: ref, Kind: kindOf(ref)}
		if c.Kind == account.KindPerson {
			if j, err := types.ParseJID(ref); err == nil {
				c.Phone = phoneOf(j)
				if cli := a.current(); cli != nil {
					if ci, ok := cli.Contact(a.ctx, j); ok {
						c.ContactName = clip(firstNonEmpty(ci.FullName, ci.FirstName))
						c.PushName = clip(ci.PushName)
					}
				}
			}
		}
	}
	return c
}

func (a *Account) putChatLocked(c msgstore.Chat) {
	if err := a.d.Messages.PutChat(a.ctx, c); err != nil {
		a.log.Warn("worker: storing a chat failed")
	}
}

// updateChat applies fn to a stored chat; a chat that is not stored is left alone.
func (a *Account) updateChat(ref string, fn func(*msgstore.Chat)) {
	if ref == "" {
		return
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	c, err := a.d.Messages.GetChat(a.ctx, ref)
	if err != nil {
		return
	}
	fn(&c)
	a.putChatLocked(c)
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}

var ackRank = map[string]int{"": 0, "sent": 1, "delivered": 2, "read": 3, "played": 4}

func (a *Account) onReceipt(e *events.Receipt) {
	chat := a.infoChat(e.MessageSource)
	if chat == "" {
		return
	}
	if e.IsFromMe {
		// The person's own phone read the chat.
		if e.Type == types.ReceiptTypeRead || e.Type == types.ReceiptTypeReadSelf {
			a.updateChat(chat, func(c *msgstore.Chat) { c.Unread = 0 })
		}
		return
	}
	var ack string
	switch e.Type {
	case types.ReceiptTypeDelivered:
		ack = "delivered"
	case types.ReceiptTypeRead:
		ack = "read"
	case types.ReceiptTypePlayed:
		ack = "played"
	default:
		return
	}
	for _, id := range e.MessageIDs {
		a.updateMessage(chat, id, func(r *msgstore.Record) bool {
			if r.Msg.FromMe && ackRank[ack] > ackRank[r.Msg.Ack] {
				r.Msg.Ack = ack
				return true
			}
			return false
		})
	}
}

// isOwn tells whether j is the person.
func (a *Account) isOwn(j types.JID) bool {
	cli := a.current()
	if cli == nil {
		return false
	}
	pn, lid := cli.Own()
	j = j.ToNonAD()
	return (!pn.IsEmpty() && j.User == pn.User && j.Server == pn.Server) ||
		(!lid.IsEmpty() && j.User == lid.User && j.Server == lid.Server)
}

// upsertGroup stores a group the person is in; admins replace the stored ones unless nil.
func (a *Account) upsertGroup(j types.JID, name string, member bool, admins []string) {
	ref := a.chatRef(j)
	if ref == "" || kindOf(ref) != account.KindGroup {
		return
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	c := a.loadChatLocked(ref)
	if name != "" {
		c.GroupName = clip(name)
	}
	c.Member = member
	if admins != nil {
		c.Admins = admins
	}
	a.putChatLocked(c)
}

// maxAdmins bounds the admin JIDs kept of a group (a group has at most a few thousand members, three JIDs each).
const maxAdmins = 512

// adminsOf answers the JIDs (phone, LID and as listed) of a group's admins, never nil.
func (a *Account) adminsOf(g *types.GroupInfo) []string {
	out := []string{}
	for _, p := range g.Participants {
		if p.IsAdmin || p.IsSuperAdmin {
			out = a.addAdmin(out, p.JID, p.PhoneNumber, p.LID)
		}
	}
	return out
}

// addAdmin adds the JIDs of one admin to list, by phone too when a LID's number is known.
func (a *Account) addAdmin(list []string, js ...types.JID) []string {
	for _, j := range js {
		if j.IsEmpty() {
			continue
		}
		j = j.ToNonAD()
		forms := []types.JID{j}
		if j.Server == types.HiddenUserServer {
			if cli := a.current(); cli != nil {
				if pn, ok := cli.PNForLID(a.ctx, j); ok {
					forms = append(forms, pn.ToNonAD())
				}
			}
		}
		for _, f := range forms {
			if s := okRef(f.String()); s != "" && !slices.Contains(list, s) && len(list) < maxAdmins {
				list = append(list, s)
			}
		}
	}
	return list
}

func (a *Account) onGroupInfo(e *events.GroupInfo) {
	ref := a.chatRef(e.JID)
	if ref == "" {
		return
	}
	var member *bool
	for _, j := range e.Join {
		if a.isOwn(j) {
			t := true
			member = &t
		}
	}
	for _, j := range e.Leave {
		if a.isOwn(j) {
			f := false
			member = &f
		}
	}
	if e.Delete != nil {
		f := false
		member = &f
	}
	if member != nil && *member {
		name := ""
		if e.Name != nil {
			name = e.Name.Name
		}
		a.upsertGroup(e.JID, name, true, nil)
	}
	a.updateChat(ref, func(c *msgstore.Chat) {
		if e.Name != nil && e.Name.Name != "" {
			c.GroupName = clip(e.Name.Name)
		}
		if member != nil {
			c.Member = *member
		}
		gone := a.addAdmin(nil, append(slices.Clone(e.Demote), e.Leave...)...)
		c.Admins = slices.DeleteFunc(c.Admins, func(s string) bool { return slices.Contains(gone, s) })
		c.Admins = a.addAdmin(c.Admins, e.Promote...)
	})
}

// refreshGroups marks the groups the person is in now as members and every other stored group as not.
func (a *Account) refreshGroups(gen int, cli Client) {
	defer a.recovered("groups")
	if cli == nil {
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, time.Minute)
	defer cancel()
	seen := a.groupEvents.Load()
	gs, err := cli.JoinedGroups(ctx)
	if err != nil {
		a.log.Warn("worker: listing the joined groups failed")
		return
	}
	if a.client(gen) == nil {
		return
	}
	in := map[string]bool{}
	for _, g := range gs {
		if g == nil {
			continue
		}
		in[g.JID.ToNonAD().String()] = true
		a.upsertGroup(g.JID, g.Name, true, a.adminsOf(g))
	}
	if a.groupEvents.Load() != seen {
		return // a group event arrived meanwhile: the list may be older than it
	}
	chats, err := a.d.Messages.Chats(a.ctx)
	if err != nil {
		return
	}
	for _, c := range chats {
		if c.Kind == account.KindGroup && c.Member && !in[c.JID] {
			a.updateChat(c.JID, func(c *msgstore.Chat) { c.Member = false })
		}
	}
}
