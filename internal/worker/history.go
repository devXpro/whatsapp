package worker

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"io"
	"math"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// historyDownloadTimeout bounds the download of one history blob.
const historyDownloadTimeout = 5 * time.Minute

// historyLoop processes history notifications one at a time, off whatsmeow's event path.
func (a *Account) historyLoop() {
	for {
		select {
		case <-a.ctx.Done():
			return
		case j := <-a.hist:
			a.processHistory(j)
		}
	}
}

// errHistory is any reason a blob is dropped; the line logged never says more.
var errHistory = errors.New("worker: a history blob is dropped")

// processHistory downloads (at most HistoryCompressed), inflates (at most HistoryRaw) and applies one history blob
// itself, instead of whatsmeow's DownloadHistorySync, which reads both without a cap and parses the whole blob
// (message.go:840-853).
func (a *Account) processHistory(j histJob) {
	defer a.recovered("history")
	raw, err := a.fetchHistory(j)
	if err != nil {
		a.log.Warn("worker: a history blob is dropped")
		return
	}
	if a.client(j.gen) == nil {
		return
	}
	progress, err := a.applyHistory(j.cli, raw)
	if err != nil {
		a.log.Warn("worker: a history blob is dropped")
		return
	}
	if j.n.InitialHistBootstrapInlinePayload == nil {
		ctx, cancel := context.WithTimeout(a.ctx, time.Minute)
		if err := j.cli.DeleteHistoryBlob(ctx, j.n); err != nil {
			a.log.Warn("worker: deleting a history blob from the server failed")
		}
		cancel()
	}
	if j.n.GetSyncType() == waE2E.HistorySyncType_ON_DEMAND {
		return
	}
	a.mu.Lock()
	a.syncingLocked()
	if progress >= 100 {
		a.st.Syncing = false
	}
	a.mu.Unlock()
}

// fetchHistory answers the decompressed bytes of a history blob.
func (a *Account) fetchHistory(j histJob) ([]byte, error) {
	n := j.n
	var data []byte
	if inline := n.GetInitialHistBootstrapInlinePayload(); inline != nil {
		if int64(len(inline)) > a.lim.HistoryCompressed {
			return nil, errHistory
		}
		data = inline
	} else {
		if n.GetFileLength() > uint64(a.lim.HistoryCompressed) { //nolint:gosec // G115: a positive limit
			return nil, errHistory
		}
		// The encrypted file carries up to 16 bytes of padding and a 10-byte MAC beyond the plain length.
		f := newMemFileSized(a.lim.HistoryCompressed+64, int64(n.GetFileLength())+64) //nolint:gosec // G115: at most HistoryCompressed
		ctx, cancel := context.WithTimeout(a.ctx, historyDownloadTimeout)
		err := j.cli.Download(ctx, n, f)
		cancel()
		if err != nil || int64(len(f.Bytes())) > a.lim.HistoryCompressed {
			return nil, errHistory
		}
		data = f.Bytes()
	}
	raw, err := inflate(data, a.lim.HistoryRaw)
	if err != nil {
		return nil, errHistory
	}
	return raw, nil
}

// inflate decompresses zlib data, refusing more than maxBytes of output. It inflates twice, first only to count, so
// the output is allocated once at its exact size: the blob is held once, never in a buffer grown by doubling.
func inflate(data []byte, maxBytes int64) ([]byte, error) {
	zr, err := zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	size, err := io.Copy(io.Discard, io.LimitReader(zr, maxBytes+1))
	_ = zr.Close()
	switch {
	case err != nil:
		return nil, err
	case size > maxBytes:
		return nil, errCap
	}
	zr, err = zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer func() { _ = zr.Close() }()
	out := make([]byte, size)
	if _, err := io.ReadFull(zr, out); err != nil {
		return nil, err
	}
	return out, nil
}

// muted tells whether a mute end time (seconds or milliseconds since the epoch; all bits set for "forever") is in
// the future.
func muted(end uint64, now time.Time) bool {
	if end == 0 {
		return false
	}
	if end > math.MaxInt64/1000 {
		return true
	}
	t := time.Unix(int64(end), 0)
	if end > 1e11 {
		t = time.UnixMilli(int64(end))
	}
	return t.After(now)
}

// applyHistory streams a decompressed blob (see historywire.go): it hands whatsmeow what its own download keeps
// (StoreHistory: the header, then LID mappings, push names or each conversation with its kept messages, in parts)
// and keeps the conversations as chats with their newest HistoryPerChat messages inside the retention window. It
// answers the blob's progress, or errHistory when the blob is malformed (nothing is kept then).
func (a *Account) applyHistory(cli Client, raw []byte) (uint32, error) {
	head, err := historyHeader(raw)
	if err != nil {
		return 0, err
	}
	st := head.SyncType
	cli.StoreHistory(a.ctx, head)
	var maps []*waHistorySync.PhoneNumberToLIDMapping
	eachItem(raw, hsMappings, a.lim.HistoryNames, func() *waHistorySync.PhoneNumberToLIDMapping {
		return &waHistorySync.PhoneNumberToLIDMapping{}
	}, func(m *waHistorySync.PhoneNumberToLIDMapping) {
		if maps = append(maps, m); len(maps) == historyNameBatch {
			cli.StoreHistory(a.ctx, &waHistorySync.HistorySync{SyncType: st, PhoneNumberToLidMappings: maps})
			maps = nil
		}
	})
	if len(maps) > 0 {
		cli.StoreHistory(a.ctx, &waHistorySync.HistorySync{SyncType: st, PhoneNumberToLidMappings: maps})
	}
	if head.GetSyncType() == waHistorySync.HistorySync_PUSH_NAME {
		a.applyPushNames(cli, raw)
		return head.GetProgress(), nil
	}
	n := 0
	_ = eachField(raw, func(num protowire.Number, typ protowire.Type, _, conv []byte) bool {
		if num != hsConversations || typ != protowire.BytesType {
			return true
		}
		n++
		a.applyConversation(cli, st, conv)
		return n < a.lim.HistoryChats
	})
	return head.GetProgress(), nil
}

// applyPushNames keeps the push names of a PUSH_NAME blob (at most HistoryNames), for whatsmeow and as chat names.
func (a *Account) applyPushNames(cli Client, raw []byte) {
	st := waHistorySync.HistorySync_PUSH_NAME.Enum()
	var batch []*waHistorySync.Pushname
	flush := func() {
		if len(batch) > 0 {
			cli.StoreHistory(a.ctx, &waHistorySync.HistorySync{SyncType: st, Pushnames: batch})
			batch = nil
		}
	}
	eachItem(raw, hsPushnames, a.lim.HistoryNames, func() *waHistorySync.Pushname { return &waHistorySync.Pushname{} },
		func(p *waHistorySync.Pushname) {
			if j, err := types.ParseJID(p.GetID()); err == nil {
				name := clip(p.GetPushname())
				a.updateChat(a.personRef(j), func(c *msgstore.Chat) { c.PushName = name })
			}
			if batch = append(batch, p); len(batch) == historyNameBatch {
				flush()
			}
		})
	flush()
}

// applyConversation keeps one conversation of a blob (its bytes): its chat and its newest HistoryPerChat messages
// inside the retention window, decoded one at a time and handed to whatsmeow (their secrets) in batches. A
// conversation whose fields other than the messages are over historyItemCost, or that does not decode, is dropped.
// One the phone sent on demand (askPhone) adds the messages that are missing and fills the lost ones; the chat and the
// others stay as they are.
func (a *Account) applyConversation(cli Client, st *waHistorySync.HistorySync_HistorySyncType, raw []byte) {
	convDesc := (&waHistorySync.Conversation{}).ProtoReflect().Descriptor()
	if _, ok := decodedCost(convDesc, raw, convMessages, historyItemCost); !ok {
		return
	}
	conv := &waHistorySync.Conversation{}
	if proto.Unmarshal(withoutField(raw, convMessages), conv) != nil {
		return
	}
	secrets := func(c *waHistorySync.Conversation) {
		cli.StoreHistory(a.ctx, &waHistorySync.HistorySync{SyncType: st, Conversations: []*waHistorySync.Conversation{c}})
	}
	jid, err := types.ParseJID(conv.GetID())
	if err != nil {
		return
	}
	ref := a.chatRef(jid)
	if jid.Server == types.HiddenUserServer {
		if pn, err := types.ParseJID(conv.GetPnJID()); err == nil && pn.Server == types.DefaultUserServer {
			ref = okRef(pn.ToNonAD().String())
		}
	}
	if ref == "" {
		secrets(conv) // the privacy token, as whatsmeow keeps it; the messages of a chat we do not keep are not read
		return
	}
	now := a.d.Now()
	got := sentPage{chat: ref, end: lastPage(conv)}
	picked := pickMessages(raw, a.lim.HistoryPerChat, func(ts int64) bool {
		in := a.d.Retention <= 0 || now.Sub(time.Unix(ts, 0)) < a.d.Retention
		got.past = got.past || (!in && ts > 0)
		return in
	})
	onDemand := st != nil && *st == waHistorySync.HistorySync_ON_DEMAND
	stored := 0
	// Of a page on demand: the messages that were not stored before, and the pictures among them.
	fresh := map[string]bool{}
	var originals []original
	first := true
	var batch []*waWeb.WebMessageInfo
	var batchCost int64
	flush := func() {
		hms := make([]*waHistorySync.HistorySyncMsg, len(batch))
		for i, wm := range batch {
			hms[i] = &waHistorySync.HistorySyncMsg{Message: wm}
		}
		if first {
			conv.Messages, first = hms, false
			secrets(conv)
			conv.Messages = nil
		} else {
			secrets(&waHistorySync.Conversation{ID: conv.ID, Messages: hms})
		}
		for _, wm := range batch {
			ev, err := cli.ParseWebMessage(jid, wm)
			if err != nil || ev == nil {
				continue
			}
			if jid.Server == types.HiddenUserServer && ref != jid.String() {
				ev.Info.Chat, _ = types.ParseJID(ref)
			}
			if onDemand && !fresh[ev.Info.ID] { // one that is comes again as its edit
				if _, err := a.d.Messages.GetMessage(a.ctx, ref, ev.Info.ID); !errors.Is(err, msgstore.ErrNotFound) {
					a.fill(ev)
					continue
				}
				fresh[ev.Info.ID] = true
			}
			a.storeEvent(ev, false)
			stored++
			if !onDemand {
				continue
			}
			switch is, twin, paired := isPicture(ev.Message); {
			case is && !twin:
				originals = append(originals, original{info: ev.Info, paired: paired})
			case is && len(a.paged) < maxPaged:
				a.paged[ikey(ref, ev.Info.ID)] = true
			}
		}
		batch, batchCost = nil, 0
	}
	hmDesc := (&waHistorySync.HistorySyncMsg{}).ProtoReflect().Descriptor()
	for _, m := range picked {
		c, ok := decodedCost(hmDesc, m.b, 0, historyItemCost)
		if !ok {
			continue
		}
		hm := &waHistorySync.HistorySyncMsg{}
		if proto.Unmarshal(m.b, hm) != nil || hm.GetMessage() == nil {
			continue
		}
		if k := hm.GetMessage().GetKey(); got.oldest.ID == "" {
			got.oldest = types.MessageInfo{ID: k.GetID(), MessageSource: types.MessageSource{IsFromMe: k.GetFromMe()},
				Timestamp: time.Unix(m.ts, 0)}
		}
		if len(batch) > 0 && (len(batch) == historyBatch || batchCost+c > historyBatchCost) {
			flush()
		}
		batch, batchCost = append(batch, hm.GetMessage()), batchCost+c
	}
	if first || len(batch) > 0 {
		flush()
	}
	if onDemand {
		for _, o := range originals { // the page after this one has come before it, with the twins of some of its pictures
			a.claim(ref, o)
		}
		got.added = len(fresh)
		a.answered(got)
		return
	}
	a.keepChat(ref, conv, stored > 0, now)
}

// keepChat updates the chat of a history conversation: names, unread, archived, muted, and its last time when the
// blob brought messages.
func (a *Account) keepChat(ref string, conv *waHistorySync.Conversation, messages bool, now time.Time) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	c := a.loadChatLocked(ref)
	if c.Kind == account.KindGroup {
		if n := conv.GetName(); n != "" {
			c.GroupName = clip(n)
		}
	} else if c.PushName == "" {
		c.PushName = clip(firstNonEmpty(conv.GetDisplayName(), conv.GetName()))
	}
	c.Unread = int(min(conv.GetUnreadCount(), 1<<20))
	if conv.GetMarkedAsUnread() && c.Unread == 0 {
		c.Unread = 1
	}
	c.Archived = conv.GetArchived()
	c.Muted = muted(conv.GetMuteEndTime(), now)
	if messages {
		c.HasHistory = true
	}
	if ts := conv.GetConversationTimestamp(); ts > 0 && ts < math.MaxInt32 {
		if t := time.Unix(int64(ts), 0); t.After(c.LastAt) && messages {
			c.LastAt = t
		}
	}
	a.putChatLocked(c)
}
