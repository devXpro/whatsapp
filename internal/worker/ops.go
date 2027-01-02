package worker

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// Bounds of the read methods.
const (
	defaultMessages = 30
	maxMessages     = 1000
	defaultSearch   = 20
	maxSearch       = 200
	markReadScan    = 500 // newest messages looked at for unread ones
	logoutTimeout   = 10 * time.Second
)

func storeErr(err error) error {
	switch {
	case errors.Is(err, msgstore.ErrNotFound):
		return account.ErrNotFound
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	}
	return account.ErrUnavailable
}

// sendable is the recipient rule: a person chat with earlier messages (any message, the person's own included), or
// a group the person is a member of.
func sendable(c msgstore.Chat) bool {
	if c.Kind == account.KindGroup {
		return c.Member
	}
	return c.HasHistory
}

// newest answers a chat's newest stored message, nil when none is left: a chat whose messages all expired has no
// history any more, whatever its record says.
func (a *Account) newest(ctx context.Context, c *msgstore.Chat) *msgstore.Record {
	rs, err := a.d.Messages.Messages(ctx, c.JID, time.Time{}, 1)
	if err != nil || len(rs) == 0 {
		c.HasHistory = false
		return nil
	}
	return &rs[0]
}

// linked tells whether a number is linked now: after the phone unlinked the device the chats stay readable, but
// nothing is sendable until a new link of the same number (another number starts from an empty store).
func (a *Account) linked() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.st.State != account.StateLoggedOut
}

// toChat answers c, named already, with its newest message.
func (a *Account) toChat(ctx context.Context, p *people, c msgstore.Chat) account.Chat {
	var last *account.Message
	if r := a.newest(ctx, &c); r != nil {
		m := p.message(*r)
		last = &m
	}
	return account.Chat{Ref: c.JID, Kind: c.Kind, Name: c.Name(), Phone: c.Phone, Unread: c.Unread, LastAt: c.LastAt,
		Last: last, Member: c.Member, HasHistory: c.HasHistory, Sendable: sendable(c) && a.linked(), Muted: c.Muted,
		Archived: c.Archived, IdentityChanged: c.IdentityChanged, Older: a.olderOf(c, last != nil)}
}

// Chats implements account.Account.
func (a *Account) Chats(ctx context.Context, f account.ChatFilter) ([]account.Chat, error) {
	if err := a.readable(); err != nil {
		return nil, err
	}
	cs, err := a.d.Messages.Chats(ctx)
	if err != nil {
		return nil, storeErr(err)
	}
	name := strings.ToLower(strings.TrimSpace(f.Name))
	out := []account.Chat{}
	p := a.people()
	for _, c := range cs {
		if (f.UnreadOnly && c.Unread == 0) || (f.Kind != "" && c.Kind != f.Kind) {
			continue
		}
		c = p.chat(c)
		if name != "" && !strings.Contains(strings.ToLower(c.Name()), name) &&
			!strings.Contains(strings.ToLower(c.Phone), name) {
			continue
		}
		out = append(out, a.toChat(ctx, p, c))
		if f.Limit > 0 && len(out) >= f.Limit {
			break
		}
	}
	return out, nil
}

// Chat implements account.Account.
func (a *Account) Chat(ctx context.Context, ref string) (account.Chat, error) {
	if err := a.readable(); err != nil {
		return account.Chat{}, err
	}
	c, err := a.d.Messages.GetChat(ctx, ref)
	if err != nil {
		return account.Chat{}, storeErr(err)
	}
	p := a.people()
	return a.toChat(ctx, p, p.chat(c)), nil
}

// Messages implements account.Account. It never marks anything read.
func (a *Account) Messages(ctx context.Context, q account.MessagesQuery) ([]account.Message, error) {
	if err := a.readable(); err != nil {
		return nil, err
	}
	if _, err := a.d.Messages.GetChat(ctx, q.Chat); err != nil {
		return nil, storeErr(err)
	}
	limit := q.Limit
	if limit <= 0 {
		limit = defaultMessages
	}
	limit = min(limit, maxMessages)
	rs, err := a.d.Messages.Messages(ctx, q.Chat, q.Before, limit)
	if err != nil {
		return nil, storeErr(err)
	}
	out := make([]account.Message, 0, len(rs))
	p := a.people()
	for _, r := range rs {
		out = append(out, p.message(r))
	}
	return out, nil
}

// Search implements account.Account: a case-insensitive substring of the text or caption.
func (a *Account) Search(ctx context.Context, q account.SearchQuery) ([]account.Message, error) {
	if err := a.readable(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(q.Text) == "" {
		return []account.Message{}, nil
	}
	limit := q.Limit
	if limit <= 0 {
		limit = defaultSearch
	}
	limit = min(limit, maxSearch)
	es, err := a.idx.search(ctx, a.d.Messages, q.Text, q.Chat, limit)
	if err != nil {
		return nil, storeErr(err)
	}
	out := make([]account.Message, 0, len(es))
	p := a.people()
	for _, e := range es {
		r, err := a.d.Messages.GetMessage(ctx, e.chat, e.id)
		if err != nil {
			continue
		}
		out = append(out, p.message(r))
	}
	return out, nil
}

// storedMedia is a stored attachment as whatsmeow's DownloadableMessage.
type storedMedia struct{ k *msgstore.MediaKeys }

func (s storedMedia) GetDirectPath() string    { return s.k.DirectPath }
func (s storedMedia) GetMediaKey() []byte      { return s.k.MediaKey }
func (s storedMedia) GetFileSHA256() []byte    { return s.k.FileSHA256 }
func (s storedMedia) GetFileEncSHA256() []byte { return s.k.FileEncSHA256 }
func (s storedMedia) GetMediaType() whatsmeow.MediaType {
	switch s.k.Type {
	case "video":
		return whatsmeow.MediaVideo
	case "audio":
		return whatsmeow.MediaAudio
	case "document":
		return whatsmeow.MediaDocument
	}
	return whatsmeow.MediaImage
}

// mediaSlack is what the encrypted file carries beyond the plain bytes: CBC padding and the 10-byte MAC.
const mediaSlack = 32

// Media implements account.Account: the declared size is checked first, then the download itself is capped.
func (a *Account) Media(ctx context.Context, ref string, maxBytes int64) (account.Media, error) {
	r, err := a.mediaRecord(ctx, ref)
	if err != nil {
		return account.Media{}, err
	}
	return a.download(ctx, r, maxBytes)
}

// mediaRecord answers the stored message of a media ref ("<chat>/<message id>") that has a downloadable item.
func (a *Account) mediaRecord(ctx context.Context, ref string) (msgstore.Record, error) {
	i := strings.LastIndexByte(ref, '/')
	if i <= 0 || i == len(ref)-1 {
		return msgstore.Record{}, account.ErrNotFound
	}
	if err := a.readable(); err != nil {
		return msgstore.Record{}, err
	}
	r, err := a.d.Messages.GetMessage(ctx, ref[:i], ref[i+1:])
	if err != nil {
		return msgstore.Record{}, storeErr(err)
	}
	if r.Keys == nil || r.Msg.Deleted || r.Msg.Media == nil {
		return msgstore.Record{}, account.ErrNotFound
	}
	return r, nil
}

// expired tells whether err is the answer of WhatsApp's servers for a file they do not keep any more.
func expired(err error) bool {
	return errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410)
}

// reupload asks the person's phone to upload the file of r again and answers the keys with its new place, which is
// stored too. WhatsApp's servers keep a file for about two weeks, the phone as long as the person does. Without an
// answer in UploadWait, or with a refusal, it answers ErrGone. One request runs at a time.
func (a *Account) reupload(ctx context.Context, cli Client, r msgstore.Record) (*msgstore.MediaKeys, error) {
	select {
	case a.again <- struct{}{}:
		defer func() { <-a.again }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	for len(a.uploads) > 0 {
		<-a.uploads // a late answer to an earlier request names a place that may be gone again
	}
	left := 0
	for _, s := range a.sources(cli, r.Msg.Chat, r.SenderJID) {
		if err := cli.RequestUpload(ctx, &types.MessageInfo{ID: r.Msg.ID, MessageSource: s}, r.Keys.MediaKey); err != nil {
			return nil, account.ErrUnavailable
		}
		left++
	}
	wait := time.NewTimer(a.lim.UploadWait)
	defer wait.Stop()
	for left > 0 {
		select {
		case e := <-a.uploads:
			if e.MessageID != r.Msg.ID {
				continue // a late answer for another file
			}
			left--
			n, err := whatsmeow.DecryptMediaRetryNotification(e, r.Keys.MediaKey)
			if err != nil || n.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS || n.GetDirectPath() == "" {
				continue
			}
			k := *r.Keys
			k.DirectPath = n.GetDirectPath()
			a.updateMessage(r.Msg.Chat, r.Msg.ID, func(s *msgstore.Record) bool {
				if s.Keys == nil {
					return false // deleted meanwhile
				}
				s.Keys = &k
				return true
			})
			return &k, nil
		case <-wait.C:
			return nil, account.ErrGone
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, account.ErrGone
}

// download fetches a stored media item into memory, at most maxBytes: refused by its declared size first, then the
// download itself is capped. The buffer is sized by the declared length, so it does not grow by doubling. A file
// WhatsApp's servers do not keep any more is asked of the phone (reupload).
func (a *Account) download(ctx context.Context, r msgstore.Record, maxBytes int64) (account.Media, error) {
	if maxBytes <= 0 || r.Keys.FileLength > uint64(maxBytes) {
		return account.Media{}, account.ErrTooLarge
	}
	cli, err := a.needConnected()
	if err != nil {
		return account.Media{}, err
	}
	fetch := func() ([]byte, error) {
		f := newMemFileSized(maxBytes+mediaSlack, int64(r.Keys.FileLength)+mediaSlack) //nolint:gosec // G115: at most maxBytes
		err := cli.Download(ctx, storedMedia{r.Keys}, f)
		return f.Bytes(), err
	}
	data, err := fetch()
	if expired(err) {
		if r.Keys, err = a.reupload(ctx, cli, r); err != nil {
			return account.Media{}, err
		}
		data, err = fetch()
	}
	if err != nil {
		switch {
		case errors.Is(err, errCap):
			return account.Media{}, account.ErrTooLarge
		case expired(err):
			return account.Media{}, account.ErrGone
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return account.Media{}, err
		}
		return account.Media{}, account.ErrUnavailable
	}
	if int64(len(data)) > maxBytes {
		return account.Media{}, account.ErrTooLarge
	}
	return account.Media{Mime: r.Msg.Media.Mime, FileName: r.Msg.Media.FileName, Data: data}, nil
}

// rateLimitCodes are WhatsApp's send errors that mean "not now" (463: the reach-out time lock).
var rateLimitCodes = map[int]bool{429: true, 463: true}

// sendErr maps a send failure to an account error; the library's error text never travels on.
func sendErr(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, whatsmeow.ErrIQRateOverLimit):
		return account.ErrRateLimited
	case errors.Is(err, whatsmeow.ErrServerReturnedError):
		s := err.Error()
		if code, cerr := strconv.Atoi(s[strings.LastIndexByte(s, ' ')+1:]); cerr == nil && rateLimitCodes[code] {
			return account.ErrRateLimited
		}
	case errors.Is(err, whatsmeow.ErrNotLoggedIn):
		return account.ErrUnavailable
	}
	return account.ErrUnavailable
}

// Send implements account.Account. The recipient rule is checked again here; the same Key is sent once (a send
// interrupted before WhatsApp answered goes out again with the same message id, which WhatsApp deduplicates).
func (a *Account) Send(ctx context.Context, req account.SendRequest) (account.Sent, error) {
	cli, err := a.needConnected()
	if err != nil {
		return account.Sent{}, err
	}
	a.mu.Lock()
	locked := a.reachoutUntil.After(a.d.Now())
	a.mu.Unlock()
	if locked {
		return account.Sent{}, account.ErrRateLimited
	}
	if req.Key == "" || (req.Attach == nil && strings.TrimSpace(req.Text) == "") {
		return account.Sent{}, account.ErrNotAllowed
	}
	if len(req.Text) > maxTextBytes {
		return account.Sent{}, account.ErrTooLarge
	}
	if req.Attach != nil {
		if err := checkAttachment(req.Attach); err != nil {
			return account.Sent{}, err
		}
	}
	a.sendMu.Lock()
	defer a.sendMu.Unlock()

	var id types.MessageID
	prev, err := a.d.Messages.GetSent(ctx, req.Key)
	switch {
	case err == nil && prev.Chat != req.Chat:
		return account.Sent{}, account.ErrNotAllowed
	case err == nil && prev.Done:
		return account.Sent{ID: prev.ID, Time: prev.Time}, nil
	case err == nil:
		id = prev.ID
	case !errors.Is(err, msgstore.ErrNotFound):
		return account.Sent{}, storeErr(err)
	}
	c, err := a.d.Messages.GetChat(ctx, req.Chat)
	if err != nil {
		return account.Sent{}, storeErr(err)
	}
	a.newest(ctx, &c)
	if !sendable(c) {
		return account.Sent{}, account.ErrNotAllowed
	}
	to, err := types.ParseJID(c.JID)
	if err != nil {
		return account.Sent{}, account.ErrNotAllowed
	}
	var ci *waE2E.ContextInfo
	if req.ReplyTo != "" {
		q, err := a.d.Messages.GetMessage(ctx, c.JID, req.ReplyTo)
		if err != nil {
			return account.Sent{}, storeErr(err)
		}
		participant := q.SenderJID
		if q.Msg.FromMe {
			pn, _ := cli.Own()
			participant = pn.String()
		}
		ci = &waE2E.ContextInfo{StanzaID: proto.String(q.Msg.ID), Participant: proto.String(participant)}
		if q.Msg.Text != "" {
			ci.QuotedMessage = &waE2E.Message{Conversation: proto.String(q.Msg.Text)}
		}
	}
	rec := account.Message{Kind: account.MsgText, FromMe: true, Text: req.Text, ReplyTo: req.ReplyTo, Ack: "sent"}
	var keys *msgstore.MediaKeys
	var msg *waE2E.Message
	switch {
	case req.Attach != nil:
		m, err := a.prepareAttachment(ctx, cli, req.Attach)
		if err != nil {
			return account.Sent{}, err
		}
		msg = mediaMessage(m, req.Text, ci)
		rec.Kind = account.MsgDocument
		if m.kind == "image" {
			rec.Kind = account.MsgImage
		}
		k := m.keys
		keys = &k
		rec.Media = &account.MediaInfo{Mime: m.mime, Size: size(k.FileLength), FileName: m.fileName, Width: m.width,
			Height: m.height}
	case ci != nil:
		msg = &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(req.Text), ContextInfo: ci}}
	default:
		msg = &waE2E.Message{Conversation: proto.String(req.Text)}
	}
	if id == "" {
		id = cli.GenerateMessageID()
		if err := a.d.Messages.PutSent(ctx, req.Key, msgstore.Sent{ID: id, Chat: c.JID}); err != nil {
			return account.Sent{}, storeErr(err)
		}
	}
	resp, err := cli.SendMessage(ctx, to, msg, id)
	if err != nil {
		return account.Sent{}, sendErr(err)
	}
	at := resp.Timestamp
	if at.IsZero() {
		at = a.d.Now()
	}
	sctx := context.WithoutCancel(ctx)
	if err := a.d.Messages.PutSent(sctx, req.Key, msgstore.Sent{ID: id, Chat: c.JID, Time: at, Done: true}); err != nil {
		a.log.Warn("worker: storing a send receipt failed")
	}
	rec.ID, rec.Chat, rec.Time = id, c.JID, at
	if rec.Media != nil {
		rec.Media.Ref = mediaRef(c.JID, id)
	}
	r := msgstore.Record{Msg: rec, Keys: keys}
	a.writeMu.Lock()
	if err := a.d.Messages.PutMessage(sctx, r); err == nil {
		a.idx.put(r)
	}
	c2 := a.loadChatLocked(c.JID)
	c2.HasHistory, c2.Unread = true, 0
	if at.After(c2.LastAt) {
		c2.LastAt = at
	}
	a.putChatLocked(c2)
	a.writeMu.Unlock()
	return account.Sent{ID: id, Time: at}, nil
}

// MarkRead implements account.Account: read receipts for the chat's unread messages from others (the only
// place the worker sends them).
func (a *Account) MarkRead(ctx context.Context, ref string) error {
	cli, err := a.needConnected()
	if err != nil {
		return err
	}
	c, err := a.d.Messages.GetChat(ctx, ref)
	if err != nil {
		return storeErr(err)
	}
	if c.Unread == 0 {
		return nil
	}
	chat, err := types.ParseJID(c.JID)
	if err != nil {
		return account.ErrNotFound
	}
	rs, err := a.d.Messages.Messages(ctx, c.JID, time.Time{}, markReadScan)
	if err != nil {
		return storeErr(err)
	}
	bySender := map[string][]types.MessageID{}
	var order []string
	n := 0
	for _, r := range rs {
		if n >= c.Unread {
			break
		}
		if r.Msg.FromMe {
			continue
		}
		n++
		s := ""
		if c.Kind == account.KindGroup {
			s = r.SenderJID
		}
		if _, ok := bySender[s]; !ok {
			order = append(order, s)
		}
		bySender[s] = append(bySender[s], r.Msg.ID)
	}
	now := a.d.Now()
	for _, s := range order {
		sender := types.EmptyJID
		if s != "" {
			if sender, err = types.ParseJID(s); err != nil {
				continue
			}
		}
		if err := cli.MarkRead(ctx, bySender[s], now, chat, sender); err != nil {
			return sendErr(err)
		}
	}
	a.updateChat(c.JID, func(c *msgstore.Chat) { c.Unread = 0 })
	return nil
}

// Logout implements account.Account: unlink (bounded, best effort), then wipe the device store and the messages.
func (a *Account) Logout(ctx context.Context) error {
	a.mu.Lock()
	cli := a.detachLocked()
	a.closed = true
	a.stopTimersLocked()
	a.clearPairingLocked()
	a.mu.Unlock()
	if cli != nil {
		if cli.IsLoggedIn() {
			lctx, cancel := context.WithTimeout(ctx, logoutTimeout)
			if err := cli.Logout(lctx); err != nil {
				a.log.Warn("worker: unlinking the device failed, wiping anyway")
			}
			cancel()
		}
		cli.Disconnect()
	}
	wctx := context.WithoutCancel(ctx)
	errDev := a.d.Devices.WipeAll(wctx)
	errMsg := a.d.Messages.Wipe(wctx)
	a.idx.reset()
	a.mu.Lock()
	a.setStateLocked(account.StateNotPaired, "")
	a.st.PairedAt, a.st.Syncing = time.Time{}, false
	a.mu.Unlock()
	if errDev != nil || errMsg != nil {
		return account.ErrUnavailable
	}
	return nil
}
