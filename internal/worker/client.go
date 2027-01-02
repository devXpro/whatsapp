package worker

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Client is the part of whatsmeow the worker uses. The real one wraps *whatsmeow.Client; tests use a fake, so no
// test ever reaches a WhatsApp server.
//
// Methods the worker must never call do not exist here: SendPresence, SendChatPresence, SubscribePresence and
// SetForceActiveDeliveryReceipts (SEC1 §9). MarkRead is called only from Account.MarkRead.
type Client interface {
	// AddEventHandler registers the handler of every event.
	AddEventHandler(func(any))
	// Connect opens the websocket; ctx lives as long as the connection.
	Connect(ctx context.Context) error
	// Disconnect closes it without a reconnect.
	Disconnect()
	// ResetConnection drops the socket so that a Disconnected event follows (and our reconnect).
	ResetConnection()
	// IsLoggedIn tells whether the socket is up and authenticated.
	IsLoggedIn() bool
	// PairPhone asks for a phone-linking code for phone (digits only, international).
	PairPhone(ctx context.Context, phone string, push bool) (string, error)
	// GenerateMessageID makes a new message id.
	GenerateMessageID() types.MessageID
	// SendMessage sends msg to the chat with the given message id.
	SendMessage(ctx context.Context, to types.JID, msg *waE2E.Message, id types.MessageID) (whatsmeow.SendResponse, error)
	// MarkRead sends read receipts.
	MarkRead(ctx context.Context, ids []types.MessageID, ts time.Time, chat, sender types.JID) error
	// Logout unlinks the device.
	Logout(ctx context.Context) error
	// Upload encrypts and uploads an attachment (in memory, no temporary file).
	Upload(ctx context.Context, data []byte, mt whatsmeow.MediaType) (whatsmeow.UploadResponse, error)
	// Download fetches an attachment into f.
	Download(ctx context.Context, msg whatsmeow.DownloadableMessage, f whatsmeow.File) error
	// DeleteHistoryBlob removes a downloaded history blob from the server, as whatsmeow does after its own download.
	DeleteHistoryBlob(ctx context.Context, n *waE2E.HistorySyncNotification) error
	// StoreHistory keeps what whatsmeow's own history download would keep (message secrets, push names, LID
	// mappings, NCT salt, settings), for a blob the worker downloaded and decompressed itself. The worker hands a
	// blob over in parts: its header (no lists) first, then batches of LID mappings, of push names, or one
	// conversation with a batch of its kept messages.
	StoreHistory(ctx context.Context, hs *waHistorySync.HistorySync)
	// ParseWebMessage turns a history message into a message event.
	ParseWebMessage(chat types.JID, m *waWeb.WebMessageInfo) (*events.Message, error)
	// JoinedGroups lists the groups the person is a member of.
	JoinedGroups(ctx context.Context) ([]*types.GroupInfo, error)
	// Own answers the person's own phone JID and LID (empty when not paired).
	Own() (pn, lid types.JID)
	// Contact answers a contact's names from the device store.
	Contact(ctx context.Context, jid types.JID) (types.ContactInfo, bool)
	// ContactSaved keeps the names the person saved a contact with (empty: removed it) under the contact's other address
	// too: the library keeps them only under the one the phone named.
	ContactSaved(ctx context.Context, jid types.JID, first, full string)
	// PNForLID maps a LID to its phone JID when known.
	PNForLID(ctx context.Context, lid types.JID) (types.JID, bool)
	// LIDForPN maps a phone JID to its LID when known.
	LIDForPN(ctx context.Context, pn types.JID) (types.JID, bool)
	// RequestHistory asks the person's own phone for the count messages of a chat before the given one, or for the newest
	// ones when before has no id; initial picks the protocol's own mode for that. The answer, if any, is a history blob of
	// the type ON_DEMAND. Nobody but the phone sees it.
	RequestHistory(ctx context.Context, before *types.MessageInfo, count int, initial bool) error
	// RequestUpload asks the person's own phone to upload the file of a message again. The answer, if any, is an
	// events.MediaRetry. Nobody but the phone sees it.
	RequestUpload(ctx context.Context, m *types.MessageInfo, mediaKey []byte) error
	// UpdateVersion fetches the current WhatsApp Web version and announces it from the next connect.
	UpdateVersion(ctx context.Context) error
}

// ClientFactory makes the client of a device.
type ClientFactory func(dev *store.Device, log waLog.Logger) Client

// The linked-device label: "Chrome (Mac OS)" (PLAN Q5).
const (
	pairClientName = "Chrome (Mac OS)"
	osName         = "Mac OS"
)

var globalsOnce sync.Once

// setGlobals sets whatsmeow's per-process globals once (SEC1 §5): the OS name and platform the phone shows under
// Linked devices, and how far back the phone sends history. One worker process serves one person, so the globals
// are that person's.
func setGlobals(retention time.Duration) {
	globalsOnce.Do(func() {
		store.SetOSInfo(osName, [3]uint32{10, 15, 7})
		store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_CHROME.Enum()
		store.DeviceProps.RequireFullSync = proto.Bool(false)
		if days := int(retention / (24 * time.Hour)); days > 0 {
			store.DeviceProps.HistorySyncConfig.FullSyncDaysLimit = proto.Uint32(uint32(days)) //nolint:gosec // G115: days of a duration
		}
	})
}

// NewWhatsmeowClient is the real ClientFactory: a whatsmeow client with every HTTP and websocket path through
// netguard (SetProxy(nil) at client.go:391, then SetMediaHTTPClient/SetWebsocketHTTPClient/SetPreLoginHTTPClient at
// client.go:438-450), its own reconnect off (the worker reconnects with exponential backoff), the manual history
// download on (message.go:955: the worker downloads with caps), no plaintext buffers (message.go:581,
// retry.go:53) and no unified-session pings (connectionevents.go:206).
func NewWhatsmeowClient(bgCtx context.Context, httpClient *http.Client) ClientFactory {
	return func(dev *store.Device, log waLog.Logger) Client {
		cli := whatsmeow.NewClient(dev, log)
		cli.EnableAutoReconnect = false
		cli.InitialAutoReconnect = false
		cli.ManualHistorySyncDownload = true
		cli.EnableDecryptedEventBuffer = false
		cli.UseRetryMessageStore = false
		cli.UnifiedSessionInterval = 0
		cli.SendReportingTokens = false
		cli.AutomaticMessageRerequestFromPhone = false
		cli.QRClientType = whatsmeow.PairClientChrome
		cli.BackgroundEventCtx = bgCtx
		cli.SetProxy(nil)
		cli.SetMediaHTTPClient(httpClient)
		cli.SetWebsocketHTTPClient(httpClient)
		cli.SetPreLoginHTTPClient(httpClient)
		return &waClient{cli: cli, http: httpClient}
	}
}

type waClient struct {
	cli  *whatsmeow.Client
	http *http.Client
}

func (c *waClient) AddEventHandler(h func(any)) { c.cli.AddEventHandler(h) }
func (c *waClient) Connect(ctx context.Context) error {
	return c.cli.ConnectContext(ctx)
}
func (c *waClient) Disconnect()      { c.cli.Disconnect() }
func (c *waClient) ResetConnection() { c.cli.ResetConnection() }
func (c *waClient) IsLoggedIn() bool { return c.cli.IsLoggedIn() }
func (c *waClient) PairPhone(ctx context.Context, phone string, push bool) (string, error) {
	return c.cli.PairPhone(ctx, phone, push, whatsmeow.PairClientChrome, pairClientName)
}
func (c *waClient) GenerateMessageID() types.MessageID { return c.cli.GenerateMessageID() }
func (c *waClient) SendMessage(ctx context.Context, to types.JID, msg *waE2E.Message, id types.MessageID) (whatsmeow.SendResponse, error) {
	return c.cli.SendMessage(ctx, to, msg, whatsmeow.SendRequestExtra{ID: id})
}
func (c *waClient) MarkRead(ctx context.Context, ids []types.MessageID, ts time.Time, chat, sender types.JID) error {
	return c.cli.MarkRead(ctx, ids, ts, chat, sender)
}
func (c *waClient) Logout(ctx context.Context) error { return c.cli.Logout(ctx) }
func (c *waClient) Upload(ctx context.Context, data []byte, mt whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	return c.cli.Upload(ctx, data, mt)
}
func (c *waClient) Download(ctx context.Context, msg whatsmeow.DownloadableMessage, f whatsmeow.File) error {
	return c.cli.DownloadToFile(ctx, msg, f)
}
func (c *waClient) DeleteHistoryBlob(ctx context.Context, n *waE2E.HistorySyncNotification) error {
	return c.cli.DeleteMedia(ctx, whatsmeow.MediaHistory, n.GetDirectPath(), n.GetFileEncSHA256(), n.GetEncHandle())
}

// StoreHistory mirrors the storage step of whatsmeow's DownloadHistorySync (message.go:855-873) through the
// exported internals (internals.go:214-415, 826).
func (c *waClient) StoreHistory(ctx context.Context, hs *waHistorySync.HistorySync) {
	in := c.cli.DangerousInternals() //nolint:staticcheck // SA1019: the only way to keep what whatsmeow's own download keeps
	_ = in.StoreNCTSalt(ctx, hs.GetNctSalt())
	if len(hs.GetPhoneNumberToLidMappings()) > 0 {
		in.StoreHistoricalPNLIDMappings(ctx, hs.GetPhoneNumberToLidMappings())
	}
	if hs.GetSyncType() == waHistorySync.HistorySync_PUSH_NAME {
		if len(hs.GetPushnames()) > 0 {
			in.HandleHistoricalPushNames(ctx, hs.GetPushnames())
		}
	} else if len(hs.GetConversations()) > 0 {
		in.StoreHistoricalMessageSecrets(ctx, hs.GetConversations())
	}
	if hs.GlobalSettings != nil {
		in.StoreGlobalSettings(ctx, hs.GlobalSettings)
	}
	if hs.CompanionMetaNonce != nil {
		in.StoreCompanionMetaNonce(ctx, hs.GetCompanionMetaNonce())
	}
}
func (c *waClient) ParseWebMessage(chat types.JID, m *waWeb.WebMessageInfo) (*events.Message, error) {
	return c.cli.ParseWebMessage(chat, m)
}
func (c *waClient) JoinedGroups(ctx context.Context) ([]*types.GroupInfo, error) {
	return c.cli.GetJoinedGroups(ctx)
}
func (c *waClient) Own() (types.JID, types.JID) {
	st := c.cli.Store
	if st == nil || st.ID == nil {
		return types.EmptyJID, types.EmptyJID
	}
	return st.ID.ToNonAD(), st.LID.ToNonAD()
}
func (c *waClient) Contact(ctx context.Context, jid types.JID) (types.ContactInfo, bool) {
	st := c.cli.Store
	if st == nil || st.Contacts == nil {
		return types.ContactInfo{}, false
	}
	ci, err := st.Contacts.GetContact(ctx, jid)
	if err != nil || !ci.Found {
		return types.ContactInfo{}, false
	}
	return ci, true
}
func (c *waClient) ContactSaved(ctx context.Context, jid types.JID, first, full string) {
	st := c.cli.Store
	if st == nil || st.Contacts == nil {
		return
	}
	if other, err := st.GetAltJID(ctx, jid); err == nil && !other.IsEmpty() {
		_ = st.Contacts.PutContactName(ctx, other, first, full) // in the library's order (appstate.go:309)
	}
}
func (c *waClient) PNForLID(ctx context.Context, lid types.JID) (types.JID, bool) {
	st := c.cli.Store
	if st == nil || st.LIDs == nil {
		return types.EmptyJID, false
	}
	pn, err := st.LIDs.GetPNForLID(ctx, lid)
	if err != nil || pn.IsEmpty() {
		return types.EmptyJID, false
	}
	return pn, true
}

func (c *waClient) LIDForPN(ctx context.Context, pn types.JID) (types.JID, bool) {
	st := c.cli.Store
	if st == nil || st.LIDs == nil {
		return types.EmptyJID, false
	}
	lid, err := st.LIDs.GetLIDForPN(ctx, pn)
	if err != nil || lid.IsEmpty() {
		return types.EmptyJID, false
	}
	return lid, true
}
func (c *waClient) RequestHistory(ctx context.Context, before *types.MessageInfo, count int, initial bool) error {
	_, err := c.cli.SendPeerMessage(ctx, c.historyRequest(before, count, initial))
	return err
}

// historyRequest is the library's request for the messages before one. Without one it has no anchor, as WhatsApp Web asks
// for a chat it holds nothing of (WAWebSendNonMessageDataRequest).
func (c *waClient) historyRequest(before *types.MessageInfo, count int, initial bool) *waE2E.Message {
	m := c.cli.BuildHistorySyncRequest(before, count)
	if before.ID == "" {
		r := m.GetProtocolMessage().GetPeerDataOperationRequestMessage().GetHistorySyncOnDemandRequest()
		r.OldestMsgID, r.OldestMsgFromMe, r.OldestMsgTimestampMS = nil, nil, nil
		r.SupportInlineResponse = proto.Bool(true)
		if initial {
			r.Mode = waE2E.PeerDataOperationRequestMessage_HistorySyncOnDemandRequest_INITIAL_REVERSE_HISTORY.Enum()
		}
	}
	return m
}
func (c *waClient) RequestUpload(ctx context.Context, m *types.MessageInfo, mediaKey []byte) error {
	return c.cli.SendMediaRetryReceipt(ctx, m, mediaKey)
}

// UpdateVersion asks web.whatsapp.com for the current version through the guarded client (update.go:32; never
// http.DefaultClient).
func (c *waClient) UpdateVersion(ctx context.Context) error {
	v, err := whatsmeow.GetLatestVersion(ctx, c.http)
	if err != nil || v == nil || v.IsZero() {
		return errors.New("worker: no newer WhatsApp Web version")
	}
	if !store.GetWAVersion().LessThan(*v) {
		return errors.New("worker: no newer WhatsApp Web version")
	}
	store.SetWAVersion(*v)
	return nil
}
