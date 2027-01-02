// Package account is the frozen boundary between the module's main process (MCP tools, the hub's tab and setup,
// drafts, the send guard) and one person's WhatsApp, which lives in that person's own worker process.
//
// Everything here crosses a process boundary as JSON, so the types are plain data. The worker holds the person's
// keys, the whatsmeow client and the sealed message store; the main process never sees a WhatsApp key.
package account

import (
	"context"
	"errors"
	"time"
)

// Account is one person's WhatsApp. The real one is the person's worker behind IPC; tests use account/fake.
//
// Every method is safe for concurrent use. Methods that need a connection answer ErrNotPaired, ErrLoggedOut,
// ErrBanned or ErrOutdated when the account is in that state, and ErrUnavailable when the worker is down.
type Account interface {
	// Status is the account's state; it never fails on a running worker.
	Status(ctx context.Context) (Status, error)

	// StartPairing links a new device by phone code (whatsmeow PairPhone, client Chrome). phone is the person's
	// number in international form ("+447700900123"). The answer carries the 8-character code; Status.Pairing shows
	// it until it expires or the phone accepts it. On an already paired account it answers ErrAlreadyPaired.
	StartPairing(ctx context.Context, phone string) (Pairing, error)

	// Chats lists the chats, newest activity first.
	Chats(ctx context.Context, f ChatFilter) ([]Chat, error)

	// Chat answers one chat by its ref, or ErrNotFound.
	Chat(ctx context.Context, ref string) (Chat, error)

	// Messages answers a chat's stored messages, newest first. It never marks anything read.
	Messages(ctx context.Context, q MessagesQuery) ([]Message, error)

	// Search finds messages whose text or caption contains q.Text (case-insensitive), newest first.
	Search(ctx context.Context, q SearchQuery) ([]Message, error)

	// Media downloads one media item by its ref, refusing anything larger than maxBytes (ErrTooLarge). WhatsApp's servers
	// keep a file for about two weeks; an older one comes from the person's phone, or not at all (ErrGone).
	Media(ctx context.Context, ref string, maxBytes int64) (Media, error)

	// Preview answers an image media item decoded and re-encoded inside the worker, its longer side at most
	// maxSide pixels (JPEG). Untrusted images are never decoded in the main process. A file that is not an image,
	// or one refused by the decode caps, answers ErrNotAllowed or ErrTooLarge.
	Preview(ctx context.Context, ref string, maxSide int) (Media, error)

	// ProbeURL downloads an attachment link through the worker's network guard (public addresses only, at most
	// MaxAttachURL bytes) and answers what it holds, without keeping it. The draft shows this, and Send refuses the
	// link when the bytes at send time differ (Attachment.SHA256).
	ProbeURL(ctx context.Context, url string) (URLInfo, error)

	// Send sends a message (text and/or one attachment). The worker re-checks the recipient rule (Chat.Sendable) and refuses with
	// ErrNotAllowed; it never creates a new chat. Key is the draft id: the same Key sent twice is sent once and
	// answers the first result.
	Send(ctx context.Context, r SendRequest) (Sent, error)

	// MarkRead marks the chat's unread messages read (blue ticks for the senders).
	MarkRead(ctx context.Context, ref string) error

	// Logout unlinks the device from the person's WhatsApp (best effort, bounded by ctx) and wipes every key and
	// message of the person. The Account is unusable afterwards.
	Logout(ctx context.Context) error
}

// Manager hands out the Account of a person, starting the worker when needed.
type Manager interface {
	// Get answers the person's Account. A person with no data key yet gets one (a new, unpaired account).
	Get(ctx context.Context, acc, sub string) (Account, error)
	// Forget logs the person out (best effort), stops the worker and drops the person's data key and records.
	Forget(ctx context.Context, acc, sub string) error
	// Close stops every worker.
	Close(ctx context.Context) error
}

// State is where an account is.
type State string

// The states of an account.
const (
	StateNotPaired  State = "not_paired" // no linked device yet
	StatePairing    State = "pairing"    // a code is out, waiting for the phone
	StateConnecting State = "connecting" // paired, (re)connecting
	StateConnected  State = "connected"  // paired and online
	StateLoggedOut  State = "logged_out" // unlinked from the phone, or after 14 days without the phone: pair again
	StateBanned     State = "banned"     // WhatsApp's temporary ban; BanExpires says until when (zero: unknown)
	StateOutdated   State = "outdated"   // WhatsApp refuses this client version: the module needs an update
	StateError      State = "error"      // the worker keeps crashing; Detail says what, without personal data
)

// Status is an account's state.
type Status struct {
	State State `json:"state"`
	// Since is when the account entered State.
	Since time.Time `json:"since"`
	// PairedAt is when the device was linked (zero when not paired). The core holds sends for 24 h after it.
	PairedAt time.Time `json:"paired_at,omitzero"`
	// Syncing is true while the phone's history is still arriving.
	Syncing bool `json:"syncing,omitempty"`
	// Pairing is the pending code in StatePairing.
	Pairing *Pairing `json:"pairing,omitempty"`
	// BanExpires is the end of a temporary ban in StateBanned (zero: unknown).
	BanExpires time.Time `json:"ban_expires,omitzero"`
	// PhoneTail is the last 3 digits of the linked number once paired, for the tab.
	PhoneTail string `json:"phone_tail,omitempty"`
	// Detail is a short reason code for StateError or StateLoggedOut, never personal data.
	Detail string `json:"detail,omitempty"`
}

// Pairing is a pending phone-code link.
type Pairing struct {
	Code    string    `json:"code"` // "ABCD-EFGH", as the phone asks for it
	Expires time.Time `json:"expires"`
}

// ChatKind is the kind of a chat.
type ChatKind string

// The kinds of chats.
const (
	KindPerson ChatKind = "person"
	KindGroup  ChatKind = "group"
)

// Chat is one chat.
type Chat struct {
	// Ref is the chat's stable id for tools (the JID as a string, e.g. "447700900123@s.whatsapp.net" or
	// "120363000000000000@g.us").
	Ref  string   `json:"ref"`
	Kind ChatKind `json:"kind"`
	// Name is the contact's name as the person saved it, else the push name, else the number; a group's subject.
	Name string `json:"name"`
	// Phone is a person chat's number in international form when known.
	Phone string `json:"phone,omitempty"`
	// Unread is the number of unread messages as WhatsApp counts them.
	Unread int `json:"unread"`
	// Last is the newest stored message, if any.
	Last *Message `json:"last,omitempty"`
	// LastAt is the time of the newest activity.
	LastAt time.Time `json:"last_at,omitzero"`
	// Member is true for a group the person is a participant of now.
	Member bool `json:"member,omitempty"`
	// HasHistory is true when at least one message of the chat is stored or was synced.
	HasHistory bool `json:"has_history,omitempty"`
	// Sendable is the recipient rule: a person chat with history, or a group the person is a member of.
	Sendable bool `json:"sendable"`
	Muted    bool `json:"muted,omitempty"`
	Archived bool `json:"archived,omitempty"`
	// IdentityChanged is when the contact's security code last changed (zero: never seen); tools and drafts show it.
	IdentityChanged time.Time `json:"identity_changed,omitzero"`
	// Older tells where the messages before the oldest stored one are.
	Older Older `json:"older,omitempty"`
}

// Older is what is known of the messages of a chat before the oldest stored one.
type Older string

// The places of older messages.
const (
	OlderNone    Older = ""         // there are none
	OlderComing  Older = "coming"   // the phone is being asked for them
	OlderOnPhone Older = "on_phone" // only the phone may have them: past the retention window, or it did not send them
)

// ChatFilter narrows Chats.
type ChatFilter struct {
	UnreadOnly bool     `json:"unread_only,omitempty"`
	Kind       ChatKind `json:"kind,omitempty"` // "" for all
	Name       string   `json:"name,omitempty"` // case-insensitive substring of Name or Phone
	Limit      int      `json:"limit,omitempty"`
}

// MessageKind is the kind of a message.
type MessageKind string

// The kinds of messages.
const (
	MsgText     MessageKind = "text"
	MsgImage    MessageKind = "image"
	MsgVideo    MessageKind = "video"
	MsgAudio    MessageKind = "audio"
	MsgVoice    MessageKind = "voice"
	MsgDocument MessageKind = "document"
	MsgSticker  MessageKind = "sticker"
	MsgLocation MessageKind = "location"
	MsgContact  MessageKind = "contact"
	MsgPoll     MessageKind = "poll"
	MsgOther    MessageKind = "other" // anything else: RawType says what
)

// Message is one stored message.
type Message struct {
	ID   string      `json:"id"`
	Chat string      `json:"chat"` // the chat's Ref
	Kind MessageKind `json:"kind"`
	// From is the sender's display name (contact name, push name or number); empty when FromMe.
	From      string    `json:"from,omitempty"`
	FromPhone string    `json:"from_phone,omitempty"`
	FromMe    bool      `json:"from_me,omitempty"`
	Time      time.Time `json:"time"`
	// RawType names what a message of the kind MsgOther is: the fields it sets in WhatsApp's own format, nested. It never
	// holds anything the sender wrote.
	RawType string `json:"raw_type,omitempty"`
	// Text is the text, or a media item's caption.
	Text      string `json:"text,omitempty"`
	ReplyTo   string `json:"reply_to,omitempty"` // the id of the message it answers
	Forwarded bool   `json:"forwarded,omitempty"`
	Edited    bool   `json:"edited,omitempty"`
	Deleted   bool   `json:"deleted,omitempty"` // revoked by the sender; Text is empty
	// Media describes the attachment of a media kind.
	Media *MediaInfo `json:"media,omitempty"`
	// Ack is the delivery state of the person's own message: "sent", "delivered", "read" or "played".
	Ack string `json:"ack,omitempty"`
}

// MediaInfo describes an attachment.
type MediaInfo struct {
	Ref      string `json:"ref"` // for Account.Media
	Mime     string `json:"mime,omitempty"`
	Size     int64  `json:"size,omitempty"`
	FileName string `json:"file_name,omitempty"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
	Seconds  int    `json:"seconds,omitempty"`
}

// MessagesQuery selects a chat's messages.
type MessagesQuery struct {
	Chat   string    `json:"chat"`
	Limit  int       `json:"limit,omitempty"`
	Before time.Time `json:"before,omitzero"` // only messages older than this
}

// SearchQuery selects messages by text.
type SearchQuery struct {
	Text  string `json:"text"`
	Chat  string `json:"chat,omitempty"` // "" for all chats
	Limit int    `json:"limit,omitempty"`
}

// Media is a downloaded attachment.
type Media struct {
	Mime     string `json:"mime"`
	FileName string `json:"file_name,omitempty"`
	Data     []byte `json:"data"`
}

// SendRequest is a message to send: a text, an attachment with an optional caption (Text), or both.
type SendRequest struct {
	Key     string      `json:"key"` // the draft id
	Chat    string      `json:"chat"`
	Text    string      `json:"text,omitempty"`
	ReplyTo string      `json:"reply_to,omitempty"`
	Attach  *Attachment `json:"attach,omitempty"`
}

// AttachKind is how an attachment is sent.
type AttachKind string

// The kinds of attachments.
const (
	AttachImage    AttachKind = "image"    // shown inline (JPEG, PNG, WebP; WhatsApp recompresses)
	AttachDocument AttachKind = "document" // sent as a file, unchanged
)

// Attachment is the file of a SendRequest: exactly one source of Data, URL and MediaRef.
type Attachment struct {
	Kind     AttachKind `json:"kind"`
	FileName string     `json:"file_name,omitempty"`
	Mime     string     `json:"mime,omitempty"` // "" takes the type the bytes show
	// Data is the file itself (an inline file or a text the assistant wrote), at most MaxAttachInline bytes.
	Data []byte `json:"data,omitempty"`
	// URL is an http(s) link the worker downloads at send time through its network guard (public addresses only),
	// at most MaxAttachURL bytes. WhatsApp cannot fetch links itself.
	URL string `json:"url,omitempty"`
	// MediaRef sends a media item of a stored message again (a MediaInfo.Ref), as a new message without
	// "Forwarded".
	MediaRef string `json:"media_ref,omitempty"`
	// SHA256 (hex) pins the bytes of a URL attachment to what ProbeURL answered for the draft; required with URL.
	SHA256 string `json:"sha256,omitempty"`
}

// URLInfo is what an attachment link holds.
type URLInfo struct {
	Size   int64  `json:"size"`
	Mime   string `json:"mime"`   // sniffed from the bytes, never the server's word alone
	SHA256 string `json:"sha256"` // hex
	Image  bool   `json:"image,omitempty"`
}

// Attachment size limits. Inline data is bounded by the hub's 1 MiB MCP request (base64 grows it by a third).
const (
	MaxAttachInline = 700 << 10
	MaxAttachURL    = 32 << 20
)

// Sent is a sent message.
type Sent struct {
	ID   string    `json:"id"`
	Time time.Time `json:"time"`
}

// Error is an account error that keeps its code across the process boundary.
type Error struct {
	Code string `json:"code"`
}

func (e *Error) Error() string { return "whatsapp: " + e.Code }

// Is matches errors by code.
func (e *Error) Is(target error) bool {
	var t *Error
	return errors.As(target, &t) && t.Code == e.Code
}

// The account errors. Compare with errors.Is.
var (
	ErrNotPaired     error = &Error{Code: "not_paired"}
	ErrAlreadyPaired error = &Error{Code: "already_paired"}
	ErrLoggedOut     error = &Error{Code: "logged_out"}
	ErrBanned        error = &Error{Code: "banned"}
	ErrOutdated      error = &Error{Code: "outdated"}
	ErrNotFound      error = &Error{Code: "not_found"}
	ErrNotAllowed    error = &Error{Code: "not_allowed"}
	ErrTooLarge      error = &Error{Code: "too_large"}
	ErrInvalidPhone  error = &Error{Code: "invalid_phone"}
	ErrRateLimited   error = &Error{Code: "rate_limited"} // WhatsApp's own limit (e.g. 463 reachout timelock)
	ErrUnavailable   error = &Error{Code: "unavailable"}  // the worker is down or restarting
	ErrFull          error = &Error{Code: "full"}         // the hub runs as many workers as its admin allows
	ErrGone          error = &Error{Code: "gone"}         // neither WhatsApp's servers nor the phone gave the file
)
