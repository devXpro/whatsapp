package worker

import (
	"cmp"
	"fmt"
	"strings"
	"unicode/utf8"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// maxTextBytes caps a stored text or caption; a longer one is cut at a rune boundary.
const maxTextBytes = 64 << 10

// content is what a message shows, without who and when.
type content struct {
	kind  account.MessageKind
	text  string
	media *account.MediaInfo // without Ref
	keys  *msgstore.MediaKeys
	ci    *waE2E.ContextInfo
}

// action is what an incoming message does to the store.
type action int

const (
	actSkip   action = iota // nothing to keep (reactions, receipts of polls, key distribution...)
	actHide                 // the empty parent of an album: its pictures are messages of their own
	actStore                // a new message
	actRevoke               // the sender deleted the message target
	actEdit                 // the sender edited the message target; c is the new content
)

// converted is a message turned into a store action.
type converted struct {
	act    action
	c      content
	target string // the message id a revoke or an edit applies to, or a twin's original, when the twin names it
	twin   string // which other version of a picture or video sent just before it is this (twinKind); "" for none
}

// ignorable are the fields of a Message that carry no content a person reads.
var ignorable = map[protoreflect.Name]bool{
	"senderKeyDistributionMessage": true, "fastRatchetKeySenderKeyDistributionMessage": true,
	"messageContextInfo": true, "reactionMessage": true, "encReactionMessage": true, "pollUpdateMessage": true,
	"keepInChatMessage": true, "pinInChatMessage": true, "protocolMessage": true, "encEventResponseMessage": true,
	"placeholderMessage": true, "messageHistoryNotice": true, "messageHistoryBundle": true,
	"messageHistoryMetadata": true,
}

// unwrap opens the wrappers around a message, in any order: the library's own, which it opens once by itself, and the
// one the HD copy of a picture comes in. of is what WhatsApp says the message belongs to, if anything.
func unwrap(m *waE2E.Message) (in *waE2E.Message, of *waE2E.MessageAssociation) {
	for {
		of = cmp.Or(m.GetMessageContextInfo().GetMessageAssociation(), of)
		in = events.UnwrapMessage(m)
		if c := in.GetAssociatedChildMessage().GetMessage(); c != nil {
			in = c
		}
		if in == m {
			return in, of
		}
		m = in
	}
}

// twinKind names which other version of a picture or video that is a message of its own the unwrapped message m is: its
// HD copy, the video of a live photo; "" for none. What comes from the phone's history is marked on the picture only.
func twinKind(m *waE2E.Message, of *waE2E.MessageAssociation) string {
	if m.ImageMessage == nil && m.VideoMessage == nil {
		return ""
	}
	paired := cmp.Or(m.GetImageMessage().GetContextInfo().GetPairedMediaType(),
		m.GetVideoMessage().GetContextInfo().GetPairedMediaType()).String()
	if strings.HasSuffix(paired, "_CHILD") {
		return paired
	}
	t := of.GetAssociationType()
	if t == waE2E.MessageAssociation_MOTION_PHOTO || strings.HasSuffix(t.String(), "_DUAL_UPLOAD") {
		return t.String()
	}
	return ""
}

// isPicture tells whether m is a picture or video, whether it is a twin, and with paired whether it says that a twin of
// it follows.
func isPicture(m *waE2E.Message) (is, twin, paired bool) {
	m, of := unwrap(m)
	if m.GetImageMessage() == nil && m.GetVideoMessage() == nil {
		return false, false, false
	}
	return true, twinKind(m, of) != "", strings.HasSuffix(cmp.Or(m.GetImageMessage().GetContextInfo().GetPairedMediaType(),
		m.GetVideoMessage().GetContextInfo().GetPairedMediaType()).String(), "_PARENT")
}

// convertMessage decides what a message does.
func convertMessage(m *waE2E.Message) converted {
	if m == nil {
		return converted{}
	}
	m, of := unwrap(m)
	if p := m.GetProtocolMessage(); p != nil {
		switch p.GetType() {
		case waE2E.ProtocolMessage_REVOKE:
			if id := p.GetKey().GetID(); id != "" {
				return converted{act: actRevoke, target: id}
			}
		case waE2E.ProtocolMessage_MESSAGE_EDIT:
			if id := p.GetKey().GetID(); id != "" {
				if c, ok := messageContent(p.GetEditedMessage()); ok {
					return converted{act: actEdit, target: id, c: c}
				}
			}
		}
		return converted{}
	}
	if m.AlbumMessage != nil {
		return converted{act: actHide}
	}
	if c, ok := messageContent(m); ok {
		cv := converted{act: actStore, c: c, twin: twinKind(m, of)}
		if cv.twin != "" {
			cv.target = of.GetParentMessageKey().GetID()
		}
		return cv
	}
	return converted{}
}

// clip also replaces invalid UTF-8 (WhatsApp's proto2 strings are not validated by the decoder) with U+FFFD, so a
// stored text is always valid and a cut never has to trim around an invalid byte.
func clip(s string) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if len(s) <= maxTextBytes {
		return s
	}
	s = s[:maxTextBytes]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}

// Bounds of short identifiers a sender controls: a media type and a replied-to message id. A longer one is no real
// value and is dropped, so a message cannot make a chat's answer too big for a frame.
const (
	maxMime   = 128
	maxStanza = 256
)

func short(s string, n int) string {
	if len(s) > n || !utf8.ValidString(s) {
		return ""
	}
	return s
}

// downloadable is the part of whatsmeow's media messages the store keeps.
type downloadable interface {
	GetDirectPath() string
	GetMediaKey() []byte
	GetFileSHA256() []byte
	GetFileEncSHA256() []byte
	GetFileLength() uint64
	GetMimetype() string
}

func keysOf(typ string, d downloadable) *msgstore.MediaKeys {
	if d.GetDirectPath() == "" {
		return nil
	}
	return &msgstore.MediaKeys{Type: typ, DirectPath: d.GetDirectPath(), MediaKey: d.GetMediaKey(),
		FileSHA256: d.GetFileSHA256(), FileEncSHA256: d.GetFileEncSHA256(), FileLength: d.GetFileLength()}
}

func size(n uint64) int64 {
	if n > 1<<62 {
		return 1 << 62
	}
	return int64(n)
}

// messageContent answers what m shows, or false when it shows nothing.
func messageContent(m *waE2E.Message) (content, bool) {
	if m == nil {
		return content{}, false
	}
	switch {
	case m.Conversation != nil:
		return content{kind: account.MsgText, text: clip(m.GetConversation())}, true
	case m.ExtendedTextMessage != nil:
		e := m.GetExtendedTextMessage()
		return content{kind: account.MsgText, text: clip(e.GetText()), ci: e.GetContextInfo()}, true
	case m.ImageMessage != nil:
		x := m.GetImageMessage()
		return content{kind: account.MsgImage, text: clip(x.GetCaption()), ci: x.GetContextInfo(), keys: keysOf("image", x),
			media: &account.MediaInfo{Mime: short(x.GetMimetype(), maxMime), Size: size(x.GetFileLength()), Width: int(x.GetWidth()),
				Height: int(x.GetHeight())}}, true
	case m.VideoMessage != nil:
		x := m.GetVideoMessage()
		return content{kind: account.MsgVideo, text: clip(x.GetCaption()), ci: x.GetContextInfo(), keys: keysOf("video", x),
			media: &account.MediaInfo{Mime: short(x.GetMimetype(), maxMime), Size: size(x.GetFileLength()), Width: int(x.GetWidth()),
				Height: int(x.GetHeight()), Seconds: int(x.GetSeconds())}}, true
	case m.AudioMessage != nil:
		x := m.GetAudioMessage()
		k := account.MsgAudio
		if x.GetPTT() {
			k = account.MsgVoice
		}
		return content{kind: k, ci: x.GetContextInfo(), keys: keysOf("audio", x),
			media: &account.MediaInfo{Mime: short(x.GetMimetype(), maxMime), Size: size(x.GetFileLength()), Seconds: int(x.GetSeconds())}}, true
	case m.DocumentMessage != nil:
		x := m.GetDocumentMessage()
		return content{kind: account.MsgDocument, text: clip(x.GetCaption()), ci: x.GetContextInfo(), keys: keysOf("document", x),
			media: &account.MediaInfo{Mime: short(x.GetMimetype(), maxMime), Size: size(x.GetFileLength()), FileName: clip(x.GetFileName())}}, true
	case m.StickerMessage != nil:
		x := m.GetStickerMessage()
		return content{kind: account.MsgSticker, ci: x.GetContextInfo(), keys: keysOf("sticker", x),
			media: &account.MediaInfo{Mime: short(x.GetMimetype(), maxMime), Size: size(x.GetFileLength()), Width: int(x.GetWidth()),
				Height: int(x.GetHeight())}}, true
	case m.LocationMessage != nil:
		x := m.GetLocationMessage()
		return content{kind: account.MsgLocation, ci: x.GetContextInfo(),
			text: clip(place(x.GetName(), x.GetAddress(), x.GetDegreesLatitude(), x.GetDegreesLongitude()))}, true
	case m.LiveLocationMessage != nil:
		x := m.GetLiveLocationMessage()
		return content{kind: account.MsgLocation, ci: x.GetContextInfo(),
			text: clip(place("live location "+x.GetCaption(), "", x.GetDegreesLatitude(), x.GetDegreesLongitude()))}, true
	case m.ContactMessage != nil:
		x := m.GetContactMessage()
		return content{kind: account.MsgContact, text: clip(x.GetDisplayName()), ci: x.GetContextInfo()}, true
	case m.ContactsArrayMessage != nil:
		x := m.GetContactsArrayMessage()
		names := make([]string, 0, len(x.GetContacts()))
		for _, c := range x.GetContacts() {
			names = append(names, c.GetDisplayName())
		}
		return content{kind: account.MsgContact, text: clip(strings.Join(names, ", ")), ci: x.GetContextInfo()}, true
	case m.TemplateMessage != nil:
		if c, ok := templateContent(m.GetTemplateMessage()); ok {
			return c, true
		}
	case m.InteractiveMessage != nil:
		if c, ok := interactiveContent(m.GetInteractiveMessage()); ok {
			return c, true
		}
	case m.ButtonsMessage != nil:
		if c, ok := buttonsContent(m.GetButtonsMessage()); ok {
			return c, true
		}
	}
	for _, p := range []*waE2E.PollCreationMessage{m.GetPollCreationMessage(), m.GetPollCreationMessageV2(),
		m.GetPollCreationMessageV3(), m.GetPollCreationMessageV5(), m.GetPollCreationMessageV6()} {
		if p == nil {
			continue
		}
		opts := make([]string, 0, len(p.GetOptions()))
		for _, o := range p.GetOptions() {
			opts = append(opts, o.GetOptionName())
		}
		t := p.GetName()
		if len(opts) > 0 {
			t += " [" + strings.Join(opts, " | ") + "]"
		}
		return content{kind: account.MsgPoll, text: clip(t), ci: p.GetContextInfo()}, true
	}
	if hasContent(m) {
		return content{kind: account.MsgOther, text: "unsupported message"}, true
	}
	return content{}, false
}

// hasContent tells whether m sets a field beyond the ones that carry nothing to read, or only ones newer than the
// library: a type it does not know yet.
func hasContent(m *waE2E.Message) bool {
	found, service := false, false
	m.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		switch {
		case !ignorable[fd.Name()]:
			found = true
			return false
		case fd.Name() != "messageContextInfo" && fd.Name() != "senderKeyDistributionMessage": // these come with any message
			service = true
		}
		return true
	})
	return found || (!service && len(m.ProtoReflect().GetUnknown()) > 0)
}

func place(name, addr string, lat, lng float64) string {
	parts := make([]string, 0, 3)
	for _, s := range []string{strings.TrimSpace(name), strings.TrimSpace(addr)} {
		if s != "" {
			parts = append(parts, s)
		}
	}
	parts = append(parts, fmt.Sprintf("(%.5f, %.5f)", lat, lng))
	return strings.Join(parts, " ")
}
