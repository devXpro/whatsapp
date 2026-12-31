package worker

import (
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
)

func TestConvertKinds(t *testing.T) {
	ci := &waE2E.ContextInfo{StanzaID: proto.String("Q1"), IsForwarded: proto.Bool(true)}
	media := func(dp string) (string, []byte, []byte, []byte, uint64) {
		return dp, []byte("mk"), []byte("fs"), []byte("fe"), 1234
	}
	dp, mk, fs, fe, fl := media("/v/x")
	cases := []struct {
		name  string
		m     *waE2E.Message
		kind  account.MessageKind
		text  string
		keyed bool
	}{
		{"conversation", &waE2E.Message{Conversation: proto.String("hi")}, account.MsgText, "hi", false},
		{"extended", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("ext"), ContextInfo: ci}}, account.MsgText, "ext", false},
		{"image", &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("cap"), Mimetype: proto.String("image/jpeg"),
			DirectPath: &dp, MediaKey: mk, FileSHA256: fs, FileEncSHA256: fe, FileLength: &fl, Width: proto.Uint32(10), Height: proto.Uint32(20), ContextInfo: ci}}, account.MsgImage, "cap", true},
		{"video", &waE2E.Message{VideoMessage: &waE2E.VideoMessage{Caption: proto.String("v"), DirectPath: &dp, Seconds: proto.Uint32(5)}}, account.MsgVideo, "v", true},
		{"audio", &waE2E.Message{AudioMessage: &waE2E.AudioMessage{DirectPath: &dp}}, account.MsgAudio, "", true},
		{"voice", &waE2E.Message{AudioMessage: &waE2E.AudioMessage{DirectPath: &dp, PTT: proto.Bool(true)}}, account.MsgVoice, "", true},
		{"document", &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{DirectPath: &dp, FileName: proto.String("a.pdf"), Caption: proto.String("doc")}}, account.MsgDocument, "doc", true},
		{"sticker", &waE2E.Message{StickerMessage: &waE2E.StickerMessage{DirectPath: &dp}}, account.MsgSticker, "", true},
		{"location", &waE2E.Message{LocationMessage: &waE2E.LocationMessage{Name: proto.String("Rynek"), DegreesLatitude: proto.Float64(51.11), DegreesLongitude: proto.Float64(17.03)}}, account.MsgLocation, "Rynek (51.11000, 17.03000)", false},
		{"live location", &waE2E.Message{LiveLocationMessage: &waE2E.LiveLocationMessage{DegreesLatitude: proto.Float64(1)}}, account.MsgLocation, "live location (1.00000, 0.00000)", false},
		{"contact", &waE2E.Message{ContactMessage: &waE2E.ContactMessage{DisplayName: proto.String("Ann")}}, account.MsgContact, "Ann", false},
		{"contacts", &waE2E.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{Contacts: []*waE2E.ContactMessage{{DisplayName: proto.String("A")}, {DisplayName: proto.String("B")}}}}, account.MsgContact, "A, B", false},
		{"poll", &waE2E.Message{PollCreationMessageV3: &waE2E.PollCreationMessage{Name: proto.String("Pizza?"), Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("yes")}, {OptionName: proto.String("no")}}}}, account.MsgPoll, "Pizza? [yes | no]", false},
		{"other", &waE2E.Message{GroupInviteMessage: &waE2E.GroupInviteMessage{GroupName: proto.String("g")}}, account.MsgOther, "unsupported message", false},
	}
	for _, tc := range cases {
		cv := convertMessage(tc.m)
		if cv.act != actStore || cv.c.kind != tc.kind || cv.c.text != tc.text || (cv.c.keys != nil) != tc.keyed {
			t.Errorf("%s: %+v", tc.name, cv)
			continue
		}
		if tc.keyed && (cv.c.keys.DirectPath != "/v/x" || cv.c.media == nil) {
			t.Errorf("%s: keys %+v media %+v", tc.name, cv.c.keys, cv.c.media)
		}
	}
	img := convertMessage(cases[2].m)
	if img.c.keys.FileLength != 1234 || string(img.c.keys.MediaKey) != "mk" || img.c.media.Width != 10 ||
		img.c.media.Mime != "image/jpeg" || img.c.ci.GetStanzaID() != "Q1" || !img.c.ci.GetIsForwarded() {
		t.Errorf("image details: %+v %+v", img.c.keys, img.c.media)
	}

	for name, m := range map[string]*waE2E.Message{
		"nil":      nil,
		"reaction": {ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("+1")}},
		"skdm only": {SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{GroupID: proto.String("g")},
			MessageContextInfo: &waE2E.MessageContextInfo{}},
		"poll vote":     {PollUpdateMessage: &waE2E.PollUpdateMessage{}},
		"other proto":   {ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_EPHEMERAL_SETTING.Enum()}},
		"empty revoke":  {ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum()}},
		"history notif": {ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_HISTORY_SYNC_NOTIFICATION.Enum()}},
	} {
		if cv := convertMessage(m); cv.act != actSkip {
			t.Errorf("%s: %+v", name, cv)
		}
	}

	rev := convertMessage(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(),
		Key: &waCommon.MessageKey{ID: proto.String("T1")}}})
	if rev.act != actRevoke || rev.target != "T1" {
		t.Errorf("revoke: %+v", rev)
	}
	ed := convertMessage(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key: &waCommon.MessageKey{ID: proto.String("T2")}, EditedMessage: &waE2E.Message{Conversation: proto.String("new")}}})
	if ed.act != actEdit || ed.target != "T2" || ed.c.text != "new" {
		t.Errorf("edit: %+v", ed)
	}

	long := strings.Repeat("ж", maxTextBytes) // 2 bytes a rune: cut in the middle of the text
	cv := convertMessage(&waE2E.Message{Conversation: proto.String(long + "x")})
	if len(cv.c.text) > maxTextBytes || !strings.HasPrefix(long, cv.c.text) {
		t.Errorf("clip: %d bytes", len(cv.c.text))
	}
}

func TestNormalizePhone(t *testing.T) {
	ok := map[string]string{"+44 7700-900-222": "447700900222", "00447700900222": "447700900222",
		"447700900222": "447700900222", "+1 (415) 555.0100": "14155550100"}
	for in, want := range ok {
		if got, good := normalizePhone(in); !good || got != want {
			t.Errorf("%q: %q %v", in, got, good)
		}
	}
	for _, in := range []string{"", "+", "12345", "07700900222", "+44 7700 900 22a", "+1234567890123456", "44770090022;"} {
		if _, good := normalizePhone(in); good {
			t.Errorf("%q accepted", in)
		}
	}
}

func TestMuted(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	if muted(0, now) || muted(1_700_000_000, now) || !muted(1_900_000_000, now) || !muted(^uint64(0), now) ||
		!muted(1_900_000_000_000, now) || muted(1_700_000_000_000, now) {
		t.Error("muted")
	}
}
