package worker

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
)

func picture(path string) *waE2E.ImageMessage {
	return &waE2E.ImageMessage{DirectPath: proto.String(path), Mimetype: proto.String("image/jpeg"), MediaKey: []byte("key"),
		FileLength: proto.Uint64(100), Width: proto.Uint32(400), Height: proto.Uint32(400)}
}

func urlButton(label, link string) *waE2E.HydratedTemplateButton {
	return &waE2E.HydratedTemplateButton{HydratedButton: &waE2E.HydratedTemplateButton_UrlButton{
		UrlButton: &waE2E.HydratedTemplateButton_HydratedURLButton{DisplayText: proto.String(label), URL: proto.String(link)}}}
}

func flow(name, params string) *waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton {
	return &waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{Name: proto.String(name), ButtonParamsJSON: proto.String(params)}
}

// qrTicket is a template as a business sends a ticket: a picture on top, texts, a link.
func qrTicket(path string) *waE2E.Message {
	return &waE2E.Message{TemplateMessage: &waE2E.TemplateMessage{
		ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("Q1")},
		HydratedTemplate: &waE2E.TemplateMessage_HydratedFourRowTemplate{
			Title:               &waE2E.TemplateMessage_HydratedFourRowTemplate_ImageMessage{ImageMessage: picture(path)},
			HydratedContentText: proto.String("Your ticket"), HydratedFooterText: proto.String("Do not reply"),
			HydratedButtons: []*waE2E.HydratedTemplateButton{urlButton("Open", "https://example.org/t/1")}}}}
}

func TestBusinessMessages(t *testing.T) {
	body := &waE2E.InteractiveMessage_Body{Text: proto.String("What is new")}
	video := &waE2E.InteractiveMessage{Body: body, Footer: &waE2E.InteractiveMessage_Footer{Text: proto.String("The team")},
		Header: &waE2E.InteractiveMessage_Header{Title: proto.String("News"), Subtitle: proto.String("  "),
			Media: &waE2E.InteractiveMessage_Header_VideoMessage{VideoMessage: &waE2E.VideoMessage{DirectPath: proto.String("/v/x")}}},
		InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
			Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
				flow("cta_url", `{"display_text":"Read","url":"https://example.org/n","merchant_url":"x"}`),
				flow("cta_call", `{"display_text":"Call","phone_number":"+447700900000"}`),
				flow("cta_copy", `{"display_text":"Copy","copy_code":"CODE-1"}`),
				flow("quick_reply", `{"display_text":"Thanks","id":"1"}`),
				flow("galaxy_message", `{"url":7,"display_text":"Form"}`),
				flow("broken", `{"display_text":`),
			}}}}
	cases := []struct {
		name  string
		m     *waE2E.Message
		kind  account.MessageKind
		text  string
		keyed bool
	}{
		{"a ticket", qrTicket("/v/x"), account.MsgImage, "Your ticket\nDo not reply\n[Open] https://example.org/t/1", true},
		{"a template without a picture", &waE2E.Message{TemplateMessage: &waE2E.TemplateMessage{Format: &waE2E.TemplateMessage_HydratedFourRowTemplate_{
			HydratedFourRowTemplate: &waE2E.TemplateMessage_HydratedFourRowTemplate{
				Title:               &waE2E.TemplateMessage_HydratedFourRowTemplate_HydratedTitleText{HydratedTitleText: "Booking"},
				HydratedContentText: proto.String("See you"),
				HydratedButtons: []*waE2E.HydratedTemplateButton{
					{HydratedButton: &waE2E.HydratedTemplateButton_CallButton{CallButton: &waE2E.HydratedTemplateButton_HydratedCallButton{DisplayText: proto.String("Call us"), PhoneNumber: proto.String("+447700900000")}}},
					{HydratedButton: &waE2E.HydratedTemplateButton_QuickReplyButton{QuickReplyButton: &waE2E.HydratedTemplateButton_HydratedQuickReplyButton{DisplayText: proto.String("OK")}}},
					{},
				}}}}}, account.MsgText, "Booking\nSee you\n[Call us] +447700900000\n[OK]", false},
		{"an interactive one in a template", &waE2E.Message{TemplateMessage: &waE2E.TemplateMessage{Format: &waE2E.TemplateMessage_InteractiveMessageTemplate{
			InteractiveMessageTemplate: &waE2E.InteractiveMessage{Body: body}}}}, account.MsgText, "What is new", false},
		{"an interactive one with a video", &waE2E.Message{InteractiveMessage: video}, account.MsgVideo,
			"News\nWhat is new\nThe team\n[Read] https://example.org/n\n[Call] +447700900000\n[Copy] CODE-1\n[Thanks]\n[Form]", true},
		{"one with buttons", &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{ContentText: proto.String("Your bill"), FooterText: proto.String("Thank you"),
			Header:  &waE2E.ButtonsMessage_DocumentMessage{DocumentMessage: &waE2E.DocumentMessage{DirectPath: proto.String("/v/x"), FileName: proto.String("bill.pdf")}},
			Buttons: []*waE2E.ButtonsMessage_Button{{ButtonText: &waE2E.ButtonsMessage_Button_ButtonText{DisplayText: proto.String("Paid")}}}}},
			account.MsgDocument, "Your bill\nThank you\n[Paid]", true},
		{"one with a place", &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{ContentText: proto.String("We are here"),
			Header: &waE2E.ButtonsMessage_LocationMessage{LocationMessage: &waE2E.LocationMessage{Name: proto.String("Shop")}}}},
			account.MsgLocation, "Shop (0.00000, 0.00000)\nWe are here", false},
		{"cards, which are not shown", &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{Body: body,
			InteractiveMessage: &waE2E.InteractiveMessage_CarouselMessage_{CarouselMessage: &waE2E.InteractiveMessage_CarouselMessage{Cards: []*waE2E.InteractiveMessage{video}}}}},
			account.MsgOther, "What is new", false},
		{"cards without a text", &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
			InteractiveMessage: &waE2E.InteractiveMessage_CarouselMessage_{CarouselMessage: &waE2E.InteractiveMessage_CarouselMessage{}}}},
			account.MsgOther, "unsupported message", false},
		{"an empty template", &waE2E.Message{TemplateMessage: &waE2E.TemplateMessage{TemplateID: proto.String("1")}}, account.MsgOther, "unsupported message", false},
	}
	for _, tc := range cases {
		cv := convertMessage(tc.m)
		if cv.act != actStore || cv.c.kind != tc.kind || cv.c.text != tc.text || (cv.c.keys != nil) != tc.keyed || (cv.c.media != nil) != tc.keyed {
			t.Errorf("%s: %v %q %+v", tc.name, cv.c.kind, cv.c.text, cv)
		}
	}
	if cv := convertMessage(qrTicket("/v/x")); cv.c.ci.GetStanzaID() != "Q1" || cv.c.media.Mime != "image/jpeg" || cv.c.keys.Type != "image" {
		t.Errorf("%+v %+v", cv.c.media, cv.c.keys)
	}
	long := strings.Repeat("ж", maxTextBytes)
	if cv := convertMessage(&waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{ContentText: &long, FooterText: proto.String("\xff")}}); len(cv.c.text) > maxTextBytes {
		t.Errorf("%d bytes of text", len(cv.c.text))
	}
}

// The picture of a ticket opens by its ref like any other.
func TestTicketPictureOpens(t *testing.T) {
	h := connected(t)
	f := h.fake()
	ctx := context.Background()
	f.mu.Lock()
	f.downloads["/v/qr"] = []byte("the picture")
	f.mu.Unlock()
	f.emit(evt(alice, alice, "T1", false, time.Now(), qrTicket("/v/qr")))
	ms, err := h.a.Messages(ctx, account.MessagesQuery{Chat: alice.String()})
	if err != nil || len(ms) != 1 || ms[0].Kind != account.MsgImage || ms[0].RawType != "" || ms[0].Media == nil || ms[0].ReplyTo != "Q1" {
		t.Fatalf("%+v %v", ms, err)
	}
	if md, err := h.a.Media(ctx, ms[0].Media.Ref, 1000); err != nil || string(md.Data) != "the picture" || md.Mime != "image/jpeg" {
		t.Errorf("%+v %v", md, err)
	}
}

// Wrappers are opened in any order and to any depth; what is inside is what counts.
func TestWrappersOpenInAnyOrder(t *testing.T) {
	wrap := func(m *waE2E.Message) *waE2E.FutureProofMessage { return &waE2E.FutureProofMessage{Message: m} }
	doc := &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{DirectPath: proto.String("/v/x"), Caption: proto.String("inside")}}
	for name, m := range map[string]*waE2E.Message{
		"captioned in ephemeral":  {EphemeralMessage: wrap(&waE2E.Message{DocumentWithCaptionMessage: wrap(doc)})},
		"ephemeral in captioned":  {DocumentWithCaptionMessage: wrap(&waE2E.Message{EphemeralMessage: wrap(doc)})},
		"view once in a child":    {AssociatedChildMessage: wrap(&waE2E.Message{ViewOnceMessageV2: wrap(doc)})},
		"a child in ephemeral":    {EphemeralMessage: wrap(&waE2E.Message{AssociatedChildMessage: wrap(doc)})},
		"a child, twice, in edit": {EditedMessage: wrap(&waE2E.Message{AssociatedChildMessage: wrap(&waE2E.Message{AssociatedChildMessage: wrap(doc)})})},
	} {
		if cv := convertMessage(m); cv.act != actStore || cv.c.kind != account.MsgDocument || cv.c.text != "inside" || cv.twin != "" {
			t.Errorf("%s: %+v", name, cv)
		}
	}
	deep := doc
	for range 5000 {
		deep = &waE2E.Message{AssociatedChildMessage: wrap(deep)}
	}
	if cv := convertMessage(deep); cv.c.kind != account.MsgDocument {
		t.Errorf("deep: %+v", cv)
	}
}
