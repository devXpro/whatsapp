package worker

import (
	"cmp"
	"encoding/json"
	"slices"
	"strings"

	"go.mau.fi/whatsmeow/proto/waE2E"

	"github.com/devXpro/whatsapp/internal/account"
)

// header is the picture, video, file or place on top of a business message.
type header interface {
	GetImageMessage() *waE2E.ImageMessage
	GetVideoMessage() *waE2E.VideoMessage
	GetDocumentMessage() *waE2E.DocumentMessage
	GetLocationMessage() *waE2E.LocationMessage
}

// business answers a business message as what its header h is, with texts as its caption, or as a text when the header
// holds nothing; false when there is nothing to show at all.
func business(h header, ci *waE2E.ContextInfo, texts ...string) (content, bool) {
	c, ok := messageContent(&waE2E.Message{ImageMessage: h.GetImageMessage(), VideoMessage: h.GetVideoMessage(),
		DocumentMessage: h.GetDocumentMessage(), LocationMessage: h.GetLocationMessage()})
	if !ok {
		c.kind = account.MsgText
	}
	texts = slices.DeleteFunc(append([]string{c.text}, texts...), func(s string) bool { return strings.TrimSpace(s) == "" })
	c.text, c.ci = clip(strings.Join(texts, "\n")), ci
	return c, ok || c.text != ""
}

// button answers a button's label and what it opens, the one of opens that is set: a link, a number, a code to copy.
func button(label string, opens ...string) string {
	s := cmp.Or(opens...)
	if label != "" {
		s = strings.TrimSpace("[" + label + "] " + s)
	}
	return s
}

func templateContent(t *waE2E.TemplateMessage) (content, bool) {
	if m := t.GetInteractiveMessageTemplate(); m != nil {
		return interactiveContent(m)
	}
	h := t.GetHydratedTemplate()
	if h == nil {
		h = t.GetHydratedFourRowTemplate()
	}
	texts := []string{h.GetHydratedTitleText(), h.GetHydratedContentText(), h.GetHydratedFooterText()}
	for _, b := range h.GetHydratedButtons() {
		texts = append(texts, button(cmp.Or(b.GetUrlButton().GetDisplayText(), b.GetCallButton().GetDisplayText(),
			b.GetQuickReplyButton().GetDisplayText()), b.GetUrlButton().GetURL(), b.GetCallButton().GetPhoneNumber()))
	}
	return business(h, t.GetContextInfo(), texts...)
}

func interactiveContent(m *waE2E.InteractiveMessage) (content, bool) {
	h := m.GetHeader()
	texts := []string{h.GetTitle(), h.GetSubtitle(), m.GetBody().GetText(), m.GetFooter().GetText()}
	for _, b := range m.GetNativeFlowMessage().GetButtons() {
		var p struct {
			Text  string `json:"display_text"`
			URL   string `json:"url"`
			Phone string `json:"phone_number"`
			Code  string `json:"copy_code"`
		}
		_ = json.Unmarshal([]byte(b.GetButtonParamsJSON()), &p) // what does not decode is not shown
		texts = append(texts, button(p.Text, p.URL, p.Phone, p.Code))
	}
	c, ok := business(h, m.GetContextInfo(), texts...)
	if m.GetInteractiveMessage() != nil && m.GetNativeFlowMessage() == nil {
		c.kind = account.MsgOther // cards, a shop or a collection: the texts are not all of it, and the raw type says so
	}
	return c, ok
}

func buttonsContent(m *waE2E.ButtonsMessage) (content, bool) {
	texts := []string{m.GetText(), m.GetContentText(), m.GetFooterText()}
	for _, b := range m.GetButtons() {
		texts = append(texts, button(b.GetButtonText().GetDisplayText()))
	}
	return business(m, m.GetContextInfo(), texts...)
}
