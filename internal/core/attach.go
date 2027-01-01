package core

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/devXpro/whatsapp/internal/account"
)

// Attach is the attachment of a draft (whatsapp_prepare_message's attach): exactly one of its fields. The draft's
// text is its caption.
type Attach struct {
	// PhotoURL and FileURL are http(s) links the worker downloads through its network guard (WhatsApp cannot fetch
	// links), as a photo or as a file: once for the draft, which shows their size, type and SHA-256, and again when
	// the message goes out, which it does only with the same bytes.
	PhotoURL string
	FileURL  string
	// File is a small file in base64, kept with the draft and sent when the message goes out.
	File *InlineFile
	// TextFile is a text the assistant wrote, sent as a file.
	TextFile *TextFile
	// MediaRef sends a photo or file of a message again (a media ref from whatsapp_read or whatsapp_search), as a new
	// message without "Forwarded".
	MediaRef string
}

// InlineFile is a file given inline.
type InlineFile struct {
	Name   string
	MIME   string // "" takes the type the bytes show
	Base64 string
	// Photo sends a JPEG, PNG or WebP image as a photo (shown inline, recompressed by WhatsApp) rather than as a file.
	Photo bool
}

// TextFile is a text given inline, sent as a file.
type TextFile struct {
	Name string
	Text string
	MIME string // "" is text/plain
}

// Limits of attachments.
const (
	// maxTextFile bounds a text the assistant writes (a text_file, or an inline file whose bytes are text): the
	// draft shows all of it to the person.
	maxTextFile   = 16 << 10
	maxFileName   = 255  // bytes
	maxURL        = 2048 // bytes
	maxFileDrafts = 3    // drafts with an inline file kept per person; the oldest goes first
	// sumShown is how much of a file's SHA-256 its identity shows: 128 bits, so that two files with the same identity
	// cannot be made (a collision costs about 2^64 tries).
	sumShown = 16
)

// Kinds of attachments, as the tool names them.
const (
	attachPhotoURL = "photo_url"
	attachFileURL  = "file_url"
	attachFile     = "file"
	attachTextFile = "text_file"
	attachMediaRef = "media_ref"
)

// textTypes are declared types a text file may go out with, besides text/*.
var textTypes = map[string]bool{
	"application/json": true, "application/xml": true, "application/x-yaml": true, "application/yaml": true,
	"application/javascript": true, "application/x-sh": true, "application/sql": true, "application/x-subrip": true,
}

// attachment is a draft's attachment as it goes out.
type attachment struct {
	kind string
	url  string // photo_url, file_url
	name string // the file name the recipient sees
	mime string // what goes out: by the bytes (a link's as the worker sniffed them for the draft)
	// declared is the type the assistant declared when the bytes say otherwise (the draft warns), else "".
	declared string
	data     []byte            // file, text_file: the bytes the person said yes to
	sum      [sha256.Size]byte // file, text_file, and a link's bytes as the draft saw them
	photo    bool              // sent as a photo
	text     bool              // a text the draft shows whole (text_file, or an inline file of text)
	// size is a link's or a media_ref's item's size as the draft saw it; fetched is false for a media_ref too large
	// to look at.
	ref     string
	size    int64
	fetched bool
	// source names a media_ref's message for the draft: from whom, in which chat, when ("" when not known).
	source string
}

// errURLChanged is the worker's refusal of a link whose bytes at send time are not the draft's (ipc.ErrURLChanged).
var errURLChanged error = &account.Error{Code: "url_changed"}

func badAttach(words string) error { return &Error{Code: "bad_attach", Words: words} }

// checkAttach checks an attachment before anything reaches WhatsApp; nil for none.
func checkAttach(in *Attach) (*attachment, error) {
	if in == nil {
		return nil, nil
	}
	n := 0
	for _, set := range []bool{in.PhotoURL != "", in.FileURL != "", in.File != nil, in.TextFile != nil,
		in.MediaRef != ""} {
		if set {
			n++
		}
	}
	if n != 1 {
		return nil, badAttach("attach takes exactly one of photo_url, file_url, file, text_file and media_ref.")
	}
	switch {
	case in.PhotoURL != "":
		return checkURL(attachPhotoURL, in.PhotoURL)
	case in.FileURL != "":
		return checkURL(attachFileURL, in.FileURL)
	case in.File != nil:
		return checkFile(in.File)
	case in.TextFile != nil:
		return checkTextFile(in.TextFile)
	}
	if !validRef(in.MediaRef) {
		return nil, badAttach("media_ref is the ref of a message's media from whatsapp_read or whatsapp_search.")
	}
	return &attachment{kind: attachMediaRef, ref: in.MediaRef}, nil
}

// checkURL takes an http or https link with a host, no user name or password, at most maxURL bytes of visible ASCII.
func checkURL(kind, raw string) (*attachment, error) {
	what := "photo_url"
	if kind == attachFileURL {
		what = "file_url"
	}
	bad := badAttach(what + " is an https (or http) link with a host and no user name or password, at most " +
		strconv.Itoa(maxURL) + " bytes.")
	if len(raw) > maxURL || strings.IndexFunc(raw, func(r rune) bool { return r <= ' ' || r >= 0x7f }) >= 0 {
		return nil, bad
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil {
		return nil, bad
	}
	name := path.Base(u.Path)
	if name == "." || name == "/" || !validName(name) {
		name = "file"
	}
	return &attachment{kind: kind, url: raw, name: name, photo: kind == attachPhotoURL}, nil
}

// validName reports whether a file name is one a recipient may see: 1 to maxFileName bytes of valid UTF-8, no path,
// no control or format characters, nothing the drafts would show escaped (hidden).
func validName(name string) bool {
	if name == "" || len(name) > maxFileName || !utf8.ValidString(name) || name == "." || name == ".." ||
		strings.IndexFunc(name, func(r rune) bool {
			return r == '/' || r == '\\' || unicode.IsControl(r) || unicode.Is(unicode.Cf, r)
		}) >= 0 {
		return false
	}
	n, _ := hidden(name)
	return n == 0
}

func checkName(name string) error {
	if hasTags(name) {
		return tagsRefused("The file name")
	}
	if !validName(name) {
		return badAttach("A file needs a name: no path, no control or invisible characters, at most 255 bytes, " +
			"e.g. list.pdf.")
	}
	return nil
}

// checkMIME checks a declared type: "type/subtype" of visible ASCII.
func checkMIME(mime string) error {
	typ, subtype, ok := strings.Cut(mime, "/")
	if mime == "" || ok && typ != "" && subtype != "" && len(mime) <= 127 && strings.IndexFunc(mime, func(r rune) bool {
		return r <= ' ' || r >= 0x7f || r == ';' || r == ','
	}) < 0 {
		return nil
	}
	return badAttach("mime is a MIME type like application/pdf or text/csv.")
}

func checkFile(f *InlineFile) (*attachment, error) {
	data, err := base64.StdEncoding.DecodeString(f.Base64)
	switch {
	case err != nil:
		return nil, badAttach("file.base64 is the file in standard base64.")
	case len(data) == 0:
		return nil, badAttach("The file is empty.")
	case len(data) > account.MaxAttachInline:
		return nil, &Error{Code: "too_big", Words: fmt.Sprintf("An inline file has at most %d KB. Send a bigger "+
			"file by file_url, or send a file of a message again by media_ref.", account.MaxAttachInline>>10)}
	}
	declared := strings.ToLower(strings.TrimSpace(f.MIME))
	if err := checkName(f.Name); err != nil {
		return nil, err
	}
	if err := checkMIME(declared); err != nil {
		return nil, err
	}
	sniffed := sniff(data)
	if sniffed == "text/plain" && len(data) > maxTextFile {
		return nil, &Error{Code: "too_big", Words: fmt.Sprintf("An inline file of text has at most %d KB, as a "+
			"text_file: the draft shows all of it to the person.", maxTextFile>>10)}
	}
	a := &attachment{kind: attachFile, name: f.Name, data: data, sum: sha256.Sum256(data), photo: f.Photo,
		text: sniffed == "text/plain"}
	a.mime, a.declared = typeOf(declared, sniffed)
	if f.Photo {
		switch sniffed {
		case "image/jpeg", "image/png", "image/webp":
		default:
			return nil, badAttach("A file sent as a photo is a JPEG, PNG or WebP image; this one is " + sniffed + ".")
		}
	}
	return a, nil
}

func checkTextFile(f *TextFile) (*attachment, error) {
	switch {
	case f.Text == "":
		return nil, badAttach("The text file is empty.")
	case len(f.Text) > maxTextFile:
		return nil, &Error{Code: "too_big", Words: fmt.Sprintf("A text file has at most %d KB.", maxTextFile>>10)}
	case !utf8.ValidString(f.Text):
		return nil, badAttach("The text file is not UTF-8.")
	case hasTags(f.Text):
		return nil, tagsRefused("The text file")
	}
	declared := strings.ToLower(cmp.Or(strings.TrimSpace(f.MIME), "text/plain"))
	if err := checkName(f.Name); err != nil {
		return nil, err
	}
	if err := checkMIME(declared); err != nil {
		return nil, err
	}
	data := []byte(f.Text)
	a := &attachment{kind: attachTextFile, name: f.Name, data: data, sum: sha256.Sum256(data), text: true}
	a.mime, a.declared = typeOf(declared, sniff(data))
	return a, nil
}

// typeOf is the type a file goes out with, by its bytes (sniffed), not by what the assistant declared: the declared
// type only refines a text (text/csv for text/plain bytes). When the declared type says something else than the
// bytes, it is returned as mismatch for the draft's warning; an undeclared or application/octet-stream type is no
// mismatch.
func typeOf(declared, sniffed string) (mime, mismatch string) {
	switch {
	case declared == "", declared == sniffed, declared == "application/octet-stream":
		return sniffed, ""
	case sniffed == "text/plain" && (strings.HasPrefix(declared, "text/") || textTypes[declared]):
		return declared, ""
	}
	return sniffed, declared
}

// remote reports whether the draft looks at the attachment through the worker first (a link or a media_ref).
func (a *attachment) remote() bool {
	return a != nil && (a.kind == attachPhotoURL || a.kind == attachFileURL || a.kind == attachMediaRef)
}

// resolve looks at a link's or a media_ref's item for the draft (see probe and resolveMedia); nothing for the
// others.
func (s *Service) resolve(ctx context.Context, c Caller, a account.Account, att *attachment) error {
	switch {
	case att == nil:
		return nil
	case att.kind == attachPhotoURL, att.kind == attachFileURL:
		return s.probe(ctx, a, att)
	case att.kind == attachMediaRef:
		return s.resolveMedia(ctx, c, a, att)
	}
	return nil
}

// probe has the worker download a link for the draft: its size, its type by its bytes and its SHA-256, which the
// send pins (the worker downloads it again and sends it only if it is the same bytes). A photo_url that is no JPEG,
// PNG or WebP is refused.
func (s *Service) probe(ctx context.Context, a account.Account, att *attachment) error {
	info, err := a.ProbeURL(ctx, att.url)
	switch {
	case errors.Is(err, account.ErrNotFound):
		return &Error{Code: "bad_link", Words: "The link gives nothing (no such host, or not found there): check " +
			"it. Nothing was prepared."}
	case errors.Is(err, account.ErrNotAllowed):
		return &Error{Code: "bad_link", Words: "The hub does not download this link: it is empty, or it leads (or " +
			"redirects) to a private address. Nothing was prepared."}
	case errors.Is(err, account.ErrTooLarge):
		return &Error{Code: "too_big", Words: fmt.Sprintf("The file at the link is larger than the %d MB the hub "+
			"sends. Nothing was prepared.", account.MaxAttachURL>>20)}
	case errors.Is(err, account.ErrUnavailable):
		return &Error{Code: "link_failed", Words: "The link could not be downloaded now (its server did not give " +
			"the file, or the hub is restarting): try again, or check the link. Nothing was prepared."}
	case err != nil:
		return err
	}
	sum, err := hex.DecodeString(info.SHA256)
	if err != nil || len(sum) != sha256.Size || info.Size <= 0 {
		return internal()
	}
	copy(att.sum[:], sum)
	att.size, att.mime = info.Size, oneLine(info.Mime)
	if att.kind == attachPhotoURL && !info.Image {
		return badAttach("The link of photo_url gives " + att.mime + ", not a JPEG, PNG or WebP photo: send it by " +
			"file_url as a file.")
	}
	return nil
}

// resolveMedia looks at a media_ref's item for the draft: its name, type and size, by downloading it (bounded by
// MaxDownload; a larger one is described as such), and the message it came with. A ref that names nothing is
// refused.
func (s *Service) resolveMedia(ctx context.Context, c Caller, a account.Account, att *attachment) error {
	release, err := s.mediaSlot(ctx, c)
	if err != nil {
		return err
	}
	defer release()
	md, err := a.Media(ctx, att.ref, MaxDownload)
	switch {
	case errors.Is(err, account.ErrTooLarge):
		att.photo = false
	case errors.Is(err, account.ErrNotFound):
		return &Error{Code: "no_media", Words: "There is no media " + att.ref + " among your chats: take the ref " +
			"of a message's media from whatsapp_read or whatsapp_search."}
	case err != nil:
		return err
	default:
		att.fetched, att.size, att.name = true, int64(len(md.Data)), md.FileName
		att.mime = sniff(md.Data)
		switch att.mime {
		case "image/jpeg", "image/png", "image/webp":
			att.photo = true
		}
	}
	att.source = s.mediaSource(ctx, a, att.ref)
	return nil
}

// mediaSource names the message of a media ref (the worker's "<chat ref>/<message id>"): its sender, chat and time
// when the chat is known and the message among its latest replyWindow; "" when nothing is known.
func (s *Service) mediaSource(ctx context.Context, a account.Account, ref string) string {
	i := strings.LastIndexByte(ref, '/')
	if i <= 0 {
		return ""
	}
	ch, err := a.Chat(ctx, ref[:i])
	if err != nil {
		return ""
	}
	where := "in " + reveal(recipient(ch))
	if ch.Kind == account.KindPerson {
		where = "in the chat with " + reveal(recipient(ch))
	}
	msgs, err := a.Messages(ctx, account.MessagesQuery{Chat: ch.Ref, Limit: replyWindow})
	if err == nil {
		for _, m := range msgs {
			if m.ID != ref[i+1:] {
				continue
			}
			who := "you"
			if !m.FromMe {
				who = mediaName(m.From)
			}
			return fmt.Sprintf("sent by %s %s (%s) at %s", who, where, ch.Ref, s.clock(m.Time))
		}
	}
	return fmt.Sprintf("from a message %s (%s)", where, ch.Ref)
}

// request is the attachment as account.SendRequest carries it.
func (a *attachment) request() *account.Attachment {
	if a == nil {
		return nil
	}
	out := &account.Attachment{Kind: account.AttachDocument, FileName: a.name, Mime: a.mime}
	if a.photo {
		out.Kind = account.AttachImage
	}
	switch a.kind {
	case attachPhotoURL, attachFileURL:
		out.URL, out.SHA256 = a.url, hex.EncodeToString(a.sum[:])
	case attachMediaRef:
		out.MediaRef, out.FileName, out.Mime = a.ref, "", ""
	default:
		out.Data = a.data
	}
	return out
}

// holdsBytes reports whether the attachment keeps a file's bytes in memory.
func (a *attachment) holdsBytes() bool { return a != nil && a.data != nil }

// identity names the attachment in the draft and in the send's arguments: "sha256:" and the start of an inline
// file's SHA-256, the same and the link for a link (its bytes as the draft saw them), or "media <ref>" for an item
// sent again. "" for none.
func (a *attachment) identity() string {
	switch {
	case a == nil:
		return ""
	case a.kind == attachPhotoURL, a.kind == attachFileURL:
		return a.digest() + " " + a.url
	case a.kind == attachMediaRef:
		return "media " + a.ref
	}
	return a.digest()
}

// digest is "sha256:" and the start of the bytes' SHA-256.
func (a *attachment) digest() string { return "sha256:" + hex.EncodeToString(a.sum[:sumShown]) }

// describe is the attachment in a draft.
func (a *attachment) describe() string {
	switch a.kind {
	case attachPhotoURL, attachFileURL:
		what := "the photo"
		if a.kind == attachFileURL {
			what = "the file " + strconv.Quote(reveal(a.name))
		}
		return fmt.Sprintf("%s at %s (%s, %d bytes, %s): the hub downloaded it for this draft and downloads it "+
			"again when it is sent; it goes out only if the link still gives these same bytes", what, a.url, a.mime,
			a.size, a.digest())
	case attachFile, attachTextFile:
		what := "the file"
		switch {
		case a.photo:
			what = "the photo"
		case a.kind == attachTextFile:
			what = "the text file"
		}
		out := fmt.Sprintf("%s %s (%s, %d bytes, %s)", what, strconv.Quote(reveal(a.name)), a.mime, len(a.data),
			a.identity())
		if a.photo {
			out += ", sent as a photo"
		}
		return out
	}
	if !a.fetched {
		out := fmt.Sprintf("the media %s, larger than %d MB", a.ref, MaxDownload>>20)
		if a.source != "" {
			out += ", " + a.source
		}
		return out + ", sent again as a new message"
	}
	what := "the file"
	if a.photo {
		what = "the photo"
	}
	if a.name != "" {
		what += " " + strconv.Quote(mediaName(a.name))
	}
	out := fmt.Sprintf("%s (%s, %d bytes) of media %s", what, a.mime, a.size, a.ref)
	if a.source != "" {
		out += ", " + a.source
	}
	return out + ", sent again as a new message"
}

// warnings are the draft's warning lines about the attachment: a declared type its bytes contradict, invisible
// characters in a file's name.
func (a *attachment) warnings() string {
	var b strings.Builder
	if a.declared != "" {
		fmt.Fprintf(&b, "Warning: the file is declared as %s, but its bytes are %s: it goes out as %s. Ask the "+
			"person whether this is the file they mean.\n", strconv.Quote(a.declared), a.mime, a.mime)
	}
	if a.name != "" {
		b.WriteString(hiddenWarning("the file name", a.name))
	}
	return b.String()
}

// content shows the person all of what a text says (a text_file, or an inline file of text: at most maxTextFile
// bytes, so nothing goes out that the draft does not show). Each line follows "| ", so nothing in the file can pose
// as a line of the draft. "" for any other attachment.
func (a *attachment) content() string {
	if a == nil || !a.text || a.data == nil {
		return ""
	}
	var b strings.Builder
	what := "the text file"
	if a.kind == attachFile {
		what = "the file"
	}
	b.WriteString(hiddenWarning(what, string(a.data)))
	fmt.Fprintf(&b, "%s says (all %d bytes, each line after \"| \"):\n", upperFirst(what), len(a.data))
	for line := range strings.SplitSeq(reveal(string(a.data)), "\n") {
		b.WriteString("| " + line + "\n")
	}
	return b.String()
}

// upperFirst is s with its first letter in upper case (ASCII).
func upperFirst(s string) string {
	if s == "" || s[0] < 'a' || s[0] > 'z' {
		return s
	}
	return string(s[0]-'a'+'A') + s[1:]
}

// linkRefusal words a send's refusal of a changed link; any other error passes as it is.
func linkRefusal(err error) error {
	if errors.Is(err, errURLChanged) {
		return &Error{Code: "link_changed", Words: "Refused: the link no longer gives the bytes this draft showed " +
			"(its file changed since the draft was made), so nothing was sent and the draft is dropped. Prepare it " +
			"again, and show the person the new draft."}
	}
	return err
}
