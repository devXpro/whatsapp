package core_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"image/color"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

func sha(data []byte) string {
	s := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(s[:16])
}

func fullSum(data []byte) string {
	s := sha256.Sum256(data)
	return hex.EncodeToString(s[:])
}

func TestAttachEverySource(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	photo := pngOf(t, 10, 10, color.NRGBA{G: 255, A: 255})
	pdf := []byte("%PDF-1.7\n\x00binary")
	a.AddMedia("m:B1", account.Media{Mime: "image/jpeg", FileName: "dinner.jpg", Data: jpegOf(t, 64, 48)})
	a.AddMedia("m:big", account.Media{Mime: "video/mp4", Data: make([]byte, core.MaxDownload+1)})
	cat := jpegOf(t, 32, 24)
	a.SetURL("https://example.org/p/cat.jpg", cat)
	a.SetURL("http://example.org/menu.pdf?x=1", pdf)

	for _, tc := range []struct {
		name     string
		attach   core.Attach
		identity string
		shows    []string
		want     account.Attachment
	}{
		{"photo_url", core.Attach{PhotoURL: "https://example.org/p/cat.jpg"}, sha(cat) + " https://example.org/p/cat.jpg",
			[]string{"the photo at https://example.org/p/cat.jpg (image/jpeg, " + strconv.Itoa(len(cat)) + " bytes, " +
				sha(cat) + "): the hub downloaded it for this draft", "only if the link still gives these same bytes"},
			account.Attachment{Kind: account.AttachImage, FileName: "cat.jpg", Mime: "image/jpeg",
				URL: "https://example.org/p/cat.jpg", SHA256: fullSum(cat)}},
		{"file_url", core.Attach{FileURL: "http://example.org/menu.pdf?x=1"}, sha(pdf) + " http://example.org/menu.pdf?x=1",
			[]string{`the file "menu.pdf" at http://example.org/menu.pdf?x=1 (application/pdf, 16 bytes, ` + sha(pdf) + ")"},
			account.Attachment{Kind: account.AttachDocument, FileName: "menu.pdf", Mime: "application/pdf",
				URL: "http://example.org/menu.pdf?x=1", SHA256: fullSum(pdf)}},
		{"file", core.Attach{File: &core.InlineFile{Name: "menu.pdf", Base64: base64.StdEncoding.EncodeToString(pdf)}},
			sha(pdf), []string{`the file "menu.pdf" (application/pdf, 16 bytes, ` + sha(pdf) + ")"},
			account.Attachment{Kind: account.AttachDocument, FileName: "menu.pdf", Mime: "application/pdf",
				Data: pdf}},
		{"photo file", core.Attach{File: &core.InlineFile{Name: "g.png", Photo: true,
			Base64: base64.StdEncoding.EncodeToString(photo)}}, sha(photo),
			[]string{`the photo "g.png" (image/png`, "sent as a photo"},
			account.Attachment{Kind: account.AttachImage, FileName: "g.png", Mime: "image/png", Data: photo}},
		{"text_file", core.Attach{TextFile: &core.TextFile{Name: "list.csv", Text: "milk,2\neggs,10\n",
			MIME: "text/csv"}}, sha([]byte("milk,2\neggs,10\n")),
			[]string{`the text file "list.csv" (text/csv, 15 bytes`, "| milk,2\n| eggs,10\n"},
			account.Attachment{Kind: account.AttachDocument, FileName: "list.csv", Mime: "text/csv",
				Data: []byte("milk,2\neggs,10\n")}},
		{"media_ref", core.Attach{MediaRef: "m:B1"}, "media m:B1",
			[]string{`the photo "dinner.jpg" (image/jpeg`, "of media m:B1, sent again as a new message"},
			account.Attachment{Kind: account.AttachImage, MediaRef: "m:B1"}},
		{"large media_ref", core.Attach{MediaRef: "m:big"}, "media m:big",
			[]string{"the media m:big, larger than 10 MB"},
			account.Attachment{Kind: account.AttachDocument, MediaRef: "m:big"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := tc.attach
			out, args := w.prepare(core.Draft{Chat: alice, Text: "look", Attach: &at})
			assert.Equal(t, tc.identity, args.Attachment)
			for _, s := range tc.shows {
				assert.Contains(t, out, s)
			}
			assert.Contains(t, out, "Text (the caption):\nlook")
			before := len(a.Sent())
			w.clock.add(core.DefaultSendGap)
			_, err := w.svc.Send(w.ctx(), w.c, args)
			require.NoError(t, err)
			sent := a.Sent()
			require.Len(t, sent, before+1)
			got := sent[len(sent)-1]
			require.NotNil(t, got.Attach)
			assert.Equal(t, tc.want, *got.Attach)
			assert.Equal(t, "look", got.Text)
		})
	}
}

func TestAttachWithoutCaption(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	out, args := w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{TextFile: &core.TextFile{Name: "a.txt",
		Text: "hello"}}})
	assert.Contains(t, out, "Text: none, the attachment goes without a caption")
	assert.Empty(t, args.Text)
	_, err := w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
}

func TestAttachMismatch(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	data := []byte("first file")
	_, args := w.prepare(core.Draft{Chat: alice, Text: "x", Attach: &core.Attach{File: &core.InlineFile{
		Name: "a.txt", Base64: base64.StdEncoding.EncodeToString(data)}}})
	for _, other := range []string{"", sha([]byte("other file")), "https://example.org/a.txt", "media m:B1"} {
		in := args
		in.Attachment = other
		_, err := w.svc.Send(w.ctx(), w.c, in)
		assert.Contains(t, refused(t, err, "mismatch"), "attachment")
	}
	// A draft without one refuses an attachment in the call.
	_, plain := w.prepare(core.Draft{Chat: alice, Text: "x"})
	plain.Attachment = args.Attachment
	_, err := w.svc.Send(w.ctx(), w.c, plain)
	refused(t, err, "mismatch")
	assert.Empty(t, a.Sent())
	_, err = w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
	_, err = w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err, "a repeat after the bytes were let go")
	assert.Len(t, a.Sent(), 1)
}

func TestAttachRefusals(t *testing.T) {
	w := newWorld(t)
	w.family(w.account())
	b64 := func(b []byte) string { return base64.StdEncoding.EncodeToString(b) }
	for name, tc := range map[string]struct {
		at   core.Attach
		code string
	}{
		"none":            {core.Attach{}, "bad_attach"},
		"two":             {core.Attach{PhotoURL: "https://a.org/x", FileURL: "https://a.org/y"}, "bad_attach"},
		"ftp":             {core.Attach{FileURL: "ftp://a.org/x"}, "bad_attach"},
		"no host":         {core.Attach{FileURL: "https:///x"}, "bad_attach"},
		"user":            {core.Attach{FileURL: "https://u:p@a.org/x"}, "bad_attach"}, //nolint:gosec // G101: a made-up login, refused
		"space":           {core.Attach{PhotoURL: "https://a.org/a b"}, "bad_attach"},
		"long url":        {core.Attach{FileURL: "https://a.org/" + strings.Repeat("a", 2048)}, "bad_attach"},
		"bad base64":      {core.Attach{File: &core.InlineFile{Name: "a", Base64: "!!"}}, "bad_attach"},
		"empty file":      {core.Attach{File: &core.InlineFile{Name: "a", Base64: ""}}, "bad_attach"},
		"too big":         {core.Attach{File: &core.InlineFile{Name: "a", Base64: b64(make([]byte, account.MaxAttachInline+1))}}, "too_big"},
		"path name":       {core.Attach{File: &core.InlineFile{Name: "../a", Base64: b64([]byte("x"))}}, "bad_attach"},
		"no name":         {core.Attach{File: &core.InlineFile{Base64: b64([]byte("x"))}}, "bad_attach"},
		"hidden name":     {core.Attach{File: &core.InlineFile{Name: "a\u202etxt.exe", Base64: b64([]byte("x"))}}, "bad_attach"},
		"tag name":        {core.Attach{File: &core.InlineFile{Name: "a\U000E0041", Base64: b64([]byte("x"))}}, "invisible_text"},
		"bad mime":        {core.Attach{File: &core.InlineFile{Name: "a", MIME: "text", Base64: b64([]byte("x"))}}, "bad_attach"},
		"not a photo":     {core.Attach{File: &core.InlineFile{Name: "a", Photo: true, Base64: b64([]byte("text"))}}, "bad_attach"},
		"empty text":      {core.Attach{TextFile: &core.TextFile{Name: "a"}}, "bad_attach"},
		"big text":        {core.Attach{TextFile: &core.TextFile{Name: "a", Text: strings.Repeat("a", 16<<10+1)}}, "too_big"},
		"big inline text": {core.Attach{File: &core.InlineFile{Name: "a.txt", Base64: b64([]byte(strings.Repeat("a", 16<<10+1)))}}, "too_big"},
		"bad utf8":        {core.Attach{TextFile: &core.TextFile{Name: "a", Text: "\xff"}}, "bad_attach"},
		"tag text":        {core.Attach{TextFile: &core.TextFile{Name: "a", Text: "x\U000E0041"}}, "invisible_text"},
		"bad media ref":   {core.Attach{MediaRef: "a b"}, "bad_attach"},
		"no media there":  {core.Attach{MediaRef: "m:none"}, "no_media"},
	} {
		at := tc.at
		_, err := w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: alice, Text: "x", Attach: &at})
		refused(t, err, tc.code)
		_ = name
	}
}

func TestAttachDeclaredTypeWarns(t *testing.T) {
	w := newWorld(t)
	w.family(w.account())
	png := pngOf(t, 2, 2, color.Black)
	out, _ := w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{File: &core.InlineFile{Name: "a.pdf",
		MIME: "application/pdf", Base64: base64.StdEncoding.EncodeToString(png)}}})
	assert.Contains(t, out, `declared as "application/pdf", but its bytes are image/png`)
}

func TestFileDraftsAreFew(t *testing.T) {
	w := newWorld(t)
	w.family(w.account())
	file := func() *core.Attach {
		return &core.Attach{File: &core.InlineFile{Name: "a", Base64: base64.StdEncoding.EncodeToString([]byte("x"))}}
	}
	_, first := w.prepare(core.Draft{Chat: alice, Attach: file()})
	_, text := w.prepare(core.Draft{Chat: alice, Text: "plain"})
	for range 3 {
		w.clock.add(1)
		w.prepare(core.Draft{Chat: alice, Attach: file()})
	}
	_, err := w.svc.Send(w.ctx(), w.c, first)
	refused(t, err, "no_draft")
	_, err = w.svc.Send(w.ctx(), w.c, text)
	require.NoError(t, err, "a plain draft is not pushed out by files")
}

// TestAttachDefiniteFailure: an attachment the worker refuses (too large a link) gives the count back.
func TestAttachDefiniteFailure(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	a.SetURL("https://example.org/huge.iso", []byte("an iso"))
	_, args := w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{FileURL: "https://example.org/huge.iso"}})
	a.SetErr(fake.MethodSend, account.ErrTooLarge)
	_, err := w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "too_large")
	n, _ := w.st.Sends(w.ctx(), acc, sub, time.Time{})
	assert.Zero(t, n, "given back")
}

// TestAttachLinkIsPinned (SR M3): a link is downloaded for the draft, which shows its size, type and SHA-256 and
// binds the SHA-256 into the send's arguments; when the link gives other bytes at send time nothing goes out, the
// draft is dropped and the count given back.
func TestAttachLinkIsPinned(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	first, second := []byte("%PDF-1.4 first"), []byte("%PDF-1.4 second")
	a.SetURL("https://example.org/f.pdf", first)
	out, args := w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{FileURL: "https://example.org/f.pdf"}})
	assert.Contains(t, out, sha(first))
	assert.Equal(t, sha(first)+" https://example.org/f.pdf", args.Attachment)

	// The send's arguments must carry the draft's pin: the bare link (the old identity) is a mismatch.
	bare := args
	bare.Attachment = "https://example.org/f.pdf"
	_, err := w.svc.Send(w.ctx(), w.c, bare)
	refused(t, err, "mismatch")

	a.SetURL("https://example.org/f.pdf", second)
	_, err = w.svc.Send(w.ctx(), w.c, args)
	assert.Contains(t, refused(t, err, "link_changed"), "nothing was sent")
	assert.Empty(t, a.Sent())
	n, _ := w.st.Sends(w.ctx(), acc, sub, time.Time{})
	assert.Zero(t, n, "given back")
	_, err = w.svc.Send(w.ctx(), w.c, args)
	refused(t, err, "no_draft")

	// Prepared again, it shows the new bytes and goes out.
	out, args = w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{FileURL: "https://example.org/f.pdf"}})
	assert.Contains(t, out, sha(second))
	_, err = w.svc.Send(w.ctx(), w.c, args)
	require.NoError(t, err)
	require.Len(t, a.Sent(), 1)
	assert.Equal(t, fullSum(second), a.Sent()[0].Attach.SHA256)
}

// TestAttachLinkRefusals: what the worker's download of a link answers, in words; a photo_url that is no photo.
func TestAttachLinkRefusals(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	a.SetURL("https://example.org/notes.txt", []byte("just text"))
	a.SetURL("https://example.org/empty", []byte{})
	for _, tc := range []struct {
		at   core.Attach
		err  error
		code string
	}{
		{core.Attach{PhotoURL: "https://example.org/notes.txt"}, nil, "bad_attach"},
		{core.Attach{FileURL: "https://example.org/missing"}, nil, "bad_link"},
		{core.Attach{FileURL: "https://example.org/empty"}, nil, "bad_link"},
		{core.Attach{FileURL: "https://example.org/notes.txt"}, account.ErrNotAllowed, "bad_link"},
		{core.Attach{FileURL: "https://example.org/notes.txt"}, account.ErrTooLarge, "too_big"},
		{core.Attach{FileURL: "https://example.org/notes.txt"}, account.ErrUnavailable, "link_failed"},
		{core.Attach{FileURL: "https://example.org/notes.txt"}, account.ErrLoggedOut, "logged_out"},
	} {
		a.SetErr(fake.MethodProbeURL, tc.err)
		at := tc.at
		_, err := w.svc.Prepare(w.ctx(), w.c, core.Draft{Chat: alice, Text: "x", Attach: &at})
		refused(t, err, tc.code)
	}
}

// TestAttachShowsEverything (SR L6): a text file, and an inline file whose bytes are text, is shown whole in the
// draft; a media_ref names the message it comes from.
func TestAttachShowsEverything(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	long := strings.Repeat("line of the list\n", 900) + "the last line"
	out, _ := w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{TextFile: &core.TextFile{Name: "a.txt", Text: long}}})
	assert.Contains(t, out, "all "+strconv.Itoa(len(long))+" bytes")
	assert.Contains(t, out, "| the last line\n")
	out, _ = w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{File: &core.InlineFile{Name: "b.csv",
		Base64: base64.StdEncoding.EncodeToString([]byte("a,b\nsecret,1\n"))}}})
	assert.Contains(t, out, "The file says (all 13 bytes")
	assert.Contains(t, out, "| secret,1\n")

	ref := bob + "/B1"
	a.AddMedia(ref, account.Media{Mime: "image/jpeg", FileName: "dinner.jpg", Data: jpegOf(t, 64, 48)})
	out, _ = w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{MediaRef: ref}})
	assert.Contains(t, out, "sent by Bob in the chat with Bob (+447700900444) ("+bob+") at ")
	assert.Contains(t, out, "of media "+ref)
	a.AddMedia(team+"/X9", account.Media{Mime: "application/pdf", Data: []byte("%PDF-1.4 x")})
	out, _ = w.prepare(core.Draft{Chat: alice, Attach: &core.Attach{MediaRef: team + "/X9"}})
	assert.Contains(t, out, "from a message in Team (group) ("+team+")")
}
