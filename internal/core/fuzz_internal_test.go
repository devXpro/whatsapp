package core

import (
	"encoding/base64"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/devXpro/whatsapp/internal/account"
)

// unreveal is reveal's inverse, written independently: "⟦U+XXXX⟧" is the character, any other "⟦" is no escape.
func unreveal(s string) (string, bool) {
	var b strings.Builder
	for len(s) > 0 {
		r, n := utf8.DecodeRuneInString(s)
		if r != escapeOpen {
			b.WriteRune(r)
			s = s[n:]
			continue
		}
		rest := s[n:]
		end := strings.Index(rest, "⟧")
		if end < 0 || !strings.HasPrefix(rest, "U+") {
			return "", false
		}
		v, err := strconv.ParseUint(rest[2:end], 16, 32)
		if err != nil {
			return "", false
		}
		b.WriteRune(rune(v)) //nolint:gosec // G115: a test inverse of reveal; ParseUint is 32 bits
		s = rest[end+len("⟧"):]
	}
	return b.String(), true
}

// FuzzReveal: what a draft shows stands for exactly one text (reveal is injective, its inverse gives the text back),
// and nothing invisible is left in what it shows.
func FuzzReveal(f *testing.F) {
	for _, s := range []string{"hello", "a\u200bb", "⟦U+200B⟧", "⟦", "x⟧", "👨\u200d👩\u200d👧", "\u202eevil", "a\u200d", "\u200da",
		"\ufe0f\u200d🙂", "\U000E0041", "line\nbreak\ttab\x00nul", "\u034f\u115f\u3164", "⟦U+0041⟧",
		"ok\U000E0153\uFE01", "\u2800\u200D\U0001F44D", "\u2800\uFE0F", "1\uFE0F\u20E3", "a\u00A0\u2009\u3000b",
		"e\u0301\u0302\u0303\u0304\u0305\uFE0F\u0306"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if !utf8.ValidString(s) {
			return
		}
		shown := reveal(s)
		back, ok := unreveal(shown)
		if !ok || back != s {
			t.Fatalf("reveal is not injective: %q shows %q, which reads back as %q (%v)", s, shown, back, ok)
		}
		// Every ⟦ the draft shows opens an escape.
		if strings.Count(shown, "⟦") != strings.Count(shown, "⟦U+") {
			t.Fatalf("a literal ⟦ is left in %q", shown)
		}
		if n, _ := hidden(shown); n != 0 {
			t.Fatalf("%q still holds %d hidden characters after reveal", s, n)
		}
	})
}

// FuzzOneLine: a name that goes on one line of an answer has no line break and no control character.
func FuzzOneLine(f *testing.F) {
	for _, s := range []string{"a\nb", "a\r\nb", "a\u0085b", "a\u2028b", "a\x00b", "a\tb", "a\vb\fc", "plain"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		out := oneLine(s)
		for _, r := range out {
			if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
				t.Fatalf("oneLine(%q) = %q keeps %U", s, out, r)
			}
		}
		if utf8.ValidString(s) && !utf8.ValidString(out) {
			t.Fatal("oneLine broke valid UTF-8")
		}
		if c := clip(s, 5); utf8.ValidString(s) && (utf8.RuneCountInString(c) > 6 || strings.ContainsAny(c, "\n\r")) {
			t.Fatalf("clip(%q) = %q", s, c)
		}
	})
}

var phoneRE = regexp.MustCompile(`^\+[1-9][0-9]{7,14}$`)

// FuzzNormalizePhone: a number that is accepted is in international form.
func FuzzNormalizePhone(f *testing.F) {
	for _, s := range []string{"+44 7700-900-000", "0044 7700 900 000", "+44 (7700) 900 000", "7700900000", "+", "+0123456789",
		"+٤٨٦٠٠٠٠٠٠٠٠", "+４８６００００００００", "00", "+447700900000000000000"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if got, ok := normalizePhone(raw); ok && !phoneRE.MatchString(got) {
			t.Fatalf("normalizePhone(%q) accepted %q", raw, got)
		}
	})
}

// FuzzCheckAttach: whatever an assistant puts in attach, checkAttach and everything that shows or sends the result
// never panic, and an accepted attachment obeys the limits.
func FuzzCheckAttach(f *testing.F) {
	png1 := []byte("\x89PNG\r\n\x1a\n")
	for _, s := range []struct {
		which                             uint8
		photoURL, fileURL, b64, name, mim string
		text                              string
		photo                             bool
		ref                               string
	}{
		{0, "https://example.org/a/b.jpg", "", "", "", "", "", false, ""},
		{1, "", "http://user:pw@example.org/x", "", "", "", "", false, ""},
		{1, "", "https://[::1]:8080/%00/\u202e", "", "", "", "", false, ""},
		{2, "", "", base64.StdEncoding.EncodeToString(png1), "p.png", "image/png", "", true, ""},
		{2, "", "", "!!!", "a/b", "text/plain;x", "", false, ""},
		{3, "", "", "", "n.txt", "text/csv", "a,b\n1,2", false, ""},
		{3, "", "", "", "..", "", "\U000E0041", false, ""},
		{4, "", "", "", "", "", "", false, "A1/B2"},
		{4, "", "", "", "", "", "", false, "has space"},
		{5, "https://a", "https://b", "", "", "", "", false, "r"},
	} {
		f.Add(s.which, s.photoURL, s.fileURL, s.b64, s.name, s.mim, s.text, s.photo, s.ref)
	}
	f.Fuzz(func(t *testing.T, which uint8, photoURL, fileURL, b64, name, mim, text string, photo bool, ref string) {
		in := &Attach{}
		switch which % 6 {
		case 0:
			in.PhotoURL = photoURL
		case 1:
			in.FileURL = fileURL
		case 2:
			in.File = &InlineFile{Name: name, MIME: mim, Base64: b64, Photo: photo}
		case 3:
			in.TextFile = &TextFile{Name: name, Text: text, MIME: mim}
		case 4:
			in.MediaRef = ref
		default:
			in.PhotoURL, in.FileURL, in.MediaRef = photoURL, fileURL, ref
		}
		a, err := checkAttach(in)
		if err != nil {
			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("a refusal that is not an *Error: %T", err)
			}
			return
		}
		_ = a.identity()
		_ = a.warnings()
		_ = a.content()
		req := a.request()
		d := a.describe()
		// The draft's description is one line, whatever the sender wrote.
		if a.kind != attachMediaRef && strings.ContainsAny(d, "\n\r\u2028\u2029\u0085") {
			t.Fatalf("a description with a line break: %q", d)
		}
		switch a.kind {
		case attachPhotoURL, attachFileURL:
			if len(a.url) > maxURL || strings.IndexFunc(a.url, func(r rune) bool { return r <= ' ' || r >= 0x7f }) >= 0 {
				t.Fatalf("an accepted link breaks its limits: %q", a.url)
			}
			if req.URL != a.url || req.Data != nil {
				t.Fatal("the request does not carry the link")
			}
		case attachFile, attachTextFile:
			if len(a.data) == 0 || len(a.data) > account.MaxAttachInline || !validName(a.name) || len(req.Data) != len(a.data) {
				t.Fatalf("an accepted file breaks its limits (%d bytes, name %q)", len(a.data), a.name)
			}
			if checkMIME(a.mime) != nil {
				t.Fatalf("an accepted file goes out with the type %q", a.mime)
			}
		case attachMediaRef:
			if !validRef(a.ref) {
				t.Fatal("an accepted media ref is not a ref")
			}
		}
	})
}
