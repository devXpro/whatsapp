package core

import (
	"strings"
	"testing"
)

// TestRevealShowsEveryHiddenClass: every class of character a person cannot see, or cannot tell from another, is
// shown escaped, and the emoji sequences that draw a visible picture stay as they are (SR M1).
func TestRevealShowsEveryHiddenClass(t *testing.T) {
	for name, tc := range map[string]struct{ in, want string }{
		"variation selector supplement": {"ok\U000E0153", "ok⟦U+E0153⟧"},
		"variation selector":            {"a\uFE01b", "a⟦U+FE01⟧b"},
		"text presentation selector":    {"❤\uFE0E", "❤⟦U+FE0E⟧"},
		"emoji selector after a letter": {"a\uFE0F", "a⟦U+FE0F⟧"},
		"emoji selector first":          {"\uFE0Fa", "⟦U+FE0F⟧a"},
		"two emoji selectors":           {"❤\uFE0F\uFE0F", "❤\uFE0F⟦U+FE0F⟧"},
		"mongolian selector":            {"a\u180Bb", "a⟦U+180B⟧b"},
		"tag characters":                {"a\U000E0041\U000E007F", "a⟦U+E0041⟧⟦U+E007F⟧"},
		"no-break space":                {"a\u00A0b", "a⟦U+00A0⟧b"},
		"en quad and thin spaces":       {"a\u2000\u2009b", "a⟦U+2000⟧⟦U+2009⟧b"},
		"narrow and math spaces":        {"a\u202F\u205Fb", "a⟦U+202F⟧⟦U+205F⟧b"},
		"ideographic and ogham space":   {"a\u3000\u1680b", "a⟦U+3000⟧⟦U+1680⟧b"},
		"line and paragraph separator":  {"a\u2028\u2029b", "a⟦U+2028⟧⟦U+2029⟧b"},
		"bidi controls":                 {"\u202Eabc\u2066\u2069\u200E\u061C", "⟦U+202E⟧abc⟦U+2066⟧⟦U+2069⟧⟦U+200E⟧⟦U+061C⟧"},
		"format characters":             {"a\u200B\u2060\uFEFF\u00AD\u2061", "a⟦U+200B⟧⟦U+2060⟧⟦U+FEFF⟧⟦U+00AD⟧⟦U+2061⟧"},
		"fillers":                       {"\u115F\u1160\u3164\uFFA0", "⟦U+115F⟧⟦U+1160⟧⟦U+3164⟧⟦U+FFA0⟧"},
		"khmer vowels, braille blank":   {"\u17B4\u17B5\u2800", "⟦U+17B4⟧⟦U+17B5⟧⟦U+2800⟧"},
		"grapheme joiner":               {"a\u034Fb", "a⟦U+034F⟧b"},
		"controls":                      {"a\x00\x1b\u0085b", "a⟦U+0000⟧⟦U+001B⟧⟦U+0085⟧b"},
		"marks beyond a small run":      {"e\u0301\u0302\u0303\u0304\u0305\u0306x\u0301", "e\u0301\u0302\u0303\u0304⟦U+0305⟧⟦U+0306⟧x\u0301"},
		"a literal escape":              {"⟦U+0041⟧", "⟦U+27E6⟧U+0041⟧"},
		"plain":                         {"Hello, мир! 1 + 2 = 3\n\tok", "Hello, мир! 1 + 2 = 3\n\tok"},
		"emoji presentation":            {"❤\uFE0F ☺\uFE0F ‼\uFE0F", "❤\uFE0F ☺\uFE0F ‼\uFE0F"},
		"keycap":                        {"1\uFE0F\u20E3 #\uFE0F\u20E3", "1\uFE0F\u20E3 #\uFE0F\u20E3"},
		"keycap selector alone":         {"1\uFE0F", "1⟦U+FE0F⟧"},
		"zwj family":                    {"👨\u200D👩\u200D👧", "👨\u200D👩\u200D👧"},
		"zwj with selector and tone":    {"🏳\uFE0F\u200D🌈 👍🏽\u200D❤", "🏳\uFE0F\u200D🌈 👍🏽\u200D❤"},
		"zwj between letters":           {"a\u200Db", "a⟦U+200D⟧b"},
		"zwj after a hidden symbol":     {"\u2800\u200D👍", "⟦U+2800⟧⟦U+200D⟧👍"},
		"selector after a hidden one":   {"\u2800\uFE0F", "⟦U+2800⟧⟦U+FE0F⟧"},
		"vietnamese":                    {"Tiếng Việt", "Tiếng Việt"},
		"decomposed vietnamese":         {"e\u0302\u0301", "e\u0302\u0301"},
	} {
		if got := reveal(tc.in); got != tc.want {
			t.Errorf("%s: reveal(%q) = %q, want %q", name, tc.in, got, tc.want)
		}
		if n, _ := hidden(reveal(tc.in)); n != 0 {
			t.Errorf("%s: %d hidden characters are left after reveal", name, n)
		}
	}
}

// TestVariationSelectorsAreShown is SR's proof of M1: a text that looks like "ok 👍" carries 16 variation
// selectors, one per byte of "SECRET 555-0100"; the draft must show and count them.
func TestVariationSelectorsAreShown(t *testing.T) {
	text := "ok 👍"
	for _, b := range []byte("SECRET 555-0100") {
		text += string(rune(0xE0100) + rune(b))
	}
	text += string(rune(0xFE01))
	shown := reveal(text)
	if !strings.Contains(shown, "⟦U+E0153⟧") || !strings.HasSuffix(shown, "⟦U+FE01⟧") {
		t.Errorf("the selectors are not shown: %q", shown)
	}
	if n, _ := hidden(text); n != 16 {
		t.Errorf("hidden counts %d, want 16", n)
	}
}

func TestRevealCut(t *testing.T) {
	shown, left := revealCut("ab\u200Bcd", 4)
	if shown != "ab" || left != 3 {
		t.Errorf("an escape is not cut in half: %q, %d left", shown, left)
	}
	shown, left = revealCut("abc", 3)
	if shown != "abc" || left != 0 {
		t.Errorf("%q, %d left", shown, left)
	}
	shown, left = revealCut("яяя", 5)
	if shown != "яя" || left != 1 {
		t.Errorf("a character is not cut in half: %q, %d left", shown, left)
	}
}
