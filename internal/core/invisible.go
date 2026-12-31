package core

import (
	"fmt"
	"strings"
	"unicode"
)

// Characters a person cannot see, or cannot tell from others. A draft shows the text exactly as it goes out, so what
// is invisible there would go out unseen: Unicode tag characters are refused outright in what the assistant writes
// (they have no use in a chat but to hide text), and every other invisible, look-alike or direction-changing
// character is shown escaped, with a warning line. The send takes the text back as the draft shows it (escaped), so
// the client's approval dialog shows the escapes too. Texts, names and file names written by others are answered with
// the same escapes, so that nothing hidden in them reaches the assistant unmarked.

// tagChar reports a Unicode tag character, U+E0000..U+E007F: invisible in every common client.
func tagChar(r rune) bool { return r >= 0xE0000 && r <= 0xE007F }

// hasTags reports whether s holds a Unicode tag character.
func hasTags(s string) bool { return strings.IndexFunc(s, tagChar) >= 0 }

func tagsRefused(what string) error {
	return &Error{Code: "invisible_text", Words: what + " holds Unicode tag characters (U+E0000 to U+E007F). They " +
		"are invisible in chats, so the person could not see what goes out; remove them. (This also refuses the " +
		"tag-sequence flags of England, Scotland and Wales.)"}
}

// maxMarks is how many combining marks in a row one character carries visibly; the ones beyond are hidden: a
// longer stack hides data in a smear no one reads mark by mark.
const maxMarks = 4

// selector reports a variation selector: U+FE00..U+FE0F, U+E0100..U+E01EF and the Mongolian free variation
// selectors. They change how the character before them is drawn, or nothing at all.
func selector(r rune) bool {
	return r >= 0xFE00 && r <= 0xFE0F || r >= 0xE0100 && r <= 0xE01EF || r >= 0x180B && r <= 0x180D || r == 0x180F
}

// invisible reports a character the person never sees, wherever it stands: a format character (zero-width space,
// joiner and non-joiner, the word joiner, LRM and RLM, the bidi embeddings, overrides and isolates, the BOM, the soft
// hyphen, the tag characters…), a control character other than tab and line breaks, any space but U+0020 (they look
// like it), the line and paragraph separators, the Hangul fillers, the Khmer inherent vowels, the braille blank, the
// combining grapheme joiner, and a variation selector (an emoji's U+FE0F is judged in its place, by hiddenMask).
func invisible(r rune) bool {
	switch r {
	case '\t', '\n', '\r', ' ':
		return false
	case 0x034F, 0x115F, 0x1160, 0x17B4, 0x17B5, 0x2800, 0x3164, 0xFFA0:
		return true
	}
	return selector(r) || unicode.In(r, unicode.Cf, unicode.Cc, unicode.Zs, unicode.Zl, unicode.Zp)
}

// picture reports a visible symbol an emoji selector, a zero-width joiner or a skin tone may follow.
func picture(r rune) bool {
	switch r {
	case 0x203C, 0x2049, 0x2139, 0x2194, 0x25B6, 0x25C0, 0x25FB, 0x25FC, 0x25FD, 0x25FE, 0x3030, 0x303D:
		return true // emoji that are not in So: ‼ ⁉ ℹ ↔ ▶ ◀ ◻ ◼ ◽ ◾ 〰 〽
	}
	return unicode.Is(unicode.So, r) && !invisible(r)
}

// skinTone reports an emoji skin tone modifier.
func skinTone(r rune) bool { return r >= 0x1F3FB && r <= 0x1F3FF }

// keycapBase reports a character that starts a keycap emoji: it, U+FE0F, U+20E3.
func keycapBase(r rune) bool { return r >= '0' && r <= '9' || r == '#' || r == '*' }

// mark reports a combining mark that stacks on the character before it (not a variation selector).
func mark(r rune) bool { return unicode.In(r, unicode.Mn, unicode.Me) && !selector(r) }

// hiddenMask reports, for each character of rs, whether the person does not see it. Beyond the invisible ones: an
// emoji presentation selector U+FE0F is visible right after a visible symbol (❤\uFE0F) or as a keycap's (1\uFE0F\u20E3); a
// zero-width joiner between two emoji (a family, a profession) is part of a visible picture; and combining marks
// beyond maxMarks in a row are hidden.
func hiddenMask(rs []rune) []bool {
	hide := make([]bool, len(rs))
	marks := 0
	for i, r := range rs {
		switch {
		case r == 0xFE0F:
			keycap := i > 0 && keycapBase(rs[i-1]) && i+1 < len(rs) && rs[i+1] == 0x20E3
			hide[i] = i == 0 || hide[i-1] || !picture(rs[i-1]) && !keycap
		case r == 0x200D:
			j := i - 1
			for j >= 0 && !hide[j] && (rs[j] == 0xFE0F || skinTone(rs[j])) {
				j-- // an emoji's selector or skin tone belongs to the emoji before the joiner
			}
			hide[i] = j < 0 || hide[j] || !picture(rs[j]) || i+1 >= len(rs) || !picture(rs[i+1])
		case mark(r):
			marks++
			hide[i] = marks > maxMarks || invisible(r)
		default:
			hide[i] = invisible(r)
		}
		if !mark(r) && !selector(r) {
			marks = 0
		}
	}
	return hide
}

// hidden counts the characters of s the person does not see, with their code points, each once, in order.
func hidden(s string) (n int, points []string) {
	rs := []rune(s)
	seen := map[rune]bool{}
	for i, h := range hiddenMask(rs) {
		if !h {
			continue
		}
		n++
		if r := rs[i]; !seen[r] {
			seen[r] = true
			points = append(points, codePoint(r))
		}
	}
	return n, points
}

// escapeOpen opens an escape; a literal one is escaped too, so every ⟦ shown starts an escape.
const escapeOpen = '⟦'

// reveal shows every character of s the person does not see as its code point in brackets, ⟦U+200B⟧, and a literal
// ⟦ as ⟦U+27E6⟧: no two texts are shown alike, so the shown text stands for exactly one text that goes out (the
// send's arguments carry it).
func reveal(s string) string {
	shown, _ := revealCut(s, -1)
	return shown
}

// revealCut is reveal(s) cut after at most limit bytes (no limit when negative), never inside a character or an
// escape, with the number of characters of s left out.
func revealCut(s string, limit int) (string, int) {
	rs := []rune(s)
	hide := hiddenMask(rs)
	var b strings.Builder
	for i, r := range rs {
		part := string(r)
		if r == escapeOpen || hide[i] {
			part = "⟦" + codePoint(r) + "⟧"
		}
		if limit >= 0 && b.Len()+len(part) > limit {
			return b.String(), len(rs) - i
		}
		b.WriteString(part)
	}
	return b.String(), 0
}

func codePoint(r rune) string { return fmt.Sprintf("U+%04X", r) }

// hiddenWarning is the draft's warning line about the hidden characters of a text, "" when it has none.
func hiddenWarning(what, s string) string {
	n, points := hidden(s)
	if n == 0 {
		return ""
	}
	return fmt.Sprintf("Warning: %s holds %d invisible, look-alike or direction-changing character(s) (%s). They "+
		"are shown as ⟦U+…⟧ below and go out as they are: ask the person whether they are meant.\n", what, n,
		strings.Join(points, ", "))
}
