package logx

import "strings"

// unrecognised stands in for a message that is not one of whatsmeow's own constants.
const unrecognised = "unrecognised message"

// safeMessage turns a whatsmeow format string (or a zerolog message) into a log message. Arguments are never
// formatted in: every verb becomes "{}". The result is kept only when it is one of the library's own messages
// (knownMessages, checked against the vendored source by TestKnownMessagesMatchVendor), so a message built from data,
// by a new version of the library or by anyone else, is replaced by a fixed text and cannot carry a JID, a name or a
// text into a log.
func safeMessage(format string) string {
	msg := maskVerbs(format)
	if _, ok := knownMessages[msg]; ok {
		return msg
	}
	return unrecognised
}

// maskVerbs replaces each formatting verb ("%s", "%d", "%+v", "%[1]*d"...) by "{}" and "%%" by "%". It never reads
// an argument.
func maskVerbs(format string) string {
	var b strings.Builder
	for i := 0; i < len(format); i++ {
		c := format[i]
		if c != '%' {
			b.WriteByte(c)
			continue
		}
		if i+1 < len(format) && format[i+1] == '%' {
			b.WriteByte('%')
			i++
			continue
		}
		j := i + 1
		for j < len(format) && strings.IndexByte("+-# 0123456789.*[]", format[j]) >= 0 {
			j++
		}
		if j < len(format) {
			j++ // the verb itself
		}
		b.WriteString("{}")
		i = j - 1
	}
	return b.String()
}
