// Package logx makes the module's logger: JSON lines on stdout, through a core that blanks every field whose key
// names personal data, whoever logs it. The module never logs a phone number, a JID, a pairing code, a QR string, a
// message text or a chat name in the first place; whatsmeow logs through the adapters of this package (WA for its
// waLog interface, ZerologSink for the zerolog logger it finds in a context), which never pass an argument on; the
// core is the second line.
package logx

import (
	"io"
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Redacted replaces the value of a field whose key names personal data.
const Redacted = "[redacted]"

// sensitive are the field keys whose values never reach a log line.
var sensitive = map[string]bool{
	"username": true, "first_name": true, "last_name": true, "name": true, "push_name": true, "title": true,
	"subject": true, "phone": true, "phone_number": true, "jid": true, "lid": true, "pn_jid": true, "lid_jid": true,
	"chat_jid": true, "sender": true, "address": true, "code": true, "pairing_code": true, "qr": true,
	"password": true, "hash": true, "key": true, "secret": true, "token": true, "message": true, "text": true,
	"body": true, "caption": true, "url": true, "file_name": true,
}

// New returns a logger that writes JSON lines to w at level and up.
func New(w io.Writer, level zapcore.Level) *zap.Logger {
	enc := zap.NewProductionEncoderConfig()
	enc.TimeKey = "time"
	enc.EncodeTime = zapcore.ISO8601TimeEncoder
	core := zapcore.NewCore(zapcore.NewJSONEncoder(enc), zapcore.AddSync(w), level)
	return zap.New(redactor{core})
}

// redactor is a zapcore.Core that blanks sensitive fields before the wrapped core sees them.
type redactor struct{ zapcore.Core }

func (r redactor) With(fields []zapcore.Field) zapcore.Core {
	return redactor{r.Core.With(redact(fields))}
}

func (r redactor) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if r.Enabled(e.Level) {
		return ce.AddCore(e, r)
	}
	return ce
}

func (r redactor) Write(e zapcore.Entry, fields []zapcore.Field) error {
	return r.Core.Write(e, redact(fields))
}

func redact(fields []zapcore.Field) []zapcore.Field {
	out := fields
	copied := false
	for i, f := range fields {
		if !sensitive[strings.ToLower(f.Key)] {
			continue
		}
		if !copied {
			out = append([]zapcore.Field(nil), fields...)
			copied = true
		}
		out[i] = zap.String(f.Key, Redacted)
	}
	return out
}
