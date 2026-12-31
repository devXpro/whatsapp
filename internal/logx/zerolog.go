package logx

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/rs/zerolog"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// allowedFields are the zerolog fields that reach a line, and only with a number or a boolean as the value: counts
// and a timestamp of whatsmeow's own, never an id, a JID or an address. Everything else is dropped.
var allowedFields = map[string]bool{"pair_count": true, "lid_migration_timestamp": true, "count": true}

// Zerolog returns a zerolog logger for whatsmeow's newer code, which logs through zerolog.Ctx(ctx) instead of its
// waLog interface (SEC1 section 3). It drops everything below Warn, every field outside allowedFields and the
// text of an "error" field (an error string can hold a JID; the line only says that the call failed), and it
// writes to base.
func Zerolog(base *zap.Logger) zerolog.Logger {
	return zerolog.New(zerologSink{base: base}).Level(zerolog.WarnLevel)
}

// WithZerolog returns ctx with the logger of Zerolog in it. whatsmeow's calls take their logger from the context
// they get, and a context without one logs nothing, so every ctx handed to the client carries this one.
func WithZerolog(ctx context.Context, base *zap.Logger) context.Context {
	l := Zerolog(base)
	return l.WithContext(ctx)
}

// zerologSink is the writer behind Zerolog: it reads each JSON event zerolog made and writes a safe one to zap.
type zerologSink struct{ base *zap.Logger }

func (s zerologSink) Write(p []byte) (int, error) {
	return s.WriteLevel(zerolog.WarnLevel, p)
}

func (s zerologSink) WriteLevel(level zerolog.Level, p []byte) (int, error) {
	if level < zerolog.WarnLevel {
		return len(p), nil
	}
	lvl := zapcore.WarnLevel
	if level > zerolog.WarnLevel {
		lvl = zapcore.ErrorLevel
	}
	msg := unrecognised
	var fields []zap.Field
	var event map[string]json.RawMessage
	if json.Unmarshal(p, &event) == nil {
		var text string
		if json.Unmarshal(event[zerolog.MessageFieldName], &text) == nil {
			msg = safeMessage(text)
		}
		for key, raw := range event {
			switch {
			case key == zerolog.ErrorFieldName:
				fields = append(fields, zap.Bool("failed", true))
			case allowedFields[key]:
				if f, ok := numberField(key, raw); ok {
					fields = append(fields, f)
				}
			}
		}
	}
	if ce := s.base.Check(lvl, msg); ce != nil {
		ce.Write(fields...)
	}
	return len(p), nil
}

// numberField makes a field of a JSON number or boolean; any other value is not taken.
func numberField(key string, raw json.RawMessage) (zap.Field, bool) {
	raw = bytes.TrimSpace(raw)
	var b bool
	if json.Unmarshal(raw, &b) == nil {
		return zap.Bool(key, b), true
	}
	var n json.Number
	if json.Unmarshal(raw, &n) != nil || len(raw) == 0 || raw[0] == '"' {
		return zap.Field{}, false
	}
	if i, err := n.Int64(); err == nil {
		return zap.Int64(key, i), true
	}
	if f, err := n.Float64(); err == nil {
		return zap.Float64(key, f), true
	}
	return zap.Field{}, false
}
