package logx

import (
	"strings"

	waLog "go.mau.fi/whatsmeow/util/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// maxModule is the longest sub-logger path that is kept.
const maxModule = 64

// WA returns whatsmeow's logger interface over base. whatsmeow hands its loggers a format string and arguments, and
// the arguments carry JIDs, phone numbers, push names, whole stanzas and the QR string (SEC1 section 3), so:
//
//   - Debug is dropped always;
//   - the sub-loggers "Recv" and "Send" (whole stanzas, both directions) and every sub-logger under them are
//     dropped at every level;
//   - an argument is never formatted into anything: the line carries the format string with each verb masked as
//     "{}" (see safeMessage) and the sub-logger path as the "module" field, nothing else.
func WA(base *zap.Logger) waLog.Logger {
	return &waLogger{base: base}
}

type waLogger struct {
	base   *zap.Logger
	module string
	mute   bool // under "Recv" or "Send": drops everything
	debug  bool // set only by tests of this package (export_test.go)
}

func (l *waLogger) Errorf(format string, _ ...any) { l.emit(zapcore.ErrorLevel, format) }
func (l *waLogger) Warnf(format string, _ ...any)  { l.emit(zapcore.WarnLevel, format) }
func (l *waLogger) Infof(format string, _ ...any)  { l.emit(zapcore.InfoLevel, format) }
func (l *waLogger) Debugf(format string, _ ...any) {
	if l.debug {
		l.emit(zapcore.DebugLevel, format)
	}
}

func (l *waLogger) Sub(module string) waLog.Logger {
	sub := *l
	sub.mute = l.mute || dumpModule(module)
	sub.module = safeModule(l.module, module)
	return &sub
}

func (l *waLogger) emit(level zapcore.Level, format string) {
	if l.mute {
		return
	}
	ce := l.base.Check(level, safeMessage(format))
	if ce == nil {
		return
	}
	if l.module != "" {
		ce.Write(zap.String("module", l.module))
		return
	}
	ce.Write()
}

// dumpModule reports whether a sub-logger name is, or has a segment that is, "Recv" or "Send".
func dumpModule(module string) bool {
	for _, seg := range strings.Split(module, "/") {
		if strings.EqualFold(seg, "recv") || strings.EqualFold(seg, "send") {
			return true
		}
	}
	return false
}

// safeModule joins a parent path and a sub-logger name, keeping only names made of letters, digits, "_" and "-".
func safeModule(parent, module string) string {
	for _, r := range module {
		ok := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-'
		if !ok || len(module) > 32 {
			module = "?"
			break
		}
	}
	if parent != "" {
		module = parent + "/" + module
	}
	if len(module) > maxModule {
		return module[:maxModule]
	}
	return module
}
