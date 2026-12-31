package logx

import (
	waLog "go.mau.fi/whatsmeow/util/log"
	"go.uber.org/zap"
)

// WADebugForTests is WA with Debug on. It exists in test builds only: no production code can switch Debug on.
func WADebugForTests(base *zap.Logger) waLog.Logger {
	return &waLogger{base: base, debug: true}
}
