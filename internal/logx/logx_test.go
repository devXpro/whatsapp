package logx

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestRedacts(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, zapcore.InfoLevel)
	l.Info("got self", zap.String("jid", "15550100123@s.whatsapp.net"), zap.Int("workers", 2))
	l.With(zap.String("Phone", "+15550100123")).Warn("with", zap.String("text", "a private text"))
	l.Debug("below the level", zap.String("x", "debug-line"))
	l.Warn("a send", zap.String("url", "https://example.com/secret-link"), zap.String("file_name", "secret.pdf"),
		zap.String("type", "PAIR_FAIL_X"), zap.String("pairing_code", "ABCD-EFGH"), zap.String("push_name", "Anna"))
	require.NoError(t, l.Sync())

	out := buf.String()
	for _, secret := range []string{"15550100123", "a private text", "debug-line", "secret-link", "secret.pdf", "ABCD-EFGH",
		"Anna"} {
		assert.NotContains(t, out, secret)
	}
	assert.Contains(t, out, Redacted)
	assert.Contains(t, out, `"workers":2`)
	assert.Contains(t, out, "PAIR_FAIL_X", "other fields stay")
}

func TestKeepsErrorsOfOurOwnCode(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, zapcore.InfoLevel)
	l.Error("open failed", zap.Error(assert.AnError))
	assert.Contains(t, buf.String(), assert.AnError.Error())
}

// TestNoDumpsOfValues guards the rule that the module never logs a value it has not chosen field by field: no
// zap.Any, zap.Reflect or zap.Stringer (they print a whole struct, a message or a stanza with it).
func TestNoDumpsOfValues(t *testing.T) {
	root := filepath.Join("..", "..")
	banned := []string{"zap.Any(", "zap.Reflect(", "zap.Stringer(", "zap.Object(", "slog.Any("}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "vendor" || d.Name() == ".git") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "logx_test.go") {
			return nil
		}
		src, err := os.ReadFile(path) //nolint:gosec // G304: the repo's own sources
		if err != nil {
			return err
		}
		for _, b := range banned {
			assert.NotContains(t, string(src), b, path)
		}
		return nil
	})
	require.NoError(t, err)
}
