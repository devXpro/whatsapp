package logx

import (
	"context"
	"errors"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

func TestZerologDropsBelowWarn(t *testing.T) {
	base, buf := newBuf(zapcore.DebugLevel)
	l := Zerolog(base)
	l.Trace().Str("message_id", markText).Msg("trace")
	l.Debug().Str("pn_jid", markJID).Msg("Saved chat DB LID migration timestamp")
	l.Info().Str("address", markJID).Msg("info")
	assert.Empty(t, buf.String())
}

// TestZerologPatternsOfSEC1 feeds the zerolog call sites of whatsmeow (message.go, appstate.go, store/sessioncache.go)
// with markers in every field.
func TestZerologPatternsOfSEC1(t *testing.T) {
	base, buf := newBuf(zapcore.DebugLevel)
	l := Zerolog(base)
	failure := errors.New("failed to send to " + markJID + ": " + markText)

	l.Warn().Err(failure).Msg("Failed to update app state, trying to apply conflicts and retry")
	l.Err(failure).Hex("ciphertext_hash", []byte(markText)).Str("message_id", "3EB0MARKERID").
		Msg("Failed to clear buffered event plaintext")
	l.Err(failure).Int("pair_count", 3).Msg("Failed to store phone number to LID mappings from sync message")
	l.Err(failure).Int64("lid_migration_timestamp", 1700000000).Msg("Failed to save chat DB LID migration timestamp")
	l.Err(failure).Str("pn_jid", markJID).Str("lid_jid", markLID).Msg("Failed to parse phone number from history sync")
	l.Err(failure).Str("address", markJID).Msg("Failed to deserialize session")
	l.Warn().Str("name", markName).Stringer("jid", nil).Interface("node", map[string]string{"text": markText}).
		Dict("d", zerolog.Dict().Str("x", markText)).Bytes("raw", []byte(markText)).Msg("Failed for " + markJID)
	l.Warn().Str("pair_count", markPhone).Int("count", 1).Msg(markText)
	l.Error().Msg(markName + " said " + markText)

	out := buf.String()
	assertClean(t, out, "zerolog")
	got := lines(t, buf)
	require.Len(t, got, 9)
	assert.Equal(t, "warn", got[0]["level"])
	assert.Equal(t, "Failed to update app state, trying to apply conflicts and retry", got[0]["msg"])
	assert.Equal(t, true, got[0]["failed"], "an error is only flagged, its text is gone")
	assert.Equal(t, "error", got[2]["level"])
	assert.EqualValues(t, 3, got[2]["pair_count"])
	assert.EqualValues(t, 1700000000, got[3]["lid_migration_timestamp"])
	for _, key := range []string{"pn_jid", "lid_jid", "address", "message_id", "ciphertext_hash", "name", "jid",
		"node", "raw", "d", "error"} {
		for _, g := range got {
			assert.NotContains(t, g, key)
		}
	}
	assert.Equal(t, unrecognised, got[6]["msg"], "a dynamic message is replaced")
	assert.NotContains(t, got[7], "pair_count", "an allowed key with a string value is dropped")
	assert.EqualValues(t, 1, got[7]["count"])
}

func TestZerologFromContext(t *testing.T) {
	base, buf := newBuf(zapcore.DebugLevel)
	ctx := WithZerolog(context.Background(), base)
	zerolog.Ctx(ctx).Err(errors.New(markJID)).Str("address", markJID).Msg("Failed to deserialize session")
	zerolog.Ctx(ctx).Debug().Str("address", markJID).Msg("Debug line")
	got := lines(t, buf)
	require.Len(t, got, 1)
	assert.Equal(t, "Failed to deserialize session", got[0]["msg"])
	assertClean(t, buf.String(), "ctx logger")
}

func TestZerologUnparsableEvent(t *testing.T) {
	base, buf := newBuf(zapcore.DebugLevel)
	n, err := zerologSink{base: base}.WriteLevel(zerolog.ErrorLevel, []byte("not json "+markText))
	require.NoError(t, err)
	assert.Equal(t, len("not json "+markText), n)
	got := lines(t, buf)
	require.Len(t, got, 1)
	assert.Equal(t, unrecognised, got[0]["msg"])
	assertClean(t, buf.String(), "unparsable")
}

func TestMaskVerbs(t *testing.T) {
	for in, want := range map[string]string{
		"Connected":             "Connected",
		"Got %d push names":     "Got {} push names",
		"Failed to get %s: %w":  "Failed to get {}: {}",
		"%+v and %[2]*d":        "{} and {}",
		"100%% sure":            "100% sure",
		"trailing %":            "trailing {}",
		"Failed to decode (%d)": "Failed to decode ({})",
	} {
		assert.Equal(t, want, maskVerbs(in), in)
	}
}

func TestSafeMessageKnownOnly(t *testing.T) {
	assert.Equal(t, "Failed to decrypt frame: {}", safeMessage("Failed to decrypt frame: %v"))
	assert.Equal(t, "Failed to decrypt frame: {}", safeMessage("Failed to decrypt frame: {}"))
	for _, in := range []string{"Connected, hello", "", "Failed to decrypt frame: " + markJID, markText} {
		assert.Equal(t, unrecognised, safeMessage(in), in)
	}
}
