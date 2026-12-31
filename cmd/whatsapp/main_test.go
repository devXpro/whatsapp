//go:build !e2e

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/core"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/worker"
)

func TestRunUnknownCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	assert.Equal(t, 2, run([]string{"bogus"}, &stdout, &stderr))
	assert.Contains(t, stderr.String(), `unknown command "bogus"`)
	assert.Empty(t, stdout.String())
}

// TestServeWithoutEnvironment: serve without the deployer's files stops at once with one JSON log line.
func TestServeWithoutEnvironment(t *testing.T) {
	t.Setenv("HUB_KEK_FILE", "")
	t.Setenv("HUB_DB_URL_FILE", "")
	for _, args := range [][]string{nil, {"serve"}} {
		var stdout, stderr bytes.Buffer
		assert.Equal(t, 1, run(args, &stdout, &stderr))
		assert.Empty(t, stderr.String())
		line := strings.TrimSpace(stdout.String())
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry), line)
		assert.Equal(t, "whatsapp stopped", entry["msg"])
		assert.Equal(t, "serve", entry["command"])
	}
}

// TestProductionOpener: a binary built without the e2e tag opens the real worker.
func TestProductionOpener(t *testing.T) {
	assert.Equal(t, reflect.ValueOf(worker.NewOpener).Pointer(), reflect.ValueOf(newOpener).Pointer())
	assert.Equal(t, defaultListen, listenAddr())
}

// TestMediaFitsAFrame: what the core fetches for one call fits the worker's IPC answer.
func TestMediaFitsAFrame(t *testing.T) {
	assert.LessOrEqual(t, int64(core.MaxDownload), int64(ipc.MaxMedia))
	assert.Less(t, int64(ipc.MaxMedia)*4/3+64<<10, int64(ipc.MaxFrame), "base64 of MaxMedia plus the envelope")
}

func TestDatabaseName(t *testing.T) {
	for raw, want := range map[string]string{
		"mongodb://u:p@db:27017/wa_mod?authSource=admin": "wa_mod",
		"mongodb://db:27017":                             defaultDatabase,
		"mongodb://db:27017/":                            defaultDatabase,
		"::not a url":                                    defaultDatabase,
	} {
		assert.Equal(t, want, databaseName(raw), raw)
	}
}

// TestHTTPServerHygiene: net/http's own log is filtered, slow clients are bounded, streaming answers are not.
func TestHTTPServerHygiene(t *testing.T) {
	srv := httpServer(":0", http.NotFoundHandler(), nil)
	assert.NotNil(t, srv.ErrorLog)
	assert.Positive(t, srv.ReadHeaderTimeout)
	assert.GreaterOrEqual(t, srv.ReadTimeout, 5*time.Minute, "longer than the longest handler")
	assert.Positive(t, srv.IdleTimeout)
	assert.Zero(t, srv.WriteTimeout)
}
