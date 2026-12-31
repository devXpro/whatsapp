package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func bufLog(b *bytes.Buffer) *zap.Logger {
	return zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(b),
		zapcore.DebugLevel))
}

// A handler's panic answers 500 and logs the route pattern, never the value.
func TestRecoveredLogsTheRouteOnly(t *testing.T) {
	var b bytes.Buffer
	mux := http.NewServeMux()
	mux.HandleFunc("GET /x/{person}", func(http.ResponseWriter, *http.Request) { panic("+44 7700 secret text") })
	h := recovered(bufLog(&b), mux)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/x/per_secret", nil))
	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Contains(t, b.String(), `"route":"GET /x/{person}"`)
	assert.NotContains(t, b.String(), "secret")

	// http.ErrAbortHandler keeps its meaning.
	abort := recovered(bufLog(&b), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
		abort.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	})
}

// net/http's own messages are logged by kind only.
func TestErrorLogKeepsOnlyTheKind(t *testing.T) {
	var b bytes.Buffer
	l := ErrorLog(bufLog(&b))
	l.Printf("http: panic serving 203.0.113.7:4242: secret value\ngoroutine 1 [running]:")
	l.Printf("http: TLS handshake error from 203.0.113.7:1: secret")
	l.Printf("something else entirely: secret")
	out := b.String()
	assert.NotContains(t, out, "secret")
	assert.NotContains(t, out, "203.0.113.7")
	assert.Contains(t, out, `"kind":"panic"`)
	assert.Contains(t, out, `"kind":"tls_handshake"`)
	assert.Contains(t, out, `"kind":"other"`)
	ErrorLog(nil).Print("no logger is no panic")
}
