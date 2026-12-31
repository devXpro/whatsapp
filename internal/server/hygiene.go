package server

import (
	"errors"
	"log"
	"net/http"
	"strings"

	"go.uber.org/zap"
)

// recovered answers 500 to a request whose handler panicked and logs only the route pattern ("GET /hub/v1/tab"),
// never the panic's value or stack: net/http would print both to stderr, outside logx, and a value may hold a
// person's data. http.ErrAbortHandler keeps its meaning (the connection is dropped without a log line).
func recovered(log *zap.Logger, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
				panic(v)
			}
			route := r.Pattern
			if route == "" {
				route = "unrouted"
			}
			log.Error("server: a request panicked", zap.String("route", route))
			http.Error(w, "internal error", http.StatusInternalServerError)
		}()
		h.ServeHTTP(w, r)
	})
}

// ErrorLog is the http.Server's ErrorLog: one fixed line per message with its kind, never the message itself (it
// may carry a client address, a header or a panic value).
func ErrorLog(l *zap.Logger) *log.Logger {
	if l == nil {
		l = zap.NewNop()
	}
	return log.New(errorLogWriter{l}, "", 0)
}

type errorLogWriter struct{ log *zap.Logger }

// errorKinds are the net/http messages worth telling apart, by their fixed prefix.
var errorKinds = []struct{ prefix, kind string }{
	{"http: panic serving", "panic"},
	{"http: TLS handshake error", "tls_handshake"},
	{"http: Accept error", "accept"},
	{"http: superfluous response.WriteHeader", "superfluous_write_header"},
	{"http: response.Write on hijacked connection", "write_hijacked"},
	{"http2:", "http2"},
}

func (w errorLogWriter) Write(p []byte) (int, error) {
	kind := "other"
	for _, k := range errorKinds {
		if strings.HasPrefix(string(p), k.prefix) {
			kind = k.kind
			break
		}
	}
	w.log.Warn("server: http error", zap.String("kind", kind))
	return len(p), nil
}
