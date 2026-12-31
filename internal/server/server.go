// Package server is the module's HTTP face: health, the hub's /hub/v1 endpoints (status, the person's setup, delete,
// person delete, usage) and the MCP tools. Every door but health checks
// the hub's signed identity before anything is routed (family-hub docs/CONTRACT.md); the person is only ever the
// identity's own sub, so a person reaches only their own WhatsApp.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.uber.org/zap"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/core"
)

const (
	// maxPerson bounds a person id in the path.
	maxPerson = 256
	// maxHubBody bounds the body of a setup PUT.
	maxHubBody = 8 << 10
)

// Config is what the handler needs.
type Config struct {
	Service  *core.Service
	Verifier *contract.Verifier
	Log      *zap.Logger
	Version  string
}

type server struct {
	svc     *core.Service
	log     *zap.Logger
	version string
	usage   *usageCache
}

// New returns the module's HTTP handler.
func New(cfg Config) http.Handler {
	s := &server{svc: cfg.Service, log: cfg.Log, version: cfg.Version,
		usage: &usageCache{src: cfg.Service, now: time.Now}}
	if s.log == nil {
		s.log = zap.NewNop()
	}
	v := cfg.Verifier
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)

	// Stateless: a tool runs with the context of its own request, so its caller is that request's identity. One
	// server serves every request.
	tools := s.mcpServer()
	mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return tools },
		&mcp.StreamableHTTPOptions{Stateless: true})
	mux.Handle("/mcp", v.Middleware(contract.ScopeMCP)(mcpHandler))

	mux.Handle("GET "+contract.PathStatus, v.Middleware(contract.ScopeStatus)(http.HandlerFunc(s.status)))
	setup := v.Middleware(contract.ScopeSetup)(http.HandlerFunc(s.setup))
	mux.Handle("GET "+contract.PathSetup, setup)
	mux.Handle("PUT "+contract.PathSetup, setup)
	mux.Handle("DELETE "+contract.PathAccount, v.Middleware(contract.ScopeDelete)(http.HandlerFunc(s.deleteAccount)))
	mux.Handle("DELETE "+contract.PathPerson, v.Middleware(contract.ScopeDelete)(http.HandlerFunc(s.deletePerson)))
	mux.Handle("GET "+contract.PathUsage, v.Middleware(contract.ScopeUsage)(http.HandlerFunc(s.serveUsage)))
	return recovered(s.log, mux)
}

// caller is the verified person of the request; false when the identity names no account or person.
func caller(ctx context.Context) (core.Caller, bool) {
	c, ok := contract.ClaimsFromContext(ctx)
	if !ok || c.Account == "" || c.Subject == "" {
		return core.Caller{}, false
	}
	return core.Caller{Acc: c.Account, Sub: c.Subject}, true
}

// hubError is the error body of the /hub/v1 endpoints.
type hubError struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

func invalid(w http.ResponseWriter, message string) {
	writeJSON(w, http.StatusBadRequest, hubError{Error: "invalid", Message: message})
}

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.svc.Healthy(ctx); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	_, _ = w.Write([]byte("ok"))
}

// status answers for the person who looks: their own WhatsApp.
func (s *server) status(w http.ResponseWriter, r *http.Request) {
	c, ok := caller(r.Context())
	if !ok {
		invalid(w, "no person")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	writeJSON(w, http.StatusOK, s.svc.Status(ctx, c))
}

// setup is the person's own setup: linking their WhatsApp by a pairing code (core.Service.Setup, PutSetup). A PUT
// with a key that is not the phone is a 400; the values are never logged.
func (s *server) setup(w http.ResponseWriter, r *http.Request) {
	c, ok := caller(r.Context())
	if !ok {
		invalid(w, "no person")
		return
	}
	if r.Method != http.MethodPut {
		writeJSON(w, http.StatusOK, s.svc.Setup(r.Context(), c))
		return
	}
	var req contract.SetupRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxHubBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		invalid(w, "The request is not a setup.")
		return
	}
	st, err := s.svc.PutSetup(r.Context(), c, req.Values)
	var refusal *core.SetupRefusal
	if errors.As(err, &refusal) {
		invalid(w, refusal.Message)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *server) deleteAccount(w http.ResponseWriter, r *http.Request) {
	c, _ := contract.ClaimsFromContext(r.Context())
	if c.Account == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if err := s.svc.DeleteAccount(r.Context(), c.Account); err != nil {
		s.log.Error("an account could not be deleted", zap.String("kind", kind(err)))
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	s.log.Info("account deleted")
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) deletePerson(w http.ResponseWriter, r *http.Request) {
	c, _ := contract.ClaimsFromContext(r.Context())
	person := r.PathValue("person")
	// The hub names the person being erased in sub too (family-hub docs/CONTRACT.md, "Person delete").
	if c.Account == "" || person == "" || len(person) > maxPerson || !utf8.ValidString(person) || person != c.Subject {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if err := s.svc.DeletePerson(r.Context(), c.Account, person); err != nil {
		s.log.Error("a person could not be deleted", zap.String("kind", kind(err)))
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	s.log.Info("person deleted")
	w.WriteHeader(http.StatusNoContent)
}

// kind names an error for a log line without its words (they could hold what a worker saw).
func kind(err error) string {
	var e *core.Error
	switch {
	case errors.As(err, &e):
		return e.Code
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "other"
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
