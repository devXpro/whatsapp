// Package server is the module's HTTP face: health, the hub's /hub/v1 endpoints (status, setup, delete, person
// delete, usage, the tab with its page and actions, the form "pair") and the MCP tools. Every door but health checks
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
	// maxHubBody bounds the body of a setup PUT and of a tab action.
	maxHubBody = 8 << 10
	// maxFormBody bounds the body of a form: one value of at most contract.FormMaxValueBytes, escaped.
	maxFormBody = 64 << 10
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

	tab := func(h http.HandlerFunc) http.Handler { return v.Middleware(contract.ScopeTab)(h) }
	mux.Handle("GET "+contract.PathTab, tab(s.tab))
	mux.Handle("GET "+contract.PathTabPage, tab(s.tabPage))
	mux.Handle("POST "+contract.PathTabAction, tab(s.tabAction))
	form := func(h http.HandlerFunc) http.Handler { return v.Middleware(contract.ScopeForm)(h) }
	mux.Handle("GET "+contract.PathForm, form(s.form))
	mux.Handle("POST "+contract.PathForm, form(s.formSubmit))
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

// setup: the module has no setup fields (the link is made in the tab). A PUT with values names keys that do not
// exist: 400.
func (s *server) setup(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPut {
		var req contract.SetupRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxHubBody))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil || len(req.Values) > 0 {
			invalid(w, "this module has no setup fields")
			return
		}
	}
	writeJSON(w, http.StatusOK, contract.SetupState{Fields: map[string]bool{}, Configured: true})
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

// tab answers the person's tab in the language of Accept-Language.
func (s *server) tab(w http.ResponseWriter, r *http.Request) {
	c, ok := caller(r.Context())
	if !ok {
		invalid(w, "no person")
		return
	}
	writeJSON(w, http.StatusOK, s.svc.Tab(r.Context(), c, r.Header.Get("Accept-Language")))
}

// tabPage answers the page of the person's row, or 404 gone for any other row.
func (s *server) tabPage(w http.ResponseWriter, r *http.Request) {
	c, ok := caller(r.Context())
	if !ok {
		invalid(w, "no person")
		return
	}
	q := r.URL.Query()
	page, err := s.svc.Page(r.Context(), c, r.Header.Get("Accept-Language"), q.Get("section"), q.Get("row"))
	if !s.tabFailed(w, err) {
		writeJSON(w, http.StatusOK, page)
	}
}

// tabAction runs an action of the person's row: 200 with the tab as it is now, or a 4xx with a sentence the hub
// shows.
func (s *server) tabAction(w http.ResponseWriter, r *http.Request) {
	c, ok := caller(r.Context())
	if !ok {
		invalid(w, "no person")
		return
	}
	var req contract.TabActionRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxHubBody)).Decode(&req); err != nil {
		invalid(w, "The request is not a tab action.")
		return
	}
	res, err := s.svc.TabAction(r.Context(), c, r.Header.Get("Accept-Language"), req)
	if !s.tabFailed(w, err) {
		writeJSON(w, http.StatusOK, res)
	}
}

// tabFailed answers err, if there is one: a refusal with its status, anything else as an internal error.
func (s *server) tabFailed(w http.ResponseWriter, err error) bool {
	var refusal *core.TabRefusal
	switch {
	case err == nil:
		return false
	case errors.As(err, &refusal):
		writeJSON(w, refusal.Status, hubError{Error: refusal.Code, Message: refusal.Message})
	default:
		s.log.Error("a tab call failed", zap.String("kind", kind(err)))
		writeJSON(w, http.StatusInternalServerError, hubError{Error: "internal", Message: "Something went wrong."})
	}
	return true
}

// form answers what a form needs now. The action that opened it is in the query: section, row and action.
func (s *server) form(w http.ResponseWriter, r *http.Request) {
	c, ok := caller(r.Context())
	if !ok {
		invalid(w, "no person")
		return
	}
	q := r.URL.Query()
	st, err := s.svc.Form(r.Context(), c, r.Header.Get("Accept-Language"), r.PathValue("form"),
		contract.TabActionRequest{Section: q.Get("section"), Row: q.Get("row"), Action: q.Get("action")})
	if !s.formFailed(w, err) {
		writeJSON(w, http.StatusOK, st)
	}
}

// formSubmit takes the values of a form: 200 with the tab as it is now, or a 4xx with a sentence the hub shows and,
// when it is about one field, its key. Nothing of the values is logged.
func (s *server) formSubmit(w http.ResponseWriter, r *http.Request) {
	c, ok := caller(r.Context())
	if !ok {
		invalid(w, "no person")
		return
	}
	var req contract.FormRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxFormBody)).Decode(&req); err != nil {
		invalid(w, "The request is not a form.")
		return
	}
	res, err := s.svc.FormSubmit(r.Context(), c, r.Header.Get("Accept-Language"), r.PathValue("form"), req)
	if !s.formFailed(w, err) {
		writeJSON(w, http.StatusOK, res)
	}
}

// formFailed answers err, if there is one: a refusal as a contract.FormRefusal, anything else as an internal error.
func (s *server) formFailed(w http.ResponseWriter, err error) bool {
	var refusal *core.FormRefusal
	switch {
	case err == nil:
		return false
	case errors.As(err, &refusal):
		writeJSON(w, refusal.Status, contract.FormRefusal{Error: refusal.Code, Message: refusal.Message,
			Field: refusal.Field})
	default:
		s.log.Error("a form call failed", zap.String("kind", kind(err)))
		writeJSON(w, http.StatusInternalServerError, hubError{Error: "internal", Message: "Something went wrong."})
	}
	return true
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
