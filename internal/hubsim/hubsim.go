// Package hubsim is the Family Hub's part of the workers for the module's end-to-end tests: it polls the module's
// requests channel and answers workers.create, workers.list and workers.delete as the hub does (family-hub
// docs/CONTRACT.md, "Module requests" and "Workers"), but a worker is a local process of the module's binary instead
// of a container. The module cannot tell the difference: what it gets is signed, shaped and refused as the hub's.
//
// A process is no container: it shares the test's network and files. What a worker is given (its environment and
// arguments) is the contract's, what a container would keep from it is not checked here.
//
// Only tests import it. workers.hold, which the module does not use, is answered as an unknown op.
package hubsim

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/devXpro/family-hub/pkg/contract"
)

const (
	// pollWait is the wait_s of a poll, the hub's own.
	pollWait = contract.RequestsMaxWait
	// retryEvery is the pause after a failed poll. The hub's grows from 1 s to 30 s; the tests restart the module
	// and need not wait for that.
	retryEvery = 200 * time.Millisecond
	// repostEvery is how soon a remembered result goes out again for a request that is handed out again.
	repostEvery = contract.RequestResendSeconds * time.Second
	// deleteGrace is what the deployer gives a worker between SIGTERM and SIGKILL when it is deleted.
	deleteGrace = 5 * time.Second
	releaseWait = 10 * time.Second
)

var (
	hubID    = regexp.MustCompile(`^[a-z0-9]{1,16}_[a-z0-9]{1,64}$`)
	workerID = regexp.MustCompile(`^w-[0-9a-f]{16}$`)
)

// Config is what a Hub needs.
type Config struct {
	ModuleURL string // the module's main process: what the hub calls, and the workers' HUB_MODULE_URL
	ModuleID  string
	Issuer    string
	Signer    *contract.Signer
	// Workers are the kinds of hub-module.yaml. A worker runs its kind's command with Binary in place of the image's
	// program; a kind's limit starts as the hub's own default.
	Workers map[string]contract.Worker
	Binary  string
	Env     []string  // added to a worker's environment
	Output  io.Writer // the workers' stdout and stderr
}

// Worker is a worker that runs.
type Worker struct {
	contract.WorkerInfo
	PID  int
	Env  []string
	Args []string
}

// worker is a worker and its process.
type worker struct {
	Worker
	cmd  *exec.Cmd
	gone chan struct{} // closed once the process ended and the worker is forgotten
}

// answer is a request the hub has taken: an id runs once.
type answer struct {
	op     string
	done   bool
	result contract.RequestResult
	posted time.Time
}

// Hub polls one module and runs its workers; it is safe for concurrent use.
type Hub struct {
	cfg    Config
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.Mutex
	limits      map[string]int
	denied      map[string]bool // "<account>/<person>" who may not use the module
	unavailable string
	createDelay time.Duration
	lose        int
	workers     map[string]*worker
	seen        map[string]*answer
}

// Start starts polling the module, which may not be up yet. Close ends it.
func Start(cfg Config) *Hub {
	h := &Hub{cfg: cfg, limits: map[string]int{}, denied: map[string]bool{}, workers: map[string]*worker{},
		seen: map[string]*answer{}}
	for kind, w := range cfg.Workers {
		h.limits[kind] = min(w.Max, contract.WorkerDefaultLimit)
	}
	h.ctx, h.cancel = context.WithCancel(context.Background())
	h.wg.Go(h.poll)
	return h
}

// Close stops polling and kills every worker.
func (h *Hub) Close() {
	h.cancel()
	h.mu.Lock()
	for _, w := range h.workers {
		_ = w.cmd.Process.Kill()
	}
	h.mu.Unlock()
	h.wg.Wait()
}

// SetLimit is the superadmin's limit of a kind; workers that run above it stay.
func (h *Hub) SetLimit(kind string, n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.limits[kind] = n
}

// SetUnavailable makes every create answer 503 with reason; "" ends it.
func (h *Hub) SetUnavailable(reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.unavailable = reason
}

// DelayCreates holds the answer of every create back for d while its worker runs already: the worker then dials the
// module before the module knows its token.
func (h *Hub) DelayCreates(d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.createDelay = d
}

// LoseAnswers loses the answers of the next n creates, as a hub whose posts of them all failed: the module gets such an
// answer only when it hands the request out again late enough.
func (h *Hub) LoseAnswers(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lose = n
}

// GiveAccess lets the person use the module, as everyone may at the start.
func (h *Hub) GiveAccess(account, person string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.denied, account+"/"+person)
}

// TakeAccess takes the module from the person: their creates are refused and their workers released.
func (h *Hub) TakeAccess(account, person string) error {
	h.mu.Lock()
	h.denied[account+"/"+person] = true
	h.mu.Unlock()
	var errs []error
	for _, w := range h.Workers() {
		if w.Account == account && w.Person == person {
			errs = append(errs, h.Release(w.ID, contract.ReleaseAccess))
		}
	}
	return errors.Join(errs...)
}

// Workers are the workers that run, oldest first.
func (h *Hub) Workers() []Worker {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]Worker, 0, len(h.workers))
	for _, w := range h.workers {
		out = append(out, w.Worker)
	}
	slices.SortFunc(out, func(a, b Worker) int { return a.StartedAt.Compare(b.StartedAt) })
	return out
}

// Signal sends sig to the worker's process: SIGKILL is a crash, SIGTERM a deployer that stops.
func (h *Hub) Signal(id string, sig syscall.Signal) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	w := h.workers[id]
	if w == nil {
		return fmt.Errorf("hubsim: no worker %s", id)
	}
	return w.cmd.Process.Signal(sig)
}

// Release asks the module to let a worker go, and removes it after the contract's grace whatever the module did.
func (h *Hub) Release(id, reason string) error {
	h.mu.Lock()
	w := h.workers[id]
	if w == nil {
		h.mu.Unlock()
		return fmt.Errorf("hubsim: no worker %s", id)
	}
	w.State = contract.WorkerStopping
	account, person := w.Account, w.Person
	h.mu.Unlock()
	h.wg.Go(func() {
		select {
		case <-w.gone:
		case <-h.ctx.Done():
		case <-time.After(contract.WorkerReleaseGraceSeconds * time.Second):
			h.remove(w)
		}
	})
	body, err := json.Marshal(contract.WorkerRelease{Reason: reason})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(h.ctx, releaseWait)
	defer cancel()
	status, _, err := h.call(ctx, contract.ScopeWorkers, account, person, http.MethodPost,
		contract.WorkerReleasePath(id), body)
	if err != nil {
		return err
	}
	if status != http.StatusAccepted && status != http.StatusNotFound {
		return fmt.Errorf("hubsim: the module answered a release %d", status)
	}
	return nil
}

// poll keeps one poll of the module open and takes what it asks.
func (h *Hub) poll() {
	for h.ctx.Err() == nil {
		reqs, err := h.ask()
		if err != nil {
			h.sleep(retryEvery)
			continue
		}
		for _, r := range reqs[:min(len(reqs), contract.RequestsMaxBatch)] {
			h.take(r)
		}
	}
}

func (h *Hub) ask() ([]contract.Request, error) {
	ctx, cancel := context.WithTimeout(h.ctx, (pollWait+10)*time.Second)
	defer cancel()
	status, body, err := h.call(ctx, contract.ScopeRequests, "", "", http.MethodGet,
		contract.PathRequests+"?wait_s="+strconv.Itoa(pollWait), nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("hubsim: the module answered a poll %d", status)
	}
	var out contract.Requests
	err = json.Unmarshal(body, &out)
	return out.Requests, err
}

// take runs a request once: its id again gets the first result again, or nothing while that is not there yet.
func (h *Hub) take(r contract.Request) {
	if !contract.RequestIDPattern.MatchString(r.ID) {
		return // nothing could answer it
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if a := h.seen[r.ID]; a != nil {
		if a.op == r.Op && a.done && time.Since(a.posted) >= repostEvery {
			a.posted = time.Now()
			res := a.result
			h.wg.Go(func() { h.post(r.ID, res) })
		}
		return
	}
	a := &answer{op: r.Op}
	h.seen[r.ID] = a
	h.wg.Go(func() {
		res := h.run(r)
		h.mu.Lock()
		a.done, a.result, a.posted = true, res, time.Now()
		lost := r.Op == contract.OpWorkersCreate && h.lose > 0
		if lost {
			h.lose--
		}
		h.mu.Unlock()
		if !lost {
			h.post(r.ID, res)
		}
	})
}

// post posts a result, again with a doubling pause when the module does not take it.
func (h *Hub) post(id string, res contract.RequestResult) {
	body, err := json.Marshal(res)
	if err != nil {
		return // unreachable: the results are made here
	}
	wait := time.Second
	for try := 0; ; try++ {
		ctx, cancel := context.WithTimeout(h.ctx, releaseWait)
		status, _, err := h.call(ctx, contract.ScopeRequests, "", "", http.MethodPost, contract.RequestResultPath(id),
			body)
		cancel()
		if (err == nil && status/100 == 2) || try == contract.RequestResultRetries || h.ctx.Err() != nil {
			return
		}
		h.sleep(wait)
		wait *= 2
	}
}

func (h *Hub) run(r contract.Request) contract.RequestResult {
	switch r.Op {
	case contract.OpWorkersCreate:
		var args contract.WorkerCreate
		if len(r.Args) > contract.RequestMaxArgs || decode(r.Args, &args) != nil {
			return refusal(http.StatusBadRequest, contract.WorkerErrInvalid, nil)
		}
		res := h.create(args)
		if res.OK() {
			h.mu.Lock()
			d := h.createDelay
			h.mu.Unlock()
			h.sleep(d)
		}
		return res
	case contract.OpWorkersList:
		if decode(r.Args, &struct{}{}) != nil {
			return refusal(http.StatusBadRequest, contract.WorkerErrInvalid, nil)
		}
		return h.list()
	case contract.OpWorkersDelete:
		var args contract.WorkerDelete
		if decode(r.Args, &args) != nil || !workerID.MatchString(args.ID) {
			return refusal(http.StatusBadRequest, contract.WorkerErrInvalid, nil)
		}
		h.mu.Lock()
		w := h.workers[args.ID]
		h.mu.Unlock()
		if w != nil {
			h.remove(w)
		}
		return contract.RequestResult{Status: http.StatusNoContent}
	}
	return refusal(http.StatusBadRequest, contract.RequestUnknownOp, nil)
}

// create starts a worker, or refuses it in the hub's order: args, kind, a module that cannot have one now, access,
// limit.
func (h *Hub) create(args contract.WorkerCreate) contract.RequestResult {
	if !hubID.MatchString(args.Account) || !hubID.MatchString(args.Person) || args.Worker == "" {
		return refusal(http.StatusBadRequest, contract.WorkerErrInvalid, nil)
	}
	kind, ok := h.cfg.Workers[args.Worker]
	if !ok {
		return refusal(http.StatusBadRequest, contract.WorkerErrUnknownWorker, nil)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.unavailable != "" {
		return refusal(http.StatusServiceUnavailable, contract.WorkerErrUnavailable,
			contract.WorkerUnavailable{Reason: h.unavailable})
	}
	if h.denied[args.Account+"/"+args.Person] {
		return refusal(http.StatusForbidden, contract.WorkerErrNoAccess, nil)
	}
	running := 0
	for _, w := range h.workers {
		if w.WorkerInfo.Worker == args.Worker {
			running++
		}
	}
	if limit := h.limits[args.Worker]; running >= limit {
		return refusal(http.StatusTooManyRequests, contract.WorkerErrBusy,
			contract.WorkerBusy{Running: running, Limit: limit})
	}
	if h.ctx.Err() != nil {
		return refusal(http.StatusServiceUnavailable, contract.WorkerErrUnavailable,
			contract.WorkerUnavailable{Reason: "the hub stops"})
	}
	secret := make([]byte, 32)
	_, _ = rand.Read(secret)
	token := base64.RawURLEncoding.EncodeToString(secret)
	w, err := h.start(kind, args, token)
	if err != nil {
		return refusal(http.StatusServiceUnavailable, contract.WorkerErrUnavailable,
			contract.WorkerUnavailable{Reason: "the deployer did not start the worker"})
	}
	return result(http.StatusCreated, contract.WorkerCreated{ID: w.ID, Token: token, StartedAt: w.StartedAt})
}

// start runs the worker's process and forgets it when it ends, as the deployer removes a container that exits. h.mu is
// held.
func (h *Hub) start(kind contract.Worker, args contract.WorkerCreate, token string) (*worker, error) {
	raw := make([]byte, 8)
	_, _ = rand.Read(raw)
	id := "w-" + hex.EncodeToString(raw)
	cmd := exec.Command(h.cfg.Binary, kind.Command[1:]...) //nolint:gosec // G204: the test's own binary
	cmd.Env = append([]string{
		contract.EnvModuleURL + "=" + h.cfg.ModuleURL,
		contract.EnvModuleID + "=" + h.cfg.ModuleID,
		contract.EnvWorkerName + "=" + args.Worker,
		contract.EnvWorkerID + "=" + id,
		contract.EnvWorkerToken + "=" + token,
	}, h.cfg.Env...)
	cmd.Stdout, cmd.Stderr = h.cfg.Output, h.cfg.Output
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	w := &worker{cmd: cmd, gone: make(chan struct{}), Worker: Worker{PID: cmd.Process.Pid, Env: cmd.Env, Args: cmd.Args,
		WorkerInfo: contract.WorkerInfo{ID: id, Worker: args.Worker, Account: args.Account, Person: args.Person,
			StartedAt: time.Now().UTC(), State: contract.WorkerRunning}}}
	h.workers[id] = w
	h.wg.Go(func() {
		_ = cmd.Wait()
		h.mu.Lock()
		delete(h.workers, id)
		h.mu.Unlock()
		close(w.gone)
	})
	return w, nil
}

// remove stops a worker as the deployer does and returns once it is gone.
func (h *Hub) remove(w *worker) {
	_ = w.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-w.gone:
		return
	case <-h.ctx.Done():
	case <-time.After(deleteGrace):
	}
	_ = w.cmd.Process.Kill()
	<-w.gone
}

func (h *Hub) list() contract.RequestResult {
	out := contract.WorkerList{Limits: map[string]int{}, Workers: []contract.WorkerInfo{}}
	h.mu.Lock()
	for kind, n := range h.limits {
		out.Limits[kind] = n
		out.Limit += n
	}
	h.mu.Unlock()
	for _, w := range h.Workers() {
		out.Workers = append(out.Workers, w.WorkerInfo)
	}
	return result(http.StatusOK, out)
}

// call is a signed call of the hub to the module. account and person are empty for the requests channel, whose
// identity names nobody.
func (h *Hub) call(ctx context.Context, scope, account, person, method, path string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(h.cfg.ModuleURL, "/")+path,
		bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	now := time.Now().Unix()
	tok, err := h.cfg.Signer.Sign(contract.IdentityClaims{Issuer: h.cfg.Issuer, Audience: h.cfg.ModuleID,
		Subject: person, Account: account, Client: contract.ClientHub, Scope: scope, IssuedAt: now, ExpiresAt: now + 60,
		ID: rand.Text(), Method: method, Target: req.URL.RequestURI(), BodyHash: contract.BodyHash(body)})
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set(contract.IdentityHeader, tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	return resp.StatusCode, out, err
}

func (h *Hub) sleep(d time.Duration) {
	select {
	case <-h.ctx.Done():
	case <-time.After(d):
	}
}

// decode reads an op's args as strictly as the hub: one object of the op's fields, none is an empty one.
func decode(raw json.RawMessage, v any) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil
	}
	if raw[0] != '{' {
		return errors.New("hubsim: the args are not an object")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func result(status int, body any) contract.RequestResult {
	raw, err := json.Marshal(body)
	if err != nil {
		return contract.RequestResult{Status: http.StatusInternalServerError, Error: contract.RequestInternal}
	}
	return contract.RequestResult{Status: status, Result: raw}
}

// refusal is an error of an op; body is nil for one that says no more than its code.
func refusal(status int, code string, body any) contract.RequestResult {
	res := contract.RequestResult{Status: status}
	if body != nil {
		res = result(status, body)
	}
	res.Error = code
	return res
}
