package server_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/ipc"
)

const workerID = "w-0123456789abcdef"

// TestRelease: the hub's release is taken at once and passed on with its reason; nobody but the hub may send one.
func TestRelease(t *testing.T) {
	r := newRig(t)
	path := contract.WorkerReleasePath(workerID)
	code, body := r.do("per_a", contract.ScopeWorkers, http.MethodPost, path, contract.WorkerRelease{Reason: "route"})
	assert.Equal(t, http.StatusAccepted, code)
	assert.Empty(t, body)
	assert.Equal(t, workerID+" route", <-r.released)

	code, _ = r.do("per_a", contract.ScopeWorkers, http.MethodPost, path, "no object")
	assert.Equal(t, http.StatusBadRequest, code)
	for _, scope := range []string{"", contract.ScopeStatus, contract.ScopeRequests, contract.ScopeSetup} {
		code, _ = r.do("per_a", scope, http.MethodPost, path, contract.WorkerRelease{Reason: "admin"})
		assert.Equal(t, http.StatusUnauthorized, code, scope)
	}
	assert.Empty(t, r.released)
}

// TestRequestsChannel: what the module asks reaches the hub's poll, and the hub's result the module; both are the
// hub's alone.
func TestRequestsChannel(t *testing.T) {
	r := newRig(t)
	got := make(chan contract.RequestResult, 1)
	go func() {
		res, _ := r.requests.Do(context.Background(), contract.OpWorkersDelete, contract.WorkerDelete{ID: workerID})
		got <- res
	}()
	code, raw := r.do("", contract.ScopeRequests, http.MethodGet, contract.PathRequests+"?wait_s=5", nil)
	require.Equal(t, http.StatusOK, code)
	var polled contract.Requests
	require.NoError(t, json.Unmarshal(raw, &polled))
	require.Len(t, polled.Requests, 1)
	assert.Equal(t, contract.OpWorkersDelete, polled.Requests[0].Op)
	result := "/hub/v1/requests/" + polled.Requests[0].ID + "/result"
	code, _ = r.do("", "", http.MethodPost, result, contract.RequestResult{Status: 204})
	assert.Equal(t, http.StatusUnauthorized, code)
	code, _ = r.do("", contract.ScopeRequests, http.MethodPost, result, contract.RequestResult{Status: 204})
	assert.Equal(t, http.StatusNoContent, code)
	assert.Equal(t, 204, (<-got).Status)
	code, _ = r.do("", "", http.MethodGet, contract.PathRequests, nil)
	assert.Equal(t, http.StatusUnauthorized, code)
}

// TestLinksThroughTheServer: a worker opens its links through the whole handler and serves its person's Account; one
// that is not expected is refused without a line in the log.
func TestLinksThroughTheServer(t *testing.T) {
	r := newRig(t)
	code, body := r.do("", "", http.MethodGet, hubworker.LinkPath+"?link=account", nil)
	assert.Equal(t, http.StatusUnauthorized, code)
	assert.Empty(t, body)
	assert.Empty(t, r.logs.String())

	token := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	pair, err := r.links.Expect(hubworker.Created{ID: workerID, Token: token})
	require.NoError(t, err)
	a := r.connected("per_a")
	ended := make(chan error, 1)
	go func() {
		ended <- hubworker.Run(context.Background(), hubworker.Env{ModuleURL: r.ts.URL, ID: workerID, Token: token},
			func(context.Context, account.WorkerParams, account.Records) (account.Account, error) { return a, nil },
			func(account.Records) {}, zap.NewNop())
	}()
	select {
	case <-pair.Open():
	case <-time.After(5 * time.Second):
		t.Fatal("no links")
	}
	acct, recs := pair.Conns()
	defer func() { _ = recs.Close() }()
	require.NoError(t, ipc.WriteParams(acct, &account.WorkerParams{Account: acc, Person: "per_a", DataKey: make([]byte, 32)}))
	c := ipc.NewClient(acct)
	st, err := c.Status(context.Background())
	require.NoError(t, err)
	assert.Equal(t, account.StateConnected, st.State)
	_ = c.Close()
	require.NoError(t, <-ended)
	assert.NotContains(t, r.logs.String(), token)
}
