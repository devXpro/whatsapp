package hubworker

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/family-hub/pkg/contract"
	"github.com/devXpro/family-hub/pkg/contract/requests"
)

// answering is a hub that gives one answer to everything and keeps what it was asked.
type answering struct {
	res  contract.RequestResult
	err  error
	op   string
	args string
}

func (a *answering) Do(_ context.Context, op string, args any) (contract.RequestResult, error) {
	raw, _ := json.Marshal(args)
	a.op, a.args = op, string(raw)
	return a.res, a.err
}

func result(status int, code, body string) contract.RequestResult {
	return contract.RequestResult{Status: status, Error: code, Result: json.RawMessage(body)}
}

func TestCreate(t *testing.T) {
	c := newCreated()
	a := &answering{res: result(201, "", `{"id":"`+c.ID+`","token":"`+c.Token+`","started_at":"2027-01-01T10:00:00Z"}`)}
	got, err := Hub{Asker: a}.Create(context.Background(), "acc", "sub")
	require.NoError(t, err)
	assert.Equal(t, c, got)
	assert.Equal(t, contract.OpWorkersCreate, a.op)
	assert.JSONEq(t, `{"worker":"person","account":"acc","person":"sub"}`, a.args)

	for name, tc := range map[string]struct {
		res  contract.RequestResult
		err  error
		want error
	}{
		"busy":            {res: result(429, "busy", `{"running":2,"limit":2}`), want: ErrFull},
		"rate limited":    {res: result(429, "rate_limited", ""), want: ErrUnavailable},
		"no access":       {res: result(403, "no_access", ""), want: ErrNoAccess},
		"unavailable":     {res: result(503, "unavailable", `{"reason":"the module is updating"}`), want: ErrUnavailable},
		"unknown worker":  {res: result(400, "unknown_worker", ""), want: ErrUnavailable},
		"a hub's failure": {res: result(500, "internal", ""), want: ErrLost},
		"no answer":       {err: requests.ErrUnavailable, want: ErrLost},
		"canceled":        {err: context.Canceled, want: ErrLost},
		"no body":         {res: result(201, "", ""), want: ErrLost},
		"no token":        {res: result(201, "", `{"id":"`+c.ID+`"}`), want: ErrLost},
		"an odd id":       {res: result(201, "", `{"id":"x","token":"`+c.Token+`"}`), want: ErrLost},
	} {
		_, err := Hub{Asker: &answering{res: tc.res, err: tc.err}}.Create(context.Background(), "acc", "sub")
		require.ErrorIs(t, err, tc.want, name)
		assert.NotContains(t, err.Error(), c.Token, name)
	}
}

func TestDeleteAndList(t *testing.T) {
	a := &answering{res: result(204, "", "")}
	require.NoError(t, Hub{Asker: a}.Delete(context.Background(), "w-0123456789abcdef"))
	assert.Equal(t, contract.OpWorkersDelete, a.op)
	assert.JSONEq(t, `{"id":"w-0123456789abcdef"}`, a.args)
	require.ErrorIs(t, Hub{Asker: &answering{err: requests.ErrUnavailable}}.Delete(context.Background(), "x"), ErrLost)
	require.ErrorIs(t, Hub{Asker: &answering{res: result(503, "unavailable", "")}}.Delete(context.Background(), "x"),
		ErrUnavailable)

	a = &answering{res: result(200, "", `{"limit":2,"workers":[{"id":"w-1","worker":"person","account":"a",`+
		`"person":"p","state":"running"}]}`)}
	got, err := Hub{Asker: a}.List(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "p", got[0].Person)
	assert.Equal(t, contract.OpWorkersList, a.op)
	for _, bad := range []*answering{{err: requests.ErrUnavailable}, {res: result(503, "unavailable", "")},
		{res: result(200, "", "")}} {
		_, err := Hub{Asker: bad}.List(context.Background())
		require.Error(t, err)
	}
	assert.Equal(t, "other", safeCode("Free text with a name"))
	assert.Equal(t, "other", safeCode(strings.Repeat("a", 50)))
}
