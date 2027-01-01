package hubworker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/records"
)

var testKey = []byte("0123456789abcdef0123456789abcdef")

// person is the Account of these tests: Status asks the records link, and Close saves over it.
type person struct {
	account.Account
	rec   account.Records
	key   []byte        // as open left it
	stuck chan struct{} // Close waits for it, when set
}

func (p *person) Status(ctx context.Context) (account.Status, error) {
	return account.Status{State: account.StateConnected}, p.rec.Call(ctx, "read", struct{}{}, nil)
}

func (p *person) Close() error {
	if p.stuck != nil {
		<-p.stuck
	}
	return p.rec.Call(context.Background(), "save", struct{}{}, nil)
}

// keeper answers a records link and keeps the methods it was asked.
type keeper struct {
	mu    sync.Mutex
	asked []string
}

func (k *keeper) serve(ctx context.Context, conn net.Conn) {
	_ = ipc.ServeCalls(ctx, conn, func(_ context.Context, method string, _ json.RawMessage) (any, error) {
		k.mu.Lock()
		defer k.mu.Unlock()
		k.asked = append(k.asked, method)
		return nil, nil
	}, ipc.ServeOptions{MaxFrame: records.MaxFrame})
}

func (k *keeper) has(method string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, m := range k.asked {
		if m == method {
			return true
		}
	}
	return false
}

// running is a worker under test and the main process's ends of its links.
type running struct {
	stop   context.CancelFunc // its SIGTERM
	ended  chan error
	client *ipc.Client
	recs   net.Conn
	keeper *keeper
}

func start(t *testing.T, at func(*testing.T, *Links) Env, open account.Opener) *running {
	t.Helper()
	l := NewLinks()
	c := newCreated()
	p, err := l.Expect(c)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	r := &running{stop: cancel, ended: make(chan error, 1), keeper: &keeper{}}
	env := at(t, l).as(c.ID, c.Token)
	attached := make(chan account.Records, 1)
	go func() { r.ended <- Run(ctx, env, open, func(rec account.Records) { attached <- rec }, zap.NewNop()) }()
	waitOpen(t, p)
	acct, recs := p.Conns()
	r.recs = recs
	require.NoError(t, ipc.WriteParams(acct, &account.WorkerParams{Account: "acc", Person: "sub",
		DataKey: bytes.Clone(testKey), Retention: time.Hour}))
	r.client = ipc.NewClient(acct)
	go r.keeper.serve(context.Background(), recs)
	assert.NotNil(t, <-attached, "the log gets the records link")
	return r
}

func (r *running) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-r.ended:
		return err
	case <-time.After(7 * time.Second):
		t.Fatal("the worker still runs")
		return nil
	}
}

func opener(got **person) account.Opener {
	return func(_ context.Context, p account.WorkerParams, rec account.Records) (account.Account, error) {
		if p.Account != "acc" || p.Person != "sub" || !bytes.Equal(p.DataKey, testKey) || p.Retention != time.Hour {
			return nil, errors.New("not the params")
		}
		*got = &person{rec: rec, key: p.DataKey}
		return *got, nil
	}
}

// TestRun: the params arrive, the key is gone once the Account is open, both links work, and a worker whose account
// link closes still saves over the other one before it goes.
func TestRun(t *testing.T) {
	var a *person
	r := start(t, tcpEndpoint, opener(&a))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := r.client.Status(ctx)
	require.NoError(t, err)
	assert.Equal(t, account.StateConnected, st.State)
	assert.True(t, r.keeper.has("read"))
	assert.Equal(t, make([]byte, len(testKey)), a.key, "zeroed")

	_ = r.client.Close()
	require.NoError(t, r.wait(t))
	assert.True(t, r.keeper.has("save"), "the records link worked until the Account was closed")
}

// TestRunToldToStop: SIGTERM is a goodbye, not a crash, whether the worker serves or still opens its Account.
func TestRunToldToStop(t *testing.T) {
	var a *person
	r := start(t, endpoint, opener(&a))
	<-r.client.Ready()
	r.stop()
	require.NoError(t, r.wait(t))
	<-r.client.Done()
	assert.True(t, r.client.SaidBye())
	assert.True(t, r.keeper.has("save"))

	opening := make(chan struct{})
	r = start(t, endpoint, func(ctx context.Context, _ account.WorkerParams, _ account.Records) (account.Account, error) {
		close(opening)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	<-opening
	r.stop()
	require.NoError(t, r.wait(t))
	<-r.client.Done()
	assert.True(t, r.client.SaidBye())
}

// TestRunWithoutRecords: a worker whose records link breaks goes too, and that is no goodbye.
func TestRunWithoutRecords(t *testing.T) {
	var a *person
	r := start(t, endpoint, opener(&a))
	<-r.client.Ready()
	_ = r.recs.Close()
	require.Error(t, r.wait(t))
	<-r.client.Done()
	assert.False(t, r.client.SaidBye())
}

// TestRunOpenFails: an Account that does not open ends the worker, without the opener's words, and is no goodbye.
func TestRunOpenFails(t *testing.T) {
	r := start(t, endpoint, func(context.Context, account.WorkerParams, account.Records) (account.Account, error) {
		return nil, errors.New("MARKER: a name")
	})
	err := r.wait(t)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "MARKER")
	<-r.client.Done()
	assert.False(t, r.client.SaidBye())
}

// TestStuckAccountIsLeft: an Account that does not close holds the worker for stopTimeout, not longer.
func TestStuckAccountIsLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acct, mainAcct := net.Pipe()
		recs, mainRecs := net.Pipe()
		k := &keeper{}
		kctx, endKeeper := context.WithCancel(context.Background())
		go k.serve(kctx, mainRecs)
		rec, client := ipc.NewCaller(recs, records.MaxFrame), ipc.NewClient(mainAcct)
		ctx, cancel := context.WithCancel(context.Background())
		a := &person{rec: rec, stuck: make(chan struct{})}
		ended := make(chan error, 1)
		go func() { ended <- serve(ctx, acct, rec, a, func() {}, zap.NewNop()) }()
		<-client.Ready()
		began := time.Now()
		cancel()
		require.NoError(t, <-ended)
		assert.Equal(t, stopTimeout, time.Since(began))
		assert.Less(t, stopTimeout, 10*time.Second, "less than the deployer's grace")
		close(a.stuck)
		_ = client.Close()
		_ = rec.Close()
		endKeeper()
	})
}

// TestDialGivesUp: a worker nobody expects asks for dialTimeout and ends; one that is deleted meanwhile ends at once,
// and that is no failure.
func TestDialGivesUp(t *testing.T) {
	c := newCreated()
	synctest.Test(t, func(t *testing.T) {
		tries := 0
		env := Env{ModuleURL: "http://module:8080", ID: c.ID, Token: c.Token,
			Dial: func(context.Context, string, string) (net.Conn, error) {
				tries++
				return nil, errors.New("refused")
			}}
		began := time.Now()
		err := Run(context.Background(), env, nil, nil, zap.NewNop())
		require.Error(t, err)
		assert.NotContains(t, err.Error(), c.Token)
		assert.Equal(t, 90*time.Second, time.Since(began))
		assert.InDelta(t, 90, tries, 5, "about one try a second")
	})
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	require.NoError(t, Run(ctx, endpoint(t, NewLinks()).as(c.ID, c.Token), nil, nil, zap.NewNop()))

	for _, bad := range []string{"", "https://module:8080", "module:8080", "http://"} {
		_, _, err := Env{ModuleURL: bad, ID: c.ID, Token: c.Token}.dial(context.Background())
		require.Error(t, err, bad)
	}
}

// TestReadEnv: the four variables, and the token is gone from the environment afterwards.
func TestReadEnv(t *testing.T) {
	c := newCreated()
	set := func(k, v string) { t.Setenv(k, v) }
	set("HUB_MODULE_URL", "http://fh-mod-whatsapp:8080")
	set("HUB_WORKER_ID", c.ID)
	set("HUB_WORKER_TOKEN", c.Token)
	set("HUB_WORKER_NAME", "person")
	e, err := ReadEnv()
	require.NoError(t, err)
	assert.Equal(t, Env{ModuleURL: "http://fh-mod-whatsapp:8080", ID: c.ID, Token: c.Token}, e)
	_, there := os.LookupEnv("HUB_WORKER_TOKEN")
	assert.False(t, there)

	_, err = ReadEnv()
	require.Error(t, err, "no token any more")
	set("HUB_WORKER_TOKEN", c.Token)
	set("HUB_WORKER_NAME", "browser")
	_, err = ReadEnv()
	require.Error(t, err, "another kind")
	assert.NotContains(t, err.Error(), c.Token)
}
