package supervisor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/vault"
)

// The test binary plays the worker (and, for the parent-death test, the main process) when roleEnv says so.
const roleEnv = "WA_SUPERVISOR_TEST_ROLE"

// markerKey is the data key of the subprocess tests: it must never show in argv, env or any log.
var markerKey = []byte("MARKERKEY-0123456789-abcdefghijk")

const notJSONMarker = "NOTJSON-MARKER-7700900800"

func TestMain(m *testing.M) {
	switch os.Getenv(roleEnv) {
	case "worker":
		err := RunWorker(context.Background(), WorkerFD, openTestWorker, logx.New(os.Stdout, zapcore.InfoLevel))
		if err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	case "parent":
		runTestParent()
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// procAccount is the subprocess worker's Account: Chat answers probes of the process it runs in.
type procAccount struct {
	testAccount
	p     account.WorkerParams
	keyOK bool // the key that arrived is the marker
}

func openTestWorker(_ context.Context, p account.WorkerParams) (account.Account, error) {
	return &procAccount{p: p, keyOK: bytes.Equal(p.DataKey, markerKey)}, nil
}

func (a *procAccount) Chat(_ context.Context, ref string) (account.Chat, error) {
	switch ref {
	case "env":
		return account.Chat{Name: strings.Join(os.Environ(), "\n")}, nil
	case "args":
		return account.Chat{Name: strings.Join(os.Args, " ")}, nil
	case "key":
		zeroed := !bytes.ContainsFunc(a.p.DataKey, func(r rune) bool { return r != 0 })
		return account.Chat{Name: strconv.FormatBool(a.keyOK) + " " + a.p.DBName + " zeroed=" + strconv.FormatBool(zeroed)}, nil
	case "pid":
		return account.Chat{Name: strconv.Itoa(os.Getpid())}, nil
	case "memlimit":
		return account.Chat{Name: strconv.FormatInt(debug.SetMemoryLimit(-1), 10)}, nil
	case "log":
		fmt.Println(`{"level":"info","msg":"probe"}`)
		fmt.Println(notJSONMarker)
		fmt.Fprintln(os.Stderr, notJSONMarker)
		return account.Chat{Name: "done"}, nil
	case "exit":
		os.Exit(3)
	case "panic":
		go func() { panic(notJSONMarker) }() // like a whatsmeow node handler: kills the process
		time.Sleep(time.Second)
	}
	return account.Chat{Ref: ref}, nil
}

func realSupervisor(t *testing.T, workerLog, log *lockedWriter) *Supervisor {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	keys := newFakeKeys()
	keys.keys[vault.Person{Account: "acc", Person: "sub"}] = bytes.Clone(markerKey)
	s, err := New(Config{Keys: keys, Executable: exe, Env: []string{roleEnv + "=worker"}, WorkerLog: workerLog,
		Log: logx.New(log, zapcore.DebugLevel), DBName: "wa_test", StopTimeout: 5 * time.Second})
	require.NoError(t, err)
	return s
}

func workerPID(t *testing.T, a account.Account) int {
	t.Helper()
	c, err := a.Chat(context.Background(), "pid")
	require.NoError(t, err)
	pid, err := strconv.Atoi(c.Name)
	require.NoError(t, err)
	return pid
}

func alive(pid int) bool { return syscall.Kill(pid, 0) == nil }

func TestRealWorker(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://proxy.invalid:3128")
	t.Setenv("HUB_KEK_FILE", "/run/secrets/kek")
	t.Setenv("TZ", "Europe/Warsaw")
	workerLog, log := &lockedWriter{}, &lockedWriter{}
	s := realSupervisor(t, workerLog, log)
	ctx := context.Background()
	defer func() { _ = s.Close(ctx) }()

	a, err := s.Get(ctx, "acc", "sub")
	require.NoError(t, err)
	st, err := a.Status(ctx)
	require.NoError(t, err)
	assert.Equal(t, account.StateConnected, st.State)

	c, err := a.Chat(ctx, "key")
	require.NoError(t, err)
	assert.Equal(t, "true wa_test zeroed=true", c.Name, "the key and params arrive over the socket; the raw key is zeroed after open")

	c, err = a.Chat(ctx, "env")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{roleEnv + "=worker", "TZ=Europe/Warsaw"}, strings.Split(c.Name, "\n"),
		"a minimal environment: no proxy, no secrets")
	env := c.Name

	c, err = a.Chat(ctx, "args")
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(c.Name, " worker"))
	args := c.Name

	c, err = a.Chat(ctx, "memlimit")
	require.NoError(t, err)
	assert.Equal(t, strconv.FormatInt(WorkerMemoryLimit, 10), c.Name, "the worker sets its soft memory limit")
	assert.Equal(t, int64(160<<20), WorkerMemoryLimit)

	c, err = a.Chat(ctx, "log")
	require.NoError(t, err)
	assert.Equal(t, "done", c.Name)

	// A crash (exit) and a panic in a goroutine: the worker comes back.
	pid := workerPID(t, a)
	for _, how := range []string{"exit", "panic"} {
		_, err = a.Chat(ctx, how)
		require.ErrorIs(t, err, account.ErrUnavailable, how)
		waitForReal(t, 10*time.Second, func() bool {
			_, err := a.Status(ctx)
			return err == nil
		})
		next := workerPID(t, a)
		assert.NotEqual(t, pid, next, how)
		assert.False(t, alive(pid), "the crashed worker is gone")
		pid = next
	}

	require.NoError(t, s.Close(ctx))
	waitForReal(t, 5*time.Second, func() bool { return !alive(pid) })

	waitForReal(t, 5*time.Second, func() bool { return strings.Contains(workerLog.String(), `"msg":"probe"`) })
	assert.NotContains(t, workerLog.String(), "NOTJSON", "only JSON log lines pass")
	waitForReal(t, 5*time.Second, func() bool { return strings.Contains(log.String(), "worker output dropped") })
	assert.Contains(t, log.String(), `"exit":"exit status 3"`)

	for _, where := range map[string]string{"env": env, "args": args, "worker log": workerLog.String(),
		"log": log.String()} {
		for _, form := range []string{string(markerKey), base64.StdEncoding.EncodeToString(markerKey),
			hex.EncodeToString(markerKey), "MARKERKEY", "7700900800"} {
			assert.NotContains(t, where, form)
		}
	}
	assert.NotContains(t, log.String(), `"acc"`)
}

func waitForReal(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// runTestParent is the main process of TestParentDeath: it starts one worker, prints its pid and waits to be
// killed; it returns only on a failure.
func runTestParent() {
	exe, err := os.Executable()
	if err != nil {
		return
	}
	keys := newFakeKeys()
	s, err := New(Config{Keys: keys, Executable: exe, Env: []string{roleEnv + "=worker"}, WorkerLog: &lockedWriter{}})
	if err != nil {
		return
	}
	a, err := s.Get(context.Background(), "acc", "sub")
	if err != nil {
		return
	}
	c, err := a.Chat(context.Background(), "pid")
	if err != nil {
		return
	}
	fmt.Println("PID " + c.Name)
	select {}
}

func TestParentDeath(t *testing.T) {
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(exe) //nolint:gosec // G204: this test binary
	cmd.Env = append(os.Environ(), roleEnv+"=parent")
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()

	pidc := make(chan int, 1)
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			if rest, ok := strings.CutPrefix(sc.Text(), "PID "); ok {
				pid, _ := strconv.Atoi(rest)
				pidc <- pid
				return
			}
		}
	}()
	var pid int
	select {
	case pid = <-pidc:
	case <-time.After(20 * time.Second):
		t.Fatal("the parent started no worker")
	}
	require.True(t, alive(pid))
	require.NoError(t, cmd.Process.Kill()) // SIGKILL: no cleanup in the parent
	_ = cmd.Wait()
	waitForReal(t, 10*time.Second, func() bool { return !alive(pid) })
}
