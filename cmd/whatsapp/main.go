// Command whatsapp is the Family Hub module "whatsapp": each person of a family links their own WhatsApp as a
// companion device and reads and sends through their assistant. It has two subcommands: "serve" (the default) is the
// module the hub talks to, and "worker" is the process that holds one person's WhatsApp account, in a container of its
// own that the hub starts from the same image when the module asks for it.
//
// serve reads the environment the hub's deployer gives every module (family-hub docs/CONTRACT.md): the identity
// keys, the KEK and the database URL file. A worker has none of these: its environment says where the module is and
// what to show there (internal/hubworker), and its person and data key arrive over the link it opens.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/devXpro/family-hub/pkg/contract"
	"github.com/devXpro/family-hub/pkg/contract/requests"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/core"
	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/records"
	"github.com/devXpro/whatsapp/internal/server"
	"github.com/devXpro/whatsapp/internal/supervisor"
	"github.com/devXpro/whatsapp/internal/vault"
	"github.com/devXpro/whatsapp/internal/worker"
)

// version is set at build time (-ldflags "-X main.version=…").
var version = "1.2.3"

const (
	// defaultListen is http.port in hub-module.yaml.
	defaultListen = ":8080"
	// defaultDatabase is the database when the URL names none.
	defaultDatabase = "whatsapp"
	// retention is how long messages are kept (the setup's first step says 365 days).
	retention = 365 * 24 * time.Hour
	// workersTimeout bounds the stop of the workers and drainTimeout the HTTP drain after it: together less than the
	// 30 s the deployer gives the module.
	workersTimeout = 20 * time.Second
	drainTimeout   = 5 * time.Second
	// memoryLimit is the main process's soft memory limit, below the 384 MiB of its container (hub-module.yaml,
	// limits.memory): near it garbage is collected sooner, so that a burst does not get the process killed.
	memoryLimit = 320 << 20
)

// newOpener makes the worker's Account opener. Only a binary built with the e2e tag replaces it (e2e_opener.go);
// the module's image is built without tags.
var newOpener = worker.NewOpener

// listenAddr is where serve listens; only the e2e build changes it (a test runs several modules at once).
var listenAddr = func() string { return defaultListen }

// sendGap is the least time between two sends of a person (zero: core.DefaultSendGap); only the e2e build changes it,
// so that its sends need not wait.
var sendGap time.Duration

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run starts the subcommand named by args[0] ("serve" when there is none) and returns the exit code. Log lines go
// to stdout as JSON; stderr gets only a usage line.
func run(args []string, stdout, stderr io.Writer) int {
	cmd := "serve"
	if len(args) > 0 {
		cmd = args[0]
	}
	if cmd != "serve" && cmd != "worker" {
		_, _ = fmt.Fprintf(stderr, "whatsapp %s: unknown command %q (serve or worker)\n", version, cmd)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	var log *zap.Logger
	var err error
	if cmd == "serve" {
		log = logx.New(stdout, zapcore.InfoLevel)
		err = serve(ctx, log, stdout)
	} else {
		lines := records.NewLog(stdout)
		log = logx.New(lines, zapcore.InfoLevel)
		err = runWorker(ctx, log, lines.Attach)
	}
	if err != nil {
		// Every error that ends up here is a fixed sentence of ours or the database driver's, without a person's
		// data.
		log.Error("whatsapp stopped", zap.String("command", cmd), zap.Error(err))
		return 1
	}
	return 0
}

// runWorker is one person's worker. attach gets the link its log lines go to the main process over.
func runWorker(ctx context.Context, log *zap.Logger, attach func(account.Records)) error {
	env, err := hubworker.ReadEnv()
	if err != nil {
		return err
	}
	debug.SetMemoryLimit(hubworker.MemoryLimit)
	return hubworker.Run(ctx, env, newOpener(log), attach, log)
}

// serve is the module's main process: the hub's HTTP doors and MCP over the core, the people's workers under the
// supervisor. The workers' log lines go to workerLog.
func serve(ctx context.Context, log *zap.Logger, workerLog io.Writer) error {
	debug.SetMemoryLimit(memoryLimit)
	kek, err := vault.LoadKEK(os.Getenv(contract.EnvKEKFile))
	if err != nil {
		return err
	}
	dbURL, err := readSecretFile(os.Getenv(contract.EnvDBURLFile))
	if err != nil {
		return errors.New("the database URL file cannot be read")
	}
	mc, err := mongo.Connect(options.Client().ApplyURI(dbURL).SetServerSelectionTimeout(10 * time.Second).
		SetTimeout(30 * time.Second))
	if err != nil {
		return errors.New("the database URL is not usable")
	}
	defer func() { _ = mc.Disconnect(context.Background()) }()
	db := mc.Database(databaseName(dbURL))

	openCtx, cancelOpen := context.WithTimeout(ctx, 60*time.Second)
	defer cancelOpen()
	keys, err := vault.NewKeys(openCtx, db, kek)
	if err != nil {
		return err
	}
	st, err := core.OpenMongo(openCtx, db)
	if err != nil {
		return err
	}
	v, err := contract.NewVerifierFromEnv()
	if err != nil {
		return err
	}

	recs, err := records.New(openCtx, records.Config{DB: db, Log: log, WorkerLog: workerLog, Retention: retention})
	if err != nil {
		return err
	}
	hub, links := requests.New(), hubworker.NewLinks()
	sup, err := supervisor.New(supervisor.Config{Keys: keys, Hub: hub, Links: links, Records: recs, Wipe: recs.Wipe,
		Log: log, Retention: retention})
	if err != nil {
		return err
	}
	svc, err := core.New(core.Config{Manager: sup, Store: st, Log: log, Issuer: os.Getenv(contract.EnvIssuer),
		SendGap: sendGap})
	if err != nil {
		return err
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	go svc.Run(runCtx)
	go sup.Run(runCtx) // lets go of people whose pairing ended without a link, and of workers nobody knows
	if err := sup.StartAll(openCtx); err != nil {
		return err
	}

	addr := listenAddr()
	srv := httpServer(addr, server.New(server.Config{Service: svc, Verifier: v, Log: log, Version: version,
		Requests: hub, Links: links, Release: sup.Release}), log)
	// The hub holds a request open to hear what the module asks; nothing but this ends it before its time.
	serveCtx, endRequests := context.WithCancel(context.Background())
	defer endRequests()
	srv.BaseContext = func(net.Listener) context.Context { return serveCtx }
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("whatsapp listening", zap.String("addr", addr), zap.String("version", version))
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("whatsapp stopping")
	// The workers first: the hub hears that they can be deleted only while it can still ask.
	stopCtx, cancelStop := context.WithTimeout(context.Background(), workersTimeout)
	defer cancelStop()
	if err := sup.Close(stopCtx); err != nil {
		log.Warn("the workers did not all stop in time")
	}
	endRequests()
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainTimeout)
	defer cancelDrain()
	return srv.Shutdown(drainCtx)
}

// httpServer is the main process's HTTP server. ReadTimeout bounds a slow request body; it must outlast the
// longest handler, because net/http cancels a request's context when the read deadline passes while the handler
// runs (a send fetches a link for up to 2 minutes, then uploads). There is no WriteTimeout: MCP answers may stream.
// The workers reach it too: MaxHeaderBytes (the hub's identity has at most 8 KiB, the rest of its header little) and
// the count of strangers bound what one that was taken over can make this process hold.
// ErrorLog keeps net/http's own messages out of stderr and their content out of the log.
func httpServer(addr string, h http.Handler, log *zap.Logger) *http.Server {
	strangers := server.NewStrangers()
	return &http.Server{Addr: addr, Handler: h, ErrorLog: server.ErrorLog(log), MaxHeaderBytes: 16 << 10,
		ConnState: strangers.Watch, ConnContext: strangers.Context,
		ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 5 * time.Minute, IdleTimeout: 2 * time.Minute}
}

func readSecretFile(path string) (string, error) {
	if path == "" {
		return "", errors.New("no path")
	}
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the deployer's secret file
	s := strings.TrimSpace(string(raw))
	clear(raw)
	return s, err
}

// databaseName is the database the URL names, else defaultDatabase.
func databaseName(raw string) string {
	if u, err := url.Parse(raw); err == nil {
		if name := strings.Trim(u.Path, "/"); name != "" {
			return name
		}
	}
	return defaultDatabase
}
