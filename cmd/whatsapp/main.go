// Command whatsapp is the Family Hub module "whatsapp": each person of a family links their own WhatsApp as a
// companion device and reads and sends through their assistant. It has two subcommands: "serve" (the default) is the
// module the hub talks to, and "worker" is the process that holds one person's WhatsApp account; the module starts
// one worker per person from the same binary.
//
// serve reads the environment the hub's deployer gives every module (family-hub docs/CONTRACT.md): the identity
// keys, the KEK and the database URL file. A worker reads nothing from its environment: its person, data key and
// database URL file arrive as the first frame on its socket (fd 3).
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/core"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/server"
	"github.com/devXpro/whatsapp/internal/supervisor"
	"github.com/devXpro/whatsapp/internal/vault"
	"github.com/devXpro/whatsapp/internal/wastore"
	"github.com/devXpro/whatsapp/internal/worker"
)

// version is set at build time (-ldflags "-X main.version=…").
var version = "1.1.0"

const (
	// defaultListen is http.port in hub-module.yaml.
	defaultListen = ":8080"
	// defaultDatabase is the database when the URL names none.
	defaultDatabase = "whatsapp"
	// retention is how long messages are kept (the setup's first step says 180 days).
	retention = 180 * 24 * time.Hour
	// shutdownTimeout bounds the HTTP drain and, separately, the stop of the workers.
	shutdownTimeout = 20 * time.Second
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
	log := logx.New(stdout, zapcore.InfoLevel)
	defer func() { _ = log.Sync() }()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	var err error
	if cmd == "serve" {
		err = serve(ctx, log)
	} else {
		err = supervisor.RunWorker(ctx, supervisor.WorkerFD, newOpener(log), log)
	}
	if err != nil {
		// Every error that ends up here is a fixed sentence of ours or the database driver's, without a person's
		// data.
		log.Error("whatsapp stopped", zap.String("command", cmd), zap.Error(err))
		return 1
	}
	return 0
}

// serve is the module's main process: the hub's HTTP doors and MCP over the core, the people's workers under the
// supervisor.
func serve(ctx context.Context, log *zap.Logger) error {
	kek, err := vault.LoadKEK(os.Getenv(contract.EnvKEKFile))
	if err != nil {
		return err
	}
	dbURLFile := os.Getenv(contract.EnvDBURLFile)
	dbURL, err := readSecretFile(dbURLFile)
	if err != nil {
		return errors.New("the database URL file cannot be read")
	}
	dbName := databaseName(dbURL)
	mc, err := mongo.Connect(options.Client().ApplyURI(dbURL).SetServerSelectionTimeout(10 * time.Second).
		SetTimeout(30 * time.Second))
	if err != nil {
		return errors.New("the database URL is not usable")
	}
	defer func() { _ = mc.Disconnect(context.Background()) }()
	db := mc.Database(dbName)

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

	sup, err := supervisor.New(supervisor.Config{Keys: keys, Wipe: wiper(db), Log: log, WorkerLog: os.Stdout,
		DBURLFile: dbURLFile, DBName: dbName, Retention: retention})
	if err != nil {
		return err
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := sup.Close(stopCtx); err != nil {
			log.Warn("the workers did not all stop in time")
		}
	}()
	svc, err := core.New(core.Config{Manager: sup, Store: st, Log: log, Issuer: os.Getenv(contract.EnvIssuer),
		SendGap: sendGap})
	if err != nil {
		return err
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	go svc.Run(runCtx)
	go sup.Run(runCtx) // lets go of people whose pairing ended without a link, so their worker slot frees
	if err := sup.StartAll(openCtx); err != nil {
		return err
	}

	addr := listenAddr()
	srv := httpServer(addr, server.New(server.Config{Service: svc, Verifier: v, Log: log, Version: version}), log)
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("whatsapp listening", zap.String("addr", addr), zap.String("version", version))
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("whatsapp stopping")
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelShutdown()
	return srv.Shutdown(shutdown)
}

// httpServer is the main process's HTTP server. ReadTimeout bounds a slow request body; it must outlast the
// longest handler, because net/http cancels a request's context when the read deadline passes while the handler
// runs (a send fetches a link for up to 2 minutes, then uploads). There is no WriteTimeout: MCP answers may stream.
// ErrorLog keeps net/http's own messages out of stderr and their content out of the log.
func httpServer(addr string, h http.Handler, log *zap.Logger) *http.Server {
	return &http.Server{Addr: addr, Handler: h, ErrorLog: server.ErrorLog(log),
		ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 5 * time.Minute, IdleTimeout: 2 * time.Minute}
}

// wiper deletes a person's stored WhatsApp records without their key, for the supervisor's Forget.
func wiper(db *mongo.Database) func(ctx context.Context, acc, sub string) error {
	return func(ctx context.Context, acc, sub string) error {
		if err := wastore.WipePerson(ctx, db, acc, sub); err != nil {
			return err
		}
		return msgstore.WipePerson(ctx, db, acc, sub)
	}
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
