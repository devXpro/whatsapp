package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/ipc"
)

// WorkerFD is the worker's socket: the supervisor passes it as the first of cmd.ExtraFiles.
const WorkerFD = 3

// paramsTimeout bounds the wait for the params frame.
const paramsTimeout = 30 * time.Second

// closeTimeout bounds an Account's Close when the worker ends.
const closeTimeout = 5 * time.Second

// The memory sizing of the module (hub-module.yaml limits.memory). The container holds the main process and up to
// DefaultMaxWorkers workers; each worker gets an equal share of what the main process leaves.
const (
	// ContainerMemory is the module's memory limit in hub-module.yaml: 1536 MiB.
	ContainerMemory = 1536 << 20
	// MainMemory is what the main process is sized for: the MCP and tab doors, drafts with inline files (at most 3
	// of 700 KB per person), up to 4 media answers of 10 MiB in flight with their JSON, the IPC frames.
	MainMemory = 256 << 20
	// DefaultMaxWorkers caps the people with a worker at once.
	DefaultMaxWorkers = 8
)

// WorkerMemoryLimit is the soft memory limit (runtime/debug.SetMemoryLimit) a worker process sets before it opens
// the person's account: (ContainerMemory - MainMemory) / DefaultMaxWorkers = 160 MiB. Near it the garbage collector
// runs more often, so that a burst is given back early instead of growing the heap. A worker's bursts are bounded
// below it: one history blob at a time (at most 64 MiB decompressed, held once at its exact size), one image decode at
// a time (internal/preview: at most 96 MiB by a conservative estimate), one link or media item to send at a time (at
// most 32 MiB, in a buffer of its size, plus whatsmeow's encrypted copy), on a base of about 30 to 60 MB. It is a
// backstop, not a hard cap: a worker that still needs more goes past it, and the container's limit is what stops it.
// 0 or less leaves the Go runtime's default (none); tests may change it before RunWorker.
var WorkerMemoryLimit int64 = (ContainerMemory - MainMemory) / DefaultMaxWorkers

// RunWorker is the worker subcommand: it reads the params from the socket at fd, opens the person's Account with
// open and serves it until the socket closes (the main process stopped it or died) or SIGTERM. When the Account
// is an io.Closer it is closed (bounded) on the way out. log (nil: none) is the worker's own redacting logger;
// RunWorker logs no error text of the opener, only its type.
func RunWorker(ctx context.Context, fd uintptr, open account.Opener, log *zap.Logger) error {
	if log == nil {
		log = zap.NewNop()
	}
	if WorkerMemoryLimit > 0 {
		debug.SetMemoryLimit(WorkerMemoryLimit)
	}
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGTERM, os.Interrupt)
	defer stop()

	f := os.NewFile(fd, "ipc")
	if f == nil {
		return errors.New("supervisor: the worker has no socket")
	}
	conn, err := net.FileConn(f)
	_ = f.Close()
	if err != nil {
		return errors.New("supervisor: the worker's fd is not a socket")
	}
	defer func() { _ = conn.Close() }()

	_ = conn.SetReadDeadline(time.Now().Add(paramsTimeout))
	p, err := ipc.ReadParams(conn)
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil {
		return err
	}

	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	a, err := open(actx, p)
	if err != nil {
		clear(p.DataKey)
		log.Error("the account does not open", zap.String("error_type", fmt.Sprintf("%T", err)))
		return errors.New("supervisor: the account does not open")
	}
	clear(p.DataKey) // the stores keep only keys derived from it
	err = ipc.Serve(ctx, conn, a, func(method string) {
		log.Error("a request panicked", zap.String("method", method))
	})
	cancel()
	if c, ok := a.(io.Closer); ok {
		done := make(chan struct{})
		go func() {
			_ = c.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(closeTimeout):
			log.Warn("the account did not close in time")
		}
	}
	return err
}
