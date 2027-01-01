package hubworker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/records"
)

// MemoryLimit is the worker's soft memory limit (runtime/debug.SetMemoryLimit), below the 384 MiB of its container
// (hub-module.yaml, workers.person). Near it the garbage collector runs more often, so that a burst is given back
// early instead of growing the heap. A worker's bursts are bounded below it: one history blob at a time (at most
// 64 MiB decompressed, held once at its exact size), one image decode at a time (internal/preview: at most 96 MiB by a
// conservative estimate), one link or media item to send at a time (at most 32 MiB, in a buffer of its size, plus
// whatsmeow's encrypted copy), on a base of about 30 to 60 MB. It is a backstop, not a hard cap: a worker that still
// needs more goes past it, and the container's limit is what stops it.
const MemoryLimit = 288 << 20

const (
	// paramsTimeout bounds the wait for the params once both links are open.
	paramsTimeout = 30 * time.Second
	// stopTimeout is how long a worker takes at most from the moment it is to end until it is gone. The deployer
	// kills it 10 s after its SIGTERM, and the main process gives up on it after as long (supervisor.Config).
	stopTimeout = 8 * time.Second
)

// Run is the life of a worker: it opens its links, takes the person's params from the account link, opens their
// Account with open and serves it until ctx ends (SIGTERM; it says goodbye then) or either link does: without the
// main process a worker is of no use. attach gets the records link once it is open, for the worker's log. An Account
// that is an io.Closer is closed on the way out, while the records link still works.
func Run(ctx context.Context, env Env, open account.Opener, attach func(account.Records), log *zap.Logger) error {
	acct, recs, err := env.dial(ctx)
	if err != nil {
		if ctx.Err() != nil { // deleted before it was needed
			return nil
		}
		return err
	}
	defer func() { _ = acct.Close() }()
	rec := ipc.NewCaller(recs, records.MaxFrame)
	defer func() { _ = rec.Close() }()
	attach(rec)

	live, cancel := context.WithCancel(ctx) // the Account's life
	defer cancel()
	a, err := openAccount(live, acct, rec, open, log)
	if err == nil {
		return serve(ctx, acct, rec, a, cancel, log)
	}
	if ctx.Err() != nil { // told to stop before there was an Account: the main process hears the goodbye all the same
		_ = ipc.Serve(ctx, acct, nil, nil)
		return nil
	}
	return err
}

// openAccount takes the params from the account link and opens the Account they name.
func openAccount(ctx context.Context, acct net.Conn, rec *ipc.Caller, open account.Opener, log *zap.Logger) (
	account.Account, error) {
	_ = acct.SetReadDeadline(time.Now().Add(paramsTimeout))
	stop := context.AfterFunc(ctx, func() { _ = acct.SetReadDeadline(time.Now()) })
	p, err := ipc.ReadParams(acct)
	stop()
	if err != nil {
		return nil, err
	}
	_ = acct.SetReadDeadline(time.Time{})
	a, err := open(ctx, p, rec)
	clear(p.DataKey) // the stores keep only keys derived from it
	if err != nil {
		log.Error("the account does not open", zap.String("error_type", fmt.Sprintf("%T", err)))
		return nil, errors.New("hubworker: the account does not open")
	}
	return a, nil
}

// serve serves a on the account link until one of Run's ends, and closes it within stopTimeout.
func serve(ctx context.Context, acct net.Conn, rec *ipc.Caller, a account.Account, cancel context.CancelFunc,
	log *zap.Logger) error {
	served := make(chan struct{})
	closed := make(chan error, 1)
	go func() {
		err := ipc.Serve(ctx, acct, a, func(method string) {
			log.Error("a request panicked", zap.String("method", method))
		})
		close(served)
		cancel()
		if c, ok := a.(io.Closer); ok {
			_ = c.Close()
		}
		closed <- err
	}()
	select {
	case <-ctx.Done():
	case <-served:
	case <-rec.Done(): // nothing can be read or kept any more
		_ = acct.Close()
	}
	select {
	case err := <-closed:
		return err
	case <-time.After(stopTimeout):
		log.Warn("the account did not close in time")
		return nil
	}
}
