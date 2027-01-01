package supervisor

import (
	"context"
	"errors"
	"net"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/vault"
)

const (
	// linkTimeout is how long a created worker has to open both its links.
	linkTimeout = 90 * time.Second
	// paramsTimeout bounds the params to a worker that does not read.
	paramsTimeout = 10 * time.Second
	// keyTimeout bounds the read of a person's data key.
	keyTimeout = 30 * time.Second
	// lastWord is how long the account link may outlive the records link, for the goodbye of a worker that stops.
	lastWord = time.Second
)

var (
	errNoLinks = errors.New("supervisor: the worker opened no links in time")
	errNoKey   = errors.New("supervisor: the person has no data key")
)

// releasedError ends a worker that the hub wants gone, for reason (contract.Release...).
type releasedError struct{ reason string }

func (e *releasedError) Error() string { return "supervisor: the hub released the worker: " + e.reason }

// worker is one person's running worker: its container and both its links.
type worker struct {
	*container
	client *ipc.Client   // the account link
	exited chan struct{} // closed once both links are gone: from then on nothing of this worker reaches the records
}

// start asks the hub for a worker for the person of sl and hands it their params over its links. On an error nothing of
// it is left, at the hub neither.
func (s *Supervisor) start(ctx context.Context, sl *slot) (*worker, error) {
	c, err := s.fleet.create(ctx, sl.who)
	if err != nil {
		return nil, err
	}
	w, err := s.connect(ctx, sl, c)
	if err != nil {
		s.fleet.remove(c.ID)
		return nil, err
	}
	return w, nil
}

// connect waits for the links of c, the worker the hub made for the person of sl, and makes them that person's: their
// data key goes out on the account link, and the records link gets their records. Nothing the worker sent takes part in
// that.
func (s *Supervisor) connect(ctx context.Context, sl *slot, c *container) (*worker, error) {
	pair, err := s.cfg.Links.Expect(c.Created)
	if err != nil {
		return nil, err
	}
	select {
	case <-pair.Open():
		err = s.sendParams(ctx, sl, pair)
	case reason := <-c.released:
		err = &releasedError{reason: reason}
	case <-s.cfg.clock.After(linkTimeout):
		err = errNoLinks
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		pair.Close()
		return nil, err
	}
	acct, recs := pair.Conns()
	w := &worker{container: c, client: ipc.NewClient(acct), exited: make(chan struct{})}
	go s.attend(w, sl.who, recs) //nolint:gosec // G118: the worker outlives its start; its links end it
	return w, nil
}

// sendParams sends the worker of pair the params of the person of sl. The data key is read only now: a person whose
// worker never came gets none, and it is in memory for as short as it can be.
func (s *Supervisor) sendParams(ctx context.Context, sl *slot, pair *hubworker.Pair) error {
	ctx, cancel := context.WithTimeout(ctx, keyTimeout)
	defer cancel()
	who := sl.who
	s.mu.Lock()
	newKey := sl.newKey
	s.mu.Unlock()
	if !newKey { // DataKey would make one; a Forget waits for this loop before it drops the key
		switch has, err := s.cfg.Keys.Has(ctx, who.Account, who.Person); {
		case err != nil:
			return err
		case !has:
			return errNoKey
		}
	}
	key, err := s.cfg.Keys.DataKey(ctx, who.Account, who.Person)
	if err != nil {
		return err
	}
	defer clear(key)
	acct, _ := pair.Conns()
	_ = acct.SetWriteDeadline(time.Now().Add(paramsTimeout))
	err = ipc.WriteParams(acct, &account.WorkerParams{Account: who.Account, Person: who.Person, DataKey: key,
		Retention: s.cfg.Retention, Debug: s.cfg.Debug})
	_ = acct.SetWriteDeadline(time.Time{})
	return err
}

// attend serves who's records to w until its links are gone. The end of one is the end of the other: a worker whose
// account link closed may still save what it holds over the records link, for StopTimeout at most.
func (s *Supervisor) attend(w *worker, who vault.Person, recs net.Conn) {
	defer close(w.exited)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = s.cfg.Records.Serve(ctx, recs, who.Account, who.Person)
	}()
	select {
	case <-w.client.Done():
		select {
		case <-served:
		case <-time.After(s.cfg.StopTimeout):
			s.log.Warn("a worker did not stop: cut off", zap.String("worker", tag(who)))
			cancel()
			<-served
		}
	case <-served:
		// A worker that is told to stop says goodbye on the account link before it closes either: that may still be on
		// its way in, and without it the stop would pass for a crash (ipc.Caller.SaidBye).
		select {
		case <-w.client.Done():
		case <-time.After(lastWord):
			_ = w.client.Close()
		}
	}
}

// stop ends w: its account link closes, and it goes by itself or is cut off.
func (w *worker) stop() {
	_ = w.client.Close()
	<-w.exited
}
