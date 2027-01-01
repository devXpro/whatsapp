package supervisor

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/hubworker"
	"github.com/devXpro/whatsapp/internal/vault"
)

const (
	// maxCreates is how many workers the hub is asked for at once.
	maxCreates = 4
	// removeTimeout bounds the wait for a workers.delete. One that got no answer by then owes a sweep.
	removeTimeout = 10 * time.Second
)

// fleet asks the hub for the worker containers and keeps count of them: each holds a place of the hub's limit, so none
// may outlive its use. What it can lose sight of (the workers of an earlier main process, one whose create answer was
// lost, one that could not be deleted) is owed to a sweep, and no worker is asked for before that is done: it could
// be refused for a place that nobody uses.
type fleet struct {
	hub     hubworker.Hub
	log     *zap.Logger
	creates chan struct{} // holds one value per create that runs
	sweeps  chan struct{} // holds a value while a sweep runs

	// ctx ends what still waits for the hub when the supervisor is closed; bg are the creates on their way.
	ctx    context.Context
	cancel context.CancelFunc
	bg     sync.WaitGroup

	mu       sync.Mutex
	known    map[string]*container // by id, from the create's answer until the delete's
	creating map[vault.Person]int  // creates without an answer yet
	early    map[string]string     // releases of ids not known yet, while there are such creates
	owed     int                   // grows with everything a sweep has to find
	swept    int                   // owed as it was when the last sweep that found everything began
}

// container is a worker's container, which the hub started for this process.
type container struct {
	hubworker.Created
	released chan string // gets the reason when the hub wants it gone, once
}

func newFleet(hub hubworker.Asker, log *zap.Logger) *fleet {
	ctx, cancel := context.WithCancel(context.Background())
	return &fleet{hub: hubworker.Hub{Asker: hub}, log: log, creates: make(chan struct{}, maxCreates),
		sweeps: make(chan struct{}, 1), ctx: ctx, cancel: cancel, known: map[string]*container{},
		creating: map[vault.Person]int{}, early: map[string]string{},
		owed: 1} // the workers of the process before this one
}

// create asks the hub for a worker for who. When ctx ends first, the worker is deleted as soon as the hub has answered.
func (f *fleet) create(ctx context.Context, who vault.Person) (*container, error) {
	if err := f.settle(ctx); err != nil {
		return nil, err
	}
	select {
	case f.creates <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	f.mu.Lock()
	f.creating[who]++
	f.mu.Unlock()
	type answer struct {
		c   *container
		err error
	}
	answers := make(chan answer)
	f.bg.Go(func() {
		created, err := f.hub.Create(f.ctx, who.Account, who.Person)
		c := f.answered(who, created, err)
		<-f.creates
		select {
		case answers <- answer{c, err}:
		case <-ctx.Done():
			if c != nil {
				f.remove(c.ID)
			}
		}
	})
	select {
	case a := <-answers:
		return a.c, a.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// answered books the hub's answer to a create for who: from here on the worker is known (nil: there is none).
func (f *fleet) answered(who vault.Person, created hubworker.Created, err error) *container {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.creating[who]--; f.creating[who] == 0 {
		delete(f.creating, who)
	}
	var c *container
	if err == nil {
		c = &container{Created: created, released: make(chan string, 1)}
		f.known[c.ID] = c
		if reason, ok := f.early[c.ID]; ok {
			c.released <- reason
		}
	} else if errors.Is(err, hubworker.ErrLost) {
		f.owed++
	}
	if len(f.creating) == 0 {
		clear(f.early)
	}
	return c
}

// release passes on that the hub wants worker id gone. An id that is not known may be the worker of a create whose
// answer is still on its way, so it is remembered as long as there is one.
func (f *fleet) release(id, reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.known[id]; c != nil {
		select {
		case c.released <- reason:
		default: // released already
		}
	} else if len(f.creating) > 0 {
		f.early[id] = reason
	}
}

// remove deletes worker id, one this process is done with, whether it still runs or not.
func (f *fleet) remove(id string) {
	err := f.delete(f.ctx, id)
	f.mu.Lock()
	delete(f.known, id)
	f.mu.Unlock()
	if err != nil {
		f.owe()
		f.log.Warn("a worker was not deleted at the hub; it is tried again before the next start", zap.Error(err))
	}
}

// settle sweeps when a sweep is due; whoever comes meanwhile waits for it.
func (f *fleet) settle(ctx context.Context) error {
	if !f.due() {
		return nil
	}
	select {
	case f.sweeps <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-f.sweeps }()
	if !f.due() { // the one before this did it
		return nil
	}
	return f.sweep(ctx)
}

// owe makes a sweep due: there may be workers that this process does not know.
func (f *fleet) owe() {
	f.mu.Lock()
	f.owed++
	f.mu.Unlock()
}

func (f *fleet) due() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.swept < f.owed
}

// sweep deletes every worker of the module at the hub that this process does not know. A worker of a person with a
// create under way may be that create's, whose answer is not here yet: it is left, and the sweep stays owed, as it
// does when a worker cannot be deleted.
func (f *fleet) sweep(ctx context.Context) error {
	f.mu.Lock()
	owed := f.owed
	f.mu.Unlock()
	workers, err := f.hub.List(ctx)
	if err != nil {
		return err
	}
	deleted, left := 0, 0
	for _, w := range workers {
		f.mu.Lock()
		known := f.known[w.ID] != nil
		unsure := f.creating[vault.Person{Account: w.Account, Person: w.Person}] > 0
		f.mu.Unlock()
		if known {
			continue
		}
		if unsure || f.delete(ctx, w.ID) != nil {
			left++
			continue
		}
		deleted++
	}
	if left == 0 {
		f.mu.Lock()
		f.swept = max(f.swept, owed)
		f.mu.Unlock()
	}
	if deleted > 0 || left > 0 {
		f.log.Info("workers this process does not know were deleted at the hub", zap.Int("deleted", deleted),
			zap.Int("left", left))
	}
	return nil
}

// delete asks the hub to delete worker id.
func (f *fleet) delete(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, removeTimeout)
	defer cancel()
	return f.hub.Delete(ctx, id)
}
