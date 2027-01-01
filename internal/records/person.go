package records

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/wastore"
)

const (
	// budget is how much one person's records may take (docdb.Cost). 180 days of a busy account are a fraction of it;
	// the hub sets no limit on a module's database, and its disk is everybody's.
	budget = 1 << 30
	// measureEvery is how often a person at the budget is measured again: a measure reads all of their records.
	measureEvery = time.Minute
	// fullEvery is how often the log says that a person is at the budget.
	fullEvery = 24 * time.Hour
)

// person is what the server knows of a person over all their links, so that a worker gains nothing by starting anew.
type person struct {
	tag     string
	log     *zap.Logger
	now     func() time.Time
	measure func(ctx context.Context) (int64, error)
	lines   lineFilter

	mu       sync.Mutex
	used     int64 // measured, and everything written since: replaced and expired records still count
	measured time.Time
	warned   time.Time
}

// person is the one state of p.
func (s *Server) person(p docdb.Person) *person {
	s.mu.Lock()
	defer s.mu.Unlock()
	who := s.people[p]
	if who == nil {
		who = &person{tag: p.Tag(), log: s.log, now: time.Now,
			measure: func(ctx context.Context) (int64, error) { return s.size(ctx, p) },
			lines:   lineFilter{now: time.Now, tokens: lineBurst}}
		s.people[p] = who
	}
	return who
}

// size is how much p's records take in the database.
func (s *Server) size(ctx context.Context, p docdb.Person) (int64, error) {
	var sum int64
	for _, colls := range [][]string{wastore.Collections(), msgstore.Collections} {
		for _, coll := range colls {
			n, err := s.db.Size(ctx, coll, p.Filter())
			if err != nil {
				return 0, err
			}
			sum += n
		}
	}
	return sum, nil
}

// spend implements docdb.Spend: it refuses (ipc.ErrStorageFull) what would take the person over the budget. The
// records are measured before the first write, and again when the sum kept since then passes the budget.
func (p *person) spend(ctx context.Context, n int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if p.measured.IsZero() || (p.used+n > budget && now.Sub(p.measured) >= measureEvery) {
		used, err := p.measure(ctx)
		if err != nil {
			if !p.measured.IsZero() {
				p.measured = now // not again at the next write
			}
			return err
		}
		p.used, p.measured = used, now
	}
	if p.used+n > budget {
		if p.warned.IsZero() || now.Sub(p.warned) >= fullEvery {
			p.warned = now
			p.log.Warn("a person's records take all they may: writes are refused", zap.String("worker", p.tag))
		}
		return ipc.ErrStorageFull
	}
	p.used += n
	return nil
}
