// Package records is the main process's answering side of a worker's records link: it keeps that one person's sealed
// records (internal/wastore, internal/msgstore) in the module's database for a worker that has no way to the database
// itself. The person is fixed when the link opens; nothing a worker sends can name another.
//
// A worker may be taken over: the protocols it speaks are WhatsApp's, with whatever its contacts send. So the two
// stores' Serve check every request against the person before the database sees it, and this package bounds what one
// worker, and all of them together, can make the main process hold.
package records

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/docdb/mongodb"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/wastore"
)

// MaxFrame is the largest frame of a records link, either way: both sides must use it (ipc.NewCaller, ipc.ServeCalls).
const MaxFrame = 4 << 20

const (
	// maxFrames is how many frames of all links the main process holds at once. Each counts as a whole one, whatever
	// its size, because a small request can have a large answer; with its copies one takes up to four times MaxFrame.
	maxFrames = 8
	// maxRequests is how many requests of one worker run at once. It is well below maxFrames, so that one worker
	// cannot keep the others waiting.
	maxRequests = 2
	// callTimeout bounds the database's work for one request, and how long a worker may take over a frame.
	callTimeout = 30 * time.Second
)

// Config is what a Server needs.
type Config struct {
	DB *mongo.Database
	// Retention is how long messages are kept, the same as the workers are told (account.WorkerParams). A worker's
	// message that would stay longer is refused. It must be set.
	Retention time.Duration
	// Log gets the server's own lines: fixed sentences, never a stored value or a person's id. Nil: none.
	Log *zap.Logger
	// WorkerLog gets the workers' own log lines, only those that are JSON objects of at most 2 KiB, each
	// with its worker's tag. Nil: dropped.
	WorkerLog io.Writer
}

// Server serves the records links of every worker.
type Server struct {
	log *zap.Logger
	db  docdb.DB
	// wa and msg make the stores' answering sides for a person (tests: in memory).
	wa, msg func(docdb.Person, docdb.Spend) ipc.Handler

	mu     sync.Mutex
	people map[docdb.Person]*person

	slots chan struct{} // see maxFrames

	logMu     sync.Mutex // one worker's line at a time
	workerLog io.Writer
}

// New makes sure the indexes exist and the stored messages stay for the retention, and returns the server.
func New(ctx context.Context, cfg Config) (*Server, error) {
	if cfg.DB == nil {
		return nil, errors.New("records: no database")
	}
	if cfg.Retention <= 0 {
		return nil, errors.New("records: no retention")
	}
	db := mongodb.New(cfg.DB)
	if err := wastore.EnsureIndexes(ctx, db); err != nil {
		return nil, err
	}
	if err := msgstore.EnsureIndexes(ctx, db); err != nil {
		return nil, err
	}
	s := newServer(cfg.Log, cfg.WorkerLog)
	if err := msgstore.KeepFor(ctx, db, cfg.Retention); err != nil {
		s.log.Warn("the stored messages keep the time they had to go: the database refused to change it")
	}
	s.db = db
	s.wa = func(p docdb.Person, sp docdb.Spend) ipc.Handler { return wastore.Serve(db, p, sp) }
	s.msg = func(p docdb.Person, sp docdb.Spend) ipc.Handler { return msgstore.Serve(db, p, sp, cfg.Retention) }
	return s, nil
}

func newServer(log *zap.Logger, workerLog io.Writer) *Server {
	if log == nil {
		log = zap.NewNop()
	}
	if workerLog == nil {
		workerLog = io.Discard
	}
	return &Server{log: log, workerLog: workerLog, slots: make(chan struct{}, maxFrames),
		people: map[docdb.Person]*person{}}
}

// Wipe deletes every record of the person acc/sub without their data key. Their worker must be down.
func (s *Server) Wipe(ctx context.Context, acc, sub string) error {
	if err := wastore.WipePerson(ctx, s.db, acc, sub); err != nil {
		return err
	}
	if err := msgstore.WipePerson(ctx, s.db, acc, sub); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.people, docdb.Person{Acc: acc, Sub: sub})
	return nil
}

// Serve answers one worker's requests on conn for the person acc/sub until the link closes (nil) or ctx ends. It owns
// conn.
func (s *Server) Serve(ctx context.Context, conn net.Conn, acc, sub string) error {
	p := docdb.Person{Acc: acc, Sub: sub}
	if !p.Valid() {
		_ = conn.Close()
		return errors.New("records: the person is not named")
	}
	who := s.person(p)
	wa, msg := s.wa(p, who.spend), s.msg(p, who.spend)
	handle := func(ctx context.Context, method string, body json.RawMessage) (any, error) {
		switch {
		case strings.HasPrefix(method, wastore.MethodPrefix):
			return wa(ctx, method, body)
		case strings.HasPrefix(method, msgstore.MethodPrefix):
			return msg(ctx, method, body)
		case method == methodLog:
			return nil, s.takeLog(who, body)
		}
		return nil, docdb.ErrRefused
	}
	var refused, failed sync.Once // one line of each a link: a worker cannot fill the log
	err := ipc.ServeCalls(ctx, conn, func(ctx context.Context, method string, body json.RawMessage) (any, error) {
		ctx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()
		out, err := handle(ctx, method, body)
		switch {
		case errors.Is(err, docdb.ErrRefused):
			refused.Do(func() { s.log.Warn("a worker asked for what it may not have: refused", zap.String("worker", who.tag)) })
		case err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, ipc.ErrStorageFull):
			failed.Do(func() { s.log.Warn("the database failed a worker's request", zap.String("worker", who.tag)) })
		}
		return out, err
	}, ipc.ServeOptions{MaxFrame: MaxFrame, MaxInFlight: maxRequests, Slots: s.slots, Timeout: callTimeout,
		OnPanic: func(string) { s.log.Error("a request of a worker for its records panicked") }})
	s.reportDropped(who)
	return err
}
