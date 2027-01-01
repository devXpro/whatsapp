package records

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/docdb"
)

// methodLog hands the worker's log lines to the main process.
const methodLog = "log"

// logBody is methodLog's body: the lines without their newlines, and how many the worker itself had to drop.
type logBody struct {
	Lines   []string `json:"lines"`
	Dropped int64    `json:"dropped,omitempty"`
}

// Limits of the log. The worker holds at most maxQueued lines of queuedBytes together until the main process took
// them; that one passes on one line a second of a person's workers, after a burst of lineBurst. Its own log is a few
// files of 10 MB for everybody: what one worker writes must not push the others' lines out.
const (
	maxQueued    = 200
	queuedBytes  = 256 << 10
	maxLogLine   = 2 << 10 // longer lines are dropped whole
	lineBurst    = 100
	droppedEvery = time.Minute // how often the log says at most how many lines were dropped
)

// Log is an io.Writer for the worker's logger: every line goes to the writer of NewLog and, once Attach was called,
// also to the main process, in order and in the background. It never fails the logger, and never waits for the link:
// lines that find the queue full are dropped and counted.
type Log struct {
	mu      sync.Mutex
	w       io.Writer
	on      bool
	queue   []string
	size    int
	dropped int64
	wake    chan struct{}
}

// NewLog returns a Log that writes to w.
func NewLog(w io.Writer) *Log { return &Log{w: w, wake: make(chan struct{}, 1)} }

// Write implements io.Writer. p is one or more whole lines, as a zap logger writes them.
func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = l.w.Write(p)
	if !l.on {
		return len(p), nil
	}
	for line := range bytes.Lines(p) {
		line = bytes.TrimRight(line, "\r\n")
		switch {
		case len(line) == 0:
			continue
		case len(line) > maxLogLine || len(l.queue) == maxQueued || l.size+len(line) > queuedBytes:
			l.dropped++
		default:
			l.queue = append(l.queue, string(line))
			l.size += len(line)
		}
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
	return len(p), nil
}

// Attach sends the lines from now on to the main process too, over rec, until the link ends. It is called once.
func (l *Log) Attach(rec account.Records) {
	l.mu.Lock()
	l.on = true
	l.mu.Unlock()
	go l.send(rec)
}

func (l *Log) send(rec account.Records) {
	for range l.wake {
		l.mu.Lock()
		b := logBody{Lines: l.queue, Dropped: l.dropped}
		l.queue, l.size, l.dropped = nil, 0, 0
		l.mu.Unlock()
		if len(b.Lines) == 0 && b.Dropped == 0 {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
		err := rec.Call(ctx, methodLog, b, nil)
		cancel()
		if errors.Is(err, account.ErrUnavailable) { // the link is gone for good
			l.mu.Lock()
			l.on, l.queue = false, nil
			l.mu.Unlock()
			return
		}
	}
}

// takeLog passes the lines of who's worker on, each with the worker's tag, those that the limits let through.
func (s *Server) takeLog(who *person, body []byte) error {
	var b logBody
	if len(body) > 4*queuedBytes || json.Unmarshal(body, &b) != nil { // the JSON of a full queue is far below this
		return docdb.ErrRefused
	}
	var out []byte
	for _, line := range b.Lines {
		if who.lines.pass(line) {
			out = fmt.Appendf(out, `{"worker":%q`, who.tag)
			if rest := strings.TrimSpace(line[1:]); rest != "}" {
				out = append(out, ',')
			}
			out = append(append(out, line[1:]...), '\n')
		}
	}
	who.lines.drop(b.Dropped)
	s.reportDropped(who)
	if len(out) > 0 {
		s.logMu.Lock()
		defer s.logMu.Unlock()
		_, _ = s.workerLog.Write(out)
	}
	return nil
}

// reportDropped logs how many lines of who's worker were dropped since it last did, if it is time for that.
func (s *Server) reportDropped(who *person) {
	if n := who.lines.takeDropped(); n > 0 {
		s.log.Warn("lines of a worker's log were dropped", zap.String("worker", who.tag), zap.Int64("lines", n))
	}
}

// lineFilter lets a worker's log lines through at one a second and counts the others. Only whole JSON objects pass,
// which the worker's own redacting logger writes: not a panic's stack trace or a library's stray print.
type lineFilter struct {
	now func() time.Time

	mu       sync.Mutex
	tokens   float64
	last     time.Time
	dropped  int64
	reported time.Time
}

func (f *lineFilter) pass(line string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	if !f.last.IsZero() {
		f.tokens = min(lineBurst, f.tokens+now.Sub(f.last).Seconds())
	}
	f.last = now
	if f.tokens < 1 || !isLogLine(line) {
		f.dropped++
		return false
	}
	f.tokens--
	return true
}

// drop counts the lines the worker says it dropped itself.
func (f *lineFilter) drop(n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropped += min(max(n, 0), 1<<30)
}

// takeDropped answers how many lines were dropped and starts counting anew, at most once in droppedEvery (else 0).
func (f *lineFilter) takeDropped() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	if f.dropped == 0 || (!f.reported.IsZero() && now.Sub(f.reported) < droppedEvery) {
		return 0
	}
	n := f.dropped
	f.dropped, f.reported = 0, now
	return n
}

// isLogLine tells whether line is a JSON object short enough to pass on. Neither may pose as another worker's: one
// with a line break between its tokens, which would show as several lines, and one that names a worker itself.
func isLogLine(line string) bool {
	if len(line) > maxLogLine || !strings.HasPrefix(line, "{") || strings.ContainsAny(line, "\r\n") {
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(line), &fields) != nil {
		return false
	}
	_, named := fields["worker"]
	return !named
}
