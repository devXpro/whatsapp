package core_test

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

const (
	acc = "acc_test"
	sub = "per_a"
)

// clock is a settable test clock.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// logBuf is a goroutine-safe log sink.
type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// world is a Service over a fake Manager and a memory Store, at a fixed time (2026-12-30 12:00 Warsaw).
type world struct {
	t     *testing.T
	clock *clock
	mgr   *fake.Manager
	st    core.Store
	svc   *core.Service
	logs  *logBuf
	c     core.Caller
}

func newWorld(t *testing.T) *world {
	t.Helper()
	return newWorldWith(t, core.NewMemory(), nil)
}

func newWorldWith(t *testing.T, st core.Store, cfg func(*core.Config)) *world {
	t.Helper()
	warsaw, err := time.LoadLocation("Europe/Warsaw")
	require.NoError(t, err)
	w := &world{t: t, clock: &clock{t: time.Date(2026, 12, 30, 12, 0, 0, 0, warsaw)}, st: st, logs: &logBuf{},
		c: core.Caller{Acc: acc, Sub: sub}}
	w.mgr = fake.NewManager(w.clock.now)
	enc := zap.NewProductionEncoderConfig()
	log := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(enc), zapcore.AddSync(w.logs), zapcore.DebugLevel))
	c := core.Config{Manager: w.mgr, Store: st, Log: log, Issuer: "https://hub.example.org", Now: w.clock.now}
	if cfg != nil {
		cfg(&c)
	}
	w.svc, err = core.New(c)
	require.NoError(t, err)
	return w
}

func (w *world) ctx() context.Context { return context.Background() }

// account is the person's fake Account, connected and linked two days ago.
func (w *world) account() *fake.Account {
	a := w.mgr.Account(acc, sub)
	a.Connect(w.clock.now().Add(-48 * time.Hour))
	return a
}

const (
	alice = "447700900222@s.whatsapp.net"
	bob   = "447700900444@s.whatsapp.net"
	fresh = "447700900666@s.whatsapp.net"
	team  = "120363000000000001@g.us"
	club  = "120363000000000002@g.us"
)

// family fills a with chats: Alice (with history), Bob (with history and unread), a fresh contact without messages,
// a group the person is in (no messages), a group they left (with messages).
func (w *world) family(a *fake.Account) {
	now := w.clock.now()
	a.AddChat(account.Chat{Ref: alice, Kind: account.KindPerson, Name: "Alice", Phone: "+447700900222"})
	a.AddChat(account.Chat{Ref: bob, Kind: account.KindPerson, Name: "Bob", Phone: "+447700900444", Unread: 2})
	a.AddChat(account.Chat{Ref: fresh, Kind: account.KindPerson, Name: "Fresh", Phone: "+447700900666"})
	a.AddChat(account.Chat{Ref: team, Kind: account.KindGroup, Name: "Team", Member: true})
	a.AddChat(account.Chat{Ref: club, Kind: account.KindGroup, Name: "Old club"})
	a.AddMessage(account.Message{ID: "A1", Chat: alice, Kind: account.MsgText, From: "Alice",
		FromPhone: "+447700900222", Time: now.Add(-3 * time.Hour), Text: "Hi, dinner at 7?"})
	a.AddMessage(account.Message{ID: "A2", Chat: alice, Kind: account.MsgText, FromMe: true,
		Time: now.Add(-2 * time.Hour), Text: "Yes", Ack: "read"})
	a.AddMessage(account.Message{ID: "B1", Chat: bob, Kind: account.MsgImage, From: "Bob", Time: now.Add(-time.Hour),
		Text: "the dinner photo", Media: &account.MediaInfo{Ref: "m:B1", Mime: "image/jpeg", Size: 1234,
			Width: 1600, Height: 1200}})
	a.AddMessage(account.Message{ID: "C1", Chat: club, Kind: account.MsgText, From: "Carol",
		Time: now.Add(-5 * time.Hour), Text: "bye"})
}

// refused checks that err is a core refusal with code, and returns its words.
func refused(t *testing.T, err error, code string) string {
	t.Helper()
	var e *core.Error
	require.ErrorAs(t, err, &e)
	require.Equal(t, code, e.Code, e.Words)
	return e.Words
}
