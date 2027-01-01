package records

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/logx"
)

// syncBuffer is a bytes.Buffer for several goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}
func (b *syncBuffer) String() string { b.mu.Lock(); defer b.mu.Unlock(); return b.b.String() }

// recordsFunc is account.Records as a function.
type recordsFunc func(ctx context.Context, method string, in any) error

func (f recordsFunc) Call(ctx context.Context, method string, in, _ any) error {
	return f(ctx, method, in)
}

func TestLogOverTheLink(t *testing.T) {
	var here, there syncBuffer
	l := NewLog(&here)
	_, err := l.Write([]byte("{\"n\":\"before\"}\n"))
	require.NoError(t, err)
	l.Attach(dial(t, inMemory(&there), "acc", "sub"))
	var want, sent strings.Builder
	for i := range lineBurst {
		line := fmt.Sprintf("{\"n\":%d,\"m\":\"<a> & \\\"b\\\"\"}\n", i)
		sent.WriteString(line)
		want.WriteString(`{"worker":"925b1d85",` + line[1:])
		_, err := l.Write([]byte(line))
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return there.String() == want.String() }, 5*time.Second, 5*time.Millisecond,
		"every line once Attach was called, in order, with the worker's tag")
	assert.Equal(t, "{\"n\":\"before\"}\n"+sent.String(), here.String())
}

// TestLogNeverWaits: a main process that does not take the lines costs the logger nothing but those lines.
func TestLogNeverWaits(t *testing.T) {
	var here syncBuffer
	l := NewLog(&here)
	took, leave := make(chan logBody), make(chan struct{})
	l.Attach(recordsFunc(func(_ context.Context, _ string, in any) error {
		took <- in.(logBody)
		<-leave
		return nil
	}))
	write := func(s string) {
		n, err := l.Write([]byte(s + "\n"))
		require.NoError(t, err)
		require.Equal(t, len(s)+1, n)
	}
	write(`{"n":"first"}`)
	require.Equal(t, logBody{Lines: []string{`{"n":"first"}`}}, <-took)
	for range maxQueued + 50 {
		write(`{}`)
	}
	write(strings.Repeat("x", maxLogLine+1))
	assert.Equal(t, maxQueued+52, strings.Count(here.String(), "\n"), "the writer got every line")
	close(leave)
	b := <-took
	assert.Len(t, b.Lines, maxQueued)
	assert.EqualValues(t, 51, b.Dropped)

	// By size.
	l = NewLog(&here)
	l.on = true
	for range maxQueued {
		write(strings.Repeat("x", maxLogLine))
	}
	assert.Len(t, l.queue, min(maxQueued, queuedBytes/maxLogLine))
}

// TestLogWithoutALink: once the link is gone the lines are kept for nobody.
func TestLogWithoutALink(t *testing.T) {
	var here syncBuffer
	l := NewLog(&here)
	l.Attach(recordsFunc(func(context.Context, string, any) error { return account.ErrUnavailable }))
	_, _ = l.Write([]byte("{}\n"))
	require.Eventually(t, func() bool { l.mu.Lock(); defer l.mu.Unlock(); return !l.on }, 5*time.Second, time.Millisecond)
	_, _ = l.Write([]byte("{}\n"))
	assert.Empty(t, l.queue)
	assert.Equal(t, "{}\n{}\n", here.String())
}

func TestLineFilter(t *testing.T) {
	at := time.Unix(1000, 0)
	f := &lineFilter{now: func() time.Time { return at }, tokens: lineBurst}
	for _, bad := range []string{"", "{", "x", "[]", "panic: x", `{"a":1} {"b":2}`, "{\"a\":1}\n{\"b\":2}",
		"{\"a\":\n{\"level\":\"error\"}\n}", "{\r}", `{"a":"` + strings.Repeat("x", maxLogLine) + `"}`,
		`{"worker":"other"}`, `{"a":1,"\u0077orker":"other"}`} {
		assert.False(t, f.pass(bad), "%.40q", bad)
	}
	assert.EqualValues(t, 12, f.takeDropped())
	passed := func(n int) (out int) {
		for range n {
			if f.pass(`{"a":1}`) {
				out++
			}
		}
		return out
	}
	assert.Equal(t, lineBurst, passed(1000))
	at = at.Add(time.Second)
	assert.Equal(t, 1, passed(1000))
	assert.Zero(t, f.takeDropped(), "said at most once a minute")
	at = at.Add(time.Hour)
	f.drop(-5)
	f.drop(3)
	assert.EqualValues(t, 900+999+3, f.takeDropped())
	assert.Equal(t, lineBurst, passed(1000))
}

func TestTakeLog(t *testing.T) {
	var out syncBuffer
	s := inMemory(&out)
	who := s.person(docdb.Person{Acc: "acc", Sub: "sub"})
	body, err := json.Marshal(logBody{Lines: []string{strings.Repeat("x", 5*queuedBytes)}})
	require.NoError(t, err)
	require.ErrorIs(t, s.takeLog(who, body), docdb.ErrRefused)
	require.ErrorIs(t, s.takeLog(who, []byte(`{"lines":7}`)), docdb.ErrRefused)
	require.NoError(t, s.takeLog(who, []byte(`{"lines":["{}","stray","{\"b\":1}","{ }"]}`)))
	assert.Equal(t, `{"worker":"925b1d85"}
{"worker":"925b1d85","b":1}
{"worker":"925b1d85" }
`, out.String())
}

// TestSR12AWorkerCannotRollTheLogOver: a worker that logs as fast as it is let, over as many links as it likes, needs
// far more than an hour to fill the 30 MB that are kept of everybody's lines.
func TestSR12AWorkerCannotRollTheLogOver(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	var out, own bytes.Buffer
	s := inMemory(&out)
	s.log = logx.New(&own, zap.InfoLevel)
	p := docdb.Person{Acc: "acc", Sub: "evil"}
	s.person(p).lines.now = func() time.Time { return now }
	line := `{"msg":"` + strings.Repeat("a", maxLogLine-10) + `"}`
	require.Len(t, line, maxLogLine)
	body, err := json.Marshal(logBody{Lines: []string{line, line, line}})
	require.NoError(t, err)
	for range 3600 {
		require.NoError(t, s.takeLog(s.person(p), body))
		now = now.Add(time.Second)
	}
	assert.Less(t, out.Len()+own.Len(), 30<<20/3)
	assert.LessOrEqual(t, strings.Count(own.String(), "\n"), 61, "a line about the dropped ones a minute")
}
