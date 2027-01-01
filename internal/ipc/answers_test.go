package ipc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
)

// hostile is a Client whose worker is taken over: answer makes the frames that follow its first request.
func hostile(t *testing.T, answer func(f frame) []frame) *Client {
	t.Helper()
	ours, theirs := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		write := func(f frame) bool {
			b, err := encodeEnvelope(f, MaxFrame)
			if err != nil {
				panic(err)
			}
			_, err = theirs.Write(b)
			return err == nil
		}
		if !write(frame{Kind: kindReady}) {
			return
		}
		for {
			raw, err := readFrame(theirs, MaxFrame)
			if err != nil {
				return
			}
			f, _ := decodeFrame(raw)
			for _, a := range answer(f) {
				if !write(a) {
					return
				}
			}
		}
	}()
	c := NewClient(ours)
	t.Cleanup(func() { _ = c.Close(); _ = theirs.Close(); <-done })
	return c
}

// TestSR12AnAnswerCannotFillMain: a list of empty objects costs the main process no more than the items it asked for.
func TestSR12AnAnswerCannotFillMain(t *testing.T) {
	body := append(append([]byte("[{}"), bytes.Repeat([]byte(",{}"), 1<<18)...), ']')
	for name, call := range map[string]func(c *Client) (int, error){
		"chats": func(c *Client) (int, error) {
			cs, err := c.Chats(context.Background(), account.ChatFilter{Limit: 50})
			return len(cs), err
		},
		"messages": func(c *Client) (int, error) {
			ms, err := c.Messages(context.Background(), account.MessagesQuery{Chat: "x", Limit: 50})
			return len(ms), err
		},
		"search": func(c *Client) (int, error) {
			ms, err := c.Search(context.Background(), account.SearchQuery{Text: "x", Limit: 50})
			return len(ms), err
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := hostile(t, func(f frame) []frame { return []frame{{Kind: kindResponse, ID: f.ID, Body: body}} })
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			n, err := call(c)
			runtime.ReadMemStats(&after)
			require.NoError(t, err)
			assert.Equal(t, 50, n)
			assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(20*len(body)), "what an answer makes main allocate")
		})
	}
}

// TestUnaskedAnswersEndTheLink: what answers no request, and what is over 4 MiB while no media was asked for, is not
// read on.
func TestUnaskedAnswersEndTheLink(t *testing.T) {
	big, err := json.Marshal(account.Media{Data: make([]byte, 4<<20)})
	require.NoError(t, err)
	ended := func(c *Client, call func() error) {
		t.Helper()
		_ = call()
		select {
		case <-c.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("the link still runs")
		}
	}
	ctx := context.Background()
	status := func(c *Client) func() error { return func() error { _, err := c.Status(ctx); return err } }

	c := hostile(t, func(f frame) []frame { return []frame{{Kind: kindResponse, ID: f.ID + 7}} })
	ended(c, status(c))
	c = hostile(t, func(f frame) []frame {
		return []frame{{Kind: kindResponse, ID: f.ID, Body: []byte("{}")}, {Kind: kindResponse, ID: f.ID, Body: []byte("{}")}}
	})
	ended(c, status(c))
	c = hostile(t, func(f frame) []frame { return []frame{{Kind: kindResponse, ID: f.ID, Body: big}} })
	ended(c, status(c))

	// While media is waited for, only its own answer may be large.
	c = hostile(t, func(f frame) []frame {
		if f.Method == mMedia {
			return nil
		}
		return []frame{{Kind: kindResponse, ID: f.ID, Body: big}}
	})
	go func() { _, _ = c.Media(ctx, "m:1", MaxMedia) }()
	require.Eventually(t, c.expectsLarge, 5*time.Second, time.Millisecond)
	ended(c, status(c))
}

// TestLateMediaKeepsTheLink: media nobody waits for any more is still the answer to a request: the link goes on.
func TestLateMediaKeepsTheLink(t *testing.T) {
	leave := make(chan struct{})
	f := &fakeAccount{media: func(context.Context, string, int64) (account.Media, error) {
		<-leave
		return account.Media{Data: make([]byte, 5<<20)}, nil
	}}
	c, _ := serve(t, f, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := c.Media(ctx, "m:1", MaxMedia)
	require.True(t, errors.Is(err, context.DeadlineExceeded), "%v", err)
	close(leave)
	_, err = c.Status(context.Background())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return !c.expectsLarge() }, 5*time.Second, time.Millisecond, "the late answer came")
	_, err = c.Status(context.Background())
	require.NoError(t, err)
}

func TestListAnswer(t *testing.T) {
	read := func(s string, n int) ([]int, error) {
		l := list[int]{max: n}
		err := json.Unmarshal([]byte(s), &l)
		return l.items, err
	}
	for _, c := range []struct {
		s    string
		max  int
		want []int
	}{{"null", 3, nil}, {"[]", 3, []int{}}, {"[1,2]", 3, []int{1, 2}}, {"[1,2,3,4]", 3, []int{1, 2, 3}}, {"[1,2]", 0, []int{1, 2}}} {
		got, err := read(c.s, c.max)
		require.NoError(t, err, c.s)
		assert.Equal(t, c.want, got, c.s)
	}
	for _, s := range []string{`{}`, `7`, `["a"]`} {
		_, err := read(s, 3)
		require.Error(t, err, s)
	}
}
