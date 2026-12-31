package worker

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/devXpro/whatsapp/internal/msgstore"
)

// index is the person's texts in RAM, built on the first search from the sealed store and kept current by every
// write. Past its byte budget it is dropped and searches scan the store instead, so memory stays bounded.
type index struct {
	mu      sync.Mutex
	built   bool
	over    bool
	entries map[string]entry
	bytes   int64
	max     int64
}

type entry struct {
	chat, id string
	t        time.Time
	text     string // lower-cased
}

func newIndex(maxBytes int64) *index { return &index{max: maxBytes} }

func ikey(chat, id string) string { return chat + "\x00" + id }

func (x *index) putLocked(r msgstore.Record) {
	k := ikey(r.Msg.Chat, r.Msg.ID)
	if old, ok := x.entries[k]; ok {
		x.bytes -= int64(len(old.text) + len(k))
		delete(x.entries, k)
	}
	if r.Msg.Deleted || r.Msg.Text == "" {
		return
	}
	e := entry{chat: r.Msg.Chat, id: r.Msg.ID, t: r.Msg.Time, text: strings.ToLower(r.Msg.Text)}
	x.entries[k] = e
	x.bytes += int64(len(e.text) + len(k))
	if x.bytes > x.max {
		x.over, x.entries, x.bytes = true, nil, 0
	}
}

// put keeps a written record current in a built index.
func (x *index) put(r msgstore.Record) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.built && !x.over {
		x.putLocked(r)
	}
}

// reset drops the index (after a wipe).
func (x *index) reset() {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.built, x.over, x.entries, x.bytes = false, false, nil, 0
}

// errEnough stops a scan.
var errEnough = errors.New("enough")

// search answers up to limit (chat, id) pairs whose text contains q, newest first.
func (x *index) search(ctx context.Context, s *msgstore.Store, q, chat string, limit int) ([]entry, error) {
	q = strings.ToLower(q)
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.built {
		x.built, x.over, x.entries, x.bytes = true, false, map[string]entry{}, 0
		err := s.Scan(ctx, func(r msgstore.Record) error {
			x.putLocked(r)
			if x.over {
				return errEnough
			}
			return nil
		})
		if err != nil && !errors.Is(err, errEnough) {
			x.built, x.entries, x.bytes = false, nil, 0
			return nil, err
		}
	}
	if x.over {
		// Scan is newest first: the first matches are the answer.
		var out []entry
		err := s.Scan(ctx, func(r msgstore.Record) error {
			if r.Msg.Deleted || (chat != "" && r.Msg.Chat != chat) ||
				!strings.Contains(strings.ToLower(r.Msg.Text), q) {
				return nil
			}
			out = append(out, entry{chat: r.Msg.Chat, id: r.Msg.ID, t: r.Msg.Time})
			if len(out) >= limit {
				return errEnough
			}
			return nil
		})
		if err != nil && !errors.Is(err, errEnough) {
			return nil, err
		}
		return out, nil
	}
	var out []entry
	for _, e := range x.entries {
		if (chat == "" || e.chat == chat) && strings.Contains(e.text, q) {
			out = append(out, entry{chat: e.chat, id: e.id, t: e.t})
		}
	}
	slices.SortFunc(out, func(a, b entry) int {
		if c := b.t.Compare(a.t); c != 0 {
			return c
		}
		return strings.Compare(a.id, b.id)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
