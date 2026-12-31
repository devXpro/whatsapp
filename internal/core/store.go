package core

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Store is what the core keeps in the database itself: the times of each person's recent sends (the send pacing
// must hold across restarts), and the database's health and size for the hub. The times are plain numbers: no text,
// name, number or chat is stored with them.
type Store interface {
	// TakeSend counts one send of (acc, sub) at at, atomically, unless l refuses it: l.Cap sends counted in the
	// l.Window before at, or one less than l.Gap before at. A refusal counts nothing and says when a send may go.
	TakeSend(ctx context.Context, acc, sub string, at time.Time, l SendLimits) (Take, error)
	// GiveBackSend un-counts the send taken at at: a send that definitely did not go out.
	GiveBackSend(ctx context.Context, acc, sub string, at time.Time) error
	// Sends is the number of sends counted after since.
	Sends(ctx context.Context, acc, sub string, since time.Time) (int, error)
	// DeletePerson drops every count of (acc, sub); DeleteAccount every count of acc.
	DeletePerson(ctx context.Context, acc, sub string) error
	DeleteAccount(ctx context.Context, acc string) error
	// Usage is the bytes the database keeps for each account and the bytes that belong to no account.
	Usage(ctx context.Context) (map[string]int64, int64, error)
	Ping(ctx context.Context) error
}

// SendLimits paces one person's sends.
type SendLimits struct {
	Window time.Duration // the rolling window Cap counts in
	Cap    int           // the most sends in any Window
	Gap    time.Duration // the least time between two sends
}

// Take is what TakeSend answers.
type Take struct {
	OK bool
	// Full is a refusal for Cap sends in the window; otherwise a refusal is for the Gap.
	Full bool
	// Next is when a refused send may go.
	Next time.Time
}

// judge is TakeSend's rule over the times of the sends kept (oldest first, all within the window): the Take, and
// whether the send at at is counted.
func judge(times []time.Time, at time.Time, l SendLimits) Take {
	switch {
	case l.Cap <= 0:
		return Take{Full: true, Next: at.Add(l.Window)}
	case len(times) >= l.Cap:
		return Take{Full: true, Next: slices.MinFunc(times, time.Time.Compare).Add(l.Window)}
	}
	if len(times) > 0 {
		if last := slices.MaxFunc(times, time.Time.Compare); at.Before(last.Add(l.Gap)) {
			return Take{Next: last.Add(l.Gap)}
		}
	}
	return Take{OK: true}
}

// Memory is a Store in memory, for tests.
type Memory struct {
	mu sync.Mutex
	t  map[[2]string][]time.Time
}

var _ Store = (*Memory)(nil)

// NewMemory returns an empty Memory.
func NewMemory() *Memory { return &Memory{t: map[[2]string][]time.Time{}} }

// TakeSend implements Store.
func (m *Memory) TakeSend(_ context.Context, acc, sub string, at time.Time, l SendLimits) (Take, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := [2]string{acc, sub}
	kept := slices.DeleteFunc(m.t[k], func(t time.Time) bool { return !t.After(at.Add(-l.Window)) })
	take := judge(kept, at, l)
	if take.OK {
		kept = append(kept, at)
	}
	m.t[k] = kept
	return take, nil
}

// GiveBackSend implements Store.
func (m *Memory) GiveBackSend(_ context.Context, acc, sub string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := [2]string{acc, sub}
	if i := slices.IndexFunc(m.t[k], at.Equal); i >= 0 {
		m.t[k] = slices.Delete(m.t[k], i, i+1)
	}
	return nil
}

// Sends implements Store.
func (m *Memory) Sends(_ context.Context, acc, sub string, since time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, t := range m.t[[2]string{acc, sub}] {
		if t.After(since) {
			n++
		}
	}
	return n, nil
}

// DeletePerson implements Store.
func (m *Memory) DeletePerson(_ context.Context, acc, sub string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.t, [2]string{acc, sub})
	return nil
}

// DeleteAccount implements Store.
func (m *Memory) DeleteAccount(_ context.Context, acc string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.t {
		if k[0] == acc {
			delete(m.t, k)
		}
	}
	return nil
}

// Usage implements Store: a person's times are 64 bytes, for its account.
func (m *Memory) Usage(context.Context) (map[string]int64, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int64{}
	for k := range m.t {
		out[k[0]] += 64
	}
	return out, 0, nil
}

// Ping implements Store.
func (m *Memory) Ping(context.Context) error { return nil }
