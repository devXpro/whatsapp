package core

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Store is what the core keeps in the database itself: the times of each person's recent sends and pairing codes
// (the send pacing and the cap of codes must hold across restarts), and the database's health and size for the hub.
// The times are plain numbers: no text, name, number, code or chat is stored with them.
type Store interface {
	// TakeSend counts one send of (acc, sub) at at, atomically, unless l refuses it: l.Cap sends counted in the
	// l.Window before at, or one less than l.Gap before at. A refusal counts nothing and says when a send may go.
	TakeSend(ctx context.Context, acc, sub string, at time.Time, l SendLimits) (Take, error)
	// GiveBackSend un-counts the send taken at at: a send that definitely did not go out.
	GiveBackSend(ctx context.Context, acc, sub string, at time.Time) error
	// Sends is the number of sends counted after since.
	Sends(ctx context.Context, acc, sub string, since time.Time) (int, error)
	// TakePairing counts one pairing code of (acc, sub) at at, atomically, unless perHour were counted in the hour
	// before at; a refusal (false) counts nothing.
	TakePairing(ctx context.Context, acc, sub string, at time.Time, perHour int) (bool, error)
	// GiveBackPairing un-counts the code taken at at: one that was never asked of WhatsApp.
	GiveBackPairing(ctx context.Context, acc, sub string, at time.Time) error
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

// pairingLimits are the SendLimits of the pairing codes: perHour in any hour, no gap.
func pairingLimits(perHour int) SendLimits { return SendLimits{Window: time.Hour, Cap: perHour} }

// Memory is a Store in memory, for tests.
type Memory struct {
	mu sync.Mutex
	t  map[[2]string][]time.Time // sends
	p  map[[2]string][]time.Time // pairing codes
}

var _ Store = (*Memory)(nil)

// NewMemory returns an empty Memory.
func NewMemory() *Memory {
	return &Memory{t: map[[2]string][]time.Time{}, p: map[[2]string][]time.Time{}}
}

// take is TakeSend over the times in ts.
func (m *Memory) take(ts map[[2]string][]time.Time, acc, sub string, at time.Time, l SendLimits) Take {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := [2]string{acc, sub}
	kept := slices.DeleteFunc(ts[k], func(t time.Time) bool { return !t.After(at.Add(-l.Window)) })
	take := judge(kept, at, l)
	if take.OK {
		kept = append(kept, at)
	}
	ts[k] = kept
	return take
}

// giveBack is GiveBackSend over the times in ts.
func (m *Memory) giveBack(ts map[[2]string][]time.Time, acc, sub string, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := [2]string{acc, sub}
	if i := slices.IndexFunc(ts[k], at.Equal); i >= 0 {
		ts[k] = slices.Delete(ts[k], i, i+1)
	}
}

// TakeSend implements Store.
func (m *Memory) TakeSend(_ context.Context, acc, sub string, at time.Time, l SendLimits) (Take, error) {
	return m.take(m.t, acc, sub, at, l), nil
}

// GiveBackSend implements Store.
func (m *Memory) GiveBackSend(_ context.Context, acc, sub string, at time.Time) error {
	m.giveBack(m.t, acc, sub, at)
	return nil
}

// TakePairing implements Store.
func (m *Memory) TakePairing(_ context.Context, acc, sub string, at time.Time, perHour int) (bool, error) {
	return m.take(m.p, acc, sub, at, pairingLimits(perHour)).OK, nil
}

// GiveBackPairing implements Store.
func (m *Memory) GiveBackPairing(_ context.Context, acc, sub string, at time.Time) error {
	m.giveBack(m.p, acc, sub, at)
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
	delete(m.p, [2]string{acc, sub})
	return nil
}

// DeleteAccount implements Store.
func (m *Memory) DeleteAccount(_ context.Context, acc string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ts := range []map[[2]string][]time.Time{m.t, m.p} {
		for k := range ts {
			if k[0] == acc {
				delete(ts, k)
			}
		}
	}
	return nil
}

// Usage implements Store: a person's times are 64 bytes, for its account.
func (m *Memory) Usage(context.Context) (map[string]int64, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int64{}
	for _, ts := range []map[[2]string][]time.Time{m.t, m.p} {
		for k := range ts {
			out[k[0]] += 64
		}
	}
	return out, 0, nil
}

// Ping implements Store.
func (m *Memory) Ping(context.Context) error { return nil }
