package supervisor

// The security review of 1.1.0 (setup codes), ported from its proof clone: each proof asserted the finding and is
// turned around here to assert the fix.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/vault"
)

// SR-W-L3: a sign-out whose request ended early (the person left the page, the hub's 90 s timeout) still happens:
// the worker logs out, the records are wiped and the key is gone.
func TestSR11CanceledSignOutStillHappens(t *testing.T) {
	r := newRig(t, func(c *Config) {
		c.Wipe = func(ctx context.Context, _, _ string) error { return ctx.Err() } // as Mongo with a dead context
	}, her)
	up(t, r.get(t, her))

	ctx, cancel := context.WithCancel(bg())
	cancel()
	require.NoError(t, r.sup.Forget(ctx, her.Account, her.Person))
	assert.EqualValues(t, 1, r.hub.logouts.Load(), "the worker logged out: the device is unlinked")
	assert.False(t, r.keys.has(her), "the key is gone")
	_, found, err := r.sup.Peek(bg(), her.Account, her.Person)
	require.NoError(t, err)
	assert.False(t, found)
}

// SR-W-M2: a person who only ever asked for a code (it expired, was never typed, or WhatsApp refused it) is let go
// once their worker has been idle and unlinked for IdleUnlinked: the key and the worker go, so the hub's limit (across
// every family) has room for the next person. A linked person, a person asked for recently, and a person whose worker
// is not up are kept.
func TestSR11AbandonedPairingsFreeTheWorkers(t *testing.T) {
	r := newRig(t, nil)
	r.hub.set(func(h *fakeHub) { h.limit = 3 })
	tried := []vault.Person{{Account: "fam_a", Person: "tried_once"}, {Account: "fam_a", Person: "tried_too"}}
	linked := vault.Person{Account: "fam_c", Person: "linked"}
	for _, p := range tried {
		r.hub.setUnpaired(p, true)
		up(t, r.get(t, p))
	}
	up(t, r.get(t, linked))
	wants := vault.Person{Account: "fam_b", Person: "wants_to_link"}
	_, err := r.get(t, wants).Status(bg())
	require.ErrorIs(t, err, account.ErrFull, "the limit is reached")

	r.sup.Reap(bg())
	assert.Zero(t, r.hub.logouts.Load(), "nobody is let go before IdleUnlinked")

	r.clock.Advance(time.Minute)
	r.get(t, tried[1]) // asked for again: perhaps a pairing starts now
	r.sup.Reap(bg())
	assert.False(t, r.keys.has(tried[0]), "an abandoned pairing's key is gone")
	assert.True(t, r.keys.has(tried[1]), "a person asked for within IdleUnlinked stays")
	assert.True(t, r.keys.has(linked), "a linked person stays")
	assert.Contains(t, r.log.String(), "an unlinked worker was let go")

	up(t, r.get(t, wants)) // the freed place

	r.clock.Advance(time.Minute)
	r.sup.Reap(bg())
	assert.False(t, r.keys.has(tried[1]))
	r.hub.setUnpaired(linked, true) // not paired, yet up: an idle unlinked worker too
	r.clock.Advance(time.Minute)
	r.sup.Reap(bg())
	assert.False(t, r.keys.has(linked))
	_, found, err := r.sup.Peek(bg(), tried[0].Account, tried[0].Person)
	require.NoError(t, err)
	assert.False(t, found, "nothing is left of a let-go person")
}

// Reap skips a worker that is not up (starting, down, crash-looping): it cannot tell what it holds.
func TestReapSkipsAWorkerThatIsNotUp(t *testing.T) {
	r := newRig(t, nil, her)
	r.hub.noOpen.Store(true)
	r.hub.setUnpaired(her, true)
	r.get(t, her)
	r.clock.wait(t) // the first start failed: down, waiting for its restart
	r.clock.Advance(time.Minute)
	r.sup.Reap(bg())
	assert.True(t, r.keys.has(her))
	assert.Zero(t, r.hub.logouts.Load())
}
