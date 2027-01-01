package core_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/devXpro/family-hub/pkg/contract"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/core"
)

// TestFull: a linked person whom the hub has no room for stays configured, so that they can sign out, and everything
// says what is wrong: the setup by its code, the status in a sentence, a tool in words to pass on.
func TestFull(t *testing.T) {
	w := newWorld(t)
	a := w.account()
	w.family(a)
	a.SetErr(fake.MethodStatus, account.ErrFull)
	a.SetErr(fake.MethodChats, account.ErrFull)
	assert.Equal(t, linked(core.SetupFull), w.get())
	assert.Equal(t, linked(core.SetupFull), w.put(map[string]string{}), "Check says it too")
	assert.Equal(t, linked(core.SetupFull), w.put(map[string]string{core.FieldPhone: ownPhone}), "nothing to ask")
	assert.Equal(t, contract.Status{Configured: true, Detail: core.DetailFull}, w.svc.Status(w.ctx(), w.c))
	_, err := w.svc.Chats(w.ctx(), w.c, core.ChatsQuery{})
	words := refused(t, err, "full")
	assert.Contains(t, words, "admin")
	assert.Contains(t, words, `"Sessions at once"`)

	a.SetErr(fake.MethodStatus, nil)
	assert.Equal(t, unlinked(""), w.put(map[string]string{core.FieldPhone: ""}), "the sign-out")
}

// slowStart is the supervisor whose worker takes a while to start: the Account answers only once it runs.
type slowStart struct {
	*fake.Manager
	took   time.Duration
	linked bool // the person has a key: Peek finds their starting worker
}

func (m slowStart) Peek(_ context.Context, acc, sub string) (account.Account, bool, error) {
	if !m.linked {
		return nil, false, nil
	}
	return slowAccount{Account: m.Account(acc, sub), took: m.took}, true, nil
}

func (m slowStart) Get(_ context.Context, acc, sub string) (account.Account, error) {
	return slowAccount{Account: m.Account(acc, sub), took: m.took}, nil
}

type slowAccount struct {
	*fake.Account
	took time.Duration
}

func (a slowAccount) Status(ctx context.Context) (account.Status, error) {
	select {
	case <-time.After(a.took):
		return a.Account.Status(ctx)
	case <-ctx.Done():
		return account.Status{}, ctx.Err()
	}
}

// TestSetupOverAContainerStart: a PUT of the phone waits for the person's container to start, a slow one too; one that
// does not come costs no code. Whatever happens, a PUT answers inside the hub's 90 s and a GET inside its 10 s.
func TestSetupOverAContainerStart(t *testing.T) {
	for _, tc := range []struct {
		took   time.Duration
		linked bool
		want   string // the step after the PUT
		err    string
	}{
		{took: 3 * time.Second, want: core.StepCode},
		{took: 20 * time.Second, want: core.StepCode},
		{took: time.Hour, want: core.StepPhone, err: core.SetupUnavailable},
		{took: time.Hour, linked: true, want: core.StepPhone, err: core.SetupUnavailable},
	} {
		synctest.Test(t, func(t *testing.T) {
			w := newWorldWith(t, core.NewMemory(), func(c *core.Config) {
				c.Manager = slowStart{Manager: c.Manager.(*fake.Manager), took: tc.took, linked: tc.linked}
			})
			began := time.Now()
			st := w.put(map[string]string{core.FieldPhone: ownPhone})
			assert.Equal(t, tc.want, st.Step)
			assert.Equal(t, tc.err, st.Error)
			assert.Less(t, time.Since(began), 85*time.Second)
			if tc.err != "" {
				n, err := w.st.(*core.Memory).TakePairing(w.ctx(), acc, sub, w.clock.now(), 1)
				require.NoError(t, err)
				assert.True(t, n, "WhatsApp was not asked: no code is counted")
			}

			began = time.Now()
			w.get()
			assert.Less(t, time.Since(began), 9*time.Second)
		})
	}
}
