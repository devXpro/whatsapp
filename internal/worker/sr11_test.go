package worker

// The security review of 1.1.0 (setup codes), ported from its proof clone: each proof asserted the finding and is
// turned around here to assert the fix.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
)

// SR-W-L2: WhatsApp's own refusal of another code (IQ 429 rate-overlimit) is ErrRateLimited, so the setup answers
// its "rate_limited" text instead of "try again in a minute".
func TestSR11RateOverLimitIsRateLimited(t *testing.T) {
	for _, pairErr := range []error{whatsmeow.ErrIQRateOverLimit, &whatsmeow.IQError{Code: 429}} {
		h := newHarness(t, false)
		h.next = func() *fakeClient {
			f := newFakeClient()
			f.onConnect = func(f *fakeClient) { f.emit(&events.QR{}) }
			f.pairErr = pairErr
			return f
		}
		if _, err := h.a.StartPairing(context.Background(), "+447700900222"); !errors.Is(err, account.ErrRateLimited) {
			t.Fatalf("%v: got %v", pairErr, err)
		}
		if st := h.status(); st.State != account.StateNotPaired {
			t.Errorf("after the refusal: %+v", st)
		}
	}
}

// SR-W-M1: a link the phone ended (logged out) keeps its archive, and a new link that is started and never
// completed goes back to logged out: the setup keeps offering the sign-out that erases it.
func TestSR11LoggedOutRelinkThatEndsStaysLoggedOut(t *testing.T) {
	h := connected(t, withLimits(Limits{PairingTTL: 50 * time.Millisecond, QRWait: time.Second, SyncIdle: time.Hour}))
	f := h.fake()
	ctx := context.Background()
	f.emit(evt(alice, alice, "M1", false, time.Now().Add(-time.Minute), text("archived text")))
	f.emit(&events.LoggedOut{Reason: events.ConnectFailureMainDeviceGone})
	if st := h.status(); st.State != account.StateLoggedOut {
		t.Fatalf("logged out: %+v", st)
	}

	// A new link is started from the setup and never typed on the phone.
	h.next = func() *fakeClient {
		f := newFakeClient()
		f.onConnect = func(f *fakeClient) { f.emit(&events.QR{}) }
		return f
	}
	if _, err := h.a.StartPairing(ctx, "+447700900222"); err != nil {
		t.Fatal(err)
	}
	if st := h.status(); st.State != account.StatePairing {
		t.Fatalf("pairing: %+v", st)
	}
	eventually(t, func() bool { return h.status().State == account.StateLoggedOut })
	if st := h.status(); st.Detail != "logged_out_phone_gone" || st.Pairing != nil {
		t.Errorf("back to the logged-out state it started from: %+v", st)
	}
	if cs, err := h.a.Chats(ctx, account.ChatFilter{}); err != nil || len(cs) != 1 {
		t.Errorf("the archive (erased by the sign-out the setup offers): %v %v", cs, err)
	}

	// A link refused by WhatsApp goes back there too, and so does one that replaced another.
	h.next = func() *fakeClient {
		f := newFakeClient()
		f.onConnect = func(f *fakeClient) { f.emit(&events.QR{}) }
		f.pairErr = errBoom
		return f
	}
	if _, err := h.a.StartPairing(ctx, "+447700900222"); !errors.Is(err, account.ErrUnavailable) {
		t.Fatalf("refused: %v", err)
	}
	if st := h.status(); st.State != account.StateLoggedOut {
		t.Errorf("after a refused link: %+v", st)
	}
}

// SR-W-M1 after a restart: a worker whose store holds the chats of a link but no device starts logged out, not as
// a person who never linked.
func TestSR11RestartedLoggedOutStaysLoggedOut(t *testing.T) {
	h := newHarness(t, false, func(d *Deps) {
		if err := d.Messages.SetOwner(context.Background(), ownPN.String()); err != nil {
			t.Fatal(err)
		}
	})
	if st := h.status(); st.State != account.StateLoggedOut {
		t.Errorf("a stored link without a device: %+v", st)
	}
	if fresh := newHarness(t, false); fresh.status().State != account.StateNotPaired {
		t.Errorf("an empty store: %+v", fresh.status())
	}
}

// orderedClient models whatsmeow's socket lifecycle: Disconnect before Connect is a no-op (client.go:711-750: it
// stops cli.socket only when there is one, and unlockedConnect resets the expected disconnect), and Disconnect may
// take a while (unlockedDisconnect waits up to 5 s for the handler queue).
type orderedClient struct {
	*fakeClient
	mu        sync.Mutex
	connected bool
	everConn  bool
	block     chan struct{} // Disconnect waits on it when set
	entered   chan struct{}
}

func (c *orderedClient) Connect(ctx context.Context) error {
	c.mu.Lock()
	c.connected, c.everConn = true, true
	c.mu.Unlock()
	return c.fakeClient.Connect(ctx)
}

func (c *orderedClient) Disconnect() {
	if c.block != nil {
		close(c.entered)
		<-c.block
	}
	c.mu.Lock()
	c.connected = false
	c.mu.Unlock()
	c.fakeClient.Disconnect()
}

func (c *orderedClient) isConnected() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.connected }

// SR-W-L1: three quick StartPairing calls (the pre-code window lets the core send them). The second one is still in
// the first client's Disconnect when the third detaches the second client and disconnects it before it ever
// connected; once the second client's Connect returns, the superseded client is disconnected: no login websocket is
// left that nothing owns.
func TestSR11SupersededPairingClosesItsSocket(t *testing.T) {
	var mu sync.Mutex
	var clients []*orderedClient
	release := make(chan struct{})
	devs := &fakeDevices{}
	mem := msgstore.NewMemoryBackend()
	ms, err := mem.Open("acc", "sub", make([]byte, 32), msgstore.Options{Retention: 180 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	a, err := New(ctx, Deps{Account: "acc", Person: "sub", Devices: devs, Messages: ms, Retention: time.Hour,
		Backoff: func(int) time.Duration { return time.Millisecond },
		NewClient: func(*store.Device, waLog.Logger) Client {
			mu.Lock()
			defer mu.Unlock()
			c := &orderedClient{fakeClient: newFakeClient()} // no QR: each StartPairing waits for QRWait
			if len(clients) == 0 {
				c.block, c.entered = release, make(chan struct{})
			}
			clients = append(clients, c)
			return c
		},
		Limits: Limits{QRWait: 300 * time.Millisecond, SyncIdle: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	at := func(i int) *orderedClient {
		mu.Lock()
		defer mu.Unlock()
		if i >= len(clients) {
			return nil
		}
		return clients[i]
	}
	var wg sync.WaitGroup
	start := func() {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = a.StartPairing(context.Background(), "+447700900222") }()
	}
	start() // P0: client 0 connects and waits for its QR
	eventually(t, func() bool { c := at(0); return c != nil && c.isConnected() })
	start() // P1: detaches client 0, makes client 1, and is held in client 0's Disconnect
	<-at(0).entered
	start() // P2: detaches client 1 (not connected yet) and disconnects it, makes client 2
	eventually(t, func() bool { return at(2) != nil && at(1).count(&at(1).disconnects) == 1 })
	close(release) // P1 goes on: client 1 connects now
	wg.Wait()
	if !at(1).everConn {
		t.Fatal("the race was not reproduced: client 1 never connected")
	}
	for i := range 3 {
		if c := at(i); c.isConnected() {
			t.Errorf("client %d is still connected (disconnects %d)", i, c.count(&c.disconnects))
		}
	}
}
