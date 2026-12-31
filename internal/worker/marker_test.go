package worker

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap/zapcore"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/netguard"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// TestLogMarkers runs pairing, messages, failures and a panic with known markers and checks that none reaches the
// log at any level.
func TestLogMarkers(t *testing.T) {
	const (
		phone = "+44 7700 900 456"
		code  = "QWER-TYUI"
		name  = "Markerowska"
		txt   = "marker-text-5d1e"
	)
	buf := &syncBuf{}
	log := logx.New(buf, zapcore.DebugLevel)
	h := newHarness(t, false, withLog(log), withLimits(Limits{HistoryRaw: 1 << 10, SyncIdle: time.Hour}))
	h.next = func() *fakeClient {
		f := newFakeClient()
		f.pairCode = code
		f.onConnect = func(f *fakeClient) { f.emit(&events.QR{Codes: []string{"2@qr-marker"}}) }
		return f
	}
	ctx := context.Background()
	if _, err := h.a.StartPairing(ctx, phone); err != nil {
		t.Fatal(err)
	}
	f := h.fake()
	f.emit(&events.PairSuccess{ID: ownPN})
	f.mu.Lock()
	f.loggedIn = true
	f.mu.Unlock()
	f.emit(&events.Connected{})
	marked := types.NewJID("447700900456", types.DefaultUserServer)
	m := evt(marked, marked, "MK1", false, time.Now(), text(txt))
	m.Info.PushName = name
	f.emit(m)
	f.mu.Lock()
	f.panicOnPN = txt + " " + name + " " + phone
	f.mu.Unlock()
	f.emit(evt(types.NewJID("1", types.HiddenUserServer), marked, "MK2", false, time.Now(), text(txt)))
	f.mu.Lock()
	f.panicOnPN = nil
	f.sendErr = errBoom
	f.mu.Unlock()
	_, _ = h.a.Send(ctx, account.SendRequest{Key: "k", Chat: marked.String(), Text: txt})
	f.emit(historyEvent(&waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: zip(t, make([]byte, 4096))}))
	eventually(t, func() bool { return strings.Contains(buf.String(), "history blob is dropped") })
	_ = h.a.Logout(ctx)

	out := buf.String()
	if !strings.Contains(out, "recovered from a panic") {
		t.Errorf("the panic is not logged: %s", out)
	}
	for _, mk := range []string{"7700900456", "7700 900 456", code, "QWER", name, txt, "qr-marker", marked.String()} {
		if strings.Contains(out, mk) {
			t.Errorf("marker %q in the log:\n%s", mk, out)
		}
	}
}

// TestRealClientSettings builds the real whatsmeow client (no connection) and checks the settings SEC1 asks for.
func TestRealClientSettings(t *testing.T) {
	setGlobals(180 * 24 * time.Hour)
	hc := netguard.NewHTTPClient()
	c := NewWhatsmeowClient(context.Background(), hc)(&store.Device{}, nil)
	w, ok := c.(*waClient)
	if !ok {
		t.Fatalf("%T", c)
	}
	cli := w.cli
	if cli.EnableAutoReconnect || cli.InitialAutoReconnect || !cli.ManualHistorySyncDownload ||
		cli.EnableDecryptedEventBuffer || cli.UseRetryMessageStore || cli.UnifiedSessionInterval != 0 ||
		cli.SendReportingTokens || cli.AutomaticMessageRerequestFromPhone || cli.QRClientType != whatsmeow.PairClientChrome {
		t.Errorf("client settings: %+v", cli)
	}
	if store.DeviceProps.GetOs() != "Mac OS" || store.DeviceProps.GetPlatformType() != waCompanionReg.DeviceProps_CHROME ||
		store.DeviceProps.GetHistorySyncConfig().GetFullSyncDaysLimit() != 180 {
		t.Errorf("device props: %v", store.DeviceProps)
	}
	if pairClientName != "Chrome (Mac OS)" {
		t.Error("label")
	}
	if pn, lid := c.Own(); !pn.IsEmpty() || !lid.IsEmpty() {
		t.Error("own of an unpaired device")
	}
	if _, ok := c.Contact(context.Background(), ownPN); ok {
		t.Error("contact without a store")
	}
	if _, ok := c.PNForLID(context.Background(), ownLID); ok {
		t.Error("lid without a store")
	}
	if c.IsLoggedIn() {
		t.Error("logged in")
	}
}
