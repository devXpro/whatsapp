// Package e2efake is the person's Account inside a real worker process for the module's end-to-end test
// (cmd/whatsapp built with the e2e tag): an account/fake, seeded with the fixed markers below, whose pairing
// completes by itself. It keeps what a real worker keeps in Mongo, sealed with the person's data key: the pairing
// time (so a restarted worker comes back connected), the chats and messages (msgstore) and a few signal records
// (wastore), so the test can check the raw documents, the usage and the wipes.
//
// The production binary never imports this package: only cmd/whatsapp/e2e_opener.go does, behind the e2e build tag,
// and the end-to-end test checks the dependency list of the untagged build.
package e2efake

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"os"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/account/fake"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/wastore"
)

// The markers of the seeded data: none may show up in a log, a raw document or an answer that is not about it.
const (
	Phone    = "+447700900654"
	Chat     = "447700900654@s.whatsapp.net"
	Group    = "120363000000000077@g.us"
	Name     = "MARKER-NAME-77c1"
	Subject  = "MARKER-GROUP-5d20"
	Text     = "MARKER-TEXT-3f9a"
	FileName = "MARKER-FILE-aa01.pdf"
	// ImageRef and DocRef are the refs of the seeded media.
	ImageRef = "m:img1"
	DocRef   = "m:doc1"
	// ImageID and DocID are the ids of the messages that carry them.
	ImageID = "MIMG1"
	DocID   = "MDOC1"
	// PhotoURL and FileURL are links the fake serves (PNG and PDF), for photo_url and file_url.
	PhotoURL = "https://example.org/p.png"
	FileURL  = "https://example.org/f.pdf"
)

// PNG is the seeded image: a valid 1x1 PNG.
var PNG = func() []byte {
	var b bytes.Buffer
	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, color.RGBA{R: 255, A: 255})
	_ = png.Encode(&b, img)
	return b.Bytes()
}()

// PDF is the seeded document.
var PDF = []byte("%PDF-1.4\n" + Text + "\n%%EOF\n")

// PairDelay is how long after StartPairing the phone "accepts" the code.
const PairDelay = 300 * time.Millisecond

// linkedAgo backdates the link past the core's 24-hour warm-up, so the test can send at once.
const linkedAgo = 48 * time.Hour

// NewOpener is the e2e worker's account.Opener (the signature of worker.NewOpener).
func NewOpener(_ *zap.Logger) account.Opener {
	return func(ctx context.Context, p account.WorkerParams) (account.Account, error) {
		raw, err := os.ReadFile(p.DBURLFile)
		if err != nil {
			return nil, errors.New("e2efake: the database URL file cannot be read")
		}
		mc, err := mongo.Connect(options.Client().ApplyURI(strings.TrimSpace(string(raw))))
		if err != nil {
			return nil, errors.New("e2efake: the database URL is not usable")
		}
		db := mc.Database(p.DBName)
		ms, err := msgstore.OpenMongo(ctx, db, p.Account, p.Person, p.DataKey, msgstore.Options{Retention: p.Retention})
		if err != nil {
			return nil, err
		}
		ws, err := wastore.Open(ctx, db, p.Account, p.Person, p.DataKey)
		if err != nil {
			return nil, err
		}
		a := &Account{Account: fake.New(nil), ms: ms, ws: ws}
		pairedAt, err := ms.PairedAt(ctx)
		if err != nil {
			return nil, err
		}
		if !pairedAt.IsZero() {
			a.connect(ctx, pairedAt)
		}
		go func() {
			<-ctx.Done()
			_ = mc.Disconnect(context.WithoutCancel(ctx))
		}()
		return a, nil
	}
}

// Account is the fake with its pairing completing by itself and its data kept in the stores.
type Account struct {
	*fake.Account
	ms *msgstore.Store
	ws *wastore.Store

	once sync.Once
}

// StartPairing implements account.Account: the code is accepted PairDelay later.
func (a *Account) StartPairing(ctx context.Context, phone string) (account.Pairing, error) {
	p, err := a.Account.StartPairing(ctx, phone)
	if err != nil {
		return p, err
	}
	go func() {
		time.Sleep(PairDelay)
		if !a.CompletePairing() {
			return
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		pairedAt := time.Now().Add(-linkedAgo)
		if err := a.ms.SetPairedAt(ctx, pairedAt); err != nil {
			return
		}
		a.connect(ctx, pairedAt)
	}()
	return p, nil
}

// Logout implements account.Account: the fake forgets, but the stores are left to the main process's wipe, which
// the test checks.
func (a *Account) Logout(ctx context.Context) error { return a.Account.Logout(ctx) }

// connect seeds the chats, messages and media (in the fake and, sealed, in the stores) and connects.
func (a *Account) connect(ctx context.Context, pairedAt time.Time) {
	now := time.Now()
	a.AddChat(account.Chat{Ref: Chat, Kind: account.KindPerson, Name: Name, Phone: Phone, Unread: 2})
	a.AddChat(account.Chat{Ref: Group, Kind: account.KindGroup, Name: Subject, Member: true})
	msgs := []account.Message{
		{ID: "MTXT1", Chat: Chat, Kind: account.MsgText, From: Name, FromPhone: Phone, Text: Text,
			Time: now.Add(-3 * time.Minute)},
		{ID: ImageID, Chat: Chat, Kind: account.MsgImage, From: Name, FromPhone: Phone, Text: Text + " photo",
			Time: now.Add(-2 * time.Minute), Media: &account.MediaInfo{Ref: ImageRef, Mime: "image/png",
				Size: int64(len(PNG)), Width: 1, Height: 1}},
		{ID: DocID, Chat: Group, Kind: account.MsgDocument, From: Name, FromPhone: Phone,
			Time: now.Add(-time.Minute), Media: &account.MediaInfo{Ref: DocRef, Mime: "application/pdf",
				Size: int64(len(PDF)), FileName: FileName}},
	}
	for _, m := range msgs {
		a.AddMessage(m)
	}
	a.AddMedia(ImageRef, account.Media{Mime: "image/png", Data: PNG})
	a.AddMedia(DocRef, account.Media{Mime: "application/pdf", FileName: FileName, Data: PDF})
	a.SetURL(PhotoURL, PNG)
	a.SetURL(FileURL, PDF)
	a.once.Do(func() {
		_ = a.ms.PutChat(ctx, msgstore.Chat{JID: Chat, Kind: account.KindPerson, ContactName: Name, Phone: Phone,
			HasHistory: true, LastAt: now})
		_ = a.ms.PutChat(ctx, msgstore.Chat{JID: Group, Kind: account.KindGroup, GroupName: Subject, Member: true,
			LastAt: now})
		for _, m := range msgs {
			_ = a.ms.PutMessage(ctx, msgstore.Record{Msg: m, SenderJID: Chat})
		}
		_ = a.ws.PutIdentity(ctx, strings.TrimSuffix(Chat, "@s.whatsapp.net")+".0:1", [32]byte{7})
		_ = a.ws.PutSession(ctx, strings.TrimSuffix(Chat, "@s.whatsapp.net")+".0:1", []byte(Text))
	})
	a.Connect(pairedAt)
}
