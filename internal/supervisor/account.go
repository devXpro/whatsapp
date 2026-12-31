package supervisor

import (
	"context"
	"errors"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/ipc"
)

// personAccount is the Account Get hands out: it follows the person's slot across worker restarts.
type personAccount struct{ sl *slot }

var _ account.Account = personAccount{}

func (a personAccount) client(ctx context.Context) (*ipc.Client, error) {
	c, err := a.sl.client(ctx)
	if errors.Is(err, errCrashLoop) {
		return nil, account.ErrUnavailable
	}
	return c, err
}

// Status implements account.Account. In the crash loop it answers StateError with Detail DetailCrashLoop.
func (a personAccount) Status(ctx context.Context) (account.Status, error) {
	c, err := a.sl.client(ctx)
	if errors.Is(err, errCrashLoop) {
		return a.sl.crashLoopStatus(), nil
	}
	if err != nil {
		return account.Status{}, err
	}
	return c.Status(ctx)
}

// StartPairing implements account.Account.
func (a personAccount) StartPairing(ctx context.Context, phone string) (account.Pairing, error) {
	c, err := a.client(ctx)
	if err != nil {
		return account.Pairing{}, err
	}
	return c.StartPairing(ctx, phone)
}

// Chats implements account.Account.
func (a personAccount) Chats(ctx context.Context, f account.ChatFilter) ([]account.Chat, error) {
	c, err := a.client(ctx)
	if err != nil {
		return nil, err
	}
	return c.Chats(ctx, f)
}

// Chat implements account.Account.
func (a personAccount) Chat(ctx context.Context, ref string) (account.Chat, error) {
	c, err := a.client(ctx)
	if err != nil {
		return account.Chat{}, err
	}
	return c.Chat(ctx, ref)
}

// Messages implements account.Account.
func (a personAccount) Messages(ctx context.Context, q account.MessagesQuery) ([]account.Message, error) {
	c, err := a.client(ctx)
	if err != nil {
		return nil, err
	}
	return c.Messages(ctx, q)
}

// Search implements account.Account.
func (a personAccount) Search(ctx context.Context, q account.SearchQuery) ([]account.Message, error) {
	c, err := a.client(ctx)
	if err != nil {
		return nil, err
	}
	return c.Search(ctx, q)
}

// Media implements account.Account.
func (a personAccount) Media(ctx context.Context, ref string, maxBytes int64) (account.Media, error) {
	c, err := a.client(ctx)
	if err != nil {
		return account.Media{}, err
	}
	return c.Media(ctx, ref, maxBytes)
}

// Preview implements account.Account.
func (a personAccount) Preview(ctx context.Context, ref string, maxSide int) (account.Media, error) {
	c, err := a.client(ctx)
	if err != nil {
		return account.Media{}, err
	}
	return c.Preview(ctx, ref, maxSide)
}

// ProbeURL implements account.Account.
func (a personAccount) ProbeURL(ctx context.Context, url string) (account.URLInfo, error) {
	c, err := a.client(ctx)
	if err != nil {
		return account.URLInfo{}, err
	}
	return c.ProbeURL(ctx, url)
}

// Send implements account.Account.
func (a personAccount) Send(ctx context.Context, r account.SendRequest) (account.Sent, error) {
	c, err := a.client(ctx)
	if err != nil {
		return account.Sent{}, err
	}
	return c.Send(ctx, r)
}

// MarkRead implements account.Account.
func (a personAccount) MarkRead(ctx context.Context, ref string) error {
	c, err := a.client(ctx)
	if err != nil {
		return err
	}
	return c.MarkRead(ctx, ref)
}

// Logout implements account.Account as the supervisor's Forget: the worker logs out and wipes the person, then
// stops, and the person's key is dropped.
func (a personAccount) Logout(ctx context.Context) error {
	return a.sl.sup.Forget(ctx, a.sl.who.Account, a.sl.who.Person)
}
