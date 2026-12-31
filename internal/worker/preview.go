package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/preview"
)

// maxPreviewSide bounds the side a preview may be asked for.
const maxPreviewSide = 2048

// Preview implements account.Account: the image is downloaded (at most preview.MaxSource) and decoded here, in the
// person's own worker, after the preview package's header caps; the main process never decodes it. A video or a
// voice message is no image and is not downloaded.
func (a *Account) Preview(ctx context.Context, ref string, maxSide int) (account.Media, error) {
	if maxSide <= 0 || maxSide > maxPreviewSide {
		return account.Media{}, account.ErrNotAllowed
	}
	r, err := a.mediaRecord(ctx, ref)
	if err != nil {
		return account.Media{}, err
	}
	switch r.Msg.Kind {
	case account.MsgVideo, account.MsgAudio, account.MsgVoice:
		return account.Media{}, account.ErrNotAllowed
	}
	md, err := a.download(ctx, r, preview.MaxSource)
	if err != nil {
		return account.Media{}, err
	}
	p, err := preview.Image(ctx, md.Data, maxSide)
	if err != nil {
		return account.Media{}, previewErr(err)
	}
	return account.Media{Mime: p.Mime, FileName: md.FileName, Data: p.Data}, nil
}

// previewErr maps a preview's refusal to an account error.
func previewErr(err error) error {
	switch {
	case errors.Is(err, preview.ErrTooLarge):
		return account.ErrTooLarge
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	}
	return account.ErrNotAllowed
}

// ProbeURL implements account.Account: the link is downloaded through the network guard and only hashed, its type
// sniffed from its first bytes (never the server's Content-Type); nothing of it is kept.
func (a *Account) ProbeURL(ctx context.Context, link string) (account.URLInfo, error) {
	if err := a.readable(); err != nil {
		return account.URLInfo{}, err
	}
	release, err := a.bulkSlot(ctx)
	if err != nil {
		return account.URLInfo{}, err
	}
	defer release()
	resp, cancel, err := a.get(ctx, link)
	if err != nil {
		return account.URLInfo{}, err
	}
	defer cancel()
	defer func() { _ = resp.Body.Close() }()
	h := sha256.New()
	head := &headWriter{max: 512}
	n, err := io.Copy(io.MultiWriter(h, head), io.LimitReader(resp.Body, a.lim.AttachURL+1))
	switch {
	case n > a.lim.AttachURL:
		return account.URLInfo{}, account.ErrTooLarge
	case err != nil:
		return account.URLInfo{}, account.ErrUnavailable
	case n == 0:
		return account.URLInfo{}, account.ErrNotAllowed
	}
	mime := preview.Sniff(head.b)
	return account.URLInfo{Size: n, Mime: mime, SHA256: hex.EncodeToString(h.Sum(nil)), Image: imageMimes[mime]}, nil
}

// headWriter keeps the first max bytes written to it.
type headWriter struct {
	b   []byte
	max int
}

func (w *headWriter) Write(p []byte) (int, error) {
	if room := w.max - len(w.b); room > 0 {
		w.b = append(w.b, p[:min(room, len(p))]...)
	}
	return len(p), nil
}
