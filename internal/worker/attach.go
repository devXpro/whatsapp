package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"image"
	_ "image/jpeg" // DecodeConfig of JPEG attachments
	_ "image/png"  // DecodeConfig of PNG attachments
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/netguard"
)

// outMedia is an attachment ready to send: uploaded, with its keys.
type outMedia struct {
	kind     string // "image" or "document"
	mime     string
	fileName string
	width    int
	height   int
	url      string
	keys     msgstore.MediaKeys
}

// imageMimes are the image types WhatsApp shows inline; anything else goes as a document.
var imageMimes = map[string]bool{"image/jpeg": true, "image/png": true, "image/webp": true}

func mediaTypeOf(kind string) whatsmeow.MediaType {
	return storedMedia{&msgstore.MediaKeys{Type: kind}}.GetMediaType()
}

// checkAttachment validates the shape of an attachment before anything is fetched.
func checkAttachment(at *account.Attachment) error {
	if at.Kind != account.AttachImage && at.Kind != account.AttachDocument {
		return account.ErrNotAllowed
	}
	n := 0
	for _, set := range []bool{len(at.Data) > 0, at.URL != "", at.MediaRef != ""} {
		if set {
			n++
		}
	}
	if n != 1 {
		return account.ErrNotAllowed
	}
	if len(at.Data) > account.MaxAttachInline {
		return account.ErrTooLarge
	}
	return nil
}

// prepareAttachment turns an attachment into something to send: inline data, fetched links and stored items
// (downloaded, capped) are uploaded. A link's bytes must be the ones the draft showed (Attachment.SHA256).
func (a *Account) prepareAttachment(ctx context.Context, cli Client, at *account.Attachment) (outMedia, error) {
	var data []byte
	declared := at.Mime // never a link's Content-Type: the sender of a link does not pick the type
	switch {
	case at.MediaRef != "":
		r, err := a.mediaRecord(ctx, at.MediaRef)
		if err != nil {
			return outMedia{}, err
		}
		release, err := a.bulkSlot(ctx)
		if err != nil {
			return outMedia{}, err
		}
		defer release()
		// Always downloaded and uploaded again: the stored direct path may have expired on WhatsApp's side, and a
		// message pointing at it would fail silently on the recipient's phone.
		md, err := a.download(ctx, r, a.lim.AttachURL)
		if err != nil {
			return outMedia{}, err
		}
		data = md.Data
		if declared == "" {
			declared = r.Msg.Media.Mime
		}
		if at.FileName == "" {
			at = &account.Attachment{Kind: at.Kind, FileName: r.Msg.Media.FileName}
		}
	case at.URL != "":
		want, err := hex.DecodeString(at.SHA256)
		if err != nil || len(want) != sha256.Size {
			return outMedia{}, account.ErrNotAllowed
		}
		release, err := a.bulkSlot(ctx)
		if err != nil {
			return outMedia{}, err
		}
		defer release()
		d, err := a.fetch(ctx, at.URL)
		if err != nil {
			return outMedia{}, err
		}
		if sum := sha256.Sum256(d); !bytes.Equal(sum[:], want) {
			return outMedia{}, errURLChanged
		}
		data = d
	default:
		data = at.Data
	}
	if len(data) == 0 {
		return outMedia{}, account.ErrNotAllowed
	}
	out := outMedia{kind: "document", fileName: clip(at.FileName)}
	sniffed := baseMime(http.DetectContentType(data))
	if at.Kind == account.AttachImage && imageMimes[sniffed] {
		out.kind, out.mime = "image", sniffed
		if cfg, _, err := image.DecodeConfig(bytes.NewReader(data)); err == nil {
			out.width, out.height = cfg.Width, cfg.Height
		}
	} else {
		out.mime = sniffed
		if m := baseMime(declared); validMime(m) {
			out.mime = m
		}
		if out.fileName == "" {
			out.fileName = "file"
		}
	}
	up, err := cli.Upload(ctx, data, mediaTypeOf(out.kind))
	if err != nil {
		return outMedia{}, sendErr(err)
	}
	out.url = up.URL
	out.keys = msgstore.MediaKeys{Type: out.kind, DirectPath: up.DirectPath, MediaKey: up.MediaKey,
		FileSHA256: up.FileSHA256, FileEncSHA256: up.FileEncSHA256, FileLength: up.FileLength}
	return out, nil
}

func baseMime(m string) string {
	t, _, err := mime.ParseMediaType(m)
	if err != nil {
		return ""
	}
	return t
}

func validMime(m string) bool {
	return m != "" && len(m) <= 100 && strings.Count(m, "/") == 1 && !strings.ContainsAny(m, " \t\r\n;")
}

// errURLChanged refuses a link whose bytes at send time are not the ones its draft showed: a refusal like
// account.ErrNotAllowed, with a code of its own (ipc carries it, the core words it).
var errURLChanged error = &account.Error{Code: "url_changed"}

// bulkSlot takes the worker's slot for a large download (a link, a media item sent again), waiting with ctx. Call
// the returned function when the bytes are no longer needed.
func (a *Account) bulkSlot(ctx context.Context) (func(), error) {
	select {
	case a.bulk <- struct{}{}:
		return func() { <-a.bulk }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// get opens an attachment link through the public-only client: a 200 answer of at most AttachURL bytes (by its
// declared length). Close the body and call cancel when done.
func (a *Account) get(ctx context.Context, link string) (*http.Response, context.CancelFunc, error) {
	if !strings.HasPrefix(link, "https://") && !strings.HasPrefix(link, "http://") {
		return nil, nil, account.ErrNotAllowed
	}
	ctx, cancel := context.WithTimeout(ctx, a.lim.FetchTimeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		cancel()
		return nil, nil, account.ErrNotAllowed
	}
	resp, err := a.d.Fetch.Do(req)
	if err != nil {
		cancel()
		switch {
		case errors.Is(err, netguard.ErrBlocked), errors.Is(err, netguard.ErrHost), errors.Is(err, netguard.ErrRedirect):
			return nil, nil, account.ErrNotAllowed
		case errors.Is(err, netguard.ErrResolve):
			return nil, nil, account.ErrNotFound
		}
		return nil, nil, account.ErrUnavailable
	}
	fail := func(err error) (*http.Response, context.CancelFunc, error) {
		_ = resp.Body.Close()
		cancel()
		return nil, nil, err
	}
	switch {
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone:
		return fail(account.ErrNotFound)
	case resp.StatusCode != http.StatusOK:
		return fail(account.ErrUnavailable)
	case resp.ContentLength > a.lim.AttachURL:
		return fail(account.ErrTooLarge)
	}
	return resp, cancel, nil
}

// fetch downloads an attachment link, at most AttachURL bytes, into a buffer of its declared length (or, without
// one, in chunks joined once at the end): it never grows by doubling.
func (a *Account) fetch(ctx context.Context, link string) ([]byte, error) {
	resp, cancel, err := a.get(ctx, link)
	if err != nil {
		return nil, err
	}
	defer cancel()
	defer func() { _ = resp.Body.Close() }()
	data, err := readBody(resp.Body, resp.ContentLength, a.lim.AttachURL)
	switch {
	case errors.Is(err, errCap):
		return nil, account.ErrTooLarge
	case err != nil:
		return nil, account.ErrUnavailable
	}
	return data, nil
}

// fetchChunk is the piece a body of unknown length is read in.
const fetchChunk = 1 << 20

// readBody reads a body of size bytes (-1: unknown), at most limit (errCap beyond).
func readBody(r io.Reader, size, limit int64) ([]byte, error) {
	if size > limit {
		return nil, errCap
	}
	if size >= 0 {
		buf := make([]byte, size)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}
	var chunks [][]byte
	var total int64
	for {
		c := make([]byte, fetchChunk)
		n, err := io.ReadFull(r, c)
		total += int64(n)
		if total > limit {
			return nil, errCap
		}
		chunks = append(chunks, c[:n])
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	out := make([]byte, 0, total)
	for _, c := range chunks {
		out = append(out, c...)
	}
	return out, nil
}

// mediaMessage is the message of an attachment, with text as its caption.
func mediaMessage(m outMedia, text string, ci *waE2E.ContextInfo) *waE2E.Message {
	k := m.keys
	var caption *string
	if text != "" {
		caption = proto.String(text)
	}
	ts := proto.Int64(time.Now().Unix())
	if m.kind == "image" {
		im := &waE2E.ImageMessage{DirectPath: proto.String(k.DirectPath), MediaKey: k.MediaKey,
			FileSHA256: k.FileSHA256, FileEncSHA256: k.FileEncSHA256, FileLength: proto.Uint64(k.FileLength),
			Mimetype: proto.String(m.mime), Caption: caption, ContextInfo: ci, MediaKeyTimestamp: ts}
		if m.url != "" {
			im.URL = proto.String(m.url)
		}
		if m.width > 0 && m.height > 0 {
			im.Width, im.Height = proto.Uint32(uint32(m.width)), proto.Uint32(uint32(m.height)) //nolint:gosec // G115: image sizes
		}
		return &waE2E.Message{ImageMessage: im}
	}
	dm := &waE2E.DocumentMessage{DirectPath: proto.String(k.DirectPath), MediaKey: k.MediaKey,
		FileSHA256: k.FileSHA256, FileEncSHA256: k.FileEncSHA256, FileLength: proto.Uint64(k.FileLength),
		Mimetype: proto.String(m.mime), FileName: proto.String(m.fileName), Title: proto.String(m.fileName),
		Caption: caption, ContextInfo: ci, MediaKeyTimestamp: ts}
	if m.url != "" {
		dm.URL = proto.String(m.url)
	}
	return &waE2E.Message{DocumentMessage: dm}
}
