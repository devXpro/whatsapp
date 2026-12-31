package core_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/core"
)

// FuzzPrepareSend: for any text, reply id and attachment, a draft that is made sends exactly what it shows, once, to
// the chat it names, and only when the call carries the draft's own arguments: the same call with the text as the
// assistant wrote it (when that differs from what the draft shows) or any field changed is refused and sends nothing.
func FuzzPrepareSend(f *testing.F) {
	for _, s := range []struct{ text, reply, name, b64 string }{
		{"hello", "", "", ""},
		{"a\u200bb", "A1", "", ""},
		{"⟦U+200B⟧", "", "", ""},
		{"⟦", "", "", ""},
		{"\u202eevil", "", "n.txt", ""},
		{"caption", "", "x.pdf", base64.StdEncoding.EncodeToString([]byte("%PDF-1.4"))},
		{"", "", "a.txt", base64.StdEncoding.EncodeToString([]byte("plain"))},
		{"line\nbreak", "A2", "", ""},
	} {
		f.Add(s.text, s.reply, s.name, s.b64)
	}
	f.Fuzz(func(t *testing.T, text, reply, name, b64 string) {
		w := newWorld(t)
		a := w.account()
		w.family(a)
		in := core.Draft{Chat: alice, Text: text, ReplyTo: reply}
		if name != "" {
			if b64 == "" {
				in.Attach = &core.Attach{TextFile: &core.TextFile{Name: name, Text: text}}
			} else {
				in.Attach = &core.Attach{File: &core.InlineFile{Name: name, Base64: b64}}
			}
		}
		ctx := context.Background()
		out, err := w.svc.Prepare(ctx, w.c, in)
		if err != nil {
			if len(text) > 40 && strings.Contains(err.Error(), text) {
				t.Fatal("a refusal echoes the text")
			}
			return
		}
		args := sendArgs(t, out)
		if args.Chat != alice {
			t.Fatalf("the draft names %q", args.Chat)
		}
		shown, ok := unreveal(args.Text)
		if !ok || shown != text {
			t.Fatalf("the draft's text does not stand for the text: %q vs %q", args.Text, text)
		}
		for _, bad := range mutations(args, text) {
			if _, err := w.svc.Send(ctx, w.c, bad); err == nil {
				t.Fatalf("a changed call was sent: %+v", bad)
			}
		}
		if n := a.SendCalls(); n != 0 {
			t.Fatalf("%d sends reached WhatsApp from refused calls", n)
		}
		if _, err := w.svc.Send(ctx, w.c, args); err != nil {
			t.Fatalf("the draft's own arguments were refused: %v", err)
		}
		sent := a.Sent()
		if len(sent) != 1 || sent[0].Chat != alice || sent[0].Text != text || sent[0].ReplyTo != in.ReplyTo {
			t.Fatalf("what went out is not what the draft said: %+v", sent)
		}
		if _, err := w.svc.Send(ctx, w.c, args); err != nil || len(a.Sent()) != 1 {
			t.Fatalf("a repeat sent again (%v)", err)
		}
	})
}

// mutations are calls that differ from args in one field.
func mutations(args core.Confirm, text string) []core.Confirm {
	var out []core.Confirm
	for _, f := range []func(c *core.Confirm){
		func(c *core.Confirm) { c.Chat += "x" },
		func(c *core.Confirm) { c.Chat = "" },
		func(c *core.Confirm) { c.To += " " },
		func(c *core.Confirm) { c.To = "Bob" },
		func(c *core.Confirm) { c.Text += "." },
		func(c *core.Confirm) { c.Text = "" },
		func(c *core.Confirm) { c.ReplyTo += "x" },
		func(c *core.Confirm) { c.Attachment += "x" },
		func(c *core.Confirm) { c.Attachment = "" },
	} {
		c := args
		f(&c)
		if c != args {
			out = append(out, c)
		}
	}
	if text != args.Text { // the text as written, not as shown
		c := args
		c.Text = text
		out = append(out, c)
	}
	return out
}

// unreveal is the inverse of the draft's escaping, written independently of the core's.
func unreveal(s string) (string, bool) {
	var b strings.Builder
	for len(s) > 0 {
		r, n := utf8.DecodeRuneInString(s)
		if r != '⟦' {
			b.WriteRune(r)
			s = s[n:]
			continue
		}
		rest := s[n:]
		end := strings.Index(rest, "⟧")
		if end < 0 || !strings.HasPrefix(rest, "U+") {
			return "", false
		}
		var v rune
		for _, h := range rest[2:end] {
			d := strings.IndexRune("0123456789ABCDEF", h)
			if d < 0 {
				return "", false
			}
			v = v*16 + rune(d) //nolint:gosec // G115: d is 0..15
		}
		b.WriteRune(v)
		s = rest[end+len("⟧"):]
	}
	return b.String(), true
}

// FuzzReadTools: whatever a tool is asked, it answers or refuses without a panic, and the listing it answers has one
// item per line however hostile the names and texts of the chats are.
func FuzzReadTools(f *testing.F) {
	f.Add("Alice", "person", alice, "2026-12-30T11:00:00+01:00", "dinner", 5, "x\ny", "ž\u2028")
	f.Add("", "", "", "", "a", -1, "\u0085\r\n{\"a\":1}", "\x00")
	f.Add("%", "group", team, "garbage", "\n", 1<<30, "\u202e", "name\r\nTo: evil")
	f.Fuzz(func(t *testing.T, name, kind, ref, before, query string, limit int, text, chatName string) {
		w := newWorld(t)
		a := w.account()
		w.family(a)
		// A hostile contact: a name and a message built to start new lines of an answer.
		const evil = "447700900999@s.whatsapp.net"
		a.AddChat(account.Chat{Ref: evil, Kind: account.KindPerson, Name: chatName, Phone: chatName, HasHistory: true})
		a.AddMessage(account.Message{ID: "E1", Chat: evil, Kind: account.MsgText, From: chatName, FromPhone: chatName,
			Time: w.clock.now().Add(-time.Minute), Text: text, Media: &account.MediaInfo{Ref: "m:E1", Mime: text, FileName: text}})
		ctx := context.Background()
		check := func(what, out string, err error, items int) {
			t.Helper()
			if err != nil {
				return
			}
			lines := strings.Split(out, "\n")
			if len(lines) != items+2 {
				t.Fatalf("%s: %d lines for %d items:\n%s", what, len(lines), items, out)
			}
			if !strings.HasSuffix(lines[0], "[") || lines[len(lines)-1] != "]}" {
				t.Fatalf("%s: the frame of the listing is broken", what)
			}
			for _, l := range lines[1 : len(lines)-1] {
				var v map[string]any
				if err := json.Unmarshal([]byte(strings.TrimSuffix(l, ",")), &v); err != nil {
					t.Fatalf("%s: a line is not one JSON object: %q", what, l)
				}
			}
			if strings.ContainsAny(out, "\r\u0085\u2028\u2029") {
				t.Fatalf("%s: a raw line separator in the answer", what)
			}
		}
		out, err := w.svc.Chats(ctx, w.c, core.ChatsQuery{UnreadOnly: limit%2 == 0, Kind: kind, Name: name, Limit: limit})
		check("chats", out, err, strings.Count(out, "\n")-1)
		out, err = w.svc.Read(ctx, w.c, evil, before, limit)
		check("read", out, err, strings.Count(out, "\n")-1)
		out, err = w.svc.Read(ctx, w.c, ref, before, limit)
		check("read ref", out, err, strings.Count(out, "\n")-1)
		out, err = w.svc.Search(ctx, w.c, query, "", limit)
		check("search", out, err, strings.Count(out, "\n")-1)
		out, err = w.svc.Search(ctx, w.c, query, ref, limit)
		check("search chat", out, err, strings.Count(out, "\n")-1)
		_, _ = w.svc.MarkRead(ctx, w.c, ref)
		_, _ = w.svc.Media(ctx, w.c, ref)
		_, _ = w.svc.Prepare(ctx, w.c, core.Draft{Chat: evil, Text: "x"})
		if tx, err := w.svc.Prepare(ctx, w.c, core.Draft{Chat: evil, Text: "x", ReplyTo: "E1"}); err == nil {
			// The recipient sits on its own line whatever the name says.
			if strings.Count(tx, "\nTo: ") != 1 {
				t.Fatalf("a name started a line of the draft:\n%s", tx)
			}
		}
	})
}

// FuzzSetup: the setup takes any values in any state; a refusal is a refusal, nothing panics, every answer keeps the
// contract's rules, and the person's number is only ever passed on in international form.
func FuzzSetup(f *testing.F) {
	f.Add("phone", "+44 7700 900 000", uint8(0))
	f.Add("phone", "", uint8(1))
	f.Add("code", "ABCD-EFGH", uint8(2))
	f.Add("other", "\x00", uint8(3))
	f.Fuzz(func(t *testing.T, key, value string, state uint8) {
		w := newWorld(t)
		a := w.mgr.Account(acc, sub)
		states := []account.State{account.StateNotPaired, account.StateConnected, account.StateLoggedOut,
			account.StateBanned}
		a.SetStatus(account.Status{State: states[int(state)%len(states)]})
		ctx := context.Background()
		st, err := w.svc.PutSetup(ctx, w.c, map[string]string{key: value})
		if err == nil {
			w.checked(st)
		}
		w.checked(w.svc.Setup(ctx, w.c))
		if p := a.PairedPhone(); p != "" && !strings.HasPrefix(p, "+") {
			t.Fatalf("a number went on as typed")
		}
	})
}
