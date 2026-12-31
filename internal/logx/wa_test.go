package logx

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	waLog "go.mau.fi/whatsmeow/util/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var update = flag.Bool("update", false, "rewrite known.go from the vendored whatsmeow")

// The markers stand for what must never reach a log line.
const (
	markPhone = "15550100123"
	markJID   = "15550100123@s.whatsapp.net"
	markLID   = "12345678901234@lid"
	markText  = "SECRET-MESSAGE-TEXT-MARKER"
	markName  = "Jane-Doe-PushName"
	markCode  = "QZ7K-M4PX"
	markQR    = "2@QRSTRINGMARKER+qrsecret/advsecretMARKER=,noisepubMARKER=,identitypubMARKER="
	markNode  = `<message from="15550100123@s.whatsapp.net" id="3EB0MARKERID"><enc>SECRET-MESSAGE-TEXT-MARKER</enc></message>`
)

var allMarkers = []string{markPhone, markJID, markLID, markText, markName, markCode, "QRSTRINGMARKER", "advsecretMARKER",
	"3EB0MARKERID", "Doe"}

func args() []any {
	return []any{markJID, markPhone, markLID, markText, markName, markCode, markQR, markNode}
}

func assertClean(t *testing.T, out string, ctx string) {
	t.Helper()
	for _, m := range allMarkers {
		assert.NotContains(t, out, m, ctx)
	}
}

func newBuf(level zapcore.Level) (*zap.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return New(&buf, level), &buf
}

func lines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &m), line)
		out = append(out, m)
	}
	return out
}

func TestWAKeepsLevelsAndMasksVerbs(t *testing.T) {
	base, buf := newBuf(zapcore.DebugLevel)
	l := WA(base).Sub("Client")
	l.Infof("Got %d new app state keys", 3)
	l.Warnf("Error decrypting message %s from %s: %v", markNode, markJID, assert.AnError)
	l.Errorf("Failed to decrypt frame: %v", markNode)

	got := lines(t, buf)
	require.Len(t, got, 3)
	assert.Equal(t, "info", got[0]["level"])
	assert.Equal(t, "Got {} new app state keys", got[0]["msg"])
	assert.Equal(t, "Client", got[0]["module"])
	assert.Equal(t, "warn", got[1]["level"])
	assert.Equal(t, "Error decrypting message {} from {}: {}", got[1]["msg"])
	assert.Equal(t, "error", got[2]["level"])
	assert.Equal(t, "Failed to decrypt frame: {}", got[2]["msg"])
	assertClean(t, buf.String(), "levels")
}

func TestWADropsDebug(t *testing.T) {
	base, buf := newBuf(zapcore.DebugLevel)
	l := WA(base)
	l.Debugf("Got stanza %s", markNode)
	l.Sub("Client").Debugf("push name %s", markName)
	assert.Empty(t, buf.String(), "Debug is dropped even when the base logger would take it")
}

func TestWADebugOnlyInTestBuilds(t *testing.T) {
	base, buf := newBuf(zapcore.DebugLevel)
	l := WADebugForTests(base).Sub("Client")
	l.Debugf("Got stanza %s", markNode)
	got := lines(t, buf)
	require.Len(t, got, 1)
	assert.Equal(t, "debug", got[0]["level"])
	assertClean(t, buf.String(), "debug flag")
}

func TestWADropsRecvAndSend(t *testing.T) {
	base, buf := newBuf(zapcore.DebugLevel)
	for _, l := range []waLog.Logger{WA(base), WADebugForTests(base)} {
		for _, name := range []string{"Recv", "Send", "recv", "SEND"} {
			s := l.Sub(name)
			s.Debugf("%s", markNode)
			s.Infof("%s", markNode)
			s.Warnf("Slow handler %s", markNode)
			s.Errorf("%s", markNode)
			deeper := s.Sub("Handler").Sub("x")
			deeper.Warnf("%s", markNode)
			deeper.Errorf("%s", markNode)
		}
		// Under another module, too.
		l.Sub("Client").Sub("Recv").Warnf("%s", markNode)
		l.Sub("Client/Send").Warnf("%s", markNode)
	}
	assert.Empty(t, buf.String())

	// The siblings still log.
	WA(base).Sub("Client").Sub("Socket").Warnf("Failed to decrypt frame: %v", assert.AnError)
	got := lines(t, buf)
	require.Len(t, got, 1)
	assert.Equal(t, "Client/Socket", got[0]["module"])
}

func TestWAUnsafeModuleNames(t *testing.T) {
	base, buf := newBuf(zapcore.InfoLevel)
	WA(base).Sub(markJID).Sub(strings.Repeat("a", 40)).Infof("Got %d new app state keys", 1)
	got := lines(t, buf)
	require.Len(t, got, 1)
	assert.Equal(t, "?/?", got[0]["module"])
	assertClean(t, buf.String(), "module names")
}

func TestWAUnrecognisedFormats(t *testing.T) {
	base, buf := newBuf(zapcore.InfoLevel)
	l := WA(base)
	// A non-constant "format" (a message built from data) must not get through.
	for _, f := range []string{
		"failed for " + markJID,
		"failed for +" + markPhone,
		"text was " + markText + "!",
		"push name \"" + markName + "\"",
		"code " + markCode + " " + markPhone,
		"two\nlines",
		strings.Repeat("long message ", 20),
		"",
		"Ünïcode",
	} {
		l.Warnf(f, args()...)
	}
	got := lines(t, buf)
	require.Len(t, got, 9)
	for _, g := range got {
		assert.Equal(t, unrecognised, g["msg"])
	}
	assertClean(t, buf.String(), "dynamic formats")
}

// TestWAEveryPatternOfSEC1 feeds the log call patterns SEC1 section 3 lists, with markers as the arguments.
func TestWAEveryPatternOfSEC1(t *testing.T) {
	cases := []struct {
		module, format string
		level          string
	}{
		{"Client/Recv", "%s", "debug"},                                        // client.go: every stanza in
		{"Client/Send", "%s", "debug"},                                        // every stanza out
		{"Client", "Emitting QR code %s", "debug"},                            // qrchan.go
		{"Client", "Failed to decode frame %x", "debug"},                      // raw frame as hex
		{"Client", "Got push name %s for %s", "debug"},                        // user.go
		{"Client", "Got app state key %X", "debug"},                           // message.go
		{"Client", "Successfully authenticated as %s", "info"},                // pair.go
		{"Client", "Updated LID %s for %s", "info"},                           // connectionevents.go
		{"Client", "Got %d push names", "info"},                               // counts
		{"Client", "Got prekey count notification %s", "info"},                // notification.go
		{"Client", "Node handler for %s took too long: %s", "warn"},           // slow handler dump
		{"Client", "Unknown stream error: %s", "warn"},                        // connectionevents.go
		{"Client", "Temporary ban: %s", "error"},                              // connectionevents.go
		{"Client", "Failed to connect: %s", "error"},                          // connect failure
		{"Client", "Unexpected children in media_conn: %s", "warn"},           // mediaconn.go
		{"Client", "Failed to decrypt message from %s (%s): %v", "warn"},      // message.go
		{"Client", "Panic in node handler: %v\n%s", "error"},                  // stack trace
		{"Client", "%s %s %s %s %s %s %s %s", "warn"},                         // all markers
		{"Client", "Message %s from %s with text %s", "error"},                // composed
		{"Client/Socket", "Pairing code %s for %s; QR %s", "error"},           // pairing
		{"Database", "Failed to get session for %s", "warn"},                  // store
		{"Client", markJID + " said " + markText, "warn"},                     // data used as the format
		{"Client", fmt.Sprintf("Got %s from %s", markNode, markJID), "error"}, // pre-formatted
		{"Client/Recv/Deep", "%s", "error"},                                   // under Recv
	}
	for _, c := range cases {
		base, buf := newBuf(zapcore.DebugLevel)
		l := WADebugForTests(base)
		for _, seg := range strings.Split(c.module, "/") {
			l = l.Sub(seg)
		}
		switch c.level {
		case "debug":
			l.Debugf(c.format, args()...)
		case "info":
			l.Infof(c.format, args()...)
		case "warn":
			l.Warnf(c.format, args()...)
		default:
			l.Errorf(c.format, args()...)
		}
		assertClean(t, buf.String(), c.module+" "+c.format)
	}
}

// vendorCall is a call of a whatsmeow logger method found in the vendored source.
type vendorCall struct {
	where  string
	method string
	format string // set when the first argument is constant
	ok     bool
}

// vendorLogCalls parses the vendored whatsmeow and returns every call of Warnf, Errorf, Infof or Debugf on
// something other than fmt, and of Msg and Msgf (zerolog).
func vendorLogCalls(t *testing.T) []vendorCall {
	t.Helper()
	root := filepath.Join("..", "..", "vendor", "go.mau.fi", "whatsmeow")
	fset := token.NewFileSet()
	var calls []vendorCall
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") ||
			strings.Contains(filepath.ToSlash(path), "/util/log/") {
			return nil // the library's own waLog implementations are not used
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			switch sel.Sel.Name {
			case "Warnf", "Errorf", "Infof", "Debugf", "Msg", "Msgf":
			default:
				return true
			}
			if id, ok := sel.X.(*ast.Ident); ok && (id.Name == "fmt" || id.Name == "errors") {
				return true
			}
			c := vendorCall{where: fset.Position(call.Pos()).String(), method: sel.Sel.Name}
			c.format, c.ok = constString(call.Args[0])
			calls = append(calls, c)
			return true
		})
		return nil
	})
	require.NoError(t, err)
	return calls
}

// constString folds a string literal, or literals joined by "+".
func constString(e ast.Expr) (string, bool) {
	switch v := e.(type) {
	case *ast.BasicLit:
		if v.Kind != token.STRING {
			return "", false
		}
		s, err := strconv.Unquote(v.Value)
		return s, err == nil
	case *ast.BinaryExpr:
		if v.Op != token.ADD {
			return "", false
		}
		l, lok := constString(v.X)
		r, rok := constString(v.Y)
		return l + r, lok && rok
	case *ast.ParenExpr:
		return constString(v.X)
	}
	return "", false
}

// TestVendoredFormatsAreConstants is the bump guard of the logging rule: every format string whatsmeow logs with is a
// literal, so the line the adapter writes holds library text only. A bump that logs a variable as the format fails
// here, and BUMP.md says what to do then.
func TestVendoredFormatsAreConstants(t *testing.T) {
	calls := vendorLogCalls(t)
	require.Greater(t, len(calls), 150, "the scan found the log calls")
	for _, c := range calls {
		assert.True(t, c.ok, "%s: %s with a non-constant first argument", c.where, c.method)
		if c.method == "Msgf" {
			// Allowed only where the library marks it; none is expected.
			t.Errorf("%s: Msgf formats arguments into a zerolog message", c.where)
		}
	}
}

// TestKnownMessagesMatchVendor keeps knownMessages equal to the messages the vendored whatsmeow logs. After a bump it
// fails on a new or removed message; read the new ones (BUMP.md), then run
//
//	go test ./internal/logx -run TestKnownMessagesMatchVendor -update
//
// to rewrite known.go.
func TestKnownMessagesMatchVendor(t *testing.T) {
	want := map[string]bool{}
	for _, c := range vendorLogCalls(t) {
		if c.ok {
			want[maskVerbs(c.format)] = true
		}
	}
	if *update {
		writeKnown(t, want)
		return
	}
	for m := range want {
		assert.Contains(t, knownMessages, m, "a message of the vendored whatsmeow is not in known.go")
	}
	for m := range knownMessages {
		assert.True(t, want[m], "known.go has a message the vendored whatsmeow no longer logs: %q", m)
	}
}

func writeKnown(t *testing.T, msgs map[string]bool) {
	t.Helper()
	list := make([]string, 0, len(msgs))
	for m := range msgs {
		list = append(list, m)
	}
	sort.Strings(list)
	var b strings.Builder
	b.WriteString("// Code generated by TestKnownMessagesMatchVendor (go test ./internal/logx -run TestKnownMessagesMatchVendor " +
		"-update); DO NOT EDIT.\n\npackage logx\n\n")
	b.WriteString("// knownMessages are the log messages of the vendored whatsmeow, each verb masked as \"{}\".\n")
	b.WriteString("var knownMessages = map[string]struct{}{\n")
	for _, m := range list {
		fmt.Fprintf(&b, "\t%s: {},\n", strconv.Quote(m))
	}
	b.WriteString("}\n")
	src, err := format.Source([]byte(b.String()))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile("known.go", src, 0o600))
}

// TestWAEveryVendoredCallSite runs every constant format of the vendored whatsmeow through the adapter with markers
// for the arguments, and checks that each is recognised (so the lines stay useful) and none leaks.
func TestWAEveryVendoredCallSite(t *testing.T) {
	calls := vendorLogCalls(t)
	var unrecognisedFormats []string
	scanned := 0
	for _, c := range calls {
		if !c.ok || c.method == "Msg" || c.method == "Msgf" {
			continue
		}
		scanned++
		base, buf := newBuf(zapcore.DebugLevel)
		l := WADebugForTests(base).Sub("Client")
		switch c.method {
		case "Debugf":
			l.Debugf(c.format, args()...)
		case "Infof":
			l.Infof(c.format, args()...)
		case "Warnf":
			l.Warnf(c.format, args()...)
		default:
			l.Errorf(c.format, args()...)
		}
		assertClean(t, buf.String(), c.where)
		for _, g := range lines(t, buf) {
			if g["msg"] == unrecognised {
				unrecognisedFormats = append(unrecognisedFormats, c.where+": "+c.format)
			}
		}
	}
	assert.Empty(t, unrecognisedFormats, "every library message is known")
	assert.Greater(t, scanned, 150)
}
