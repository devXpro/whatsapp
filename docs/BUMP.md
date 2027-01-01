# Updating whatsmeow (and the rest of vendor/)

whatsmeow (`go.mau.fi/whatsmeow`) is the library that speaks WhatsApp's protocol. It has no release tags, only
commits, and it is a moving target: WhatsApp changes its protocol, and the library follows within days. This module
therefore **pins one exact commit and vendors the whole dependency tree** (`go.mod`, `go.sum`, `vendor/`, built with
`-mod=vendor`). Nothing upstream reaches the module by itself: there is no Dependabot, no Renovate, no `replace`, no
`GOPRIVATE`, `GONOSUMDB` or `GOSUMDB=off` for `go.mau.fi/*` or `github.com/tulir/*`, and a build fetches nothing.

An update is a deliberate, reviewed change, run as one card by a person or an agent, never silently. The checksum
database makes a pinned version tamper-evident; this procedure is the part that reads what the new version does.

Do it monthly, or when WhatsApp rejects the client (`ClientOutdated`, a 405 on connect) or breaks the protocol. The
source audit of the first pin is the reference for what to look for (`SEC1`, see the first entry below).

## The vendor guard

CI (`.github/scripts/vendor-guard.sh`, tested by `vendor-guard-test.sh`) fails a push or a pull request whose commits
change anything under `vendor/`, or the `go.mau.fi/whatsmeow` line of `go.mod`, unless the same commits add a heading
to the log at the end of this file:

```
## YYYY-MM-DD: <old whatsmeow commit> -> <new whatsmeow commit>: what changed, who read the diff
```

The commits are the first 12 hex digits of the pseudo-version (`v0.0.0-<date>-<commit>`). When only another vendored
dependency changed, name the pinned commit twice. Run the guard yourself with `make vendor-guard BASE=main`.

## Checklist

Copy it into the entry or the pull request and tick it.

1. [ ] **Pick the commit.** Fetch upstream into a scratch clone outside this repository. Note `OLD` (the current pin)
   and `NEW`. Prefer a commit a few days old over today's head: a regression upstream is usually fixed within days.
2. [ ] **Overview.** `git log --oneline OLD..NEW` and `git diff --stat OLD..NEW`.
3. [ ] **Read the hand-written diff**, all of it: `git diff OLD..NEW -- . ':!proto' ':!*_test.go'`. About 500 lines a
   month is normal. `proto/` may only change `*.pb.go`, `*.proto`, `*.pb.raw` and the version line; confirm it.
4. [ ] **Grep the whole diff** (`proto/` and the dependencies too) for:
   - new hosts or URLs (`https?://`, `wss://`), `http.`, `net.Dial`, `os/exec`, `os.(Create|WriteFile|OpenFile)`,
     `unsafe`, `func init()`, `go:linkname`, `go:embed`;
   - new automatic sends: `Tag: "presence"`, `"chatstate"`, receipts of type `read`, `unified_session`,
     `SendPresence(`. The module must never go online, type or mark read by itself;
   - new log lines that print a node, a message, plaintext, a key or a code, and any change to the redaction in
     `binary/xml.go`;
   - changes to the defaults in `NewClient`, to `store/clientpayload.go` (`DeviceProps`, the client version) and to
     the interfaces of `store/store.go`. A new store method breaks our store's build on purpose
     (`var _ store.AllSessionSpecificStores = …`): implement it sealed, never by a no-op.
5. [ ] **Dependencies.** `git diff OLD..NEW -- go.mod go.sum`. For each changed module, diff its versions the same
   way. Be strictest with `go.mau.fi/util` and `go.mau.fi/libsignal` (same maintainer, same vanity domain). A brand-new
   module needs a line in the entry: who wrote it and why it is needed. Check that its license is compatible (see
   `NOTICE`).
6. [ ] **Our logger.** `go test ./internal/logx` fails on a new or removed whatsmeow log message
   (`TestKnownMessagesMatchVendor`) and on a log call whose format is not a string literal
   (`TestVendoredFormatsAreConstants`). Read each new message: it must carry no data of a person. Then regenerate the
   allowlist with `go test ./internal/logx -run TestKnownMessagesMatchVendor -update`. A message that is not in the
   allowlist is logged as "unrecognised message", so forgetting this step loses information but never leaks.
7. [ ] **Update.** `go get go.mau.fi/whatsmeow@NEW && go mod tidy && go mod vendor`, then `make test lint vuln` (and
   `make integration` when Docker is up). `govulncheck` must report nothing that the binary reaches.
8. [ ] **Record it.** Add the heading to the log below (the guard needs it), with the reviewer and what you checked.
9. [ ] **Stage it.** Deploy to a test stand with a test WhatsApp account first: pairing by code, receiving and sending,
   media, history sync, and that no unexpected presence appears. Watch the logs for new Warn lines. Then one person's
   account, then everyone's.
10. [ ] **Keep a way back.** Tag the commit before the bump (`git tag pin-<OLD>`) so the previous `vendor/` tree is one
    revert away.

## Log

One entry per change of `vendor/` or of the pin, newest last.

## 2026-12-30: 64f7de68a738 -> 64f7de68a738: initial pin

Pinned `go.mau.fi/whatsmeow v0.0.0-20261222190848-64f7de68a738` ("proto: update to v1060380832", 2026-12-22) with its
dependencies in `vendor/`. Audited on 2026-12-30 against the source (the audit `SEC1`: network hosts, telemetry, secrets
at rest, logging, untrusted-input parsing, presence and receipts, dependency tree). Findings that shape this module: no
telemetry and no known vulnerability (`govulncheck` found none); weak spots are logging (handled by `internal/logx`), a
plaintext store (replaced by our sealed Mongo store), uncapped decompression of history (capped by our own download)
and handlers that run without `recover` (one worker process per person).

## 2026-12-30: 64f7de68a738 -> 64f7de68a738: vendor only: zap, multierr, testify

`go.uber.org/zap` and `go.uber.org/multierr` (the module's logger), `github.com/stretchr/testify` and what it needs
(`go.yaml.in/yaml/v3`; tests), and `github.com/rs/zerolog` as a direct dependency (whatsmeow's own logger type, used
by our log sink). All are widely used, MIT or Apache-2.0 licensed, and pinned to the versions the Telegram module of
the same family already uses. The whatsmeow pin did not change.

## 2026-12-30: 64f7de68a738 -> 64f7de68a738: vendor only: mongo-driver

`go.mongodb.org/mongo-driver/v2 v2.10.1` (the module's database: the wrapped data keys in `wa_people`, and the sealed
stores) with what it needs (`github.com/klauspost/compress`, `github.com/xdg-go/scram`, `github.com/xdg-go/stringprep`,
`github.com/youmark/pkcs8`). Apache-2.0 / MIT / BSD licensed, the version the Telegram module of the same family
already uses. The whatsmeow pin did not change.

## 2026-12-30: 64f7de68a738 -> 64f7de68a738: vendor only: family-hub contract, MCP go-sdk

`github.com/devXpro/family-hub v1.23.0` (`pkg/contract`: the hub's identity checks, tab, form and status types;
`pkg/conformance` in tests) and `github.com/modelcontextprotocol/go-sdk v1.8.0` (the MCP tools), with what they need
(`github.com/google/jsonschema-go`, `github.com/yosida95/uritemplate/v3`, `github.com/segmentio/encoding`,
`github.com/segmentio/asm`, `golang.org/x/oauth2`). The same versions the Telegram and reminders modules of the same family already use (the hub at the release
this module is built against). They raise `github.com/mattn/go-isatty` v0.0.20 -> v0.0.24 and `go.yaml.in/yaml/v3`
v3.0.5 -> v3.0.6 (indirect). The whatsmeow pin did not change.

## 2026-12-31: 64f7de68a738 -> 64f7de68a738: vendor only: family-hub contract at setup-code

`github.com/devXpro/family-hub v1.23.1-0.20261231150624-7c7356209047`, the commit 7c735620 of the hub's branch
`setup-code` ("contract: setup codes"): `contract.FieldCode`, `SetupState.Codes` and `ValidSetupCode`, which the linking
in the hub's Setup (module 1.1.0) needs. Same author, nothing new in the tree. To be repinned to the hub's `v1.24.0` tag
at its release. The whatsmeow pin did not change.

## 2027-01-01: 64f7de68a738 -> 64f7de68a738: vendor only: family-hub contract at release/v1.24.0

`github.com/devXpro/family-hub v1.23.1-0.20270101093515-c09f8689b215`, the commit c09f8689 of the hub's branch
`release/v1.24.0` ("Prepare release v1.24.0"): the contract of the setup codes as the hub releases it (the `code` field
type in `contract.Validate`, `setup.code`, and the conformance suite's `setup: codes`). Same author, nothing new in the
tree; `vendor/` changes only under `github.com/devXpro/family-hub/pkg`. To be repinned to the hub's `v1.24.0` tag at
its release. The whatsmeow pin did not change.

## 2027-01-01: 64f7de68a738 -> 64f7de68a738: vendor only: family-hub contract v1.24.0 (the tag)

`github.com/devXpro/family-hub v1.24.0`, the released tag of the same commit c09f8689 as the entry above: only the
module version in `go.mod`, `go.sum` and `vendor/modules.txt` changes, the vendored tree is the same. The whatsmeow pin
did not change.

## 2027-01-01: 64f7de68a738 -> 64f7de68a738: vendor only: the requests package of the family-hub contract

`github.com/devXpro/family-hub/pkg/contract/requests` of the same v1.24.0, the module's side of the hub's requests
channel: module 1.2.0 asks the hub for its workers over it. One file of the pinned version joins `vendor/`; `go.mod` and
`go.sum` do not change. The whatsmeow pin did not change.
