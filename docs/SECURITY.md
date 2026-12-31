# Security of the WhatsApp module

This is what the module keeps, seals and logs, and what it is built to withstand. The hub's own threat model is in
the Family Hub repository (`docs/SECURITY.md`); this page is about what this module adds.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub's private vulnerability reporting: open this repository's
**Security** tab and choose **Report a vulnerability**. Do not open a public issue or pull request for a
vulnerability, and do not include a real account, real keys or other people's messages: a proof of concept against a
test installation with a test account is enough. A report about whatsmeow itself belongs upstream.

Only the latest release is supported.

## What is kept

Everything is in the hub's Mongo database, one set of records per person (identity `acc` and `sub`), and everything
that holds a key, a contact or a message is sealed.

| Kept | How |
|---|---|
| a data key of the person | 256 random bits, stored only wrapped by the module's KEK (`$HUB_KEK_FILE`) |
| the WhatsApp device and its keys (noise, identity, prekeys, ADV secret), the Signal sessions, sender keys, app-state keys, message secrets, privacy tokens, the LID map | AES-256-GCM under the person's key, associated data `whatsapp/<acc>/<sub>/<collection>/<key>`; the lookup key of a record is `HMAC-SHA256(person key, JID or address)`, so no JID or phone number is stored in clear |
| contacts, the chat list, chat settings | sealed the same way |
| messages (text, sender, time, reply and forward references, media metadata) | sealed; kept **180 days**, a TTL index on a plain `expires_at` removes them; texts and captions at most 16 KiB, names and file names 1 KiB, control characters other than newline and tab dropped |
| whose account the stored chats are | an HMAC of the linked account's own JID; a link of another number wipes the chats and messages before it stores anything |
| state, timestamps, counters (the times of the sends of the last 24 hours and of the pairing codes of the last hour) | plain; signing out keeps the two counters (so neither cap restarts with a new link), a person or account delete drops them, and a TTL removes them after their window |

Never kept: the pairing code, the QR string, a phone number in clear, drafts, downloaded media (fetched on request,
size-capped, returned, dropped). The pairing code lives in the RAM of the person's worker until it is typed or runs out
(about 3 minutes), and it is answered only in that person's own setup (`SetupState.codes`, which the hub never logs,
audits, caches or stores); the number typed at the setup's first step is passed to WhatsApp and never echoed back. WhatsApp's own plaintext buffers (`EnableDecryptedEventBuffer`,
`UseRetryMessageStore`) stay off.

Keys exist in clear only in the RAM of the person's worker process, handed over by the module at its start over a
private socket, never through arguments or the environment. Deleting a person unlinks the device in WhatsApp (best
effort), stops the worker, and then the module's main process deletes every record of the person by its plain
`acc`/`sub` (no key needed, so this holds for a person whose worker is down too) before it drops the wrapped key. A
sign-out or a delete runs to its end (bounded, about 100 s) even when the request that asked for it ends first. A
person whose pairing ended without a link (the code expired or was never typed) holds no device and no chats: about
a minute later the module drops their key and stops their worker, so abandoned codes cannot fill the 8 worker places.
A person whose phone ended the link keeps the chats of that link until they sign out, and the Setup offers the
sign-out.

## What is logged

No message text, name, phone number, JID, pairing code, QR string or key appears in any log line at any level.
Three layers hold that:

1. Our code logs only fields it chose one by one (`internal/logx` bans dumping whole values), and a logger core blanks
   fields whose keys name personal data.
2. whatsmeow logs through `logx.WA` (its `waLog` interface) and `logx.Zerolog` (the zerolog logger it finds in a
   context). Debug is dropped always; the sub-loggers `Recv` and `Send`, which dump every stanza, are dropped
   entirely; no argument is ever formatted into a line: a line carries the library's own constant message, masked,
   and only if that message is on an allowlist generated from the vendored source. Zerolog fields are dropped except
   a few counters.
3. Marker tests feed phone numbers, JIDs, texts, names, pairing codes and a QR string through every log call pattern
   of the audit and through every call site of the vendored library, and look for them in the output. The
   end-to-end test runs the real binary with real worker processes and looks for the markers and the person's data
   key in the logs of the module and its workers, in every raw Mongo document and in the answers that are not about
   the chats.

## Threat model, short

| Threat | What stands in the way |
|---|---|
| One person of the family reaching another's account | The module routes by the identity's `acc` and `sub` only; each person's worker is bound to that person by its own socket pair, set up when the main process starts it (the worker has no way to address anyone else); drafts are bound to the person. |
| A message that tells the assistant to act (prompt injection) | Message text, names and captions are untrusted data in the tool descriptions. Sending needs a draft and the person's yes to that exact draft; the recipient comes from the draft, never from the call; a draft needs an existing chat: a person chat with earlier messages still within the 180 days (any message counts, the person's own included), or a group the person is a member of now; after the phone unlinks the device nothing is sendable until the same number links again; at most 100 sends in any 24 hours per person and at least 5 seconds between two (send times in Mongo, so a restart does not reset them); every invisible or look-alike character of a draft and of every answered text, name and file name is shown escaped as ⟦U+…⟧. Searching and reading never send. Stored history stays the senders': an edit or a deletion applies only from the message's own sender (the person's own messages only from the person's own devices; in a group an admin's deletion is marked), and a message reusing another sender's id never replaces it. A name the contact chose is shown with `~`; a contact's changed security code is shown in `whatsapp_read` and in drafts. |
| A malformed or hostile server payload | One worker process per person: a crash restarts that person's worker only (and the module answers "unavailable" for that person meanwhile). Decompression, history and media have size caps: a history blob (at most 64 MiB decompressed) is never parsed whole but walked one conversation, message or name at a time, with caps on each list and on the decoded size of each item, so 8 MiB of tiny entries cost tens of MiB, not GiB; images a contact sent are decoded only in that person's worker, never in the main process, one at a time, with a deadline, and only after their header passed caps that bound the decoder (at most 16 MP, 12 JPEG scans, 4 MP interlaced PNG, 8 MP CMYK JPEG or 16-bit PNG, 96 MiB by a conservative estimate that counts progressive coefficient buffers); a decode past its call's end costs only that worker's CPU until it finishes. Each worker sets a 160 MiB soft memory limit for its garbage collector (1.5 GiB for the container, 8 workers at most). Our own goroutines recover; no log line carries the payload. |
| Theft of the disk or of a backup | Sealed per person; the KEK lives apart (`$HUB_KEK_FILE`) and off-host backups are encrypted to a key that is not on the server. |
| A request to somewhere else than WhatsApp | The dialer refuses private, loopback and link-local addresses; WhatsApp's own requests follow redirects only on `*.whatsapp.net`, `*.whatsapp.com` and `*.fbcdn.net`; the one exception is an attachment link of an approved draft, fetched from any public address, with redirects to public addresses only (it tells that site the hub's address and the time of the send); environment proxies are ignored. With the hub's tunnel the traffic leaves through the family's line. |
| A poisoned or malicious dependency update | Pinned commit, vendored tree, offline builds, no bot, a CI guard that fails an unrecorded change of `vendor/`, and a reviewed checklist per bump (`BUMP.md`). |
| Someone of the family asking a code for another person's number | The setup is per person (`acc`, `sub` of the identity, never a parameter): a code is shown only to the person who asked, and it links that person's own device only once it is typed on the phone of that number (WhatsApp shows a notice there). At most 5 codes per person in an hour, also across signing out, starting over and restarts of the module (the times are stored); a code the module never asked WhatsApp for (no worker place, already linked) does not count. |
| Another session taking the device over (a stolen session, or a second instance of the module) | WhatsApp's "stream replaced" leaves the person's account in an error state with no automatic reconnect; the first status call (the Setup, a tool) an hour later reconnects. |
| The account being flagged by WhatsApp | The module never goes online, never types, never sets presence, never marks read by itself, starts no chat, caps sends and waits 24 hours after pairing. It cannot make an unofficial client safe: see the README. |

Accepted: the root user of the hub's server can read a running worker's memory, so it can read the keys and messages
of a connected person. The worker processes are crash containment, not a security boundary: they all run as the
same user with the same database credentials, so code execution inside any worker (a memory-safe Go process) could
read the main process's environment, reach the KEK file and with it every person's key. The sealed store protects the disk and the backups, not a live root. The module is always
connected (a linked device receives messages only while it is online), so a person's messages are stored here.

## Updating the library

See [BUMP.md](BUMP.md).
