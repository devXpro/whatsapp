# Security of the WhatsApp module

This is how the module is divided, what it keeps, seals and logs, and what it is built to withstand. The hub's own
threat model is in the Family Hub repository (`docs/SECURITY.md`); this page is about what this module adds.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub's private vulnerability reporting: open this repository's
**Security** tab and choose **Report a vulnerability**. Do not open a public issue or pull request for a
vulnerability, and do not include a real account, real keys or other people's messages: a proof of concept against a
test installation with a test account is enough. A report about whatsmeow itself belongs upstream.

Only the latest release is supported.

## The parts and their boundaries

Since 1.2.0 each linked person's WhatsApp runs in a container of its own, which the hub starts on the module's request
(the hub's `docs/CONTRACT.md`, "Workers").

| | Main process | Worker, one per linked person |
|---|---|---|
| Does | answers the hub and the assistants, keeps drafts and caps, reads and writes the database | holds the person's connection to WhatsApp, decrypts, seals and opens the person's records, decodes images |
| Holds | the KEK, the database credentials, the data keys of the linked people | this person's data key, WhatsApp session and recent messages in RAM; its own one-time token |
| Is given | the module's files and variables, as the hub gives every module | four variables that matter: the main process's address, its kind, its id, its token. No files, no secrets, no database address, no volume |
| Reaches | its database, and the internet as far as the hub allows (it makes no request there) | the main process on its one port, DNS and the internet, or the family's tunnel. Not the database, the hub, or another worker: the hub's firewall keeps them apart |
| Parses what WhatsApp or a contact sent | no: it passes on fields the worker made of it | yes, all of it |

**How a worker gets in.** The hub makes an id and a random 256-bit token for each worker and tells them to the worker and
to the main process. The worker opens two connections to the main process with them. The main process compares the token
in constant time, accepts each of the two connections once, and answers anything else with an empty 401. An id is never
accepted again after its worker ended.

**Whose worker it is** is what the main process asked the hub for. Nothing a worker says can change it.

**What the main process does for a worker.** It stores and finds sealed records of that one person. It sets the account
and the person of every record itself, puts them into every query, and refuses a record id of anyone else. It knows a
fixed set of collections and operations, with limits on the size and the number of requests. What crosses is sealed
already: the main process stores it as it comes. It also takes the worker's log lines: JSON objects of at most 8 KiB, at
a limited rate.

**If a worker is taken over** (code of an attacker runs in it, for example through a flaw in the parsing of a message),
the attacker has that person's WhatsApp, and no more:

- *They could* read that person's stored and new messages and contacts, write and send as that person without a draft or
  a yes and without the module's caps (those are checked in the main process, and the worker holds the connection
  itself), change or delete that person's stored records, answer that person's assistant with invented chats, write
  false lines into the module's log, and make requests to the internet from the worker's line. The person's data key,
  once taken, opens every copy of the records sealed with it; signing out and linking again makes a new key.
- *They could not* read or change anything of another person, in the family or outside it, get the KEK, the database
  credentials or another person's key, reach the database, the hub, another worker or the main process's other doors
  without the hub's signature, or stay in the container after the worker's end: its disk is read-only, and what it may
  write is in memory and goes with it.
- *What they keep* is what they copied. The WhatsApp session works elsewhere until the person removes the device, and
  with the data key they could seal a record that attacks that person's next worker. So the way out is, in this order:
  remove the linked device on the phone (WhatsApp → Linked devices), sign out in the Setup, which erases the records and
  the key, then link again.

**If the main process is taken over,** everything of the module is. So it is kept away from foreign input: it parses no
WhatsApp traffic and decodes no image, and it reads a worker's answers as frames of bounded size.

The connection between a worker and the main process is plain HTTP inside the module's own network on one server. The
person's data key crosses it once. Only the root user of the server can listen there, who can read the key from the
memory of the processes too.

## What is kept

Everything is in the hub's Mongo database, one set of records per person (identity `acc` and `sub`), and everything
that holds a key, a contact or a message is sealed.

| Kept | How |
|---|---|
| a data key of the person | 256 random bits, stored only wrapped by the module's KEK (`$HUB_KEK_FILE`) |
| the WhatsApp device and its keys (noise, identity, prekeys, ADV secret), the Signal sessions, sender keys, app-state keys, message secrets, privacy tokens, the LID map | AES-256-GCM under the person's key, associated data `whatsapp/<acc>/<sub>/<collection>/<key>`; the lookup key of a record is `HMAC-SHA256(person key, JID or address)`, so no JID or phone number is stored in clear |
| contacts, the chat list, chat settings | sealed the same way |
| messages (text, sender, time, reply and forward references, media metadata) | sealed; kept **365 days**, a TTL index on a plain `expires_at` removes them; texts and captions at most 16 KiB, names and file names 1 KiB, control characters other than newline and tab dropped. A message of a type the module cannot show is kept as WhatsApp sent it too (at most 64 KiB, in the same sealed record, so for the same 365 days), for a later version that can; a deletion by its sender erases that as well |
| whose account the stored chats are | an HMAC of the linked account's own JID; a link of another number wipes the chats and messages before it stores anything |
| state, timestamps, counters (the times of the sends of the last 24 hours and of the pairing codes of the last hour) | plain; signing out keeps the two counters (so neither cap restarts with a new link), a person or account delete drops them, and a TTL removes them after their window |

Never kept: the pairing code, the QR string, a phone number in clear, drafts, downloaded media (fetched on request,
size-capped, returned, dropped). The pairing code lives in the RAM of the person's worker until it is typed or runs out
(about 3 minutes), and it is answered only in that person's own setup (`SetupState.codes`, which the hub never logs,
audits, caches or stores); the number typed at the setup's first step is passed to WhatsApp and never echoed back. WhatsApp's own plaintext buffers (`EnableDecryptedEventBuffer`,
`UseRetryMessageStore`) stay off.

The module's own key (the KEK) exists only in the main process. A person's data key exists in clear only in RAM: in the
main process, which unwraps it, and in that person's worker, which gets it as the first frame of its connection, never
through arguments or the environment. Deleting a person unlinks the device in WhatsApp (best
effort), stops the worker, and then the module's main process deletes every record of the person by its plain
`acc`/`sub` (no key needed, so this holds for a person whose worker is down too) before it drops the wrapped key. A
sign-out or a delete runs to its end (bounded, about 100 s) even when the request that asked for it ends first. A
person whose pairing ended without a link (the code expired or was never typed) holds no device and no chats: about
a minute later the module drops their key and stops their worker, so abandoned codes cannot
fill the hub's places for workers.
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
   end-to-end test runs the real binary with real workers, which a stand-in for the hub starts as processes, and looks
   for the markers, the person's data key and the workers' tokens in the logs of the module and its workers, in every
   raw Mongo document and in the answers that are not about the chats.

## Threat model, short

| Threat | What stands in the way |
|---|---|
| One person of the family reaching another's account | The module routes by the identity's `acc` and `sub` only; each person's worker is a container of its own, bound to that person when the main process asks the hub for it, and it has no way to address anyone else (see above); drafts are bound to the person. |
| A message that tells the assistant to act (prompt injection) | Message text, names and captions are untrusted data in the tool descriptions. Sending needs a draft and the person's yes to that exact draft; the recipient comes from the draft, never from the call; a draft needs an existing chat: a person chat with earlier messages still within the 365 days (any message counts, the person's own included), or a group the person is a member of now; after the phone unlinks the device nothing is sendable until the same number links again; at most 100 sends in any 24 hours per person and at least 5 seconds between two (send times in Mongo, so a restart does not reset them); every invisible or look-alike character of a draft and of every answered text, name and file name is shown escaped as ⟦U+…⟧. Searching and reading never send. Stored history stays the senders': an edit or a deletion applies only from the message's own sender (the person's own messages only from the person's own devices; in a group an admin's deletion is marked), and a message reusing another sender's id never replaces it. A name the contact chose is shown with `~`; a contact's changed security code is shown in `whatsapp_read` and in drafts. |
| A malformed or hostile server payload | One container per person, without the database or any key but that person's: a crash, or a takeover, touches that person only; a crashed worker is replaced (and the module answers "unavailable" for that person meanwhile). Decompression, history and media have size caps: a history blob (at most 64 MiB decompressed) is never parsed whole but walked one conversation, message or name at a time, with caps on each list and on the decoded size of each item, so 8 MiB of tiny entries cost tens of MiB, not GiB; images a contact sent are decoded only in that person's worker, never in the main process, one at a time, with a deadline, and only after their header passed caps that bound the decoder (at most 16 MP, 12 JPEG scans, 4 MP interlaced PNG, 8 MP CMYK JPEG or 16-bit PNG, 96 MiB by a conservative estimate that counts progressive coefficient buffers); a decode past its call's end costs only that worker's CPU until it finishes. Each worker sets a 288 MiB soft memory limit for its garbage collector, in a container of 384 MiB with 1 CPU and 256 processes, so it cannot take the memory of the main process or of another worker. Our own goroutines recover; no log line carries the payload. |
| Theft of the disk or of a backup | Sealed per person; the KEK lives apart (`$HUB_KEK_FILE`) and off-host backups are encrypted to a key that is not on the server. |
| A request to somewhere else than WhatsApp | The dialer refuses private, loopback and link-local addresses; WhatsApp's own requests follow redirects only on `*.whatsapp.net`, `*.whatsapp.com` and `*.fbcdn.net`; the one exception is an attachment link of an approved draft, fetched from any public address, with redirects to public addresses only (it tells that site the hub's address and the time of the send); environment proxies are ignored. When the family put the module into its own tunnel, all of the worker's connections leave there, and none leaves another way while the tunnel is down (the kill switch is the default). Names are the exception: the server's own resolver may answer them, so the names of WhatsApp's hosts and of an attached link's site can be asked by the server's line; WhatsApp and the site see only the tunnel's address. |
| A poisoned or malicious dependency update | Pinned commit, vendored tree, offline builds, no bot, a CI guard that fails an unrecorded change of `vendor/`, and a reviewed checklist per bump (`BUMP.md`). |
| Someone of the family asking a code for another person's number | The setup is per person (`acc`, `sub` of the identity, never a parameter): a code is shown only to the person who asked, and it links that person's own device only once it is typed on the phone of that number (WhatsApp shows a notice there). At most 5 codes per person in an hour, also across signing out, starting over and restarts of the module (the times are stored); a code the module never asked WhatsApp for (no place for a worker, already linked) does not count. |
| Another session taking the device over (a stolen session, or a second instance of the module) | WhatsApp's "stream replaced" leaves the person's account in an error state with no automatic reconnect; the first status call (the Setup, a tool) an hour later reconnects. |
| The account being flagged by WhatsApp | The module never goes online, never types, never sets presence, never marks read by itself, starts no chat, caps sends and waits 24 hours after pairing. Besides the messages a person approved it sends requests only to the person's own phone, as WhatsApp Web does, and nobody else sees them: to upload a file again that WhatsApp's servers no longer keep, when the assistant opens it, and for the messages that are not here: the phone gives a device it links about three months and only the newest message of a chat that was quiet since, so the rest of the 365 days is asked of it page by page, as WhatsApp Web does when a chat is scrolled up, one request at a time, two seconds after the one before, at most 300 an hour; a phone that does not answer is left alone for an hour, then two, then four, and a chat it does not answer about twice for good. It cannot make an unofficial client safe: see the README. |
| Too many people for the server | The hub's admin sets how many workers run at once. A person above it is told so in the Setup; nothing is linked, and a worker that runs is not stopped for it. |

Accepted: the root user of the hub's server can read the memory of a running worker and of the main process, so it can
read the keys and messages of a connected person. The sealed store protects the disk and the backups, not a live root.
The module is always
connected (a linked device receives messages only while it is online), so a person's messages are stored here.

## Updating the library

See [BUMP.md](BUMP.md).
