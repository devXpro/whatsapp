// Package wastore is one person's whatsmeow store, kept sealed: a [store.DeviceContainer] for exactly one device,
// the twelve [store.AllSessionSpecificStores] interfaces and a per-person [store.LIDStore], all on one [Store].
//
// Everything whatsmeow keeps (the device keys, Signal sessions, prekeys, sender keys, app-state keys, contacts,
// chat settings, message secrets, privacy tokens, the LID map, the event buffers) is sealed with AES-256-GCM under a
// subkey of the person's 32-byte data key, with a fresh 12-byte nonce per write. The associated data names the
// person, the collection and the record ("whatsapp/<acc>/<sub>/<collection>/<lookup>"), so a value cannot be moved
// to another record, collection or person unnoticed. Records are found by lookup keys: HMAC-SHA256 under a second
// subkey of what upstream's sqlstore uses as its key (an address, a JID, a message id). Both subkeys come from the
// data key with HKDF-SHA256 ("seal" and "lookup"). No JID, phone number, name or key is stored in clear; a record
// carries only the hub's opaque ids (acc, sub), its lookup keys, and plain numbers where a query needs them (prekey
// ids and their uploaded flag, app-state versions, timestamps).
//
// [Open] keeps the store in MongoDB (collections prefixed "wa_"); [NewMemory] keeps it in memory with the same
// behaviour and the same sealing, for tests of other packages. The store never logs.
//
// # Differences from sqlstore
//
// The behaviour follows upstream's sqlstore (go.mau.fi/whatsmeow/store/sqlstore at the pinned commit), except:
//
//   - One device per person: PutDevice refuses a device of another JID (ErrOtherDevice), and DeleteDevice deletes
//     every record of the person, including the privacy tokens (sqlstore's table has no cascade) and the LID map
//     (global in sqlstore, the person's own here).
//   - DoDecryptionTxn is the person's lock with ordered writes, not a database transaction: a decryption that fails
//     half-way keeps what it wrote. whatsmeow calls it only with EnableDecryptedEventBuffer, which the module
//     leaves off.
//   - Multi-record writes (MigratePNToLID, the bulk methods, a LID mapping) are ordered bulk writes, not
//     transactions; each is safe to run again after a crash.
//   - MigratePNToLID rewrites the address prefix (sqlstore's SQL replace() would also rewrite a later occurrence of
//     the number) and, when it fails, is tried again on the next call (sqlstore marks it done first).
//   - PutAppStateMutationMACs replaces a MAC stored for the same version, where sqlstore's insert fails the batch.
//   - PutAllContactNames leaves the caller's slice alone (sqlstore reverses it in place); the last duplicate still
//     wins. The contact cache is keyed by the JID's string, as the database is.
//   - Errors never name a JID, phone number or key: sqlstore's LID map errors and its migration log line do.
package wastore
