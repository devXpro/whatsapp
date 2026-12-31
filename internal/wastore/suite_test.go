package wastore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// harness opens people's stores on one database (a fresh one per test).
type harness struct {
	open func(t *testing.T, acc, sub string, key []byte) *Store
}

func newKey() []byte {
	k := make([]byte, KeySize)
	_, _ = rand.Read(k)
	return k
}

// The markers: personal data that must never be at rest in clear.
const (
	markerPhone = "447700900200"
	markerLID   = "987654321098765"
	markerName  = "Zbigniew Markerowski"
	markerGroup = "120363999999999999"
	markerText  = "the marker text of a message"
	markerMsgID = "3EB0MARKERMESSAGEID"
)

var (
	markerPN       = types.NewJID(markerPhone, types.DefaultUserServer)
	markerLIDJID   = types.NewJID(markerLID, types.HiddenUserServer)
	markerGroupJID = types.NewJID(markerGroup, types.GroupServer)
	markerAddress  = markerPhone + ":0"
)

func bytesOf(n int, b byte) []byte { return bytes.Repeat([]byte{b}, n) }

// pairedDevice is a new device as whatsmeow has it right after pairing.
func pairedDevice(s *Store, user string) *store.Device {
	d := s.NewDevice()
	id := types.JID{User: user, Device: 7, Server: types.DefaultUserServer}
	d.ID = &id
	d.LID = types.JID{User: markerLID, Device: 7, Server: types.HiddenUserServer}
	d.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte("adv details"), AccountSignature: bytesOf(64, 1), AccountSignatureKey: bytesOf(32, 2),
		DeviceSignature: bytesOf(64, 3),
	}
	d.Platform, d.BusinessName, d.PushName = "android", markerName, markerName
	d.FacebookUUID = uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	d.LIDMigrationTimestamp, d.CompanionMetaNonce = 1234, "nonce"
	return d
}

// populate writes something into every collection of the store, with the markers wherever a value can hold one.
func populate(t testing.TB, s *Store) *store.Device {
	t.Helper()
	ctx := context.Background()
	d := pairedDevice(s, markerPhone)
	require.NoError(t, d.Save(ctx))
	require.NoError(t, s.PutIdentity(ctx, markerAddress, [32]byte(bytesOf(32, 9))))
	require.NoError(t, s.PutSession(ctx, markerAddress, []byte(markerText)))
	_, err := s.GetOrGenPreKeys(ctx, 3)
	require.NoError(t, err)
	require.NoError(t, s.PutSenderKey(ctx, markerGroupJID.String(), markerAddress, []byte(markerText)))
	require.NoError(t, s.PutAppStateSyncKey(ctx, []byte(markerMsgID),
		store.AppStateSyncKey{Data: []byte(markerText), Fingerprint: []byte(markerText), Timestamp: 10}))
	require.NoError(t, s.PutAppStateVersion(ctx, "critical_block", 3, [128]byte(bytesOf(128, 4))))
	require.NoError(t, s.PutAppStateMutationMACs(ctx, "critical_block", 3,
		[]store.AppStateMutationMAC{{IndexMAC: bytesOf(32, 5), ValueMAC: bytesOf(32, 6)}}))
	_, _, err = s.PutPushName(ctx, markerPN, markerName)
	require.NoError(t, err)
	require.NoError(t, s.PutContactName(ctx, markerPN, markerName, markerName))
	require.NoError(t, s.PutManyRedactedPhones(ctx, []store.RedactedPhoneEntry{{JID: markerLIDJID,
		RedactedPhone: "+" + markerPhone}}))
	require.NoError(t, s.PutPinned(ctx, markerPN, true))
	require.NoError(t, s.PutWASARootSecretID(ctx, markerGroupJID, markerMsgID))
	require.NoError(t, s.PutMessageSecret(ctx, markerGroupJID, markerPN, markerMsgID, []byte(markerText)))
	require.NoError(t, s.PutPrivacyTokens(ctx, store.PrivacyToken{User: markerPN, Token: []byte(markerText),
		Timestamp: time.Unix(1000, 0)}))
	require.NoError(t, s.PutNCTSalt(ctx, []byte(markerText)))
	require.NoError(t, s.PutLIDMapping(ctx, markerLIDJID, markerPN))
	require.NoError(t, s.PutBufferedEvent(ctx, [32]byte(bytesOf(32, 7)), []byte(markerText), time.Unix(2000, 0)))
	require.NoError(t, s.AddOutgoingEvent(ctx, markerGroupJID, markerMsgID, "wa", []byte(markerText)))
	return d
}

// readers read what populate wrote, one per collection, from a store with an empty cache.
var readers = map[string]func(ctx context.Context, s *Store) error{
	collDevice: func(ctx context.Context, s *Store) error { _, err := s.GetDevice(ctx); return err },
	collIdentities: func(ctx context.Context, s *Store) error {
		_, err := s.IsTrustedIdentity(ctx, markerAddress, [32]byte{})
		return err
	},
	collSessions: func(ctx context.Context, s *Store) error { _, err := s.GetSession(ctx, markerAddress); return err },
	collPreKeys:  func(ctx context.Context, s *Store) error { _, err := s.GetPreKey(ctx, 1); return err },
	collSenderKeys: func(ctx context.Context, s *Store) error {
		_, err := s.GetSenderKey(ctx, markerGroupJID.String(), markerAddress)
		return err
	},
	collAppStateKeys: func(ctx context.Context, s *Store) error {
		_, err := s.GetAppStateSyncKey(ctx, []byte(markerMsgID))
		return err
	},
	collAppStateVers: func(ctx context.Context, s *Store) error {
		_, _, err := s.GetAppStateVersion(ctx, "critical_block")
		return err
	},
	collAppStateMACs: func(ctx context.Context, s *Store) error {
		_, err := s.GetAppStateMutationMAC(ctx, "critical_block", bytesOf(32, 5))
		return err
	},
	collContacts:     func(ctx context.Context, s *Store) error { _, err := s.GetAllContacts(ctx); return err },
	collChatSettings: func(ctx context.Context, s *Store) error { _, err := s.GetChatSettings(ctx, markerPN); return err },
	collMsgSecrets: func(ctx context.Context, s *Store) error {
		_, _, err := s.GetMessageSecret(ctx, markerGroupJID, markerPN, markerMsgID)
		return err
	},
	collPrivacyTokens: func(ctx context.Context, s *Store) error {
		_, err := s.GetPrivacyToken(ctx, types.NewJID("1", types.GroupServer))
		if err != nil {
			return err
		}
		_, err = s.GetPrivacyToken(ctx, markerPN)
		return err
	},
	collNCTSalt: func(ctx context.Context, s *Store) error { _, err := s.GetNCTSalt(ctx); return err },
	collLIDMap:  func(ctx context.Context, s *Store) error { _, err := s.GetPNForLID(ctx, markerLIDJID); return err },
	collEventBuffer: func(ctx context.Context, s *Store) error {
		_, err := s.GetBufferedEvent(ctx, [32]byte(bytesOf(32, 7)))
		return err
	},
	collRetryBuffer: func(ctx context.Context, s *Store) error {
		_, _, err := s.GetOutgoingEvent(ctx, markerGroupJID, types.EmptyJID, markerMsgID)
		return err
	},
}

// docsByPerson counts the documents of every collection of the database by "acc/sub".
func docsByPerson(t *testing.T, s *Store) map[string]map[string]int {
	t.Helper()
	raw, err := s.be.raw(context.Background())
	require.NoError(t, err)
	out := map[string]map[string]int{}
	for coll, docs := range raw {
		for _, d := range docs {
			var r record
			require.NoError(t, bson.Unmarshal(d, &r))
			p := r.Acc + "/" + r.Sub
			if out[p] == nil {
				out[p] = map[string]int{}
			}
			out[p][coll]++
		}
	}
	return out
}

func runSuite(t *testing.T, newHarness func(t *testing.T) harness) {
	tests := []struct {
		name string
		fn   func(t *testing.T, h harness)
	}{
		{"Open", testOpen},
		{"Device", testDevice},
		{"DeviceUpsert", testDeviceUpsert},
		{"DeviceDelete", testDeviceDelete},
		{"Identities", testIdentities},
		{"Sessions", testSessions},
		{"ManySessions", testManySessions},
		{"MigratePNToLID", testMigratePNToLID},
		{"PreKeys", testPreKeys},
		{"SenderKeys", testSenderKeys},
		{"AppStateSyncKeys", testAppStateSyncKeys},
		{"AppStateVersions", testAppStateVersions},
		{"Contacts", testContacts},
		{"ManyContacts", testManyContacts},
		{"ChatSettings", testChatSettings},
		{"MessageSecrets", testMessageSecrets},
		{"PrivacyTokens", testPrivacyTokens},
		{"NCTSalt", testNCTSalt},
		{"LIDMap", testLIDMap},
		{"ManyLIDs", testManyLIDs},
		{"EventBuffer", testEventBuffer},
		{"OutgoingEvents", testOutgoingEvents},
		{"DecryptionTxn", testDecryptionTxn},
		{"Wipe", testWipe},
		{"Tamper", testTamper},
		{"Isolation", testIsolation},
		{"Markers", testMarkers},
		{"Concurrent", testConcurrent},
		{"Errors", testBackendErrors},
		{"Signal", testSignal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) { tc.fn(t, newHarness(t)) })
	}
}

func testOpen(t *testing.T, h harness) {
	s := h.open(t, "acc", "sub", newKey())
	require.Len(t, Collections(), 16)
	require.Len(t, readers, len(Collections()), "every collection has a reader in the tests")
	for _, c := range Collections() {
		require.Contains(t, readers, c)
	}
	d, err := s.GetDevice(context.Background())
	require.NoError(t, err)
	require.Nil(t, d)
}

func testDevice(t *testing.T, h harness) {
	ctx := context.Background()
	key := newKey()
	s := h.open(t, "acc", "sub", key)

	d := s.NewDevice()
	require.NotNil(t, d.NoiseKey)
	require.NotNil(t, d.IdentityKey)
	require.Len(t, d.AdvSecretKey, 32)
	require.Equal(t, uint32(1), d.SignedPreKey.KeyID)
	require.NotNil(t, d.SignedPreKey.Signature)
	require.False(t, d.Initialized)
	other := s.NewDevice()
	require.NotEqual(t, d.NoiseKey.Priv, other.NoiseKey.Priv)
	require.NotEqual(t, d.AdvSecretKey, other.AdvSecretKey)

	require.ErrorIs(t, d.Save(ctx), ErrDeviceIDMustBeSet)
	id := types.JID{User: markerPhone}
	d.ID = &id
	require.ErrorIs(t, d.Save(ctx), ErrInvalidLength, "no ADV identity yet")

	d = pairedDevice(s, markerPhone)
	require.NoError(t, d.Save(ctx))
	require.True(t, d.Initialized)
	require.Same(t, s, d.Sessions)
	require.Same(t, s, d.LIDs)
	require.Same(t, s, d.Container)

	// A fresh store on the same database reads the same device.
	got, err := h.open(t, "acc", "sub", key).GetDevice(ctx)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.True(t, got.Initialized)
	require.NotNil(t, got.EventBuffer)
	require.NotNil(t, got.LIDs)
	require.Equal(t, *d.ID, *got.ID)
	require.Equal(t, d.LID, got.LID)
	require.Equal(t, d.RegistrationID, got.RegistrationID)
	require.Equal(t, *d.NoiseKey, *got.NoiseKey)
	require.Equal(t, *d.IdentityKey, *got.IdentityKey)
	require.Equal(t, d.SignedPreKey.KeyID, got.SignedPreKey.KeyID)
	require.Equal(t, *d.SignedPreKey.Priv, *got.SignedPreKey.Priv)
	require.Equal(t, *d.SignedPreKey.Pub, *got.SignedPreKey.Pub)
	require.Equal(t, *d.SignedPreKey.Signature, *got.SignedPreKey.Signature)
	require.Equal(t, d.AdvSecretKey, got.AdvSecretKey)
	require.Equal(t, d.Account.Details, got.Account.Details)
	require.Equal(t, d.Account.AccountSignature, got.Account.AccountSignature)
	require.Equal(t, d.Account.AccountSignatureKey, got.Account.AccountSignatureKey)
	require.Equal(t, d.Account.DeviceSignature, got.Account.DeviceSignature)
	require.Equal(t, d.Platform, got.Platform)
	require.Equal(t, d.BusinessName, got.BusinessName)
	require.Equal(t, d.PushName, got.PushName)
	require.Equal(t, d.FacebookUUID, got.FacebookUUID)
	require.Equal(t, d.LIDMigrationTimestamp, got.LIDMigrationTimestamp)
	require.Equal(t, d.CompanionMetaNonce, got.CompanionMetaNonce)

	// No LID and no Facebook UUID round-trip as empty.
	s2 := h.open(t, "acc", "sub2", newKey())
	d2 := pairedDevice(s2, "1")
	d2.LID, d2.FacebookUUID = types.EmptyJID, uuid.Nil
	require.NoError(t, s2.PutDevice(ctx, d2))
	got, err = s2.GetDevice(ctx)
	require.NoError(t, err)
	require.True(t, got.LID.IsEmpty())
	require.Equal(t, uuid.Nil, got.FacebookUUID)

	// sqlstore's schema checks.
	bad := pairedDevice(s2, "1")
	bad.Account.DeviceSignature = bytesOf(10, 1)
	require.ErrorIs(t, s2.PutDevice(ctx, bad), ErrInvalidLength)
	bad = pairedDevice(s2, "1")
	bad.SignedPreKey.KeyID = maxPreKeyID
	require.ErrorIs(t, s2.PutDevice(ctx, bad), ErrInvalidLength)
}

func testDeviceUpsert(t *testing.T, h harness) {
	ctx := context.Background()
	key := newKey()
	s := h.open(t, "acc", "sub", key)
	d := pairedDevice(s, markerPhone)
	require.NoError(t, d.Save(ctx))

	// As sqlstore's ON CONFLICT: the keys and the ADV identity stay, the names and the LID change.
	again := pairedDevice(s, markerPhone)
	again.PushName, again.BusinessName, again.Platform = "new push", "new business", "ios"
	again.LID = types.JID{User: "111", Server: types.HiddenUserServer}
	again.LIDMigrationTimestamp, again.CompanionMetaNonce = 99, "n2"
	again.FacebookUUID = uuid.Nil
	require.NoError(t, s.PutDevice(ctx, again))
	got, err := s.GetDevice(ctx)
	require.NoError(t, err)
	require.Equal(t, *d.NoiseKey.Priv, *got.NoiseKey.Priv)
	require.Equal(t, *d.IdentityKey.Priv, *got.IdentityKey.Priv)
	require.Equal(t, d.RegistrationID, got.RegistrationID)
	require.Equal(t, d.AdvSecretKey, got.AdvSecretKey)
	require.Equal(t, d.FacebookUUID, got.FacebookUUID)
	require.Equal(t, "new push", got.PushName)
	require.Equal(t, "new business", got.BusinessName)
	require.Equal(t, "ios", got.Platform)
	require.Equal(t, again.LID, got.LID)
	require.Equal(t, int64(99), got.LIDMigrationTimestamp)
	require.Equal(t, "n2", got.CompanionMetaNonce)

	// The device whatsmeow holds saves its own changes.
	got.PushName = "saved through the device"
	require.NoError(t, got.Save(ctx))
	got, err = s.GetDevice(ctx)
	require.NoError(t, err)
	require.Equal(t, "saved through the device", got.PushName)

	// A device of another JID is refused: one device per person.
	require.ErrorIs(t, s.PutDevice(ctx, pairedDevice(s, "48999")), ErrOtherDevice)
}

func testDeviceDelete(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	keep := h.open(t, "acc", "other", newKey())
	d := populate(t, s)
	populate(t, keep)

	require.ErrorIs(t, s.DeleteDevice(ctx, &store.Device{}), ErrDeviceIDMustBeSet)
	require.NoError(t, d.Delete(ctx))
	require.True(t, d.Deleted)
	require.ErrorIs(t, d.Save(ctx), store.ErrDeviceDeleted)
	got, err := s.GetDevice(ctx)
	require.NoError(t, err)
	require.Nil(t, got)
	counts := docsByPerson(t, s)
	require.Empty(t, counts["acc/sub"], "the device's delete wipes the person")
	require.Len(t, counts["acc/other"], 16)

	// A new pairing works on the same store.
	d = pairedDevice(s, "48111")
	require.NoError(t, d.Save(ctx))
	got, err = s.GetDevice(ctx)
	require.NoError(t, err)
	require.Equal(t, "48111", got.ID.User)
}

func testIdentities(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	k1, k2 := [32]byte(bytesOf(32, 1)), [32]byte(bytesOf(32, 2))

	ok, err := s.IsTrustedIdentity(ctx, "4812:0", k1)
	require.NoError(t, err)
	require.True(t, ok, "an unknown identity is trusted")
	require.NoError(t, s.PutIdentity(ctx, "4812:0", k1))
	require.NoError(t, s.PutIdentity(ctx, "4812:3", k1))
	require.NoError(t, s.PutIdentity(ctx, "48123:0", k1))
	ok, err = s.IsTrustedIdentity(ctx, "4812:0", k1)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = s.IsTrustedIdentity(ctx, "4812:0", k2)
	require.NoError(t, err)
	require.False(t, ok)
	require.NoError(t, s.PutIdentity(ctx, "4812:0", k2))
	ok, err = s.IsTrustedIdentity(ctx, "4812:0", k2)
	require.NoError(t, err)
	require.True(t, ok, "overwritten")

	require.NoError(t, s.DeleteIdentity(ctx, "4812:3"))
	ok, err = s.IsTrustedIdentity(ctx, "4812:3", k2)
	require.NoError(t, err)
	require.True(t, ok, "deleted, so unknown again")

	// Every device of the phone goes, not a longer number that starts the same.
	require.NoError(t, s.PutIdentity(ctx, "4812:3", k1))
	require.NoError(t, s.DeleteAllIdentities(ctx, "4812"))
	for _, a := range []string{"4812:0", "4812:3"} {
		ok, err = s.IsTrustedIdentity(ctx, a, k2)
		require.NoError(t, err)
		require.True(t, ok)
	}
	ok, err = s.IsTrustedIdentity(ctx, "48123:0", k2)
	require.NoError(t, err)
	require.False(t, ok, "another number stays")
}

func testSessions(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())

	got, err := s.GetSession(ctx, "4812:0")
	require.NoError(t, err)
	require.Nil(t, got)
	has, err := s.HasSession(ctx, "4812:0")
	require.NoError(t, err)
	require.False(t, has)

	require.NoError(t, s.PutSession(ctx, "4812:0", []byte("one")))
	require.NoError(t, s.PutSession(ctx, "4812:0", []byte("two")))
	got, err = s.GetSession(ctx, "4812:0")
	require.NoError(t, err)
	require.Equal(t, []byte("two"), got)
	has, err = s.HasSession(ctx, "4812:0")
	require.NoError(t, err)
	require.True(t, has)

	require.NoError(t, s.PutSession(ctx, "4812:1", []byte("dev1")))
	require.NoError(t, s.PutSession(ctx, "48123:0", []byte("other")))
	require.NoError(t, s.DeleteSession(ctx, "4812:1"))
	got, err = s.GetSession(ctx, "4812:1")
	require.NoError(t, err)
	require.Nil(t, got)

	require.NoError(t, s.PutSession(ctx, "4812:1", []byte("dev1")))
	require.NoError(t, s.DeleteAllSessions(ctx, "4812"))
	for _, a := range []string{"4812:0", "4812:1"} {
		has, err = s.HasSession(ctx, a)
		require.NoError(t, err)
		require.False(t, has, a)
	}
	got, err = s.GetSession(ctx, "48123:0")
	require.NoError(t, err)
	require.Equal(t, []byte("other"), got)

	// An address without a device part is stored and found; it belongs to no phone.
	require.NoError(t, s.PutSession(ctx, "nodevice", []byte("x")))
	require.NoError(t, s.DeleteAllSessions(ctx, "nodevice"))
	has, err = s.HasSession(ctx, "nodevice")
	require.NoError(t, err)
	require.True(t, has)
}

func testManySessions(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())

	got, err := s.GetManySessions(ctx, nil)
	require.NoError(t, err)
	require.Nil(t, got)

	// More than one batch, to cover the chunked lookups.
	sessions := map[string][]byte{}
	var addrs []string
	for i := range batch + 100 {
		a := fmt.Sprintf("48%d:%d", 1000+i, i%3)
		addrs = append(addrs, a)
		if i%2 == 0 {
			sessions[a] = []byte(a)
		}
	}
	require.NoError(t, s.PutManySessions(ctx, sessions))
	require.NoError(t, s.PutManySessions(ctx, nil))
	got, err = s.GetManySessions(ctx, addrs)
	require.NoError(t, err)
	require.Len(t, got, len(addrs))
	for i, a := range addrs {
		v, ok := got[a]
		require.True(t, ok, "every address is in the answer")
		if i%2 == 0 {
			require.Equal(t, []byte(a), v)
		} else {
			require.Nil(t, v)
		}
	}
}

func testMigratePNToLID(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	pn := types.NewJID("4812", types.DefaultUserServer)
	lid := types.NewJID("777", types.HiddenUserServer)
	group := "123@g.us"
	require.Equal(t, "777_1", lid.SignalAddressUser(), "a LID's Signal user carries its domain")

	require.NoError(t, s.PutSession(ctx, "4812:0", []byte("pn0")))
	require.NoError(t, s.PutSession(ctx, "4812:5", []byte("pn5")))
	require.NoError(t, s.PutSession(ctx, "777_1:0", []byte("lid0-old")))
	require.NoError(t, s.PutSession(ctx, "48123:0", []byte("other")))
	require.NoError(t, s.PutIdentity(ctx, "4812:0", [32]byte(bytesOf(32, 1))))
	require.NoError(t, s.PutSenderKey(ctx, group, "4812:5", []byte("sk")))
	require.NoError(t, s.PutSenderKey(ctx, group, "48123:0", []byte("other sk")))

	require.NoError(t, s.MigratePNToLID(ctx, pn, lid))
	for addr, want := range map[string]string{"777_1:0": "pn0", "777_1:5": "pn5", "48123:0": "other"} {
		got, err := s.GetSession(ctx, addr)
		require.NoError(t, err)
		require.Equal(t, []byte(want), got, addr)
	}
	for _, addr := range []string{"4812:0", "4812:5"} {
		has, err := s.HasSession(ctx, addr)
		require.NoError(t, err)
		require.False(t, has, addr)
	}
	ok, err := s.IsTrustedIdentity(ctx, "777_1:0", [32]byte(bytesOf(32, 2)))
	require.NoError(t, err)
	require.False(t, ok, "the identity moved to the LID")
	ok, err = s.IsTrustedIdentity(ctx, "4812:0", [32]byte(bytesOf(32, 2)))
	require.NoError(t, err)
	require.True(t, ok, "and left the phone number")
	sk, err := s.GetSenderKey(ctx, group, "777_1:5")
	require.NoError(t, err)
	require.Equal(t, []byte("sk"), sk)
	sk, err = s.GetSenderKey(ctx, group, "4812:5")
	require.NoError(t, err)
	require.Nil(t, sk)
	sk, err = s.GetSenderKey(ctx, group, "48123:0")
	require.NoError(t, err)
	require.Equal(t, []byte("other sk"), sk)

	// Once per phone number and process, as sqlstore.
	require.NoError(t, s.PutSession(ctx, "4812:9", []byte("late")))
	require.NoError(t, s.MigratePNToLID(ctx, pn, lid))
	has, err := s.HasSession(ctx, "4812:9")
	require.NoError(t, err)
	require.True(t, has)
	// A migration of nothing is fine.
	require.NoError(t, s.MigratePNToLID(ctx, types.NewJID("1", types.DefaultUserServer), lid))
}

func testPreKeys(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())

	none, err := s.GetOrGenPreKeys(ctx, 0)
	require.NoError(t, err)
	require.Empty(t, none)
	n, err := s.UploadedPreKeyCount(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
	missing, err := s.GetPreKey(ctx, 1)
	require.NoError(t, err)
	require.Nil(t, missing)

	first, err := s.GetOrGenPreKeys(ctx, 5)
	require.NoError(t, err)
	require.Equal(t, []uint32{1, 2, 3, 4, 5}, preKeyIDs(first))
	again, err := s.GetOrGenPreKeys(ctx, 5)
	require.NoError(t, err)
	require.Equal(t, preKeyIDs(first), preKeyIDs(again))
	for i := range first {
		require.Equal(t, *first[i].Priv, *again[i].Priv)
		require.Equal(t, *first[i].Pub, *again[i].Pub)
	}
	fewer, err := s.GetOrGenPreKeys(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, []uint32{1, 2}, preKeyIDs(fewer))

	require.NoError(t, s.MarkPreKeysAsUploaded(ctx, 3))
	n, err = s.UploadedPreKeyCount(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	next, err := s.GetOrGenPreKeys(ctx, 5)
	require.NoError(t, err)
	require.Equal(t, []uint32{4, 5, 6, 7, 8}, preKeyIDs(next))

	one, err := s.GenOnePreKey(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(9), one.KeyID)
	n, err = s.UploadedPreKeyCount(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, n, "a key made one at a time is uploaded")

	got, err := s.GetPreKey(ctx, 4)
	require.NoError(t, err)
	require.Equal(t, *next[0].Priv, *got.Priv)
	require.Equal(t, *next[0].Pub, *got.Pub)
	require.Equal(t, uint32(4), got.KeyID)

	require.NoError(t, s.RemovePreKey(ctx, 9))
	got, err = s.GetPreKey(ctx, 9)
	require.NoError(t, err)
	require.Nil(t, got)
	// sqlstore's next id is MAX(key_id)+1, so a removed highest id comes again.
	one, err = s.GenOnePreKey(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(9), one.KeyID)
}

func preKeyIDs(ks []*keys.PreKey) []uint32 {
	out := make([]uint32, len(ks))
	for i, k := range ks {
		out[i] = k.KeyID
	}
	return out
}

func testSenderKeys(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	got, err := s.GetSenderKey(ctx, "g@g.us", "4812:0")
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.PutSenderKey(ctx, "g@g.us", "4812:0", []byte("a")))
	require.NoError(t, s.PutSenderKey(ctx, "g@g.us", "4812:0", []byte("b")))
	require.NoError(t, s.PutSenderKey(ctx, "h@g.us", "4812:0", []byte("c")))
	got, err = s.GetSenderKey(ctx, "g@g.us", "4812:0")
	require.NoError(t, err)
	require.Equal(t, []byte("b"), got)
	got, err = s.GetSenderKey(ctx, "h@g.us", "4812:0")
	require.NoError(t, err)
	require.Equal(t, []byte("c"), got)
}

func testAppStateSyncKeys(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())

	latest, err := s.GetLatestAppStateSyncKeyID(ctx)
	require.NoError(t, err)
	require.Nil(t, latest)
	all, err := s.GetAllAppStateSyncKeys(ctx)
	require.NoError(t, err)
	require.Empty(t, all)
	missing, err := s.GetAppStateSyncKey(ctx, []byte("x"))
	require.NoError(t, err)
	require.Nil(t, missing)

	put := func(id string, ts int64, data string) {
		require.NoError(t, s.PutAppStateSyncKey(ctx, []byte(id),
			store.AppStateSyncKey{Data: []byte(data), Fingerprint: []byte("fp" + data), Timestamp: ts}))
	}
	put("a", 10, "a10")
	put("b", 30, "b30")
	put("c", 20, "c20")
	put("a", 5, "a5")    // older: ignored
	put("c", 20, "c20b") // the same time: ignored
	put("c", 25, "c25")  // newer: replaces

	got, err := s.GetAppStateSyncKey(ctx, []byte("a"))
	require.NoError(t, err)
	require.Equal(t, &store.AppStateSyncKey{Data: []byte("a10"), Fingerprint: []byte("fpa10"), Timestamp: 10}, got)
	got, err = s.GetAppStateSyncKey(ctx, []byte("c"))
	require.NoError(t, err)
	require.Equal(t, []byte("c25"), got.Data)

	latest, err = s.GetLatestAppStateSyncKeyID(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("b"), latest)
	all, err = s.GetAllAppStateSyncKeys(ctx)
	require.NoError(t, err)
	require.Len(t, all, 3)
	require.Equal(t, []int64{30, 25, 10}, []int64{all[0].Timestamp, all[1].Timestamp, all[2].Timestamp})
}

func testAppStateVersions(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())

	v, hash, err := s.GetAppStateVersion(ctx, "regular")
	require.NoError(t, err)
	require.Zero(t, v)
	require.Equal(t, [128]byte{}, hash)

	h1 := [128]byte(bytesOf(128, 1))
	require.NoError(t, s.PutAppStateVersion(ctx, "regular", 3, h1))
	require.NoError(t, s.PutAppStateVersion(ctx, "critical", 1, h1))
	v, hash, err = s.GetAppStateVersion(ctx, "regular")
	require.NoError(t, err)
	require.Equal(t, uint64(3), v)
	require.Equal(t, h1, hash)
	require.ErrorIs(t, s.PutAppStateVersion(ctx, "regular", 1<<63, h1), errVersionRange)

	idx1, idx2, idx3 := bytesOf(32, 1), bytesOf(32, 2), bytesOf(32, 3)
	val := func(b byte) []byte { return bytesOf(32, b) }
	require.NoError(t, s.PutAppStateMutationMACs(ctx, "regular", 3, nil))
	require.NoError(t, s.PutAppStateMutationMACs(ctx, "regular", 3, []store.AppStateMutationMAC{
		{IndexMAC: idx1, ValueMAC: val(10)}, {IndexMAC: idx2, ValueMAC: val(20)}}))
	require.NoError(t, s.PutAppStateMutationMACs(ctx, "regular", 4, []store.AppStateMutationMAC{
		{IndexMAC: idx1, ValueMAC: val(11)}}))
	require.NoError(t, s.PutAppStateMutationMACs(ctx, "regular", 4, []store.AppStateMutationMAC{
		{IndexMAC: idx1, ValueMAC: val(12)}}), "the same MAC again replaces it")
	require.NoError(t, s.PutAppStateMutationMACs(ctx, "critical", 1, []store.AppStateMutationMAC{
		{IndexMAC: idx3, ValueMAC: val(30)}, {IndexMAC: idx1, ValueMAC: val(31)}}))
	require.ErrorIs(t, s.PutAppStateMutationMACs(ctx, "regular", 5, []store.AppStateMutationMAC{
		{IndexMAC: idx1, ValueMAC: bytesOf(5, 1)}}), ErrInvalidLength)
	require.ErrorIs(t, s.PutAppStateMutationMACs(ctx, "regular", 1<<63, []store.AppStateMutationMAC{
		{IndexMAC: idx1, ValueMAC: val(1)}}), errVersionRange)

	mac := func(name string, idx []byte) []byte {
		got, err := s.GetAppStateMutationMAC(ctx, name, idx)
		require.NoError(t, err)
		return got
	}
	require.Equal(t, val(12), mac("regular", idx1), "the newest version")
	require.Equal(t, val(20), mac("regular", idx2))
	require.Nil(t, mac("regular", idx3))
	require.Equal(t, val(31), mac("critical", idx1))

	require.NoError(t, s.DeleteAppStateMutationMACs(ctx, "regular", nil))
	require.NoError(t, s.DeleteAppStateMutationMACs(ctx, "regular", [][]byte{idx1}))
	require.Nil(t, mac("regular", idx1), "every version goes")
	require.Equal(t, val(20), mac("regular", idx2))
	require.Equal(t, val(31), mac("critical", idx1), "another collection's MAC stays")

	// Deleting a version takes its MACs along (sqlstore's cascade).
	require.NoError(t, s.DeleteAppStateVersion(ctx, "critical"))
	v, _, err = s.GetAppStateVersion(ctx, "critical")
	require.NoError(t, err)
	require.Zero(t, v)
	require.Nil(t, mac("critical", idx1))
	require.Nil(t, mac("critical", idx3))
	require.Equal(t, val(20), mac("regular", idx2))

	// A version 0 that is stored is an error, as in sqlstore.
	require.NoError(t, s.PutAppStateVersion(ctx, "zero", 0, h1))
	_, _, err = s.GetAppStateVersion(ctx, "zero")
	require.Error(t, err)
}

func testContacts(t *testing.T, h harness) {
	ctx := context.Background()
	key := newKey()
	s := h.open(t, "acc", "sub", key)
	alice := types.NewJID("4811", types.DefaultUserServer)
	bob := types.NewJID("4822", types.DefaultUserServer)

	info, err := s.GetContact(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, types.ContactInfo{}, info)

	changed, old, err := s.PutPushName(ctx, alice, "Ali")
	require.NoError(t, err)
	require.True(t, changed)
	require.Empty(t, old)
	changed, _, err = s.PutPushName(ctx, alice, "Ali")
	require.NoError(t, err)
	require.False(t, changed)
	changed, old, err = s.PutPushName(ctx, alice, "Alice")
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, "Ali", old)
	changed, old, err = s.PutBusinessName(ctx, alice, "Alice Ltd")
	require.NoError(t, err)
	require.True(t, changed)
	require.Empty(t, old)
	changed, _, err = s.PutBusinessName(ctx, alice, "Alice Ltd")
	require.NoError(t, err)
	require.False(t, changed)
	require.NoError(t, s.PutContactName(ctx, alice, "Alicja", "Alicja Kowalska"))
	require.NoError(t, s.PutContactName(ctx, alice, "Alicja", "Alicja Kowalska"))
	require.NoError(t, s.PutContactName(ctx, bob, "Bob", "Bob B"))

	want := types.ContactInfo{Found: true, FirstName: "Alicja", FullName: "Alicja Kowalska", PushName: "Alice",
		BusinessName: "Alice Ltd"}
	info, err = s.GetContact(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, want, info)

	// A fresh store (no cache) reads the same.
	fresh := h.open(t, "acc", "sub", key)
	info, err = fresh.GetContact(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, want, info)
	all, err := fresh.GetAllContacts(ctx)
	require.NoError(t, err)
	require.Equal(t, map[types.JID]types.ContactInfo{
		alice: want,
		bob:   {Found: true, FirstName: "Bob", FullName: "Bob B"},
	}, all)

	// A miss is cached as not found and then filled by a write.
	carol := types.NewJID("4833", types.DefaultUserServer)
	info, err = fresh.GetContact(ctx, carol)
	require.NoError(t, err)
	require.False(t, info.Found)
	_, _, err = fresh.PutPushName(ctx, carol, "Carol")
	require.NoError(t, err)
	info, err = fresh.GetContact(ctx, carol)
	require.NoError(t, err)
	require.Equal(t, types.ContactInfo{Found: true, PushName: "Carol"}, info)
}

func testManyContacts(t *testing.T, h harness) {
	ctx := context.Background()
	key := newKey()
	s := h.open(t, "acc", "sub", key)
	alice := types.NewJID("4811", types.DefaultUserServer)
	lid := types.NewJID("555", types.HiddenUserServer)

	require.NoError(t, s.PutAllContactNames(ctx, nil))
	require.NoError(t, s.PutManyRedactedPhones(ctx, nil))
	_, _, err := s.PutPushName(ctx, alice, "Alice")
	require.NoError(t, err)
	require.NoError(t, s.PutContactName(ctx, alice, "Old", "Old Name"))

	entries := []store.ContactEntry{
		{JID: alice, FirstName: "First", FullName: "First Full"},
		{JID: lid, FirstName: "L", FullName: "LID person"},
		{JID: alice, FirstName: "Alicja", FullName: "Alicja K"},
	}
	for i := range batch + 50 {
		entries = append(entries, store.ContactEntry{JID: types.NewJID(fmt.Sprint(90000+i), types.DefaultUserServer),
			FullName: fmt.Sprint("n", i)})
	}
	before := slices.Clone(entries)
	require.NoError(t, s.PutAllContactNames(ctx, entries))
	require.Equal(t, before, entries, "the caller's slice is left alone")

	info, err := s.GetContact(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, types.ContactInfo{Found: true, FirstName: "Alicja", FullName: "Alicja K", PushName: "Alice"}, info,
		"the last duplicate wins and the push name stays")

	require.NoError(t, s.PutManyRedactedPhones(ctx, []store.RedactedPhoneEntry{
		{JID: lid, RedactedPhone: "+44∙∙∙∙∙∙∙11"}, {JID: lid, RedactedPhone: "+44∙∙∙∙∙∙∙22"},
		{JID: types.NewJID("666", types.HiddenUserServer), RedactedPhone: "+1∙∙∙∙∙∙∙∙80"},
	}))
	info, err = s.GetContact(ctx, lid)
	require.NoError(t, err)
	require.Equal(t, types.ContactInfo{Found: true, FirstName: "L", FullName: "LID person",
		RedactedPhone: "+44∙∙∙∙∙∙∙11"}, info, "the first duplicate wins, the names stay")

	all, err := h.open(t, "acc", "sub", key).GetAllContacts(ctx)
	require.NoError(t, err)
	require.Len(t, all, 2+batch+50+1)
	require.Equal(t, "+1∙∙∙∙∙∙∙∙80", all[types.NewJID("666", types.HiddenUserServer)].RedactedPhone)
	require.Equal(t, "n7", all[types.NewJID("90007", types.DefaultUserServer)].FullName)
}

func testChatSettings(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	chat := types.NewJID("4811", types.DefaultUserServer)
	group := types.NewJID("123", types.GroupServer)

	got, err := s.GetChatSettings(ctx, chat)
	require.NoError(t, err)
	require.Equal(t, types.LocalChatSettings{}, got)
	id, err := s.GetWASARootSecretID(ctx, chat)
	require.NoError(t, err)
	require.Empty(t, id)

	until := time.Unix(1_900_000_000, 500)
	require.NoError(t, s.PutMutedUntil(ctx, chat, until))
	require.NoError(t, s.PutPinned(ctx, chat, true))
	require.NoError(t, s.PutArchived(ctx, chat, true))
	got, err = s.GetChatSettings(ctx, chat)
	require.NoError(t, err)
	require.True(t, got.Found)
	require.True(t, got.Pinned)
	require.True(t, got.Archived)
	require.True(t, got.MutedUntil.Equal(time.Unix(1_900_000_000, 0)), "kept to the second")

	require.NoError(t, s.PutMutedUntil(ctx, chat, store.MutedForever))
	got, err = s.GetChatSettings(ctx, chat)
	require.NoError(t, err)
	require.Equal(t, store.MutedForever, got.MutedUntil)
	require.NoError(t, s.PutMutedUntil(ctx, chat, time.Time{}))
	require.NoError(t, s.PutArchived(ctx, chat, false))
	got, err = s.GetChatSettings(ctx, chat)
	require.NoError(t, err)
	require.True(t, got.MutedUntil.IsZero())
	require.True(t, got.Pinned)
	require.False(t, got.Archived)

	require.NoError(t, s.PutWASARootSecretID(ctx, group, "ROOT1"))
	id, err = s.GetWASARootSecretID(ctx, group)
	require.NoError(t, err)
	require.Equal(t, "ROOT1", id)
	got, err = s.GetChatSettings(ctx, group)
	require.NoError(t, err)
	require.Equal(t, types.LocalChatSettings{Found: true}, got, "a row with the defaults, as sqlstore")
}

func testMessageSecrets(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	group := types.NewJID("123", types.GroupServer)
	pn := types.NewJID("4811", types.DefaultUserServer)
	lid := types.NewJID("555", types.HiddenUserServer)
	pnDevice := types.JID{User: "4811", Device: 3, Server: types.DefaultUserServer}

	secret, sender, err := s.GetMessageSecret(ctx, group, pn, "M1")
	require.NoError(t, err)
	require.Nil(t, secret)
	require.True(t, sender.IsEmpty())

	// The AD part does not count; the first secret stays.
	require.NoError(t, s.PutMessageSecret(ctx, group, pnDevice, "M1", []byte("s1")))
	require.NoError(t, s.PutMessageSecret(ctx, group, pn, "M1", []byte("s1-again")))
	secret, sender, err = s.GetMessageSecret(ctx, group, pnDevice, "M1")
	require.NoError(t, err)
	require.Equal(t, []byte("s1"), secret)
	require.Equal(t, pn, sender)

	require.NoError(t, s.PutMessageSecrets(ctx, nil))
	require.NoError(t, s.PutMessageSecrets(ctx, []store.MessageSecretInsert{
		{Chat: group, Sender: pn, ID: "M2", Secret: []byte("s2")},
		{Chat: group, Sender: pn, ID: "M2", Secret: []byte("s2-dup")},
		{Chat: group, Sender: pn, ID: "M1", Secret: []byte("s1-bulk")},
		{Chat: group, Sender: pn, ID: "M3"},            // no secret: skipped
		{Chat: group, ID: "M4", Secret: []byte("x")},   // no sender: skipped
		{Sender: pn, ID: "M5", Secret: []byte("x")},    // no chat: skipped
		{Chat: group, Sender: pn, Secret: []byte("x")}, // no id: skipped
		{Chat: pn, Sender: lid, ID: "M6", Secret: []byte("s6")},
	}))
	for id, want := range map[string]string{"M1": "s1", "M2": "s2", "M3": "", "M4": "", "M5": ""} {
		secret, _, err = s.GetMessageSecret(ctx, group, pn, id)
		require.NoError(t, err)
		if want == "" {
			require.Nil(t, secret, id)
		} else {
			require.Equal(t, []byte(want), secret, id)
		}
	}

	// Without a LID mapping, the other form is not found.
	secret, _, err = s.GetMessageSecret(ctx, group, lid, "M1")
	require.NoError(t, err)
	require.Nil(t, secret)
	// With it, the sender and the chat are found in either form, and the sender comes back as stored.
	require.NoError(t, s.PutLIDMapping(ctx, lid, pn))
	secret, sender, err = s.GetMessageSecret(ctx, group, lid, "M1")
	require.NoError(t, err)
	require.Equal(t, []byte("s1"), secret)
	require.Equal(t, pn, sender)
	secret, sender, err = s.GetMessageSecret(ctx, lid, pn, "M6")
	require.NoError(t, err)
	require.Equal(t, []byte("s6"), secret)
	require.Equal(t, lid, sender)

	// Both forms stored: the one asked for wins.
	require.NoError(t, s.PutMessageSecret(ctx, group, lid, "M1", []byte("s1-lid")))
	secret, sender, err = s.GetMessageSecret(ctx, group, lid, "M1")
	require.NoError(t, err)
	require.Equal(t, []byte("s1-lid"), secret)
	require.Equal(t, lid, sender)
	secret, sender, err = s.GetMessageSecret(ctx, group, pn, "M1")
	require.NoError(t, err)
	require.Equal(t, []byte("s1"), secret)
	require.Equal(t, pn, sender)
}

func testPrivacyTokens(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	pn := types.NewJID("4811", types.DefaultUserServer)
	pnDevice := types.JID{User: "4811", Device: 2, Server: types.DefaultUserServer}
	lid := types.NewJID("555", types.HiddenUserServer)
	other := types.NewJID("4822", types.DefaultUserServer)

	got, err := s.GetPrivacyToken(ctx, pn)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.PutPrivacyTokens(ctx))

	require.NoError(t, s.PutPrivacyTokens(ctx,
		store.PrivacyToken{User: pnDevice, Token: []byte("t1"), Timestamp: time.Unix(100, 0),
			SenderTimestamp: time.Unix(90, 0)},
		store.PrivacyToken{User: other, Token: []byte("o1"), Timestamp: time.Unix(50, 0)},
	))
	got, err = s.GetPrivacyToken(ctx, pnDevice)
	require.NoError(t, err)
	require.Equal(t, pn, got.User)
	require.Equal(t, []byte("t1"), got.Token)
	require.True(t, got.Timestamp.Equal(time.Unix(100, 0)))
	require.True(t, got.SenderTimestamp.Equal(time.Unix(90, 0)))
	got, err = s.GetPrivacyToken(ctx, other)
	require.NoError(t, err)
	require.True(t, got.SenderTimestamp.IsZero())

	// Older: ignored. Newer without a sender time: keeps the stored one. Two in one call: in order.
	require.NoError(t, s.PutPrivacyTokens(ctx, store.PrivacyToken{User: pn, Token: []byte("t0"), Timestamp: time.Unix(99, 0)}))
	require.NoError(t, s.PutPrivacyTokens(ctx,
		store.PrivacyToken{User: pn, Token: []byte("t2"), Timestamp: time.Unix(200, 0)},
		store.PrivacyToken{User: pn, Token: []byte("t1.5"), Timestamp: time.Unix(150, 0)},
	))
	got, err = s.GetPrivacyToken(ctx, pn)
	require.NoError(t, err)
	require.Equal(t, []byte("t2"), got.Token)
	require.True(t, got.SenderTimestamp.Equal(time.Unix(90, 0)))
	require.NoError(t, s.PutPrivacyTokens(ctx, store.PrivacyToken{User: pn, Token: []byte("t3"),
		Timestamp: time.Unix(200, 0), SenderTimestamp: time.Unix(0, 0)}))
	got, err = s.GetPrivacyToken(ctx, pn)
	require.NoError(t, err)
	require.Equal(t, []byte("t3"), got.Token, "the same time replaces")
	require.True(t, got.SenderTimestamp.Equal(time.Unix(0, 0)), "the epoch is a sender time, not none")

	// Through the LID map, the newest of both forms.
	got, err = s.GetPrivacyToken(ctx, lid)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.PutLIDMapping(ctx, lid, pn))
	got, err = s.GetPrivacyToken(ctx, lid)
	require.NoError(t, err)
	require.Equal(t, []byte("t3"), got.Token)
	require.Equal(t, lid, got.User, "the user asked for")
	require.NoError(t, s.PutPrivacyTokens(ctx, store.PrivacyToken{User: lid, Token: []byte("l1"), Timestamp: time.Unix(300, 0)}))
	got, err = s.GetPrivacyToken(ctx, pn)
	require.NoError(t, err)
	require.Equal(t, []byte("l1"), got.Token)

	n, err := s.DeleteExpiredPrivacyTokens(ctx, time.Unix(200, 0))
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "only the one before the cutoff")
	got, err = s.GetPrivacyToken(ctx, other)
	require.NoError(t, err)
	require.Nil(t, got)
	got, err = s.GetPrivacyToken(ctx, pn)
	require.NoError(t, err)
	require.NotNil(t, got)
}

func testNCTSalt(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	got, err := s.GetNCTSalt(ctx)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.PutNCTSalt(ctx, []byte("a")))
	require.NoError(t, s.PutNCTSalt(ctx, []byte("b")))
	got, err = s.GetNCTSalt(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("b"), got)
	require.NoError(t, s.DeleteNCTSalt(ctx))
	got, err = s.GetNCTSalt(ctx)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.DeleteNCTSalt(ctx))
}

func testLIDMap(t *testing.T, h harness) {
	ctx := context.Background()
	key := newKey()
	s := h.open(t, "acc", "sub", key)
	pn := types.JID{User: "4811", Device: 4, Server: types.DefaultUserServer}
	lid := types.JID{User: "555", Device: 4, Server: types.HiddenUserServer}

	_, err := s.GetLIDForPN(ctx, lid)
	require.ErrorIs(t, err, errLIDServer)
	_, err = s.GetPNForLID(ctx, pn)
	require.ErrorIs(t, err, errLIDServer)
	require.ErrorIs(t, s.PutLIDMapping(ctx, pn, lid), errLIDServer)
	require.NotContains(t, errLIDServer.Error(), "4811")

	got, err := s.GetLIDForPN(ctx, pn)
	require.NoError(t, err)
	require.True(t, got.IsEmpty())
	// The miss is cached; a write fills it.
	require.NoError(t, s.PutLIDMapping(ctx, lid, pn))
	require.NoError(t, s.PutLIDMapping(ctx, lid, pn), "cached: nothing to write")
	got, err = s.GetLIDForPN(ctx, pn)
	require.NoError(t, err)
	require.Equal(t, lid, got, "with the device of the JID asked for")
	got, err = s.GetPNForLID(ctx, types.NewJID("555", types.HiddenUserServer))
	require.NoError(t, err)
	require.Equal(t, types.NewJID("4811", types.DefaultUserServer), got)

	// A fresh store reads it from the database, both ways.
	fresh := h.open(t, "acc", "sub", key)
	got, err = fresh.GetPNForLID(ctx, lid)
	require.NoError(t, err)
	require.Equal(t, pn, got)
	fresh = h.open(t, "acc", "sub", key)
	got, err = fresh.GetLIDForPN(ctx, pn)
	require.NoError(t, err)
	require.Equal(t, lid, got)
	got, err = fresh.altJID(ctx, pn)
	require.NoError(t, err)
	require.Equal(t, lid, got)

	// The phone number moves to another LID: the old LID loses it, in the cache and in the database.
	lid2 := types.NewJID("666", types.HiddenUserServer)
	require.NoError(t, s.PutLIDMapping(ctx, lid2, pn))
	for _, st := range []*Store{s, h.open(t, "acc", "sub", key)} {
		got, err = st.GetLIDForPN(ctx, pn)
		require.NoError(t, err)
		require.Equal(t, "666", got.User)
		got, err = st.GetPNForLID(ctx, lid)
		require.NoError(t, err)
		require.True(t, got.IsEmpty())
	}
	// A LID moves to another phone number: the old number loses it.
	pn2 := types.NewJID("4822", types.DefaultUserServer)
	require.NoError(t, s.PutLIDMapping(ctx, lid2, pn2))
	for _, st := range []*Store{s, h.open(t, "acc", "sub", key)} {
		got, err = st.GetPNForLID(ctx, lid2)
		require.NoError(t, err)
		require.Equal(t, "4822", got.User)
		got, err = st.GetLIDForPN(ctx, types.NewJID("4811", types.DefaultUserServer))
		require.NoError(t, err)
		require.True(t, got.IsEmpty())
	}

	// FillLIDCache: afterwards a miss never reads the database.
	filled := h.open(t, "acc", "sub", key)
	require.NoError(t, filled.FillLIDCache(ctx))
	got, err = filled.GetPNForLID(ctx, lid2)
	require.NoError(t, err)
	require.Equal(t, "4822", got.User)
	got, err = filled.GetLIDForPN(ctx, types.NewJID("4999", types.DefaultUserServer))
	require.NoError(t, err)
	require.True(t, got.IsEmpty())

	// The alternate JID of a group is none.
	got, err = s.altJID(ctx, types.NewJID("1", types.GroupServer))
	require.NoError(t, err)
	require.True(t, got.IsEmpty())
}

func testManyLIDs(t *testing.T, h harness) {
	ctx := context.Background()
	key := newKey()
	s := h.open(t, "acc", "sub", key)

	got, err := s.GetManyLIDsForPNs(ctx, nil)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.PutManyLIDMappings(ctx, nil))

	var mappings []store.LIDMapping
	for i := range batch + 20 {
		mappings = append(mappings, store.LIDMapping{
			LID: types.NewJID(fmt.Sprint(70000+i), types.HiddenUserServer),
			PN:  types.NewJID(fmt.Sprint(4800+i), types.DefaultUserServer),
		})
	}
	mappings = append(mappings,
		store.LIDMapping{LID: types.NewJID("1", types.DefaultUserServer), PN: types.NewJID("2", types.DefaultUserServer)},
		mappings[0], // a repeat
		store.LIDMapping{LID: types.NewJID("99999", types.HiddenUserServer), PN: types.NewJID("4800", types.DefaultUserServer)},
	)
	require.NoError(t, s.PutManyLIDMappings(ctx, mappings), "the wrong kind is skipped")

	fresh := h.open(t, "acc", "sub", key)
	pnDev := types.JID{User: "4801", Device: 9, Server: types.DefaultUserServer}
	pns := []types.JID{
		types.NewJID("4800", types.DefaultUserServer), pnDev, types.NewJID("4801", types.DefaultUserServer),
		types.NewJID("4999999", types.DefaultUserServer), types.NewJID("70001", types.HiddenUserServer),
	}
	for i := range batch + 20 {
		pns = append(pns, types.NewJID(fmt.Sprint(4800+i), types.DefaultUserServer))
	}
	got, err = fresh.GetManyLIDsForPNs(ctx, pns)
	require.NoError(t, err)
	require.Equal(t, "99999", got[types.NewJID("4800", types.DefaultUserServer)].User, "the last mapping of a number wins")
	require.Equal(t, types.JID{User: "70001", Device: 9, Server: types.HiddenUserServer}, got[pnDev])
	require.Equal(t, types.NewJID("70001", types.HiddenUserServer), got[types.NewJID("4801", types.DefaultUserServer)])
	require.NotContains(t, got, types.NewJID("4999999", types.DefaultUserServer))
	require.NotContains(t, got, types.NewJID("70001", types.HiddenUserServer))
	require.Len(t, got, batch+20+1)
	// Now from the cache.
	again, err := fresh.GetManyLIDsForPNs(ctx, pns[:3])
	require.NoError(t, err)
	require.Len(t, again, 3)
	lid, err := fresh.GetPNForLID(ctx, types.NewJID("70000", types.HiddenUserServer))
	require.NoError(t, err)
	require.True(t, lid.IsEmpty(), "the LID that lost its number")
}

func testEventBuffer(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	clock := time.UnixMilli(1_800_000_000_000)
	s.now = func() time.Time { return clock }
	hash1, hash2 := [32]byte(bytesOf(32, 1)), [32]byte(bytesOf(32, 2))

	got, err := s.GetBufferedEvent(ctx, hash1)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.ClearBufferedEventPlaintext(ctx, hash1), "nothing to clear")

	require.NoError(t, s.PutBufferedEvent(ctx, hash1, []byte("plain"), time.Unix(1000, 0)))
	require.ErrorIs(t, s.PutBufferedEvent(ctx, hash1, []byte("again"), time.Unix(1000, 0)), ErrExists)
	got, err = s.GetBufferedEvent(ctx, hash1)
	require.NoError(t, err)
	require.Equal(t, []byte("plain"), got.Plaintext)
	require.True(t, got.ServerTime.Equal(time.Unix(1000, 0)))
	require.True(t, got.InsertTime.Equal(clock))

	require.NoError(t, s.ClearBufferedEventPlaintext(ctx, hash1))
	got, err = s.GetBufferedEvent(ctx, hash1)
	require.NoError(t, err)
	require.NotNil(t, got, "still known as handled")
	require.Nil(t, got.Plaintext)
	require.True(t, got.InsertTime.Equal(clock))

	// An empty plaintext is not "handled".
	require.NoError(t, s.PutBufferedEvent(ctx, hash2, []byte{}, time.Unix(1000, 0)))
	got, err = s.GetBufferedEvent(ctx, hash2)
	require.NoError(t, err)
	require.NotNil(t, got.Plaintext)
	require.Empty(t, got.Plaintext)

	clock = clock.Add(14*24*time.Hour - time.Millisecond)
	require.NoError(t, s.DeleteOldBufferedHashes(ctx))
	got, err = s.GetBufferedEvent(ctx, hash1)
	require.NoError(t, err)
	require.NotNil(t, got, "not 14 days yet")
	clock = clock.Add(2 * time.Millisecond)
	require.NoError(t, s.DeleteOldBufferedHashes(ctx))
	got, err = s.GetBufferedEvent(ctx, hash1)
	require.NoError(t, err)
	require.Nil(t, got)
}

func testOutgoingEvents(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	clock := time.UnixMilli(1_800_000_000_000)
	s.now = func() time.Time { return clock }
	pn := types.NewJID("4811", types.DefaultUserServer)
	lid := types.NewJID("555", types.HiddenUserServer)

	_, _, err := s.GetOutgoingEvent(ctx, pn, lid, "M1")
	require.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, s.AddOutgoingEvent(ctx, lid, "M1", "wa", []byte("one")))
	format, plain, err := s.GetOutgoingEvent(ctx, pn, lid, "M1")
	require.NoError(t, err)
	require.Equal(t, "wa", format)
	require.Equal(t, []byte("one"), plain)
	_, _, err = s.GetOutgoingEvent(ctx, pn, types.EmptyJID, "M1")
	require.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, s.AddOutgoingEvent(ctx, pn, "M1", "fb", []byte("two")))
	format, plain, err = s.GetOutgoingEvent(ctx, pn, lid, "M1")
	require.NoError(t, err)
	require.Equal(t, "fb", format, "the chat asked for first")
	require.Equal(t, []byte("two"), plain)
	require.NoError(t, s.AddOutgoingEvent(ctx, pn, "M1", "wa", []byte("three")))
	_, plain, err = s.GetOutgoingEvent(ctx, pn, types.EmptyJID, "M1")
	require.NoError(t, err)
	require.Equal(t, []byte("three"), plain, "overwritten")

	clock = clock.Add(7*24*time.Hour + time.Millisecond)
	require.NoError(t, s.AddOutgoingEvent(ctx, pn, "M2", "wa", []byte("new")))
	require.NoError(t, s.DeleteOldOutgoingEvents(ctx))
	_, _, err = s.GetOutgoingEvent(ctx, pn, lid, "M1")
	require.ErrorIs(t, err, ErrNotFound)
	_, plain, err = s.GetOutgoingEvent(ctx, pn, lid, "M2")
	require.NoError(t, err)
	require.Equal(t, []byte("new"), plain)
}

func testDecryptionTxn(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())

	// One at a time, and the writes inside land in order.
	var mu sync.Mutex
	inside, most := 0, 0
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			assert.NoError(t, s.DoDecryptionTxn(ctx, func(ctx context.Context) error {
				mu.Lock()
				inside++
				most = max(most, inside)
				mu.Unlock()
				addr := fmt.Sprintf("48%d:0", i)
				if err := s.PutSession(ctx, addr, []byte("first")); err != nil {
					return err
				}
				if err := s.PutSession(ctx, addr, []byte("second")); err != nil {
					return err
				}
				time.Sleep(time.Millisecond)
				mu.Lock()
				inside--
				mu.Unlock()
				return nil
			}))
		})
	}
	wg.Wait()
	require.Equal(t, 1, most)
	for i := range 8 {
		got, err := s.GetSession(ctx, fmt.Sprintf("48%d:0", i))
		require.NoError(t, err)
		require.Equal(t, []byte("second"), got)
	}

	// The function's error comes back; a nested call does not wait for itself.
	boom := errors.New("boom")
	require.ErrorIs(t, s.DoDecryptionTxn(ctx, func(context.Context) error { return boom }), boom)
	require.NoError(t, s.DoDecryptionTxn(ctx, func(ctx context.Context) error {
		return s.DoDecryptionTxn(ctx, func(context.Context) error { return nil })
	}))

	// Waiting for the lock ends with the context.
	held := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error)
	go func() {
		done <- s.DoDecryptionTxn(ctx, func(context.Context) error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	ran := false
	err := s.DoDecryptionTxn(short, func(context.Context) error { ran = true; return nil })
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, ran)
	close(release)
	require.NoError(t, <-done)
	// Another store's lock is its own.
	require.NoError(t, h.open(t, "acc", "other", newKey()).DoDecryptionTxn(ctx, func(context.Context) error { return nil }))
}

func testWipe(t *testing.T, h harness) {
	ctx := context.Background()
	key := newKey()
	a := h.open(t, "acc", "a", key)
	b := h.open(t, "acc", "b", newKey())
	other := h.open(t, "acc2", "a", newKey())
	populate(t, a)
	populate(t, b)
	populate(t, other)
	before := docsByPerson(t, a)
	for _, c := range Collections() {
		require.Positive(t, before["acc/a"][c], "populate writes %s", c)
	}

	require.NoError(t, a.WipeAll(ctx))
	after := docsByPerson(t, a)
	require.Empty(t, after["acc/a"], "nothing of the person in any collection")
	require.Equal(t, before["acc/b"], after["acc/b"])
	require.Equal(t, before["acc2/a"], after["acc2/a"])

	// The caches went too.
	d, err := a.GetDevice(ctx)
	require.NoError(t, err)
	require.Nil(t, d)
	info, err := a.GetContact(ctx, markerPN)
	require.NoError(t, err)
	require.False(t, info.Found)
	lid, err := a.GetLIDForPN(ctx, markerPN)
	require.NoError(t, err)
	require.True(t, lid.IsEmpty())
	got, err := b.GetSession(ctx, markerAddress)
	require.NoError(t, err)
	require.Equal(t, []byte(markerText), got)

	// The store is usable again.
	populate(t, a)
	require.NoError(t, a.WipeAll(ctx))
	require.NoError(t, a.WipeAll(ctx), "a wipe of nothing")
}

// records answers the person's records of a collection.
func records(t *testing.T, s *Store, coll string) []record {
	t.Helper()
	rs, err := s.be.find(context.Background(), coll, query{})
	require.NoError(t, err)
	return rs
}

func rewrite(t *testing.T, s *Store, coll string, rs []record) {
	t.Helper()
	ops := make([]op, len(rs))
	for i, r := range rs {
		ops[i] = putOp(r)
	}
	require.NoError(t, s.be.write(context.Background(), coll, ops))
}

func testTamper(t *testing.T, h harness) {
	ctx := context.Background()
	for i, coll := range Collections() {
		for _, how := range []struct {
			name   string
			change func(v []byte) []byte
		}{
			{"flip", func(v []byte) []byte { v[len(v)/2] ^= 0x01; return v }},
			{"tag", func(v []byte) []byte { v[len(v)-1] ^= 0x80; return v }},
			{"version", func(v []byte) []byte { v[0] = 9; return v }},
			{"truncate", func(v []byte) []byte { return v[:10] }},
			{"empty", func([]byte) []byte { return nil }},
		} {
			key := newKey()
			sub := fmt.Sprintf("tamper-%d-%s", i, how.name)
			s := h.open(t, "acc", sub, key)
			populate(t, s)
			rs := records(t, s, coll)
			require.NotEmpty(t, rs, coll)
			for j := range rs {
				rs[j].V = how.change(rs[j].V)
			}
			rewrite(t, s, coll, rs)
			err := readers[coll](ctx, h.open(t, "acc", sub, key))
			require.ErrorIs(t, err, ErrOpen, "%s %s", coll, how.name)
			require.NotContains(t, err.Error(), markerPhone)
		}
	}
}

func testIsolation(t *testing.T, h harness) {
	ctx := context.Background()
	keyA := newKey()
	a := h.open(t, "acc", "a", keyA)
	populate(t, a)

	// Another person sees nothing of A.
	b := h.open(t, "acc", "b", newKey())
	d, err := b.GetDevice(ctx)
	require.NoError(t, err)
	require.Nil(t, d)
	contacts, err := b.GetAllContacts(ctx)
	require.NoError(t, err)
	require.Empty(t, contacts)

	// A's records with another key: nothing opens, nothing is mistaken for a value.
	wrong := h.open(t, "acc", "a", newKey())
	_, err = wrong.GetDevice(ctx)
	require.ErrorIs(t, err, ErrOpen)
	_, err = wrong.GetAllContacts(ctx)
	require.ErrorIs(t, err, ErrOpen)
	require.ErrorIs(t, wrong.FillLIDCache(ctx), ErrOpen)
	_, err = wrong.GetNCTSalt(ctx)
	require.ErrorIs(t, err, ErrOpen)
	sess, err := wrong.GetSession(ctx, markerAddress)
	require.NoError(t, err)
	require.Nil(t, sess, "another key's lookups find nothing")

	// A's records copied to B (even with A's key): the person is part of the associated data.
	sameKey := h.open(t, "acc", "b2", keyA)
	for _, coll := range Collections() {
		var moved []record
		for _, r := range records(t, a, coll) {
			r.ID = sameKey.prefix + lookupOf(a.prefix, r.ID)
			r.Acc, r.Sub = sameKey.acc, sameKey.sub
			moved = append(moved, r)
		}
		rewrite(t, sameKey, coll, moved)
		require.ErrorIs(t, readers[coll](ctx, h.open(t, "acc", "b2", keyA)), ErrOpen, coll)
	}

	// Within A: a value moved to another record, or to another collection, does not open.
	require.NoError(t, a.PutSession(ctx, "4899:0", []byte("other session")))
	victim := a.rid(a.seal.id(collSessions, markerAddress))
	var src record
	for _, r := range records(t, a, collSessions) {
		if r.ID != victim {
			src = r
		}
	}
	for _, r := range records(t, a, collSessions) {
		if r.ID == victim {
			r.V = src.V
			rewrite(t, a, collSessions, []record{r})
		}
	}
	_, err = a.GetSession(ctx, markerAddress)
	require.ErrorIs(t, err, ErrOpen)

	identity := records(t, a, collIdentities)[0]
	fake := record{ID: a.rid(a.seal.id(collSessions, markerAddress)), Acc: a.acc, Sub: a.sub, V: identity.V}
	rewrite(t, a, collSessions, []record{fake})
	_, err = a.GetSession(ctx, markerAddress)
	require.ErrorIs(t, err, ErrOpen, "an identity is not a session, even for the same address")

	// A record whose plain acc/sub do not match the store never opens.
	r := records(t, a, collNCTSalt)[0]
	require.ErrorIs(t, a.openRecord(collNCTSalt, record{ID: r.ID, Acc: "x", Sub: a.sub, V: r.V}, &nctSaltPayload{}), ErrOpen)
	require.ErrorIs(t, a.openRecord(collNCTSalt, record{ID: "elsewhere/" + r.ID, Acc: a.acc, Sub: a.sub, V: r.V},
		&nctSaltPayload{}), ErrOpen)
}

func testMarkers(t *testing.T, h harness) {
	ctx := context.Background()
	a := h.open(t, "acc-plain", "sub-plain", newKey())
	d := populate(t, a)
	populate(t, h.open(t, "acc-plain", "sub-2", newKey()))

	raw, err := a.be.raw(ctx)
	require.NoError(t, err)
	var all []byte
	for coll, docs := range raw {
		require.NotEmpty(t, docs, coll)
		for _, doc := range docs {
			all = append(all, doc...)
		}
	}
	require.Contains(t, string(all), "acc-plain", "the dump holds the documents")

	secrets := map[string][]byte{
		"phone":         []byte(markerPhone),
		"lid":           []byte(markerLID),
		"name":          []byte(markerName),
		"group":         []byte(markerGroup),
		"text":          []byte(markerText),
		"message id":    []byte(markerMsgID),
		"noise key":     d.NoiseKey.Priv[:],
		"identity key":  d.IdentityKey.Priv[:],
		"signed prekey": d.SignedPreKey.Priv[:],
		"adv secret":    d.AdvSecretKey,
		"identity":      bytesOf(32, 9),
		"value mac":     bytesOf(32, 6),
		"lt hash":       bytesOf(128, 4),
	}
	prekeys, err := a.GetOrGenPreKeys(ctx, 3)
	require.NoError(t, err)
	for _, k := range prekeys {
		secrets[fmt.Sprint("prekey ", k.KeyID)] = k.Priv[:]
	}
	for what, m := range secrets {
		require.False(t, bytes.Contains(all, m), "%s in clear", what)
		require.False(t, bytes.Contains(all, []byte(hex.EncodeToString(m))), "%s in hex", what)
	}
}

func testConcurrent(t *testing.T, h harness) {
	ctx := context.Background()
	s := h.open(t, "acc", "sub", newKey())
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			addr := fmt.Sprintf("48%d:0", i%4)
			pn := types.NewJID(fmt.Sprint(4800+i%4), types.DefaultUserServer)
			lid := types.NewJID(fmt.Sprint(7700+i%4), types.HiddenUserServer)
			for j := range 10 {
				assert.NoError(t, s.PutSession(ctx, addr, []byte{byte(j)}))
				_, err := s.GetSession(ctx, addr)
				assert.NoError(t, err)
				_, _, err = s.PutPushName(ctx, pn, fmt.Sprint("name", j))
				assert.NoError(t, err)
				assert.NoError(t, s.PutLIDMapping(ctx, lid, pn))
				_, err = s.GetLIDForPN(ctx, pn)
				assert.NoError(t, err)
				assert.NoError(t, s.PutPinned(ctx, pn, j%2 == 0))
				_, err = s.GetOrGenPreKeys(ctx, 2)
				assert.NoError(t, err)
			}
		})
	}
	wg.Wait()
	keys, err := s.GetOrGenPreKeys(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, []uint32{1, 2}, preKeyIDs(keys), "no id handed out twice")
}

// testBackendErrors checks that a database error reaches the caller of every method instead of a silent default.
func testBackendErrors(t *testing.T, h harness) {
	ctx, cancel := context.WithCancel(context.Background())
	key := newKey()
	populate(t, h.open(t, "acc", "sub", key))
	s := h.open(t, "acc", "sub", key) // nothing cached
	cancel()
	for coll, read := range readers {
		require.Error(t, read(ctx, s), coll)
	}
	pn, lid := types.NewJID("4877", types.DefaultUserServer), types.NewJID("777", types.HiddenUserServer)
	d := pairedDevice(s, markerPhone)
	k := [32]byte{}
	macs := []store.AppStateMutationMAC{{IndexMAC: bytesOf(32, 1), ValueMAC: bytesOf(32, 1)}}
	for name, call := range map[string]func() error{
		"PutDevice":           func() error { return s.PutDevice(ctx, d) },
		"DeleteDevice":        func() error { return s.DeleteDevice(ctx, d) },
		"WipeAll":             func() error { return s.WipeAll(ctx) },
		"PutIdentity":         func() error { return s.PutIdentity(ctx, "1:0", k) },
		"DeleteAllIdentities": func() error { return s.DeleteAllIdentities(ctx, "1") },
		"DeleteIdentity":      func() error { return s.DeleteIdentity(ctx, "1:0") },
		"HasSession":          func() error { _, err := s.HasSession(ctx, "1:0"); return err },
		"GetManySessions":     func() error { _, err := s.GetManySessions(ctx, []string{"1:0"}); return err },
		"PutSession":          func() error { return s.PutSession(ctx, "1:0", nil) },
		"DeleteAllSessions":   func() error { return s.DeleteAllSessions(ctx, "1") },
		"DeleteSession":       func() error { return s.DeleteSession(ctx, "1:0") },
		"MigratePNToLID":      func() error { return s.MigratePNToLID(ctx, pn, lid) },
		"GetOrGenPreKeys":     func() error { _, err := s.GetOrGenPreKeys(ctx, 5); return err },
		"GenOnePreKey":        func() error { _, err := s.GenOnePreKey(ctx); return err },
		"RemovePreKey":        func() error { return s.RemovePreKey(ctx, 1) },
		"MarkPreKeys":         func() error { return s.MarkPreKeysAsUploaded(ctx, 1) },
		"UploadedPreKeyCount": func() error { _, err := s.UploadedPreKeyCount(ctx); return err },
		"PutSenderKey":        func() error { return s.PutSenderKey(ctx, "g", "1:0", nil) },
		"PutAppStateSyncKey": func() error {
			return s.PutAppStateSyncKey(ctx, []byte("k"), store.AppStateSyncKey{Timestamp: 99})
		},
		"GetLatestAppStateSyncKeyID": func() error { _, err := s.GetLatestAppStateSyncKeyID(ctx); return err },
		"GetAllAppStateSyncKeys":     func() error { _, err := s.GetAllAppStateSyncKeys(ctx); return err },
		"PutAppStateVersion":         func() error { return s.PutAppStateVersion(ctx, "x", 1, [128]byte{}) },
		"DeleteAppStateVersion":      func() error { return s.DeleteAppStateVersion(ctx, "x") },
		"PutAppStateMutationMACs":    func() error { return s.PutAppStateMutationMACs(ctx, "x", 1, macs) },
		"DeleteAppStateMutationMACs": func() error {
			return s.DeleteAppStateMutationMACs(ctx, "x", [][]byte{bytesOf(32, 1)})
		},
		"PutPushName":     func() error { _, _, err := s.PutPushName(ctx, pn, "x"); return err },
		"PutBusinessName": func() error { _, _, err := s.PutBusinessName(ctx, pn, "x"); return err },
		"PutContactName":  func() error { return s.PutContactName(ctx, pn, "x", "y") },
		"GetContact":      func() error { _, err := s.GetContact(ctx, pn); return err },
		"PutAllContactNames": func() error {
			return s.PutAllContactNames(ctx, []store.ContactEntry{{JID: pn, FirstName: "x"}})
		},
		"PutManyRedactedPhones": func() error {
			return s.PutManyRedactedPhones(ctx, []store.RedactedPhoneEntry{{JID: pn, RedactedPhone: "x"}})
		},
		"PutMutedUntil":       func() error { return s.PutMutedUntil(ctx, pn, time.Now()) },
		"PutArchived":         func() error { return s.PutArchived(ctx, pn, true) },
		"GetWASARootSecretID": func() error { _, err := s.GetWASARootSecretID(ctx, pn); return err },
		"PutMessageSecrets": func() error {
			return s.PutMessageSecrets(ctx, []store.MessageSecretInsert{{Chat: pn, Sender: pn, ID: "1", Secret: []byte("s")}})
		},
		"PutMessageSecret": func() error { return s.PutMessageSecret(ctx, pn, pn, "1", []byte("s")) },
		"PutPrivacyTokens": func() error {
			return s.PutPrivacyTokens(ctx, store.PrivacyToken{User: pn, Timestamp: time.Now()})
		},
		"DeleteExpiredPrivacyTokens": func() error { _, err := s.DeleteExpiredPrivacyTokens(ctx, time.Now()); return err },
		"PutNCTSalt":                 func() error { return s.PutNCTSalt(ctx, []byte("s")) },
		"DeleteNCTSalt":              func() error { return s.DeleteNCTSalt(ctx) },
		"PutLIDMapping":              func() error { return s.PutLIDMapping(ctx, lid, pn) },
		"GetLIDForPN":                func() error { _, err := s.GetLIDForPN(ctx, pn); return err },
		"GetManyLIDsForPNs": func() error {
			_, err := s.GetManyLIDsForPNs(ctx, []types.JID{pn})
			return err
		},
		"FillLIDCache":                func() error { return s.FillLIDCache(ctx) },
		"PutBufferedEvent":            func() error { return s.PutBufferedEvent(ctx, [32]byte{1}, nil, time.Now()) },
		"ClearBufferedEventPlaintext": func() error { return s.ClearBufferedEventPlaintext(ctx, [32]byte{1}) },
		"DeleteOldBufferedHashes":     func() error { return s.DeleteOldBufferedHashes(ctx) },
		"AddOutgoingEvent":            func() error { return s.AddOutgoingEvent(ctx, pn, "1", "wa", nil) },
		"DeleteOldOutgoingEvents":     func() error { return s.DeleteOldOutgoingEvents(ctx) },
	} {
		require.Error(t, call(), name)
	}

	// A failed LID write empties the cache: it never answers what is not stored.
	require.NoError(t, s.FillLIDCache(context.Background()))
	require.Error(t, s.PutLIDMapping(ctx, lid, pn))
	got, err := s.GetLIDForPN(context.Background(), pn)
	require.NoError(t, err)
	require.True(t, got.IsEmpty())
	got, err = s.GetPNForLID(context.Background(), markerLIDJID)
	require.NoError(t, err)
	require.Equal(t, markerPN, got, "read again from the database")
}
