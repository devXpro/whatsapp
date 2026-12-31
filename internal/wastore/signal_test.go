package wastore

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/protocol"
	"go.mau.fi/libsignal/session"
	"go.mau.fi/libsignal/util/optional"
	"go.mau.fi/whatsmeow/store"
)

// testSignal runs a real Signal session between two people's devices, each on its own store, through whatsmeow's
// adapters (store/signal.go): a prekey message, the answer, and a message after the receiver's store is reopened.
func testSignal(t *testing.T, h harness) {
	ctx := context.Background()
	ser := store.SignalProtobufSerializer
	aliceStore := h.open(t, "acc", "alice", newKey())
	bobKey := newKey()
	bobStore := h.open(t, "acc", "bob", bobKey)
	alice, bob := pairedDevice(aliceStore, "4811"), pairedDevice(bobStore, "4822")
	require.NoError(t, alice.Save(ctx))
	require.NoError(t, bob.Save(ctx))
	aliceAddr, bobAddr := protocol.NewSignalAddress("4811", 7), protocol.NewSignalAddress("4822", 7)

	pre, err := bobStore.GetOrGenPreKeys(ctx, 1)
	require.NoError(t, err)
	bundle := prekey.NewBundle(bob.RegistrationID, 7, optional.NewOptionalUint32(pre[0].KeyID), bob.SignedPreKey.KeyID,
		ecc.NewDjbECPublicKey(*pre[0].Pub), ecc.NewDjbECPublicKey(*bob.SignedPreKey.Pub), *bob.SignedPreKey.Signature,
		identity.NewKey(ecc.NewDjbECPublicKey(*bob.IdentityKey.Pub)))

	toBob := session.NewBuilderFromSignal(alice, bobAddr, ser)
	require.NoError(t, toBob.ProcessBundle(ctx, bundle))
	aliceCipher := session.NewCipher(toBob, bobAddr)
	first, err := aliceCipher.Encrypt(ctx, []byte("hello bob"))
	require.NoError(t, err)
	require.Equal(t, uint32(protocol.PREKEY_TYPE), first.Type())

	bobCipher := session.NewCipher(session.NewBuilderFromSignal(bob, aliceAddr, ser), aliceAddr)
	preMsg, err := protocol.NewPreKeySignalMessageFromBytes(first.Serialize(), ser.PreKeySignalMessage, ser.SignalMessage)
	require.NoError(t, err)
	plain, err := bobCipher.DecryptMessage(ctx, preMsg)
	require.NoError(t, err)
	require.Equal(t, []byte("hello bob"), plain)
	used, err := bobStore.GetPreKey(ctx, pre[0].KeyID)
	require.NoError(t, err)
	require.Nil(t, used, "a one-time prekey goes once used")
	trusted, err := bobStore.IsTrustedIdentity(ctx, aliceAddr.String(), [32]byte{})
	require.NoError(t, err)
	require.False(t, trusted, "Alice's identity is stored")

	reply, err := bobCipher.Encrypt(ctx, []byte("hi alice"))
	require.NoError(t, err)
	require.Equal(t, uint32(protocol.WHISPER_TYPE), reply.Type())
	msg, err := protocol.NewSignalMessageFromBytes(reply.Serialize(), ser.SignalMessage)
	require.NoError(t, err)
	plain, err = aliceCipher.Decrypt(ctx, msg)
	require.NoError(t, err)
	require.Equal(t, []byte("hi alice"), plain)

	// Bob's store reopened (a worker restart): the session is there.
	next, err := aliceCipher.Encrypt(ctx, []byte("again"))
	require.NoError(t, err)
	bobAgain, err := h.open(t, "acc", "bob", bobKey).GetDevice(ctx)
	require.NoError(t, err)
	msg, err = protocol.NewSignalMessageFromBytes(next.Serialize(), ser.SignalMessage)
	require.NoError(t, err)
	plain, err = session.NewCipher(session.NewBuilderFromSignal(bobAgain, aliceAddr, ser), aliceAddr).Decrypt(ctx, msg)
	require.NoError(t, err)
	require.Equal(t, []byte("again"), plain)

	// whatsmeow's session cache batches through GetManySessions and PutManySessions.
	found, cached, err := bobAgain.WithCachedSessions(ctx, []string{aliceAddr.String(), "4899:0"})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{aliceAddr.String(): true, "4899:0": false}, found)
	require.NoError(t, bobAgain.PutCachedSessions(cached))
}
