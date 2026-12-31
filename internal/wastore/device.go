package wastore

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"

	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Errors of the device container.
var (
	// ErrDeviceIDMustBeSet is returned by PutDevice and DeleteDevice for a device whose JID is not known yet.
	ErrDeviceIDMustBeSet = errors.New("wastore: the device JID must be known before it is stored")
	// ErrOtherDevice is returned by PutDevice when the person already has another device stored: delete it first.
	ErrOtherDevice = errors.New("wastore: the person has another device stored")
	// ErrInvalidLength is returned when a device holds a key or signature of an illegal length.
	ErrInvalidLength = errors.New("wastore: a key or signature has an illegal length")
)

// deviceLookup is the lookup of the person's one device record.
const deviceLookup = "device"

type devicePayload struct {
	JID                string `bson:"jid"`
	LID                string `bson:"lid"`
	RegistrationID     int64  `bson:"reg"`
	NoiseKey           []byte `bson:"noise"`
	IdentityKey        []byte `bson:"ident"`
	SignedPreKey       []byte `bson:"spk"`
	SignedPreKeyID     int64  `bson:"spk_id"`
	SignedPreKeySig    []byte `bson:"spk_sig"`
	AdvKey             []byte `bson:"adv_key"`
	AdvDetails         []byte `bson:"adv_details"`
	AdvAccountSig      []byte `bson:"adv_account_sig"`
	AdvAccountSigKey   []byte `bson:"adv_account_sig_key"`
	AdvDeviceSig       []byte `bson:"adv_device_sig"`
	Platform           string `bson:"platform"`
	BusinessName       string `bson:"business_name"`
	PushName           string `bson:"push_name"`
	FacebookUUID       []byte `bson:"fb_uuid"`
	LIDMigrationTS     int64  `bson:"lid_migration_ts"`
	CompanionMetaNonce string `bson:"companion_meta_nonce"`
}

// NewDevice returns a new device with fresh keys, as sqlstore's Container.NewDevice. Nothing is stored before the
// device is saved (whatsmeow saves it when pairing succeeds).
func (s *Store) NewDevice() *store.Device {
	var reg [4]byte
	_, _ = rand.Read(reg[:]) // crypto/rand.Read never fails
	adv := make([]byte, 32)
	_, _ = rand.Read(adv)
	device := &store.Device{
		Log:       waLog.Noop,
		Container: s,

		NoiseKey:       keys.NewKeyPair(),
		IdentityKey:    keys.NewKeyPair(),
		RegistrationID: binary.BigEndian.Uint32(reg[:]),
		AdvSecretKey:   adv,
	}
	device.SignedPreKey = device.IdentityKey.CreateSignedPreKey(1)
	return device
}

// GetDevice answers the person's stored device with every store attached, or nil when there is none.
func (s *Store) GetDevice(ctx context.Context) (*store.Device, error) {
	var p devicePayload
	ok, err := s.load(ctx, collDevice, deviceLookup, &p)
	if err != nil || !ok {
		return nil, err
	}
	device, err := p.device()
	if err != nil {
		return nil, err
	}
	s.initializeDevice(device)
	return device, nil
}

func (p *devicePayload) device() (*store.Device, error) {
	if len(p.NoiseKey) != 32 || len(p.IdentityKey) != 32 || len(p.SignedPreKey) != 32 || len(p.SignedPreKeySig) != 64 {
		return nil, ErrInvalidLength
	}
	if p.RegistrationID < 0 || p.RegistrationID > 0xFFFFFFFF || p.SignedPreKeyID < 0 || p.SignedPreKeyID >= 1<<24 {
		return nil, ErrInvalidValue
	}
	id, err := jidOf(p.JID)
	if err != nil || id.IsEmpty() {
		return nil, ErrInvalidValue
	}
	lid, err := jidOf(p.LID)
	if err != nil {
		return nil, err
	}
	var fb uuid.UUID
	switch len(p.FacebookUUID) {
	case 0:
	case 16:
		fb = uuid.UUID(p.FacebookUUID)
	default:
		return nil, ErrInvalidValue
	}
	spk := &keys.PreKey{
		KeyPair:   *keys.NewKeyPairFromPrivateKey([32]byte(p.SignedPreKey)),
		KeyID:     uint32(p.SignedPreKeyID),
		Signature: (*[64]byte)(p.SignedPreKeySig),
	}
	return &store.Device{
		Log:            waLog.Noop,
		NoiseKey:       keys.NewKeyPairFromPrivateKey([32]byte(p.NoiseKey)),
		IdentityKey:    keys.NewKeyPairFromPrivateKey([32]byte(p.IdentityKey)),
		SignedPreKey:   spk,
		RegistrationID: uint32(p.RegistrationID),
		AdvSecretKey:   p.AdvKey,
		ID:             &id,
		LID:            lid,
		Account: &waAdv.ADVSignedDeviceIdentity{
			Details:             p.AdvDetails,
			AccountSignatureKey: p.AdvAccountSigKey,
			AccountSignature:    p.AdvAccountSig,
			DeviceSignature:     p.AdvDeviceSig,
		},
		Platform:              p.Platform,
		BusinessName:          p.BusinessName,
		PushName:              p.PushName,
		LIDMigrationTimestamp: p.LIDMigrationTS,
		CompanionMetaNonce:    p.CompanionMetaNonce,
		FacebookUUID:          fb,
	}, nil
}

func payloadOf(d *store.Device) (devicePayload, error) {
	if d.NoiseKey == nil || d.NoiseKey.Priv == nil || d.IdentityKey == nil || d.IdentityKey.Priv == nil ||
		d.SignedPreKey == nil || d.SignedPreKey.Priv == nil || d.SignedPreKey.Signature == nil || d.Account == nil {
		return devicePayload{}, ErrInvalidLength
	}
	// The checks of sqlstore's schema.
	if len(d.Account.AccountSignature) != 64 || len(d.Account.AccountSignatureKey) != 32 ||
		len(d.Account.DeviceSignature) != 64 || d.SignedPreKey.KeyID >= 1<<24 {
		return devicePayload{}, ErrInvalidLength
	}
	p := devicePayload{
		JID:                jidString(*d.ID),
		LID:                jidString(d.LID),
		RegistrationID:     int64(d.RegistrationID),
		NoiseKey:           d.NoiseKey.Priv[:],
		IdentityKey:        d.IdentityKey.Priv[:],
		SignedPreKey:       d.SignedPreKey.Priv[:],
		SignedPreKeyID:     int64(d.SignedPreKey.KeyID),
		SignedPreKeySig:    d.SignedPreKey.Signature[:],
		AdvKey:             d.AdvSecretKey,
		AdvDetails:         d.Account.Details,
		AdvAccountSig:      d.Account.AccountSignature,
		AdvAccountSigKey:   d.Account.AccountSignatureKey,
		AdvDeviceSig:       d.Account.DeviceSignature,
		Platform:           d.Platform,
		BusinessName:       d.BusinessName,
		PushName:           d.PushName,
		LIDMigrationTS:     d.LIDMigrationTimestamp,
		CompanionMetaNonce: d.CompanionMetaNonce,
	}
	if d.FacebookUUID != uuid.Nil {
		p.FacebookUUID = d.FacebookUUID[:]
	}
	return p, nil
}

// PutDevice stores the device (whatsmeow calls it through Device.Save). As sqlstore's upsert on the device JID, a
// device that is stored already keeps its keys, registration id, ADV identity and Facebook UUID, and takes the new
// LID, platform, business name, push name, LID migration timestamp and companion meta nonce. A device of another
// JID is refused with ErrOtherDevice: the person has one device, and a new pairing starts after DeleteDevice.
func (s *Store) PutDevice(ctx context.Context, device *store.Device) error {
	if device.ID == nil {
		return ErrDeviceIDMustBeSet
	}
	p, err := payloadOf(device)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var old devicePayload
	found, err := s.load(ctx, collDevice, deviceLookup, &old)
	if err != nil {
		return err
	}
	if found {
		if old.JID != p.JID {
			return ErrOtherDevice
		}
		old.LID, old.Platform, old.BusinessName, old.PushName = p.LID, p.Platform, p.BusinessName, p.PushName
		old.LIDMigrationTS, old.CompanionMetaNonce = p.LIDMigrationTS, p.CompanionMetaNonce
		p = old
	}
	if err := s.save(ctx, collDevice, deviceLookup, &p); err != nil {
		return err
	}
	if !device.Initialized {
		s.initializeDevice(device)
	}
	return nil
}

func (s *Store) initializeDevice(device *store.Device) {
	device.SetAllStores(s)
	device.LIDs = s
	device.Container = s
	device.Initialized = true
}

// DeleteDevice deletes the device (whatsmeow calls it through Device.Delete, on logout or when the phone unlinks
// it) and with it every record of the person, as sqlstore's cascade does, and also the privacy tokens and the LID
// map, which sqlstore keeps: nothing of an unlinked person stays.
func (s *Store) DeleteDevice(ctx context.Context, device *store.Device) error {
	if device.ID == nil {
		return ErrDeviceIDMustBeSet
	}
	return s.WipeAll(ctx)
}
