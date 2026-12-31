package vault

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// PeopleCollection is the collection of the people's wrapped data keys.
const PeopleCollection = "wa_people"

// Person names a person of a family: the hub's account id and person id.
type Person struct {
	Account string
	Person  string
}

// Keys keeps every person's data key wrapped by the KEK, one record per person in PeopleCollection. Only the main
// process uses it; a worker gets its person's unwrapped key over its socket.
type Keys struct {
	kek []byte
	c   *mongo.Collection
}

// keyRecord is a person's document. The id is "<account>/<person>"; account and person are kept apart too, for
// the account's queries.
type keyRecord struct {
	ID      string    `bson:"_id"`
	Account string    `bson:"acc"`
	Person  string    `bson:"sub"`
	Key     []byte    `bson:"key"`
	Created time.Time `bson:"created"`
}

func keyID(account, person string) string { return account + "/" + person }

// NewKeys returns the key store in db and makes sure its index exists. kek is kept (no copy).
func NewKeys(ctx context.Context, db *mongo.Database, kek []byte) (*Keys, error) {
	if len(kek) != KeySize {
		return nil, errors.New("vault: the KEK is 32 bytes")
	}
	k := &Keys{kek: kek, c: db.Collection(PeopleCollection)}
	if _, err := k.c.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "acc", Value: 1}}}); err != nil {
		return nil, fmt.Errorf("vault: creating the index: %w", err)
	}
	return k, nil
}

// DataKey answers the person's unwrapped data key, creating and storing a new one when the person has none. Two
// concurrent first calls agree on one key. The caller owns the answer and should Zero it when done.
func (k *Keys) DataKey(ctx context.Context, account, person string) ([]byte, error) {
	if account == "" || person == "" {
		return nil, errors.New("vault: a person needs an account and a person id")
	}
	if dk, err := k.read(ctx, account, person); err == nil || !errors.Is(err, mongo.ErrNoDocuments) {
		return dk, err
	}
	dk := NewDataKey()
	wrapped, err := Wrap(k.kek, dk, account, person)
	if err != nil {
		Zero(dk)
		return nil, err
	}
	_, err = k.c.InsertOne(ctx, keyRecord{ID: keyID(account, person), Account: account, Person: person,
		Key: wrapped, Created: time.Now().UTC()})
	if err == nil {
		return dk, nil
	}
	Zero(dk)
	if mongo.IsDuplicateKeyError(err) {
		return k.read(ctx, account, person) // another caller stored one first
	}
	return nil, fmt.Errorf("vault: storing a data key: %w", err)
}

// read answers the stored key, mongo.ErrNoDocuments when there is none.
func (k *Keys) read(ctx context.Context, account, person string) ([]byte, error) {
	raw, err := k.c.FindOne(ctx, bson.M{"_id": keyID(account, person)}).Raw()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("vault: reading a data key: %w", err)
	}
	// Validated first: mongo-driver v2.10.1 can loop forever unmarshalling malformed BSON (A1's fuzzing).
	var r keyRecord
	if raw.Validate() != nil || bson.Unmarshal(raw, &r) != nil {
		return nil, ErrOpen
	}
	// The id, not only the AAD, must name the person: a record moved under another id must not open.
	if r.Account != account || r.Person != person {
		return nil, ErrOpen
	}
	dk, err := Unwrap(k.kek, r.Key, account, person)
	Zero(r.Key)
	return dk, err
}

// Has tells whether the person has a stored key, without making one.
func (k *Keys) Has(ctx context.Context, account, person string) (bool, error) {
	n, err := k.c.CountDocuments(ctx, bson.M{"_id": keyID(account, person), "acc": account, "sub": person},
		options.Count().SetLimit(1))
	if err != nil {
		return false, fmt.Errorf("vault: looking up a data key: %w", err)
	}
	return n > 0, nil
}

// People lists every person with a stored key, by account then person.
func (k *Keys) People(ctx context.Context) ([]Person, error) {
	cur, err := k.c.Find(ctx, bson.M{}, options.Find().SetProjection(bson.M{"acc": 1, "sub": 1}).
		SetSort(bson.D{{Key: "acc", Value: 1}, {Key: "sub", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("vault: listing people: %w", err)
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	var out []Person
	for cur.Next(ctx) {
		var r keyRecord
		if cur.Current.Validate() != nil || bson.Unmarshal(cur.Current, &r) != nil {
			continue // not a record this store wrote
		}
		if r.Account == "" || r.Person == "" || r.ID != keyID(r.Account, r.Person) {
			continue // not a record this store wrote
		}
		out = append(out, Person{Account: r.Account, Person: r.Person})
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("vault: listing people: %w", err)
	}
	if out == nil {
		out = []Person{}
	}
	return out, nil
}

// Delete drops the person's key; deleting a person with none is no error.
func (k *Keys) Delete(ctx context.Context, account, person string) error {
	if _, err := k.c.DeleteOne(ctx, bson.M{"_id": keyID(account, person)}); err != nil {
		return fmt.Errorf("vault: deleting a data key: %w", err)
	}
	return nil
}
