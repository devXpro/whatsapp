// Package mongodb is docdb.DB on MongoDB. Only the main process links it.
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/devXpro/whatsapp/internal/docdb"
)

// DB is a Mongo database.
type DB struct{ db *mongo.Database }

var _ docdb.DB = DB{}

// New wraps db.
func New(db *mongo.Database) DB { return DB{db: db} }

// FindOne implements docdb.DB.
func (d DB) FindOne(ctx context.Context, coll string, filter bson.D) (bson.Raw, error) {
	raw, err := d.db.Collection(coll).FindOne(ctx, filter).Raw()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	return raw, err
}

// sizeBatch is how many sizes are asked for at once: the database reads that many documents to answer.
const sizeBatch = 100

// errFull ends a reading once the page is full.
var errFull = errors.New("mongodb: the page is full")

// filling is how far a page is filled.
type filling struct{ n, size int }

// add answers errFull when a document of size bytes does not fit any more.
func (f *filling) add(size int) error {
	if f.n == docdb.MaxPage || (f.n > 0 && f.size+size > docdb.MaxPageDocs) {
		return errFull
	}
	f.n++
	f.size += size
	return nil
}

// Page implements docdb.DB. The driver holds a whole batch of up to 16 MiB, whatever the page may take of it, so the
// sizes are read first, and then the documents that fit. (Who changes their documents in between gets at most that one
// batch.)
func (d DB) Page(ctx context.Context, coll string, filter, order bson.D, limit int, fn func(bson.Raw) error) (bool, error) {
	limit = docdb.PageLimit(limit)
	if limit > 1 {
		var sizes filling
		err := d.find(ctx, coll, filter, options.Find().SetSort(order).SetLimit(int64(limit)).SetBatchSize(sizeBatch).
			SetProjection(bson.D{{Key: "_id", Value: 0}, {Key: "s", Value: bson.D{{Key: "$bsonSize", Value: "$$ROOT"}}}}),
			func(raw bson.Raw) error { return sizes.add(int(raw.Lookup("s").AsInt64())) })
		switch {
		case errors.Is(err, errFull):
			_, err = d.fill(ctx, coll, filter, order, sizes.n, fn)
			return err == nil, err
		case err != nil || sizes.n == 0:
			return false, err
		}
		// All of them fit. The limit stays as it is: with a document that came just now it would cut off the last one.
	}
	return d.fill(ctx, coll, filter, order, limit, fn)
}

// fill calls fn with the documents until the page is full, and tells whether it is.
func (d DB) fill(ctx context.Context, coll string, filter, order bson.D, limit int, fn func(bson.Raw) error) (bool, error) {
	var page filling
	err := d.find(ctx, coll, filter, options.Find().SetSort(order).SetLimit(int64(limit)), func(raw bson.Raw) error {
		if err := page.add(len(raw)); err != nil {
			return err
		}
		return fn(raw)
	})
	if errors.Is(err, errFull) {
		return true, nil
	}
	return false, err
}

func (d DB) find(ctx context.Context, coll string, filter bson.D, opts *options.FindOptionsBuilder,
	fn func(bson.Raw) error) error {
	cur, err := d.db.Collection(coll).Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	for cur.Next(ctx) {
		if err := fn(cur.Current); err != nil {
			return err
		}
	}
	return cur.Err()
}

// Count implements docdb.DB.
func (d DB) Count(ctx context.Context, coll string, filter bson.D) (int64, error) {
	return d.db.Collection(coll).CountDocuments(ctx, filter)
}

// Insert implements docdb.DB.
func (d DB) Insert(ctx context.Context, coll string, doc any) (bool, error) {
	_, err := d.db.Collection(coll).InsertOne(ctx, doc)
	if mongo.IsDuplicateKeyError(err) {
		return false, nil
	}
	return err == nil, err
}

// Write implements docdb.DB in one ordered bulk write.
func (d DB) Write(ctx context.Context, coll string, ws []docdb.Write) error {
	if len(ws) == 0 {
		return nil
	}
	models := make([]mongo.WriteModel, len(ws))
	for i, w := range ws {
		switch w.Kind {
		case docdb.Replace:
			models[i] = mongo.NewReplaceOneModel().SetFilter(w.Filter).SetReplacement(w.Doc).SetUpsert(true)
		case docdb.SetOnInsert:
			models[i] = mongo.NewUpdateOneModel().SetFilter(w.Filter).SetUpsert(true).
				SetUpdate(bson.D{{Key: "$setOnInsert", Value: w.Doc}})
		case docdb.DeleteOne:
			models[i] = mongo.NewDeleteOneModel().SetFilter(w.Filter)
		case docdb.DeleteMany:
			models[i] = mongo.NewDeleteManyModel().SetFilter(w.Filter)
		case docdb.UpdateFields:
			models[i] = mongo.NewUpdateManyModel().SetFilter(w.Filter).SetUpdate(bson.D{{Key: "$set", Value: w.Doc}})
		case docdb.UpdateComputed:
			models[i] = mongo.NewUpdateManyModel().SetFilter(w.Filter).SetUpdate(mongo.Pipeline{{{Key: "$set", Value: w.Doc}}})
		default:
			return errors.New("mongodb: an unknown write")
		}
	}
	_, err := d.db.Collection(coll).BulkWrite(ctx, models, options.BulkWrite().SetOrdered(true))
	return err
}

// Delete implements docdb.DB.
func (d DB) Delete(ctx context.Context, coll string, filter bson.D) (int64, error) {
	res, err := d.db.Collection(coll).DeleteMany(ctx, filter)
	if err != nil {
		return 0, err
	}
	return res.DeletedCount, nil
}

// Size implements docdb.DB.
func (d DB) Size(ctx context.Context, coll string, filter bson.D) (int64, error) {
	cur, err := d.db.Collection(coll).Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: filter}},
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "n", Value: bson.D{{Key: "$sum",
			Value: bson.D{{Key: "$max", Value: bson.A{docdb.MinCost, bson.D{{Key: "$bsonSize", Value: "$$ROOT"}}}}}}}}}}},
	})
	if err != nil {
		return 0, err
	}
	var sums []struct {
		N int64 `bson:"n"`
	}
	if err := cur.All(ctx, &sums); err != nil || len(sums) == 0 {
		return 0, err
	}
	return sums[0].N, nil
}

// CreateIndexes implements docdb.DB.
func (d DB) CreateIndexes(ctx context.Context, coll string, idx []docdb.Index) error {
	models := make([]mongo.IndexModel, len(idx))
	for i, x := range idx {
		models[i] = mongo.IndexModel{Keys: x.Keys}
		if x.Expire {
			models[i].Options = options.Index().SetExpireAfterSeconds(0)
		}
	}
	_, err := d.db.Collection(coll).Indexes().CreateMany(ctx, models)
	return err
}
