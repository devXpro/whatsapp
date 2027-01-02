// Package docdb is what the database sides of internal/wastore and internal/msgstore share: the few calls they need of
// a document database, the scope of one person, and the reading of a worker's requests. It links no database client,
// because a worker links the two stores and must not have one; internal/docdb/mongodb is the client.
package docdb

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// DB is a document database. Filters, documents and orders are BSON; its errors may hold the driver's text, which
// never leaves the main process.
type DB interface {
	// FindOne answers the document filter selects, or nil when there is none.
	FindOne(ctx context.Context, coll string, filter bson.D) (bson.Raw, error)
	// Page calls fn with the first documents filter selects, in order, as many as one page holds and at most limit (0:
	// no other limit), and tells whether there are more. fn must not keep the document. No more than the page is in
	// memory at any time.
	Page(ctx context.Context, coll string, filter, order bson.D, limit int, fn func(bson.Raw) error) (more bool, err error)
	Count(ctx context.Context, coll string, filter bson.D) (int64, error)
	// Insert adds a document; false when its _id is taken.
	Insert(ctx context.Context, coll string, doc any) (bool, error)
	// Write runs the writes in order and stops at the first that fails.
	Write(ctx context.Context, coll string, ws []Write) error
	// Delete deletes what filter selects and answers how many it was.
	Delete(ctx context.Context, coll string, filter bson.D) (int64, error)
	// Size is how much the documents filter selects take, each as Cost counts it.
	Size(ctx context.Context, coll string, filter bson.D) (int64, error)
	// CreateIndexes makes sure the indexes exist.
	CreateIndexes(ctx context.Context, coll string, idx []Index) error
}

// WriteKind is what a Write does with the documents its filter selects.
type WriteKind int

// The kinds of writes.
const (
	Replace        WriteKind = iota // replace the document with Doc, or insert Doc
	SetOnInsert                     // insert a document with the fields Doc unless there is one
	DeleteOne                       // delete one document
	DeleteMany                      // delete every document
	UpdateFields                    // set the fields Doc of every document
	UpdateComputed                  // the same, the values of Doc being expressions over the document
)

// Write is one write of an ordered batch.
type Write struct {
	Kind   WriteKind
	Filter bson.D
	Doc    any
}

// Index is an index of a collection. Expire makes it drop a document once the time in the key has passed.
type Index struct {
	Keys   bson.D
	Expire bool
}
