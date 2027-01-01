package records

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/docdb"
	"github.com/devXpro/whatsapp/internal/ipc"
	"github.com/devXpro/whatsapp/internal/logx"
	"github.com/devXpro/whatsapp/internal/msgstore"
	"github.com/devXpro/whatsapp/internal/wastore"
)

// countingDB keeps nothing and counts what it was told to keep.
type countingDB struct {
	docdb.DB // not called: anything else panics
	bytes    atomic.Int64
	deleted  atomic.Int64
}

func (d *countingDB) Write(_ context.Context, _ string, ws []docdb.Write) error {
	for _, w := range ws {
		if w.Doc == nil {
			d.deleted.Add(1)
			continue
		}
		raw, err := bson.Marshal(w.Doc)
		if err != nil {
			return err
		}
		d.bytes.Add(int64(len(raw)))
	}
	return nil
}

func (d *countingDB) Delete(context.Context, string, bson.D) (int64, error) {
	return d.deleted.Add(1), nil
}

func (d *countingDB) Size(_ context.Context, coll string, _ bson.D) (int64, error) {
	if coll == msgstore.CollMessages {
		return budget - 8<<20 + d.bytes.Load(), nil // nearly full before
	}
	return 0, nil
}

// TestSR12AWorkerCannotFillTheDisk: a worker that writes without end is refused once its person's records take the
// budget, however it writes and however often it starts anew; it can still delete.
func TestSR12AWorkerCannotFillTheDisk(t *testing.T) {
	ctx := context.Background()
	db := &countingDB{}
	s := newServer(nil, nil)
	s.db = db
	s.wa = func(p docdb.Person, sp docdb.Spend) ipc.Handler { return wastore.Serve(db, p, sp) }
	s.msg = func(p docdb.Person, sp docdb.Spend) ipc.Handler { return msgstore.Serve(db, p, sp, 0) }
	rec := obj{"id": "acc/evil/x", "v": bytes.Repeat([]byte{7}, docdb.MaxValue)}
	writes := []struct {
		method string
		body   obj
	}{
		{"msg.put", obj{"c": "wa_messages", "d": obj{"id": "acc/evil/x", "b": rec["v"]}}},
		{"wa.write", obj{"c": "wa_sessions", "ops": []obj{{"k": 0, "r": rec}}}},
		{"wa.write", obj{"c": "wa_sessions", "ops": []obj{{"k": 2, "id": "acc/evil/x"}, {"k": 1, "r": rec}}}},
	}
	for range 2 { // two links
		evil := dial(t, s, "acc", "evil")
		refused := 0
		for i := 0; refused < len(writes); i++ {
			require.Less(t, i, 100)
			w := writes[i%len(writes)]
			if err := evil.Call(ctx, w.method, w.body, nil); err != nil {
				require.ErrorIs(t, err, ipc.ErrStorageFull)
				refused++
			}
		}
		require.ErrorIs(t, evil.Call(ctx, "wa.insert", obj{"c": "wa_sessions", "r": rec}, nil), ipc.ErrStorageFull)
		before := db.deleted.Load()
		require.NoError(t, evil.Call(ctx, "wa.write", obj{"c": "wa_sessions", "ops": []obj{{"k": 2, "id": "acc/evil/x"}}}, nil))
		require.NoError(t, evil.Call(ctx, "msg.del", obj{"c": "wa_messages", "id": "acc/evil/x"}, nil))
		require.NoError(t, evil.Call(ctx, "wa.wipe", obj{}, nil))
		require.Greater(t, db.deleted.Load(), before+2)
	}
	assert.LessOrEqual(t, db.bytes.Load(), int64(8<<20), "what was kept past the 8 MiB that were free")

	// Another person is not concerned.
	require.NoError(t, s.person(docdb.Person{Acc: "acc", Sub: "other"}).spend(ctx, 1))
}

func TestBudget(t *testing.T) {
	ctx := context.Background()
	var logs bytes.Buffer
	at := time.Unix(1_000_000, 0)
	stored, measures := int64(budget-100), 0
	var fail error
	p := &person{tag: "ab12cd34", log: logx.New(&logs, zap.InfoLevel), now: func() time.Time { return at },
		measure: func(context.Context) (int64, error) { measures++; return stored, fail }}

	require.NoError(t, p.spend(ctx, 60), "measured before the first write")
	require.NoError(t, p.spend(ctx, 40), "exactly the budget")
	require.Equal(t, 1, measures)
	for range 5 {
		require.ErrorIs(t, p.spend(ctx, 1), ipc.ErrStorageFull)
	}
	require.Equal(t, 1, measures, "not measured for every refused write")

	at = at.Add(measureEvery) // the sum counted records that are gone by now
	stored = budget - 1000
	require.NoError(t, p.spend(ctx, 500))
	require.Equal(t, 2, measures)

	at, fail = at.Add(measureEvery), errors.New("down")
	require.ErrorIs(t, p.spend(ctx, 501), fail)
	require.ErrorIs(t, p.spend(ctx, 501), ipc.ErrStorageFull)
	require.Equal(t, 3, measures)
	require.Equal(t, 1, strings.Count(logs.String(), "\n"), "one line a day")
	at = at.Add(fullEvery)
	fail, stored = nil, budget
	require.ErrorIs(t, p.spend(ctx, 501), ipc.ErrStorageFull)
	require.Equal(t, 2, strings.Count(logs.String(), "\n"))
	require.Equal(t, 2, strings.Count(logs.String(), `"worker":"ab12cd34"`))

	// A first measure that fails is tried again at once: a person is not shut out by a hiccup.
	p = &person{log: zap.NewNop(), now: time.Now, measure: func(context.Context) (int64, error) { return 0, fail }}
	fail = errors.New("down")
	require.ErrorIs(t, p.spend(ctx, 1), fail)
	fail = nil
	require.NoError(t, p.spend(ctx, 1))
}

func TestTag(t *testing.T) {
	require.Equal(t, "925b1d85", docdb.Person{Acc: "acc", Sub: "sub"}.Tag(), "as internal/supervisor names them")
}
