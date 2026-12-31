package worker

import (
	"container/heap"
	"reflect"
	"slices"
	"sync"

	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// A history blob is never parsed whole: proto.Unmarshal of 8 MiB of 4-byte conversations makes 2 million of them
// (about 1.5 GiB). The worker walks the wire format instead (protowire, no allocation), keeps at most HistoryChats
// conversations, HistoryNames push names and LID mappings, and HistoryPerChat messages of a conversation (the newest,
// picked by their wire timestamp, older than the retention window dropped before they are decoded), and decodes one
// item at a time, each only when its decoded size (decodedCost) is within historyItemCost.

// The wire numbers of the fields the stream parser reads (WAWebProtobufsHistorySync, WAWebProtobufsWeb);
// TestHistoryWireNumbers checks them against the descriptors.
const (
	hsSyncType       protowire.Number = 1
	hsConversations  protowire.Number = 2
	hsChunkOrder     protowire.Number = 5
	hsProgress       protowire.Number = 6
	hsPushnames      protowire.Number = 7
	hsGlobalSettings protowire.Number = 8
	hsMappings       protowire.Number = 15
	hsCompanionNonce protowire.Number = 16
	hsNctSalt        protowire.Number = 19
	convMessages     protowire.Number = 2 // Conversation.messages
	hmMessage        protowire.Number = 1 // HistorySyncMsg.message
	wmTimestamp      protowire.Number = 3 // WebMessageInfo.messageTimestamp
)

const (
	// historyItemCost bounds the decoded size of one item of a blob (a conversation without its messages, a message,
	// a push name, a mapping, the blob's header); a larger one is dropped without being decoded.
	historyItemCost = 4 << 20
	// historyBatchCost and historyBatch bound the decoded messages held at once (their secrets go to whatsmeow in
	// one call); historyNameBatch the push names or mappings of one call.
	historyBatchCost = 8 << 20
	historyBatch     = 256
	historyNameBatch = 512
	// costDepth bounds the nesting decodedCost follows; deeper is refused (real messages nest a few levels).
	costDepth = 100
)

// isHeader tells the top-level fields that make the blob's header: everything but the repeated lists.
func isHeader(num protowire.Number) bool {
	switch num {
	case hsSyncType, hsChunkOrder, hsProgress, hsGlobalSettings, hsCompanionNonce, hsNctSalt:
		return true
	}
	return false
}

// eachField calls fn with every field of the protobuf message b, in order: its number, wire type, the whole field
// (tag and value) and its value (for a length-delimited field, the content). It stops when fn answers false and
// answers errHistory at the first malformed field.
func eachField(b []byte, fn func(num protowire.Number, typ protowire.Type, field, value []byte) bool) error {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return errHistory
		}
		m := protowire.ConsumeFieldValue(num, typ, b[n:])
		if m < 0 {
			return errHistory
		}
		field, value := b[:n+m], b[n:n+m]
		if typ == protowire.BytesType {
			value, _ = protowire.ConsumeBytes(value)
		}
		b = b[n+m:]
		if !fn(num, typ, field, value) {
			return nil
		}
	}
	return nil
}

// decodeItem unmarshals b into m when its decoded size is within historyItemCost; false otherwise (too large,
// malformed, or a required field missing).
func decodeItem(b []byte, m proto.Message) bool {
	if _, ok := decodedCost(m.ProtoReflect().Descriptor(), b, 0, historyItemCost); !ok {
		return false
	}
	return proto.Unmarshal(b, m) == nil
}

// historyHeader validates the top-level structure of a blob and decodes its header (sync type, progress, NCT salt,
// global settings, companion nonce) without its lists. A malformed blob, a header over historyItemCost or one without
// its sync type answers errHistory.
func historyHeader(raw []byte) (*waHistorySync.HistorySync, error) {
	var head []byte
	err := eachField(raw, func(num protowire.Number, _ protowire.Type, field, _ []byte) bool {
		if isHeader(num) {
			head = append(head, field...)
			return len(head) <= historyItemCost
		}
		return true
	})
	hs := &waHistorySync.HistorySync{}
	if err != nil || !decodeItem(head, hs) {
		return nil, errHistory
	}
	return hs, nil
}

// eachItem decodes, one at a time, the first limit entries of the repeated top-level field num of raw (already
// validated by historyHeader) with newItem, and hands each decoded one to fn. Entries that do not decode are skipped
// and still count.
func eachItem[T proto.Message](raw []byte, num protowire.Number, limit int, newItem func() T, fn func(T)) {
	n := 0
	_ = eachField(raw, func(f protowire.Number, typ protowire.Type, _, value []byte) bool {
		if f != num || typ != protowire.BytesType {
			return true
		}
		n++
		if it := newItem(); decodeItem(value, it) {
			fn(it)
		}
		return n < limit
	})
}

// histMsg is a message of a conversation picked to be kept: its wire timestamp, its place in the conversation and
// its bytes (a HistorySyncMsg).
type histMsg struct {
	ts  int64
	seq int
	b   []byte
}

// newer orders messages as they are kept: the newest first and, at the same time, the first in the blob first.
func newer(x, y histMsg) bool { return x.ts > y.ts || x.ts == y.ts && x.seq < y.seq }

// keepHeap holds the messages kept so far, the one to drop next at the root.
type keepHeap []histMsg

func (h keepHeap) Len() int           { return len(h) }
func (h keepHeap) Less(i, j int) bool { return newer(h[j], h[i]) }
func (h keepHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *keepHeap) Push(x any)        { *h = append(*h, x.(histMsg)) } //nolint:forcetypeassert // only histMsg is pushed
func (h *keepHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// pickMessages walks the messages of a conversation (its bytes, conv) without decoding them and answers the newest
// limit of those with a message, oldest first (the order they are stored in, so that edits and revokes find their
// target). keep tells whether a wire timestamp is inside the retention window.
func pickMessages(conv []byte, limit int, keep func(ts int64) bool) []histMsg {
	h := make(keepHeap, 0, min(limit, 64))
	seq := 0
	_ = eachField(conv, func(num protowire.Number, typ protowire.Type, _, value []byte) bool {
		if num != convMessages || typ != protowire.BytesType {
			return true
		}
		seq++
		ts, ok := wireTimestamp(value)
		if !ok || !keep(ts) {
			return true
		}
		m := histMsg{ts: ts, seq: seq, b: value}
		switch {
		case h.Len() < limit:
			heap.Push(&h, m)
		case newer(m, h[0]):
			h[0] = m
			heap.Fix(&h, 0)
		}
		return true
	})
	slices.SortFunc(h, func(x, y histMsg) int {
		switch {
		case newer(x, y):
			return 1
		case newer(y, x):
			return -1
		}
		return 0
	})
	return h
}

// wireTimestamp answers the messageTimestamp of a HistorySyncMsg's message (as ParseWebMessage reads it: the last one
// seen) without decoding it; false when it has no message.
func wireTimestamp(hm []byte) (int64, bool) {
	var ts uint64
	found := false
	_ = eachField(hm, func(num protowire.Number, typ protowire.Type, _, wm []byte) bool {
		if num != hmMessage || typ != protowire.BytesType {
			return true
		}
		found = true
		_ = eachField(wm, func(num protowire.Number, typ protowire.Type, _, v []byte) bool {
			if num == wmTimestamp && typ == protowire.VarintType {
				if x, n := protowire.ConsumeVarint(v); n > 0 {
					ts = x
				}
			}
			return true
		})
		return true
	})
	return int64(ts), found // as ParseWebMessage converts it
}

// withoutField answers b without its fields numbered skip (a fresh slice).
func withoutField(b []byte, skip protowire.Number) []byte {
	var out []byte
	_ = eachField(b, func(num protowire.Number, _ protowire.Type, field, _ []byte) bool {
		if num != skip {
			out = append(out, field...)
		}
		return true
	})
	return out
}

// decodedCost estimates the memory proto.Unmarshal takes to decode b as a message of md: each message its Go struct,
// each scalar, string and list entry a slot and its bytes, each unknown field its bytes. It stops (false) once the
// estimate passes budget, at a malformed field or past costDepth levels; the walk allocates nothing. skip names a
// field that is not counted (0: none).
func decodedCost(md protoreflect.MessageDescriptor, b []byte, skip protowire.Number, budget int64) (int64, bool) {
	c := coster{left: budget}
	ok := c.message(md, b, 0, skip)
	return budget - c.left, ok && c.left >= 0
}

// costSlot is what a scalar, string or list entry takes besides its bytes: a pointer or a value, with a list's growth.
const costSlot = 16

type coster struct{ left int64 }

func (c *coster) take(n int64) bool {
	c.left -= n
	return c.left >= 0
}

func (c *coster) message(md protoreflect.MessageDescriptor, b []byte, depth int, skip protowire.Number) bool {
	if depth > costDepth || !c.take(structSize(md)) {
		return false
	}
	fields := md.Fields()
	ok := true
	err := eachField(b, func(num protowire.Number, typ protowire.Type, _, value []byte) bool {
		if num != skip {
			ok = c.field(fields.ByNumber(num), num, typ, value, depth)
		}
		return ok
	})
	return ok && err == nil
}

func (c *coster) field(fd protoreflect.FieldDescriptor, num protowire.Number, typ protowire.Type, v []byte, depth int) bool {
	if fd != nil && fd.Message() != nil {
		switch typ {
		case protowire.BytesType:
			return c.take(costSlot) && c.message(fd.Message(), v, depth+1, 0)
		case protowire.StartGroupType:
			body, n := protowire.ConsumeGroup(num, v)
			return n >= 0 && c.take(costSlot) && c.message(fd.Message(), body, depth+1, 0)
		}
	}
	if fd != nil && fd.IsList() && typ == protowire.BytesType && fd.Kind() != protoreflect.StringKind &&
		fd.Kind() != protoreflect.BytesKind {
		return c.take(int64(len(v))*costSlot + costSlot) // packed scalars: at most one per byte
	}
	return c.take(int64(len(v)) + costSlot)
}

var structSizes sync.Map // protoreflect.FullName -> int64

// structSize is what one decoded message of md takes before its fields: its generated Go struct, or an estimate for
// a type without one (a map entry).
func structSize(md protoreflect.MessageDescriptor) int64 {
	if v, ok := structSizes.Load(md.FullName()); ok {
		return v.(int64) //nolint:forcetypeassert // only int64 is stored
	}
	n := int64(64 + costSlot*md.Fields().Len())
	if mt, err := protoregistry.GlobalTypes.FindMessageByName(md.FullName()); err == nil {
		if t := reflect.TypeOf(mt.Zero().Interface()); t.Kind() == reflect.Pointer {
			n = int64(t.Elem().Size()) + costSlot //nolint:gosec // G115: a struct size
		}
	}
	structSizes.Store(md.FullName(), n)
	return n
}
