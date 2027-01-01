package docdb

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPersonOwns(t *testing.T) {
	p := Person{Acc: "acc", Sub: "sub"}
	for _, id := range []string{"acc/sub/state", "acc/sub/nct_salt", "acc/sub/" + strings.Repeat("0f", 32)} {
		assert.True(t, p.Owns(id), id)
	}
	for _, id := range []string{"", "acc", "acc/sub", "acc/sub/", "acc/sub2/state", "acc2/sub/state", "/acc/sub/state",
		"acc/sub/other/state", "acc/sub/../sub2/state", "acc/sub/$gt", "acc/sub/a\x00b", "ACC/sub/state",
		"acc/sub/" + strings.Repeat("a", 129)} {
		assert.False(t, p.Owns(id), "%q", id)
	}
}

func TestPersonEnd(t *testing.T) {
	p := Person{Acc: "acc", Sub: "sub"}
	assert.Less(t, p.Prefix()+strings.Repeat("z", 128), p.End())
	assert.Less(t, p.End(), Person{Acc: "acc", Sub: "sub1"}.Prefix())
}

func TestPersonValid(t *testing.T) {
	assert.True(t, Person{Acc: "acc_1", Sub: "per_1"}.Valid())
	for _, p := range []Person{{}, {Acc: "a"}, {Sub: "b"}, {Acc: "a/b", Sub: "c"}, {Acc: "a", Sub: "b/c"},
		{Acc: strings.Repeat("a", 129), Sub: "b"}} {
		assert.False(t, p.Valid(), "%+v", p)
	}
}

// TestDecodeBounds: a request of very many small elements is refused before it decodes into a hundred times its size.
func TestDecodeBounds(t *testing.T) {
	var v struct {
		L []struct{ A, B, C, D string }
	}
	body := append([]byte(`{"L":[{}`), bytes.Repeat([]byte(`,{}`), 1<<20)...)
	require.ErrorIs(t, Decode(append(body, "]}"...), &v), ErrRefused)
	require.Nil(t, v.L)
	require.ErrorIs(t, Decode([]byte(`{`), &v), ErrRefused)
	require.NoError(t, Decode([]byte(`{"L":[{"A":"x"},{}]}`), &v))
	require.Len(t, v.L, 2)
}

func TestPage(t *testing.T) {
	var p Page[int]
	assert.True(t, p.Add(1, MaxPageBytes), "a page holds at least one record")
	assert.False(t, p.Add(2, 1))
	assert.True(t, p.More)
	p = Page[int]{}
	for i := range MaxPage {
		require.True(t, p.Add(i, 1))
	}
	assert.False(t, p.More)
	assert.False(t, p.Add(0, 0))
	assert.True(t, p.More)
	assert.Equal(t, []int{MaxPage + 1, 1, MaxPage, MaxPage + 1}, []int{PageLimit(0), PageLimit(1), PageLimit(MaxPage), PageLimit(MaxPage + 1)})
}
