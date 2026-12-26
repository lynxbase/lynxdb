package part

import (
	"fmt"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestTimeFoldsAcrossCopiedAndRewrittenBlocks(t *testing.T) {
	t.Parallel()
	var srcs []*Part
	for i := range 2 {
		var docs []string
		var times []int64
		for j := range 1024 {
			ns := int64(1700000000123456789) + int64(i*1024+j)*1e9
			stamp := timestamp.AppendRFC3339(nil, ns)
			extra := `"before":"a",`
			if i == 1 {
				extra = ""
			}
			other := stamp
			if i == 1 && j == 513 {
				other = []byte("wrong")
			}
			docs = append(docs, fmt.Sprintf(`{"svc":"s%d",%s"stamp":%q,"other":%q}`, i, extra, stamp, other))
			times = append(times, ns)
		}
		srcs = append(srcs, orderedBlocks(t, docs, times, 256))
	}
	copied := mergeWith(t, srcs, 256, nil, nil, Options{})
	if copiedBlocks(t, copied) == 0 {
		t.Fatal("expected copies")
	}
	rewritten := encodedAgain(t, srcs, 256, nil, nil)
	sameRows(t, copied, rewritten)
	for _, p := range []*Part{copied, rewritten} {
		var names []string
		p.RangeTimeFolds(func(name string, _ timestamp.Fold) { names = append(names, name) })
		if !slices.Equal(names, []string{"stamp"}) {
			t.Fatal(names)
		}
	}
}

func TestTimeFoldSectionRejectsInvalidProofs(t *testing.T) {
	t.Parallel()
	for _, raw := range [][]byte{nil, {1}, {0, 17}, {2, 17}, {1, 0}, {1, 0x21}, {1, 0x1e}, {1, 17, 1, 17}, {0xff, 0xff}} {
		p := Part{footerKinds: []byte{1 << vec.KindInt, 1 << vec.KindString}}
		if p.readTimeFolds(raw) {
			t.Fatalf("accepted %x", raw)
		}
	}
}
