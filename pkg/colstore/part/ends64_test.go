package part

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestPartWriterHandlesEnds64PromotedColumn(t *testing.T) {
	// Construct two logically identical batches: one using Ends []uint32 and one
	// whose string & variant columns are promoted to Ends64 []uint64.
	buildBatch := func(promote bool) *shred.Batch {
		b := shred.NewBatch(shred.Options{TimeField: "ts"})
		for i := 0; i < 128; i++ {
			doc := fmt.Sprintf(`{"ts":%d,"host":"h%d","msg":"message-payload-%04d","arr":[%d,"x"]}`, 1000+i, i%4, i, i)
			if err := b.AddJSON([]byte(doc), int64(1000+i)); err != nil {
				t.Fatal(err)
			}
		}
		if promote {
			for _, c := range b.Columns() {
				if c.Kind == vec.KindString || c.Kind == vec.KindVariant {
					e64 := make([]uint64, len(c.Ends))
					for i, v := range c.Ends {
						e64[i] = uint64(v)
					}
					c.Ends = nil
					c.Ends64 = e64
				}
			}
		}

		return b
	}

	writePart := func(b *shred.Batch) []byte {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true})
		if err := w.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	raw32 := writePart(buildBatch(false))
	raw64 := writePart(buildBatch(true))
	if !bytes.Equal(raw32, raw64) {
		t.Fatalf("part bytes differ between Ends32 (%d B) and Ends64 (%d B)", len(raw32), len(raw64))
	}
}
