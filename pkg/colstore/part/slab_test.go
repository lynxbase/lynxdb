package part

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

type partWrites struct {
	buf   bytes.Buffer
	sizes []int
}

func (p *partWrites) Write(data []byte) (int, error) {
	p.sizes = append(p.sizes, len(data))
	return p.buf.Write(data)
}

func TestPagedIngestPartParity(t *testing.T) {
	encode := func(target int) *partWrites {
		b := shred.NewBatch(shred.Options{TargetBytes: target})
		defer b.Reset()
		var line []byte
		for i := range 8192 {
			line = fmt.Appendf(line[:0], `{"service":"svc-%d","body":"this is a log line for trace %032x","tr":"%032x","attrs":[%d,"ok"]}`, i%19, i, i, i%7)
			if err := b.AddJSON(line, int64(i)); err != nil {
				t.Fatal(err)
			}
		}
		out := new(partWrites)
		w := NewWriter(out, Options{Level: LevelFastest, Ordered: true})
		if err := w.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	a, b := encode(0), encode(8<<20)
	if !slices.Equal(a.sizes, b.sizes) || !bytes.Equal(a.buf.Bytes(), b.buf.Bytes()) {
		t.Fatalf("part differs, flat writes %v, paged %v", a.sizes, b.sizes)
	}
	t.Logf("%d bytes in %d writes", a.buf.Len(), len(a.sizes))
}
