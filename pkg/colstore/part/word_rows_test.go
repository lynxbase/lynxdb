package part

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func wordRowFixture(t testing.TB, keyed bool) (*Block, *ColumnRef) {
	t.Helper()
	var data bytes.Buffer
	r := rand.New(rand.NewSource(44))
	for row := range 16384 {
		if row%23 == 0 {
			data.WriteString("{}\n")
			continue
		}
		fmt.Fprintf(&data, "{\"body\":\"message %d", row)
		for range 10 + r.Intn(12) {
			fmt.Fprintf(&data, " part%d", r.Intn(10000))
		}
		if row%47 == 1 {
			data.WriteString(" ERROR error")
		}
		data.WriteString("\"}\n")
	}
	var opts Options
	if keyed {
		opts.Ordered = true
		opts.SortKey = []string{"stream"}
	}
	p, err := Open(encodeNDJSON(t, data.Bytes(), 16384, opts, ""))
	if err != nil {
		t.Fatal(err)
	}
	b := new(Block)
	if err := p.OpenBlock(0, b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("body")
	ref, ok := b.Column(id, vec.KindString)
	if !ok || ref.enc != encFlat {
		t.Fatal("expected flat text")
	}
	return b, ref
}

func TestWordRowsPruneSelectedText(t *testing.T) {
	pattern := tokenfilter.Word("error").IgnoreCase()
	tokens := pattern.Tokens(nil)
	for _, keyed := range []bool{false, true} {
		b, ref := wordRowFixture(t, keyed)
		if (ref.flags&flagWordRows != 0) != keyed {
			t.Fatalf("missing format flag for keyed=%t", keyed)
		}
		var full vec.Column
		if err := b.Decode(ref, &full); err != nil {
			t.Fatal(err)
		}
		var selected, want []uint32
		for i := 0; i < b.Rows; i += 3 {
			selected = append(selected, uint32(i))
			if full.IsValid(i) && pattern.Match(full.Bytes(i)) {
				want = append(want, uint32(i))
			}
		}
		candidates, err := b.FilterTokenRows(ref, tokens, slices.Clone(selected))
		if err != nil {
			t.Fatal(err)
		}
		if keyed && len(candidates) >= len(selected)/8 || !keyed && !slices.Equal(candidates, selected) {
			t.Fatalf("%d candidates, keyed=%t", len(candidates), keyed)
		}
		var got []uint32
		for _, r := range candidates {
			if full.IsValid(int(r)) && pattern.Match(full.Bytes(int(r))) {
				got = append(got, r)
			}
		}
		if len(want) == 0 || !slices.Equal(got, want) {
			t.Fatal("token postings lost matching rows")
		}
		if keyed {
			b.data[ref.off+ref.length-1] ^= 1
			b.part.Recheck()
			if _, err := b.FilterTokenRows(ref, tokens, selected); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("corrupt posting index: %v", err)
			}
		}
	}
}

func BenchmarkSparseWordRows(b *testing.B) {
	pattern := tokenfilter.Word("error").IgnoreCase()
	tokens := pattern.Tokens(nil)
	for _, keyed := range []bool{false, true} {
		block, ref := wordRowFixture(b, keyed)
		b.Run(fmt.Sprintf("keyed=%t", keyed), func(b *testing.B) {
			var text vec.Column
			var work [10]uint32
			for b.Loop() {
				for i := range work {
					work[i] = uint32(i * 361)
				}
				candidates, err := block.FilterTokenRows(ref, tokens, work[:])
				if err != nil {
					b.Fatal(err)
				}
				if len(candidates) > 0 {
					if err := block.Decode(ref, &text); err != nil {
						b.Fatal(err)
					}
					for _, r := range candidates {
						if text.IsValid(int(r)) && pattern.Match(text.Bytes(int(r))) {
							b.Fatal("unexpected match in fixture")
						}
					}
				}
			}
			b.ReportMetric(float64(ref.Size()), "stored-bytes")
		})
	}
}
