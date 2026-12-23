package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TestIntermediateMergeInterleavedVsHomogeneous checks that Intermediate uses
// the fast budget search (no grouped lists) only for blocks that interleaved
// multiple runs across distinct sort keys, while preserving full grouped
// word-index search for homogeneous-key blocks that a later merge can copy.
func TestIntermediateMergeInterleavedVsHomogeneous(t *testing.T) {
	t.Parallel()
	const blockRows = 4096

	buildRuns := func(homogeneous bool) []*Part {
		rng := rand.New(rand.NewSource(42))
		templates := []string{
			"handling incoming request on envoy ingress listener route checkout upstream host",
			"executing prepared statement select order status total from orders where account",
			"publishing domain event order authorized to kafka topic payments partition compression",
			"redis cluster pipeline completed commands hits misses pool active endpoint cache",
		}
		key := []string{"svc"}
		parts := make([]*Part, 4)
		for r := range parts {
			b := shred.NewBatch(shred.Options{TimeField: "ts"})
			var lines bytes.Buffer
			for i := range blockRows {
				svc := "frontend-proxy"
				if !homogeneous {
					svc = fmt.Sprintf("svc-%04d", rng.Intn(500))
				}
				ts := int64(1_700_000_000_000_000) + int64(r*blockRows+i)*1000
				fmt.Fprintf(&lines, `{"ts":%d,"svc":%q,"body":"%s req=%08x%08x"}`+"\n",
					ts, svc, templates[i%len(templates)], rng.Uint32(), rng.Uint32())
			}
			if errs, _ := b.AddNDJSON(lines.Bytes(), 0, shred.Intake{}, nil); len(errs) > 0 {
				t.Fatal(errs[0])
			}
			b.SortBy(key)
			var buf bytes.Buffer
			w := NewWriter(&buf, Options{Ordered: true, SortKey: key, NoWordIndex: true})
			if err := w.WriteBatch(b); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			p, err := Open(buf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			parts[r] = p
		}

		return parts
	}

	mergeWith := func(srcs []*Part, intermediate bool) []byte {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{
			Ordered:      true,
			SortKey:      []string{"svc"},
			Intermediate: intermediate,
			Stored:       func(*Part) bool { return false },
		})
		if err := Merge(w, srcs, blockRows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	// Homogeneous-key runs (OTel shape): Intermediate must produce identical
	// bytes to a final merge so copied Tier-1 blocks keep full grouped indexes.
	homogSrcs := buildRuns(true)
	homogFinal := mergeWith(homogSrcs, false)
	homogInter := mergeWith(homogSrcs, true)
	if !bytes.Equal(homogFinal, homogInter) {
		t.Fatalf("homogeneous-key Intermediate merge diverged from final merge (%d vs %d bytes)", len(homogInter), len(homogFinal))
	}

	// Interleaved multi-key runs (Bluesky shape): Intermediate skips grouped
	// lists on interleaved blocks while keeping valid, exact word indexes.
	interSrcs := buildRuns(false)
	interFinal := mergeWith(interSrcs, false)
	interFast := mergeWith(interSrcs, true)
	pFinal, err := Open(interFinal)
	if err != nil {
		t.Fatal(err)
	}
	pFast, err := Open(interFast)
	if err != nil {
		t.Fatal(err)
	}
	if found := checkIndexes(t, pFast); found["body"] == 0 {
		t.Fatalf("intermediate merged part has no body word index: %v", found)
	}
	if len(interFast) > len(interFinal)+len(interFinal)/32 {
		t.Fatalf("intermediate merged part grew unexpectedly: %d vs %d bytes", len(interFast), len(interFinal))
	}
	var blk Block
	var wi WordIndex
	finalGrouped, fastGrouped := 0, 0
	for i := range pFinal.NumBlocks() {
		if err := pFinal.OpenBlock(i, &blk); err != nil {
			t.Fatal(err)
		}
		id, _ := pFinal.PathID("body")
		if ref, ok := blk.Column(id, vec.KindString); ok {
			if has, err := blk.WordIndex(ref, &wi); err == nil && has && wi.groups > 0 {
				finalGrouped++
			}
		}
	}
	for i := range pFast.NumBlocks() {
		if err := pFast.OpenBlock(i, &blk); err != nil {
			t.Fatal(err)
		}
		id, _ := pFast.PathID("body")
		if ref, ok := blk.Column(id, vec.KindString); ok {
			if has, err := blk.WordIndex(ref, &wi); err == nil && has && wi.groups > 0 {
				fastGrouped++
			}
		}
	}
	if finalGrouped == 0 {
		t.Fatalf("expected final merge of templated interleaved blocks to use grouped lists")
	}
	if fastGrouped != 0 {
		t.Fatalf("expected intermediate interleaved blocks to skip grouped lists, got %d grouped blocks", fastGrouped)
	}
}
