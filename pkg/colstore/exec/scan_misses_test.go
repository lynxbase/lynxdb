package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestWorkerCachesPartMissesAcrossParts(t *testing.T) {
	t.Parallel()
	const (
		numParts      = 4
		blocksPerPart = 32
		totalBlocks   = numParts * blocksPerPart
	)
	var handles []*colstore.Handle
	for pIdx := range numParts {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
		batch := shred.NewBatch(shred.Options{})
		for blk := range blocksPerPart {
			// Part 0 and 2 have n in [0..99]; part 1 and 3 have one block with n=500.
			n := blk
			if pIdx%2 == 1 && blk == 0 {
				n = 500
			}
			ts := int64(pIdx*blocksPerPart+blk+1) * int64(time.Second)
			if err := batch.AddJSON([]byte(fmt.Sprintf(`{"n":%d,"p":%d}`, n, pIdx)), ts); err != nil {
				t.Fatal(err)
			}
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, colstore.NewHandle(p, nil))
	}
	tbl := colstore.NewTable()
	defer tbl.Close()
	if err := tbl.Apply(handles, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.Gt(exec.Col("n", vec.KindInt), exec.Int(400))},
		Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
	}
	ctx := context.Background()

	// Forgetful run must not populate Part.Misses.
	resForget, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true, NoResultReuse: true})
	if err != nil {
		t.Fatal(err)
	}
	if resForget.Stats.SkippedAsEmpty != 0 {
		t.Fatalf("forgetful SkippedAsEmpty = %d, want 0", resForget.Stats.SkippedAsEmpty)
	}
	if got := resForget.Value(0, 0).Int; got != 2 {
		t.Fatalf("forgetful count = %d, want 2", got)
	}

	// First normal run populates Part.Misses for every empty block across all 4 parts.
	res1, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, NoResultReuse: true})
	if err != nil {
		t.Fatal(err)
	}
	if res1.Stats.SkippedAsEmpty != 0 {
		t.Fatalf("first run SkippedAsEmpty = %d, want 0", res1.Stats.SkippedAsEmpty)
	}
	if got := res1.Value(0, 0).Int; got != 2 {
		t.Fatalf("first run count = %d, want 2", got)
	}

	// Second normal run skips all totalBlocks-2 empty blocks via cached Part.Misses.
	res2, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, NoResultReuse: true})
	if err != nil {
		t.Fatal(err)
	}
	wantEmpty := int64(totalBlocks - 2)
	if res2.Stats.SkippedAsEmpty != wantEmpty {
		t.Fatalf("second run SkippedAsEmpty = %d, want %d", res2.Stats.SkippedAsEmpty, wantEmpty)
	}
	if res2.Stats.Blocks != 2 {
		t.Fatalf("second run Blocks = %d, want 2", res2.Stats.Blocks)
	}
	if got := res2.Value(0, 0).Int; got != 2 {
		t.Fatalf("second run count = %d, want 2", got)
	}
}
