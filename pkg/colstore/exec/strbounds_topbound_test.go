package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestStringTopBoundDifferential(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(293, 105))
	const (
		numParts   = 3
		blocksPart = 10
		rowsBlock  = 128
	)
	var handles []*colstore.Handle
	for pIdx := range numParts {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Dictionary: true})
		for b := range blocksPart {
			gb := pIdx*blocksPart + b
			batch := shred.NewBatch(shred.Options{})
			times := make([]int64, rowsBlock)
			for r := range rowsBlock {
				times[r] = int64(1_700_000_000_000_000_000) + int64((b*rowsBlock+r)*1_000_000) + int64(pIdx*500_000)
				batch.Col("id", vec.KindInt).AppendInt(r, int64(gb*rowsBlock+r))

				// 1. Monotonic 13-byte rkey with some shared 8-byte prefixes across adjacent blocks.
				pfx := gb / 2
				batch.Col("rkey", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("3lb%05d%05d", pfx, gb*1000+r)))

				// 2. Small dictionary (vec.Dict Codes8, <= 256 entries) with ties & edge strings.
				var dict8 string
				switch {
				case gb == 0 && r%16 == 0:
					dict8 = ""
				case gb == 0 && r%16 == 1:
					dict8 = "\x00"
				case gb%4 == 0 && r%7 == 0:
					dict8 = "12345678"
				case gb%4 == 1 && r%7 == 0:
					dict8 = "12345678a"
				default:
					dict8 = fmt.Sprintf("svc-%02d", rng.IntN(40))
				}
				batch.Col("dict8", vec.KindString).AppendBytes(r, []byte(dict8))

				// 3. Random flat strings (high cardinality).
				batch.Col("trace", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("tr-%016x", rng.Uint64())))

				// 4. Sparse non-numeric string column (~60% present).
				if r%5 != 0 {
					batch.Col("sp_str", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("sp%02d_%03d", gb, r%20)))
				}

				// 5. Mixed numeric + non-numeric strings: some blocks purely non-numeric,
				// some blocks include numeric strings (" 42 ", "-3.5", "100").
				if gb%6 == 3 && r%8 == 0 {
					batch.Col("str_mix", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf(" %d ", rng.IntN(200)-50)))
				} else {
					batch.Col("str_mix", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("val%02d_%03d", gb, r)))
				}

				// 6. Multi-kind column (bool, int, float, numeric string, non-numeric string, variant, null).
				switch {
				case gb%7 == 0:
					batch.Col("any_col", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("s%02d_%03d", gb, r)))
				case gb%7 == 1 && r%3 == 0:
					batch.Col("any_col", vec.KindBool).AppendBool(r, r%2 == 0)
				case gb%7 == 1:
					batch.Col("any_col", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("a%02d", r%10)))
				case gb%7 == 2:
					batch.Col("any_col", vec.KindInt).AppendInt(r, int64(r-50))
				case gb%7 == 3:
					batch.Col("any_col", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%d", r*3-10)))
				case gb%7 == 4:
					batch.Col("any_col", vec.KindFloat).AppendFloat(r, float64(r)*0.5)
				case gb%7 == 5 && r%4 == 0:
					batch.Col("any_col", vec.KindNull).AppendNull(r)
				case gb%7 == 5:
					batch.Col("any_col", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("z%02d_%02d", gb, r%16)))
				default:
					batch.Col("any_col", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("m%02d_%03d", gb, r)))
				}

				batch.Col("body", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("payload gb=%d row=%d", gb, r)))
			}
			batch.AppendRows(times, 0)
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(bytes.Clone(buf.Bytes()))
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

	ctx := context.Background()
	cols := []struct {
		name string
		kind vec.Kind
	}{
		{"rkey", exec.KindAny},
		{"rkey", vec.KindString},
		{"dict8", exec.KindAny},
		{"dict8", vec.KindString},
		{"trace", exec.KindAny},
		{"sp_str", exec.KindAny},
		{"str_mix", exec.KindAny},
		{"any_col", exec.KindAny},
	}

	for _, col := range cols {
		for _, desc := range []bool{false, true} {
			for _, nf := range []bool{false, true} {
				for _, lim := range []int{1, 15, 100} {
					name := fmt.Sprintf("%s_k%d_desc=%v_nf=%v_lim=%d", col.name, col.kind, desc, nf, lim)
					t.Run(name, func(t *testing.T) {
						plan := &exec.Sort{
							Input: &exec.Project{
								Input: &exec.Scan{},
								Exprs: []exec.Named{
									{Name: "id", Expr: exec.Col("id", vec.KindInt)},
									{Name: col.name, Expr: exec.Col(col.name, col.kind)},
									{Name: "body", Expr: exec.Col("body", exec.KindAny)},
								},
							},
							By:    []exec.Order{{Column: col.name, Desc: desc, NullsFirst: nf}},
							Limit: lim,
						}
						want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
						if err != nil {
							t.Fatal(err)
						}
						got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
						if err != nil {
							t.Fatal(err)
						}
						assertResultsMatchRowForRow(t, got, want)
					})
				}
			}
		}
	}

	// Secondary sort key (placeCol == -1) + filtered queries.
	for _, q := range []string{
		`source=x | sort - rkey, id | head 25 | fields id, rkey, body`,
		`source=x | sort dict8, - id | head 25 | fields id, dict8, body`,
		`source=x | where dict8 >= 'svc-20' | sort - rkey | head 20 | fields id, dict8, rkey, body`,
		`source=x | where rkey > '3lb0000500000' | sort rkey | head 20 | fields id, rkey, body`,
	} {
		t.Run("ppl/"+q, func(t *testing.T) {
			plan := compilePPL(t, q)
			want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			assertResultsMatchRowForRow(t, got, want)
		})
	}
}

func TestStringTopBoundSkipsBlocksAndDefersReadAhead(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(293, 2026))
	const (
		numParts   = 4
		blocksPart = 16
		rowsBlock  = 256
	)
	var handles []*colstore.Handle
	var ts int64 = 1_700_000_000_000_000_000
	for pIdx := range numParts {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Ordered: true})
		for b := range blocksPart {
			gb := pIdx*blocksPart + b
			batch := shred.NewBatch(shred.Options{})
			times := make([]int64, rowsBlock)
			for r := range rowsBlock {
				times[r] = ts
				ts += 1_000_000
				batch.Col("id", vec.KindInt).AppendInt(r, int64(gb*rowsBlock+r))
				// Monotonic rkey across all 64 blocks (like Bluesky commit.rkey).
				batch.Col("rkey", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("3lb%05d%05d", gb, r)))
				// Monotonic decreasing string.
				batch.Col("rev", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("3zz%05d%05d", 99999-gb, 99999-r)))
				// Collection column for filtered Bluesky-style top-N.
				coll := "app.bsky.feed.like"
				if b%2 == 1 {
					coll = "app.bsky.feed.post"
				}
				batch.Col("collection", vec.KindString).AppendBytes(r, []byte(coll))
				// Codes16 dictionary (>256 distinct entries in a 1024-row block? Use random dict here).
				batch.Col("body", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("long-body-payload-%064x", rng.Uint64())))
			}
			batch.AppendRows(times, 0)
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(bytes.Clone(buf.Bytes()))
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

	var mu sync.Mutex
	var aheadBytes int64
	resetAhead := func() {
		mu.Lock()
		aheadBytes = 0
		mu.Unlock()
	}
	for _, h := range handles {
		h.Part.SetReadAhead(func(_, length int) {
			mu.Lock()
			aheadBytes += int64(length)
			mu.Unlock()
		})
	}

	ctx := context.Background()
	totalBlocks := int64(numParts * blocksPart)

	t.Run("monotonic_rkey_desc_skips_blocks_and_defers_body", func(t *testing.T) {
		plan := compilePPL(t, `source=bluesky | sort - rkey | head 100 | fields _time, rkey, body`)
		resetAhead()
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		baseBytes := aheadBytes

		resetAhead()
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		optBytes := aheadBytes

		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats < totalBlocks-4 {
			t.Fatalf("expected >= %d skipped_by_stats, got %d (blocks=%d)", totalBlocks-4, got.Stats.SkippedByStats, got.Stats.Blocks)
		}
		if got.MatchedAll {
			t.Fatal("expected MatchedAll == false when blocks were skipped")
		}
		if optBytes >= baseBytes {
			t.Fatalf("expected read-ahead reduction: opt=%d >= base=%d", optBytes, baseBytes)
		}
	})

	t.Run("monotonic_rkey_asc_skips_blocks", func(t *testing.T) {
		plan := compilePPL(t, `source=bluesky | sort rkey | head 100 | fields _time, rkey, body`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats < totalBlocks-4 {
			t.Fatalf("expected >= %d skipped_by_stats, got %d", totalBlocks-4, got.Stats.SkippedByStats)
		}
	})

	t.Run("monotonic_dec_asc_newest_first", func(t *testing.T) {
		plan := compilePPL(t, `source=bluesky | sort rev | head 100 | fields _time, rev, body`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats < totalBlocks-4 {
			t.Fatalf("expected >= %d skipped_by_stats, got %d", totalBlocks-4, got.Stats.SkippedByStats)
		}
	})

	t.Run("filtered_bluesky_post_rkey_desc", func(t *testing.T) {
		plan := compilePPL(t, `source=bluesky | where collection = 'app.bsky.feed.post' | sort - rkey | head 100 | fields _time, collection, rkey, body`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		// Half of blocks match collection, almost all of them should be skipped by top-N stats.
		if got.Stats.SkippedByStats < totalBlocks-6 {
			t.Fatalf("expected >= %d skipped_by_stats, got %d (stats=%+v)", totalBlocks-6, got.Stats.SkippedByStats, got.Stats)
		}
	})
}

func TestStringTopBoundCodes16AndLegacyFixture(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 1. Codes16 dictionary (>256 distinct entries per block) exercises the
	// Codes16 path in filterStringTopBound.
	const rows = 2048
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	for blk := range 4 {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, rows)
		for r := range rows {
			times[r] = int64(1_700_000_000_000_000_000) + int64(blk*rows+r)*1000
			batch.Col("id", vec.KindInt).AppendInt(r, int64(blk*rows+r))
			// 288 distinct values (>256, gcd(32,288)=32 so sampleAllDistinct sees repeats) -> vec.Dict with Codes16.
			batch.Col("d16", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("key-%04d", (r%288)+blk*10)))
		}
		batch.AppendRows(times, 0)
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var b part.Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, ok := p.PathID("d16")
	if !ok {
		t.Fatal("missing d16 path")
	}
	ref, ok := b.Column(id, vec.KindString)
	if !ok {
		t.Fatal("missing d16 column")
	}
	var col vec.Column
	if err := b.Decode(ref, &col); err != nil {
		t.Fatal(err)
	}
	if col.Layout != vec.Dict || len(col.Codes16) == 0 {
		t.Fatalf("expected Codes16 Dict layout, got layout=%v codes8=%d codes16=%d", col.Layout, len(col.Codes8), len(col.Codes16))
	}
	b.Release()

	tbl := colstore.NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	for _, desc := range []bool{false, true} {
		plan := &exec.Sort{
			Input: &exec.Project{
				Input: &exec.Scan{},
				Exprs: []exec.Named{
					{Name: "id", Expr: exec.Col("id", vec.KindInt)},
					{Name: "d16", Expr: exec.Col("d16", vec.KindString)},
				},
			},
			By:    []exec.Order{{Column: "d16", Desc: desc}},
			Limit: 20,
		}
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 2, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 2, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
	}

	// 2. Legacy v1 fixture (without flagStringBounds) runs cleanly and matches RunNoRowTop.
	raw, err := os.ReadFile(filepath.Join("..", "part", "testdata", "format1_plain.part"))
	if err != nil {
		t.Fatal(err)
	}
	lp, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	ltbl := colstore.NewTable()
	defer ltbl.Close()
	if err := ltbl.Apply([]*colstore.Handle{colstore.NewHandle(lp, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	lsnap := ltbl.Snapshot()
	defer lsnap.Release()
	for _, path := range lp.Paths() {
		if path == part.TimePath {
			continue
		}
		plan := &exec.Sort{
			Input: &exec.Project{
				Input: &exec.Scan{},
				Exprs: []exec.Named{
					{Name: "_time", Expr: exec.Time()},
					{Name: path, Expr: exec.Col(path, exec.KindAny)},
				},
			},
			By:    []exec.Order{{Column: path, Desc: true}},
			Limit: 10,
		}
		want, err := exec.RunNoRowTop(ctx, lsnap, plan, exec.Options{Workers: 2, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, lsnap, plan, exec.Options{Workers: 2, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
	}
}
