package exec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildBoundedExecDir(t *testing.T, pool *colstore.PartPool, numParts, rowsPerPart int) (*colstore.Dir, int64, int64) {
	t.Helper()
	d, err := colstore.OpenDirWithOptions(filepath.Join(t.TempDir(), "exec-bounded"), colstore.DirOptions{PartPool: pool})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	hosts := []string{"web-01", "web-02", "api-01", "api-02"}
	files := make([]*colstore.PartFile, numParts)
	var totalRows, totalSum int64
	for i := range numParts {
		pf, err := d.Create()
		if err != nil {
			t.Fatal(err)
		}
		w := part.NewWriter(pf, part.Options{
			Ordered:    true,
			SortKey:    []string{"host", "_time"},
			Dictionary: true,
			Codec:      part.CodecNone,
			Level:      part.LevelFastest,
		})
		sb := shred.NewBatch(shred.Options{TimeField: "_time"})
		var ndjson bytes.Buffer
		partTS := base.Add(time.Duration(i) * time.Hour)
		for r := range rowsPerPart {
			seq := int64(i*rowsPerPart + r)
			ts := partTS.Add(time.Duration(r) * time.Millisecond)
			host := hosts[int(seq)%len(hosts)]
			msg := fmt.Sprintf("alpha token-%d payload-%03d", i%7, seq)
			fmt.Fprintf(&ndjson, `{"_time":%d,"host":%q,"seq":%d,"msg":%q,"nested":{"code":%d}}`+"\n",
				ts.UnixNano(), host, seq, msg, seq%5)
			totalRows++
			totalSum += seq
		}
		if errs, _ := sb.AddNDJSON(ndjson.Bytes(), partTS.UnixNano(), shred.Intake{}, nil); len(errs) > 0 {
			t.Fatalf("AddNDJSON: %v", errs)
		}
		sb.SortBy([]string{"host", "_time"})
		if err := w.WriteBatch(sb); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		files[i] = pf
	}
	if _, err := d.Commit(files, nil); err != nil {
		t.Fatal(err)
	}
	return d, totalRows, totalSum
}

func TestExecBoundedPartPoolActivePeakAllOperators(t *testing.T) {
	t.Parallel()
	const (
		capMapped   = 8
		numParts    = 48
		rowsPerPart = 32
	)
	pool := colstore.NewPartPool(capMapped, capMapped)
	d, wantRows, wantSum := buildBoundedExecDir(t, pool, numParts, rowsPerPart)
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("d.Close: %v", err)
		}
		if st := pool.Stats(); st.MappedParts != 0 || st.PinnedParts != 0 || st.OpenFDs != 0 {
			t.Errorf("leaked pool resources after close: %+v", st)
		}
	}()

	snap := d.Table().Snapshot()
	defer snap.Release()

	withPeakCheck := func(t *testing.T, name string, fn func()) {
		t.Helper()
		var peakMapped, peakPinned atomic.Int64
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if m := pool.MappedParts(); m > peakMapped.Load() {
					peakMapped.Store(m)
				}
				if p := pool.PinnedParts(); p > peakPinned.Load() {
					peakPinned.Store(p)
				}
				select {
				case <-stop:
					return
				case <-time.After(150 * time.Microsecond):
				}
			}
		}()
		fn()
		close(stop)
		wg.Wait()
		if m := peakMapped.Load(); m > capMapped {
			t.Fatalf("%s: active peak MappedParts = %d, want <= %d", name, m, capMapped)
		}
		if p := peakPinned.Load(); p > capMapped {
			t.Fatalf("%s: active peak PinnedParts = %d, want <= %d", name, p, capMapped)
		}
		st := pool.Stats()
		if st.PinnedParts != 0 {
			t.Fatalf("%s: leaked PinnedParts = %d, want 0", name, st.PinnedParts)
		}
		if st.MappedParts > capMapped {
			t.Fatalf("%s: post-op MappedParts = %d, want <= %d", name, st.MappedParts, capMapped)
		}
	}

	// 1. Supports must compile using cached Handle metadata with zero remaps.
	streamPlan := &Project{
		Input: &Scan{},
		Exprs: []Named{
			{Name: "seq", Expr: Col("seq", KindAny)},
			{Name: "msg", Expr: Col("msg", KindAny)},
		},
	}
	evictBefore := pool.Stats().Evictions
	if err := Supports(snap, streamPlan); err != nil {
		t.Fatalf("Supports: %v", err)
	}
	if st := pool.Stats(); st.Evictions != evictBefore || st.PinnedParts != 0 || st.MappedParts > capMapped {
		t.Fatalf("Supports remapped or pinned parts: %+v (evictBefore=%d)", st, evictBefore)
	}

	// 2. Slow streaming Each: verify peak <= capMapped while active and exact rows.
	withPeakCheck(t, "each_slow_stream", func() {
		var gotRows, gotSum int64
		err := Each(context.Background(), snap, streamPlan, Options{Workers: 8}, func(res *Result) error {
			if m := pool.MappedParts(); m > capMapped {
				return fmt.Errorf("MappedParts inside Each callback = %d, want <= %d", m, capMapped)
			}
			for r := range res.Rows {
				gotSum += res.Value(r, 0).Int
				gotRows++
			}
			time.Sleep(1 * time.Millisecond)
			return nil
		})
		if err != nil {
			t.Fatalf("Each failed: %v", err)
		}
		if gotRows != wantRows || gotSum != wantSum {
			t.Fatalf("Each got (rows=%d, sum=%d), want (%d, %d)", gotRows, gotSum, wantRows, wantSum)
		}
	})

	// 3. Mid-stream cancellation in Each releases all pins promptly.
	withPeakCheck(t, "each_cancel", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var seen int64
		err := Each(ctx, snap, streamPlan, Options{Workers: 8}, func(res *Result) error {
			seen += int64(res.Rows)
			if seen >= 200 {
				cancel()
				return context.Canceled
			}
			time.Sleep(1 * time.Millisecond)
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Each cancel err = %v, want context.Canceled", err)
		}
	})

	// 4. EachParallel full scan.
	withPeakCheck(t, "each_parallel", func() {
		var gotRows, gotSum atomic.Int64
		err := EachParallel(context.Background(), snap, streamPlan, Options{Workers: 8}, func(_ int, res *Result) error {
			var ls int64
			for r := range res.Rows {
				ls += res.Value(r, 0).Int
			}
			gotSum.Add(ls)
			gotRows.Add(int64(res.Rows))
			return nil
		})
		if err != nil {
			t.Fatalf("EachParallel failed: %v", err)
		}
		if gotRows.Load() != wantRows || gotSum.Load() != wantSum {
			t.Fatalf("EachParallel got (%d, %d), want (%d, %d)", gotRows.Load(), gotSum.Load(), wantRows, wantSum)
		}
	})

	// 5. Broad aggregate: COUNT(*), SUM(seq), MIN(seq), MAX(seq).
	aggPlan := &Aggregate{
		Input: &Scan{},
		Aggs: []Agg{
			{Func: Count, Name: "cnt"},
			{Func: Sum, Arg: Col("seq", KindAny), Name: "sum_seq"},
			{Func: Min, Arg: Col("seq", KindAny), Name: "min_seq"},
			{Func: Max, Arg: Col("seq", KindAny), Name: "max_seq"},
		},
	}
	withPeakCheck(t, "run_agg_stats", func() {
		res, err := Run(context.Background(), snap, aggPlan, Options{Workers: 8})
		if err != nil {
			t.Fatalf("Run agg: %v", err)
		}
		if res.Rows != 1 ||
			res.Value(0, 0).Int != wantRows ||
			res.Value(0, 1).Int != wantSum ||
			res.Value(0, 2).Int != 0 ||
			res.Value(0, 3).Int != wantRows-1 {
			t.Fatalf("agg got [%v %v %v %v], want [%d %d 0 %d]",
				res.Value(0, 0), res.Value(0, 1), res.Value(0, 2), res.Value(0, 3), wantRows, wantSum, wantRows-1)
		}
	})

	// 6. GROUP BY dictionary-coded host column (exercises codedWorker + OnBatchDone).
	groupPlan := &Aggregate{
		Input: &Scan{},
		Keys:  []Named{{Name: "host", Expr: Col("host", KindAny)}},
		Aggs: []Agg{
			{Func: Count, Name: "cnt"},
			{Func: Sum, Arg: Col("seq", KindAny), Name: "sum_seq"},
		},
	}
	withPeakCheck(t, "run_group_by_dict", func() {
		res, err := Run(context.Background(), snap, groupPlan, Options{Workers: 8})
		if err != nil {
			t.Fatalf("Run group by: %v", err)
		}
		var rowsAcc, sumAcc int64
		for r := range res.Rows {
			rowsAcc += res.Value(r, 1).Int
			sumAcc += res.Value(r, 2).Int
		}
		if res.Rows != 4 || rowsAcc != wantRows || sumAcc != wantSum {
			t.Fatalf("group by got (groups=%d, rows=%d, sum=%d), want (4, %d, %d)", res.Rows, rowsAcc, sumAcc, wantRows, wantSum)
		}
	})

	// 7. ORDER BY _time DESC/ASC LIMIT 20 and ORDER BY seq DESC LIMIT 20 with Rest (SELECT *).
	for _, tc := range []struct {
		name string
		col  string
		desc bool
		want int64
	}{
		{"top_time_desc", "_time", true, wantRows - 1},
		{"top_time_asc", "_time", false, 0},
		{"top_seq_desc", "seq", true, wantRows - 1},
	} {
		topPlan := &Sort{
			Input: &Project{
				Input: &Scan{},
				Exprs: []Named{
					{Name: "seq", Expr: Col("seq", KindAny)},
					{Name: "_time", Expr: Col("_time", vec.KindInt)},
				},
				Rest: true,
			},
			By:    []Order{{Column: tc.col, Desc: tc.desc}},
			Limit: 20,
		}
		withPeakCheck(t, tc.name, func() {
			res, err := Run(context.Background(), snap, topPlan, Options{Workers: 8})
			if err != nil {
				t.Fatalf("Run %s: %v", tc.name, err)
			}
			if res.Rows != 20 || res.Value(0, 0).Int != tc.want {
				t.Fatalf("%s got (rows=%d, first_seq=%v), want (20, %d)", tc.name, res.Rows, res.Value(0, 0), tc.want)
			}
		})
	}

	// 8. StreamStats (Phase 1 scan + Phase 3 block re-open via partIdx).
	ssPlan := &Aggregate{
		Input: &StreamStats{
			Input: &Scan{},
			Aggs:  []Agg{{Func: Count, Name: "running_cnt"}},
		},
		Aggs: []Agg{{Func: Max, Arg: StreamCol(0, StreamColKinds(Count)), Name: "max_cnt"}},
	}
	withPeakCheck(t, "run_streamstats", func() {
		res, err := Run(context.Background(), snap, ssPlan, Options{Workers: 8})
		if err != nil {
			t.Fatalf("Run streamstats: %v", err)
		}
		if res.Rows != 1 || res.Value(0, 0).Int != wantRows {
			t.Fatalf("streamstats got %v, want %d", res.Value(0, 0), wantRows)
		}
	})

	// 9. Dedup (exercises dedup + finishDedup late resolution).
	dedupPlan := &Sort{
		Input: &Project{
			Input: &Scan{},
			Exprs: []Named{
				{Name: "host", Expr: Col("host", KindAny)},
				{Name: "seq", Expr: Col("seq", KindAny)},
			},
		},
		Dedup: &Dedup{Keys: []*Expr{Col("host", KindAny)}, Count: 1},
	}
	withPeakCheck(t, "run_dedup", func() {
		res, err := Run(context.Background(), snap, dedupPlan, Options{Workers: 8})
		if err != nil {
			t.Fatalf("Run dedup: %v", err)
		}
		if res.Rows != 4 {
			t.Fatalf("dedup rows = %d, want 4", res.Rows)
		}
	})

	// 10. BM25 / WAND top-K.
	bm := ir.NewBM25()
	bm.Clauses = []ir.BM25Clause{{Boost: 1, Search: &ir.Search{Mode: ir.SearchWord, Field: "msg", Pattern: "alpha"}}}
	bmExpr, err := BM25Expr(bm)
	if err != nil {
		t.Fatal(err)
	}
	bmPlan := &Sort{
		Input: &Project{
			Input: &Scan{Filter: Gt(bmExpr, Float(0))},
			Exprs: []Named{
				{Name: "seq", Expr: Col("seq", KindAny)},
				{Name: "score", Expr: bmExpr},
			},
		},
		By:    []Order{{Column: "score", Desc: true}},
		Limit: 10,
	}
	withPeakCheck(t, "run_bm25_wand", func() {
		res, err := Run(context.Background(), snap, bmPlan, Options{Workers: 8})
		if err != nil {
			t.Fatalf("Run bm25: %v", err)
		}
		if res.Rows != 10 {
			t.Fatalf("bm25 rows = %d, want 10", res.Rows)
		}
	})

	// 11. Narrow time-range query prunes cold parts without opening them.
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	narrowPlan := &Aggregate{
		Input: &Scan{Filter: And(
			Ge(Col("_time", vec.KindInt), Int(base.UnixNano())),
			Lt(Col("_time", vec.KindInt), Int(base.Add(3*time.Hour).UnixNano())),
		)},
		Aggs: []Agg{{Func: Count, Name: "cnt"}},
	}
	evictBefore = pool.Stats().Evictions
	withPeakCheck(t, "run_narrow_time_range", func() {
		res, err := Run(context.Background(), snap, narrowPlan, Options{Workers: 4})
		if err != nil {
			t.Fatalf("Run narrow: %v", err)
		}
		if res.Rows != 1 || res.Value(0, 0).Int != 3*rowsPerPart {
			t.Fatalf("narrow count = %v, want %d", res.Value(0, 0), 3*rowsPerPart)
		}
	})
	if delta := pool.Stats().Evictions - evictBefore; delta > 3 {
		t.Fatalf("narrow 3-part query caused %d evictions, want <= 3", delta)
	}
}
