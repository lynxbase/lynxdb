package exec_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// groupedStore keeps sessions in sort-key order, with two frequent regions and
// a uniformly sampled tail. RegionWide has the same skew over a larger domain.
func groupedStore(b *testing.B, flat bool) *colstore.Snapshot {
	rows := envOr(b, "LYNXDB_BENCH_GROUPED_ROWS", 1<<20)
	dir := os.Getenv("LYNXDB_BENCH_GROUPED_DIR")
	if dir == "" {
		dir = b.TempDir()
	}
	name := "hits"
	if flat {
		name = "flat-keys"
	}
	s, err := colstore.OpenStore(filepath.Join(dir, fmt.Sprintf("%s-%d", name, rows)), colstore.StoreOptions{
		TimeField: "ts", SortKey: []string{"CounterID", "EventDate", "UserID"}, Partition: 366 * 24 * time.Hour,
		BlockRows: 16384, FlushInterval: -1, MergeFanIn: -1,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	})
	snap := s.Table().Snapshot()
	if len(snap.Parts()) == 0 {
		snap.Release()
		rng := rand.New(rand.NewPCG(123, 456))
		var lines []byte
		for i := 0; i < rows; i++ {
			region, wide := rng.IntN(9000)*24, rng.IntN(100000)*2
			switch hot := rng.IntN(100); {
			case hot < 38:
				region, wide = 229, 229
			case hot < 57:
				region, wide = 2, 2
			}
			phrase := ""
			if !flat && i%5 != 0 {
				phrase = fmt.Sprintf("search-%d", rng.IntN(rows/4+1))
			}
			// The selected rows of a flat string column have only 52 keys;
			// other rows keep the block dictionary from encoding them.
			if flat {
				if i%7 < 3 {
					phrase = fmt.Sprintf("service-%d", i%52)
				} else {
					phrase = fmt.Sprintf("event-%d", i)
				}
			}
			lines = fmt.Appendf(lines, `{"ts":1700000000,"CounterID":%d,"EventDate":%d,"UserID":%d,"RegionID":%d,"RegionWide":%d,"SearchPhrase":%q,"AdvEngineID":%d,"ResolutionWidth":%d}`+"\n", i/(1<<17), i/(1<<16), int64(i/5)*1000003, region, wide, phrase, i%7, 640+i%1300)
			if (i+1)%16384 == 0 || i+1 == rows {
				if _, err := s.Append(lines); err != nil {
					b.Fatal(err)
				}
				lines = lines[:0]
			}
		}
		if err := s.Sync(); err != nil {
			b.Fatal(err)
		}
		snap = s.Table().Snapshot()
	}
	b.Cleanup(snap.Release)
	var stored uint64
	for _, h := range snap.Parts() {
		stored += h.Rows
	}
	if stored != uint64(rows) {
		b.Fatalf("store holds %d rows, want %d", stored, rows)
	}
	return snap
}

// BenchmarkGrouped compares exact distinct, numeric and count-only aggregation
// over the same store. LYNXDB_BENCH_GROUPED_DIR reuses the generated parts.
func BenchmarkGrouped(b *testing.B) {
	snap := groupedStore(b, false)
	const numeric = "sum(AdvEngineID), count() as c, avg(ResolutionWidth)"
	const dc = "distinct_count(UserID) as d"
	const top = " | sort - c | head 10"
	for _, tc := range []struct{ name, query string }{
		{"Q5", "stats " + dc},
		{"coded", "stats " + dc + " by AdvEngineID | sort - d | head 10"},
		{"Q9", "stats " + dc + " by RegionID | sort - d | head 10"},
		{"Q10", "stats " + numeric + ", " + dc + " by RegionID" + top},
		{"Q10wide", "stats " + numeric + ", " + dc + " by RegionWide" + top},
		{"Q10_no_dc", "stats " + numeric + " by RegionID" + top},
		{"Q14", "where SearchPhrase != '' | stats " + dc + " by SearchPhrase | sort - d | head 10"},
		{"Q16", "stats count() as c by UserID" + top},
		{"computed", "eval prefix = substr(SearchPhrase, 1, 8) | stats count() as c by prefix" + top},
	} {
		b.Run(tc.name, func(b *testing.B) { benchGroupedQuery(b, snap, tc.query) })
	}
}

// BenchmarkGroupedFlat measures count-only folding over a flat column whose
// selected rows have low cardinality.
func BenchmarkGroupedFlat(b *testing.B) {
	snap := groupedStore(b, true)
	var usage part.Usage
	for _, h := range snap.Parts() {
		if err := h.AddUsage(&usage, nil); err != nil {
			b.Fatal(err)
		}
	}
	col := usage.Columns[part.ColumnKey{Path: "SearchPhrase", Kind: vec.KindString}]
	if col == nil || col.Encodings["flat"] == nil || col.Encodings["flat"].Values < col.Values*9/10 {
		b.Fatal("expected at least 90% of SearchPhrase values in flat blocks")
	}
	benchGroupedQuery(b, snap, "where AdvEngineID < 3 | stats count() as c by SearchPhrase | sort - c | head 10")
}

func benchGroupedQuery(b *testing.B, snap *colstore.Snapshot, query string) {
	disk := 0
	for _, p := range snap.Parts() {
		disk += p.Size()
	}
	plan, err := pplPlan("source=hits | "+query, time.Unix(0, 0))
	if err != nil {
		b.Fatal(err)
	}
	workersList := []int{1, 4}
	if n := runtime.GOMAXPROCS(0); n != 1 && n != 4 {
		workersList = append(workersList, n)
	}
	for _, workers := range workersList {
		b.Run(fmt.Sprintf("w=%d", workers), func(b *testing.B) {
			opts := exec.Options{Workers: workers}
			if _, err := exec.Run(b.Context(), snap, plan, opts); err != nil {
				b.Fatal(err)
			}
			var held int64
			b.ReportAllocs()
			b.ResetTimer()
			start := cpuTime()
			for i := 0; i < b.N; i++ {
				res, err := exec.Run(b.Context(), snap, plan, opts)
				if err != nil {
					b.Fatal(err)
				}
				held += res.Stats.HeldBytes
			}
			cpu := cpuTime() - start
			b.StopTimer()
			b.ReportMetric(cpu.Seconds()*1e3/float64(b.N), "cpu-ms/op")
			b.ReportMetric(cpu.Seconds()/b.Elapsed().Seconds(), "cores")
			b.ReportMetric(float64(held)/float64(b.N), "held-B")
			b.ReportMetric(float64(disk), "part-B")
		})
	}
}
