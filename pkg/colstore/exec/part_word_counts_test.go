package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildPartWordCountsStore(t testing.TB, partsCount, blocksPerPart, blockRows int, opts part.Options) (*colstore.Store, int64, int64) {
	t.Helper()
	s, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 10,
		MergeFanIn:    8,
		FlushInterval: -1,
		Part:          opts,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewSource(2026))
	ts := int64(1_700_000_000_000_000_000)
	var midStart, midEnd int64
	pads := []string{"", " ok", " handled request", " upstream worker latency check"}
	for pi := range partsCount {
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerPart {
				b := l.Batch()
				nbytes := 0
				for i := range blockRows {
					rowIdx := (pi*blocksPerPart+bi)*blockRows + i
					if pi == 1 && bi == 0 && i == 0 {
						midStart = ts
					}
					if pi == partsCount-2 && bi == blocksPerPart-1 && i == blockRows-1 {
						midEnd = ts
					}
					svc := fmt.Sprintf("svc-%02d", rowIdx%12)
					var doc string
					if rowIdx%19 == 0 {
						// Sparse null Body rows to exercise NOT vs NOT(within).
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q}`, ts, svc)
					} else {
						var extra strings.Builder
						if rowIdx%5 == 0 {
							extra.WriteString(" error")
						}
						if rowIdx%7 == 0 {
							extra.WriteString(" payment")
						}
						if rowIdx%13 == 0 {
							extra.WriteString(" cache")
						}
						if rowIdx%17 == 0 {
							extra.WriteString(" connection")
						}
						if rowIdx%23 == 0 {
							extra.WriteString(" charge charging")
						}
						extra.WriteString(pads[rowIdx%len(pads)])
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":"service request alpha beta gamma delta%s %016x %016x"}`,
							ts, svc, extra.String(), rng.Uint64(), rng.Uint64())
					}
					if err := b.AddJSON([]byte(doc), ts); err != nil {
						return err
					}
					ts += 1_000_000
					nbytes += len(doc) + 1
				}
				b.Bytes = nbytes
				if err := l.Put(b); err != nil {
					return err
				}
			}

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	return s, midStart, midEnd
}

func TestPartWordCountsExecParityAndZeroBlockOpens(t *testing.T) {
	t.Parallel()
	s, midStart, midEnd := buildPartWordCountsStore(t, 4, 6, 512, part.Options{})
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	totalBlocks := int64(4 * 6)
	for _, h := range snap.Parts() {
		if !h.HasPartWordCounts() {
			t.Fatalf("part run=%d missing SEC_PART_WORD_COUNTS", h.Run)
		}
	}

	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}
	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Word(w).IgnoreCase()) }
	mPfx := func(p string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Prefix(p).IgnoreCase()) }
	mustRe := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.TokenRegexp(expr)
		if err != nil {
			t.Fatal(err)
		}

		return p.IgnoreCase()
	}
	mustGlob := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.Glob(expr)
		if err != nil {
			t.Fatal(err)
		}

		return p.IgnoreCase()
	}

	// 1. Queries that must settle 100% from SEC_PART_WORD_COUNTS (0 block opens).
	settledCases := []struct {
		name   string
		filter *exec.Expr
	}{
		{"exact_error", mWord("error")},
		{"exact_payment", mWord("payment")},
		{"absent_word", mWord("neverpresentword")},
		{"not_error", exec.Not(mWord("error"))},
		{"single_prefix", mPfx("paym")},
		{"absent_prefix", mPfx("zzzz")},
		{"single_regexp", exec.Match(anyOf("Body"), mustRe("c.che"))},
		{"single_glob", exec.Match(anyOf("Body"), mustGlob("c?che"))},
		{"single_suffix", exec.Match(anyOf("Body"), mustGlob("*tion"))},
	}
	for _, tc := range settledCases {
		t.Run(tc.name, func(t *testing.T) {
			st := agreeCompare(t, snap, countOf(tc.filter), false, tc.name)
			if st.Blocks != 0 {
				t.Errorf("%s: opened %d blocks, want 0 (stats=%+v)", tc.name, st.Blocks, st)
			}
			if st.CountedByIndex != totalBlocks || st.CountedByDirectory != totalBlocks {
				t.Errorf("%s: CountedByIndex=%d CountedByDirectory=%d, want %d",
					tc.name, st.CountedByIndex, st.CountedByDirectory, totalBlocks)
			}
		})
	}

	// 2. Interior time window: 2 interior parts settled by part word counts, 2 outer parts skipped by time -> 0 block opens.
	t.Run("interior_time_window", func(t *testing.T) {
		f := exec.And(
			mWord("error"),
			exec.Ge(exec.Time(), exec.Int(midStart)),
			exec.Le(exec.Time(), exec.Int(midEnd)),
		)
		st := agreeCompare(t, snap, countOf(f), false, "interior_time_window")
		if st.Blocks != 0 {
			t.Errorf("interior_time_window: opened %d blocks, want 0 (stats=%+v)", st.Blocks, st)
		}
		if st.CountedByIndex != 12 || st.SkippedByTime != 12 {
			t.Errorf("interior_time_window: CountedByIndex=%d SkippedByTime=%d, want 12 and 12", st.CountedByIndex, st.SkippedByTime)
		}
	})

	// 3. Straddling time window: interior part settled by part word counts, boundary parts scanned cleanly.
	t.Run("straddling_time_window", func(t *testing.T) {
		f := exec.And(
			mWord("error"),
			exec.Ge(exec.Time(), exec.Int(midStart-500_000_000)),
			exec.Le(exec.Time(), exec.Int(midEnd+500_000_000)),
		)
		st := agreeCompare(t, snap, countOf(f), false, "straddling_time_window")
		if st.CountedByIndex != 12 {
			t.Errorf("straddling_time_window: CountedByIndex=%d, want 12 (2 interior parts)", st.CountedByIndex)
		}
	})

	// 4. Multi-word prefix (charge, charging) cannot settle from part counts alone -> falls back cleanly with exact parity.
	t.Run("multi_word_prefix_fallback", func(t *testing.T) {
		st := agreeCompare(t, snap, countOf(mPfx("charg")), false, "multi_word_prefix_fallback")
		if st.CountedByIndex != 0 {
			t.Errorf("multi_word_prefix_fallback: expected fallback (CountedByIndex=0), got %+v", st)
		}
	})
}

func BenchmarkPartWordCounts(b *testing.B) {
	// 4 parts x 32 blocks/part = 128 blocks (~2M rows scaled down to 1024 rows/block for fast setup).
	s, midStart, midEnd := buildPartWordCountsStore(b, 4, 32, 1024, part.Options{})
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}
	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Word(w).IgnoreCase()) }
	mPfx := func(p string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Prefix(p).IgnoreCase()) }
	reCache, err := tokenfilter.TokenRegexp("c.che")
	if err != nil {
		b.Fatal(err)
	}
	reCache = reCache.IgnoreCase()

	cases := []struct {
		name string
		plan exec.Node
	}{
		{"ExactWord", countOf(mWord("error"))},
		{"ExactWordRare", countOf(mWord("payment"))},
		{"SingleWordPrefix", countOf(mPfx("paym"))},
		{"SingleWordRegexp", countOf(exec.Match(anyOf("Body"), reCache))},
		{"TimeWindowInterior", countOf(exec.And(
			mWord("error"),
			exec.Ge(exec.Time(), exec.Int(midStart)),
			exec.Le(exec.Time(), exec.Int(midEnd)),
		))},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var last exec.Stats
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				res, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				last = res.Stats
			}
			b.ReportMetric(float64(last.Blocks), "blks-open")
			b.ReportMetric(float64(last.CountedByIndex), "idx-blks")
		})
	}
}
