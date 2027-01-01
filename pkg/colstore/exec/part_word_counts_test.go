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

func TestPartWordCountsBooleanPruningAndNarrowingParity(t *testing.T) {
	t.Parallel()
	const (
		blocksPerPart = 4
		blockRows     = 512
	)
	s, err := colstore.OpenStore(filepath.Join(t.TempDir(), "bool_pwc"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 10,
		MergeFanIn:    64,
		FlushInterval: -1,
		SortKey:       []string{"ServiceName"},
		Part:          part.Options{Ordered: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	rng := rand.New(rand.NewSource(8842))
	ts := int64(1_700_000_000_000_000_000)
	pads := []string{"", " ok", " handled request", " upstream worker latency check"}

	partMinT := make([]int64, 9)
	partMaxT := make([]int64, 9)

	// Load 9 parts with distinct token/sparsity/overflow/tier characteristics:
	// 0: 0 of q08 tokens (pruned to 0 in O(1))
	// 1: 1 of q08 tokens ("error"), dense (settled in O(1))
	// 2: 1 of q08 tokens ("timeout"), sparse NULL Body rows (settled in O(1))
	// 3: 2 of q08 tokens ("error", "failed") -> narrowed to 2-way OR
	// 4: 3 of q08 tokens ("denied", "refused", "invalid"), sparse NULLs -> narrowed to 3-way OR
	// 5: Body path absent (!hasPath), OtherBody carries SEC_PART_WORD_COUNTS
	// 6: overflowed UnlistedSummary (>18,000 unique tokens -> Complete()==false) + "error" + rare "evictedrare"
	// 7: Tier-0 unindexed part (NoWordIndex=true) with "error" and "timeout"
	// 8: every row contains "commonall", 0 of q08 tokens (pwcAll short-circuit)
	for pi := range 9 {
		if pi == 7 {
			s.SetWordIndex(false)
		} else {
			s.SetWordIndex(true)
		}
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerPart {
				b := l.Batch()
				nbytes := 0
				for i := range blockRows {
					if bi == 0 && i == 0 {
						partMinT[pi] = ts
					}
					partMaxT[pi] = ts
					svc := fmt.Sprintf("svc-%02d", pi)
					var doc string
					switch pi {
					case 0:
						body := fmt.Sprintf("nominal worker alpha beta gamma delta%s %016x %016x",
							pads[i%len(pads)], rng.Uint64(), rng.Uint64())
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
					case 1:
						extra := ""
						if i%7 == 0 {
							extra = " error"
						}
						body := fmt.Sprintf("commonall worker alpha beta gamma delta%s%s %016x %016x",
							extra, pads[i%len(pads)], rng.Uint64(), rng.Uint64())
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
					case 2:
						if i%11 == 0 {
							doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q}`, ts, svc)
						} else {
							extra := ""
							if i%13 == 0 {
								extra = " timeout"
							}
							body := fmt.Sprintf("commonall worker alpha beta gamma delta%s%s %016x %016x",
								extra, pads[i%len(pads)], rng.Uint64(), rng.Uint64())
							doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
						}
					case 3:
						extra := ""
						if i%5 == 0 {
							extra += " error"
						}
						if i%9 == 0 {
							extra += " failed"
						}
						body := fmt.Sprintf("commonall worker alpha beta gamma delta%s%s %016x %016x",
							extra, pads[i%len(pads)], rng.Uint64(), rng.Uint64())
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
					case 4:
						if i%17 == 0 {
							doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q}`, ts, svc)
						} else {
							extra := ""
							if i%6 == 0 {
								extra += " denied"
							}
							if i%10 == 0 {
								extra += " refused"
							}
							if i%14 == 0 {
								extra += " invalid"
							}
							body := fmt.Sprintf("commonall worker alpha beta gamma delta%s%s %016x %016x",
								extra, pads[i%len(pads)], rng.Uint64(), rng.Uint64())
							doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
						}
					case 5:
						other := fmt.Sprintf("other column payload alpha beta gamma delta%s %016x %016x",
							pads[i%len(pads)], rng.Uint64(), rng.Uint64())
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"OtherBody":%q}`, ts, svc, other)
					case 6:
						var sb strings.Builder
						sb.WriteString("commonall worker alpha ")
						if i%8 == 0 {
							sb.WriteString("error ")
						}
						if bi == 2 && i == 7 {
							// Single-row token with digits that gets evicted into UnlistedSummary.
							sb.WriteString("evictedtok9942 ")
						}
						for range 10 {
							fmt.Fprintf(&sb, "%016x ", rng.Uint64())
						}
						sb.WriteString(pads[i%len(pads)])
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, sb.String())
					case 7:
						extra := ""
						if i%11 == 0 {
							extra += " error"
						}
						if i%15 == 0 {
							extra += " timeout"
						}
						body := fmt.Sprintf("commonall tier0 worker alpha beta gamma delta%s%s %016x %016x",
							extra, pads[i%len(pads)], rng.Uint64(), rng.Uint64())
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
					case 8:
						body := fmt.Sprintf("commonall worker alpha beta gamma delta%s %016x %016x",
							pads[i%len(pads)], rng.Uint64(), rng.Uint64())
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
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

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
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
	notWithin := func(w string) *exec.Expr { return exec.Eq(mWord(w), exec.Bool(false)) }
	mustGlob := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.Glob(expr)
		if err != nil {
			t.Fatal(err)
		}

		return p.IgnoreCase()
	}

	q08 := exec.Or(
		mWord("error"), mWord("failed"), mWord("timeout"), mWord("exception"),
		mWord("denied"), mWord("refused"), mWord("invalid"), mWord("unavailable"),
	)

	cases := []struct {
		name   string
		filter *exec.Expr
	}{
		{"q08_or8", q08},
		{"or8_all_absent", exec.Or(mWord("zzz1"), mWord("zzz2"), mWord("zzz3"), mWord("zzz4"))},
		{"or_duplicate_exact", exec.Or(mWord("error"), mWord("error"), mWord("unavailable"))},
		{"or_with_commonall", exec.Or(mWord("commonall"), mWord("error"), mWord("timeout"))},
		{"or_with_overflow_evicted", exec.Or(mWord("error"), mWord("evictedtok9942"), mWord("unavailable"))},
		{"and_with_absent", exec.And(mWord("error"), mWord("unavailable"))},
		{"and_with_commonall", exec.And(mWord("commonall"), mWord("error"))},
		{"and_with_commonall_timeout_sparse", exec.And(mWord("commonall"), mWord("timeout"))},
		{"and_two_present", exec.And(mWord("error"), mWord("failed"))},
		{"and_not_mixed", exec.And(mWord("error"), exec.Not(mWord("failed")))},
		{"and_not_absent", exec.And(mWord("error"), exec.Not(mWord("unavailable")))},
		{"and_not_within_absent", exec.And(mWord("error"), notWithin("unavailable"))},
		{"and_not_within_present", exec.And(mWord("error"), notWithin("failed"))},
		{"not_within_single_error", notWithin("error")},
		{"not_within_single_absent", notWithin("unavailable")},
		{"not_within_or_mixed", exec.Eq(exec.Or(mWord("error"), mWord("unavailable")), exec.Bool(false))},
		{"not_q08", exec.Not(q08)},
		{"not_and_error_failed", exec.Not(exec.And(mWord("error"), mWord("failed")))},
		{"not_not_error", exec.Not(exec.Not(mWord("error")))},
		{"atleast_2of5", exec.AtLeast(2, mWord("error"), mWord("failed"), mWord("denied"), mWord("refused"), mWord("unavailable"))},
		{"atleast_3of5_with_commonall", exec.AtLeast(3, mWord("commonall"), mWord("error"), mWord("failed"), mWord("denied"), mWord("refused"))},
		{"atleast_1of2_pruned", exec.AtLeast(1, mWord("timeout"), mWord("unavailable"))},
		{"or_prefix_and_glob", exec.Or(mPfx("timeo"), exec.Match(anyOf("Body"), mustGlob("fail?d")), mWord("unavailable"))},
		{"q08_interior_window_parts0to2", exec.And(
			q08,
			exec.Ge(exec.Time(), exec.Int(partMinT[0])),
			exec.Le(exec.Time(), exec.Int(partMaxT[2])),
		)},
		{"q08_straddling_window", exec.And(
			q08,
			exec.Ge(exec.Time(), exec.Int(partMinT[1]+10_000_000)),
			exec.Le(exec.Time(), exec.Int(partMaxT[4]-10_000_000)),
		)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := agreeCompare(t, snap, countOf(tc.filter), false, tc.name)
			// Parts 0, 1, 2 each have <= 1 of q08's 8 tokens -> must settle with 0 blocks opened!
			if tc.name == "q08_interior_window_parts0to2" {
				wantIdx := int64(3 * blocksPerPart)
				if st.Blocks != 0 || st.CountedByIndex != wantIdx {
					t.Errorf("q08_interior_window_parts0to2: Blocks=%d CountedByIndex=%d, want 0 and %d",
						st.Blocks, st.CountedByIndex, wantIdx)
				}
			}
			// On full q08: parts 0, 1, 2, 5, 6 (only error + settled absent words), 8 must settle via SEC_PART_WORD_COUNTS.
			if tc.name == "q08_or8" {
				minIdx := int64(5 * blocksPerPart)
				if st.CountedByIndex < minIdx {
					t.Errorf("q08_or8: CountedByIndex=%d, want >= %d", st.CountedByIndex, minIdx)
				}
			}
		})
	}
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
