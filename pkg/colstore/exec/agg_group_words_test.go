package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildBooleanWordStore(t testing.TB, partsCount, blocksPerPart, blockRows int, groupedStyle bool) (*colstore.Store, int64, int64) {
	t.Helper()
	s, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 10,
		MergeFanIn:    8,
		FlushInterval: -1,
		Part:          part.Options{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewSource(4042))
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
					if !groupedStyle && rowIdx%29 == 0 {
						// Sparse null Body rows to verify NOT and within semantics.
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q}`, ts, svc)
					} else {
						var sb strings.Builder
						sb.WriteString("service request alpha beta")
						if rowIdx%5 == 0 {
							sb.WriteString(" error")
						}
						if rowIdx%7 == 0 {
							sb.WriteString(" failed")
						}
						if rowIdx%11 == 0 {
							sb.WriteString(" charge")
						}
						if rowIdx%13 == 0 && bi%2 == 0 {
							// Present in half the blocks so AND NOT exercises both
							// absent-word shortcut and bitmap subtraction.
							sb.WriteString(" cache")
						}
						switch rowIdx % 17 {
						case 0:
							sb.WriteString(" connect")
						case 1:
							sb.WriteString(" connected")
						case 2:
							sb.WriteString(" connection")
						}
						switch rowIdx % 23 {
						case 0:
							sb.WriteString(" payment")
						case 1:
							sb.WriteString(" exception")
						case 2:
							sb.WriteString(" refused")
						case 3:
							sb.WriteString(" send")
						case 4:
							sb.WriteString(" confirmation")
						case 5:
							sb.WriteString(" email")
						case 6:
							sb.WriteString(" expected")
						case 7:
							sb.WriteString(" deadline")
						}
						if groupedStyle {
							// Low distinct word-set count + variable-length padding so flat
							// columns stay paged and exercise grouped WordIndex encoding.
							fmt.Fprintf(&sb, " trace=%016x%s", rng.Uint64(), pads[rowIdx%len(pads)])
						} else {
							fmt.Fprintf(&sb, "%s %016x %016x", pads[rowIdx%len(pads)], rng.Uint64(), rng.Uint64())
						}
						doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, sb.String())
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

func TestGroupWordCountsBooleanParity(t *testing.T) {
	t.Parallel()
	for _, tcMode := range []struct {
		name    string
		grouped bool
	}{
		{"flat_sparse", false},
		{"grouped_dense", true},
	} {
		t.Run(tcMode.name, func(t *testing.T) {
			t.Parallel()
			s, midStart, midEnd := buildBooleanWordStore(t, 4, 4, 1024, tcMode.grouped)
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

			or8 := exec.Or(
				mWord("payment"), mWord("exception"), mWord("refused"), mWord("send"),
				mWord("confirmation"), mWord("email"), mWord("expected"), mWord("deadline"),
			)

			cases := []struct {
				name   string
				filter *exec.Expr
			}{
				{"single_word", mWord("error")},
				{"and_2", exec.And(mWord("error"), mWord("failed"))},
				{"and_4", exec.And(mWord("error"), mWord("failed"), mWord("charge"), mWord("cache"))},
				{"or_2", exec.Or(mWord("error"), mWord("failed"))},
				{"or_8", or8},
				{"atleast_2of4", exec.AtLeast(2, mWord("error"), mWord("failed"), mWord("charge"), mWord("cache"))},
				{"atleast_3of5", exec.AtLeast(3, mWord("error"), mWord("failed"), mWord("charge"), mWord("cache"), mWord("connect"))},
				{"atleast_4of5", exec.AtLeast(4, mWord("error"), mWord("failed"), mWord("charge"), mWord("cache"), mWord("connect"))},
				{"regexp_conn", exec.Match(anyOf("Body"), mustRe("conn.*"))},
				{"regexp_cache", exec.Match(anyOf("Body"), mustRe("c.che"))},
				{"prefix_conn", mPfx("conn")},
				{"glob_suffix", exec.Match(anyOf("Body"), mustGlob("*tion"))},
				{"glob_substr", exec.Match(anyOf("Body"), mustGlob("*nnec*"))},
				{"and_not_mixed", exec.And(mWord("error"), exec.Not(mWord("cache")))},
				{"and_not_absent", exec.And(mWord("error"), exec.Not(mWord("neverpresentword")))},
				{"or_and_not", exec.And(exec.Or(mWord("error"), mWord("failed")), exec.Not(mWord("charge")))},
				{"or_and_not_absent", exec.And(exec.Or(mWord("error"), mWord("failed")), exec.Not(mWord("neverpresentword")))},
				{"not_single_word", exec.Not(mWord("error"))},
				{"not_or", exec.Not(exec.Or(mWord("error"), mWord("failed")))},
				{"or8_interior_window", exec.And(
					or8,
					exec.Ge(exec.Time(), exec.Int(midStart)),
					exec.Le(exec.Time(), exec.Int(midEnd)),
				)},
				{"or8_straddling_window", exec.And(
					or8,
					exec.Ge(exec.Time(), exec.Int(midStart-500_000_000)),
					exec.Le(exec.Time(), exec.Int(midEnd+500_000_000)),
				)},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					agreeCompare(t, snap, countOf(tc.filter), false, tc.name)
				})
			}
		})
	}
}

func BenchmarkBooleanWordCounts(b *testing.B) {
	// 4 parts x 32 blocks/part = 128 blocks (~262k rows).
	s, midStart, midEnd := buildBooleanWordStore(b, 4, 32, 2048, false)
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
	or8 := exec.Or(
		mWord("payment"), mWord("exception"), mWord("refused"), mWord("send"),
		mWord("confirmation"), mWord("email"), mWord("expected"), mWord("deadline"),
	)

	cases := []struct {
		name string
		plan exec.Node
	}{
		{"OR_2Term", countOf(exec.Or(mWord("error"), mWord("failed")))},
		{"OR_8Term", countOf(or8)},
		{"AtLeast_2of4", countOf(exec.AtLeast(2, mWord("error"), mWord("failed"), mWord("charge"), mWord("cache")))},
		{"Prefix_MultiWord", countOf(mPfx("conn"))},
		{"AndNot_Mixed", countOf(exec.And(mWord("error"), exec.Not(mWord("cache"))))},
		{"OrAndNot", countOf(exec.And(exec.Or(mWord("error"), mWord("failed")), exec.Not(mWord("charge"))))},
		{"OR_8Term_Window", countOf(exec.And(
			or8,
			exec.Ge(exec.Time(), exec.Int(midStart)),
			exec.Le(exec.Time(), exec.Int(midEnd)),
		))},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 4, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkGroupBatchBooleanWordCounts(b *testing.B) {
	// 30-column wide schema: 4 parts x 64 blocks/part = 256 blocks (~524k rows),
	// exercising blockless GroupWordCursor against 30-column OpenBlock overhead.
	const (
		partsCount    = 4
		blocksPerPart = 64
		blockRows     = 2048
	)
	s, err := colstore.OpenStore(filepath.Join(b.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 10,
		MergeFanIn:    8,
		FlushInterval: -1,
		Part:          part.Options{},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewSource(9091))
	ts := int64(1_700_000_000_000_000_000)
	var midStart, midEnd int64
	for pi := range partsCount {
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerPart {
				bch := l.Batch()
				nbytes := 0
				hasError := bi%4 == 0
				hasFailed := bi%6 == 0
				hasCache := bi%12 == 0
				hasCharge := bi%8 == 0
				hasConn := bi%5 == 0
				for i := range blockRows {
					rowIdx := (pi*blocksPerPart+bi)*blockRows + i
					if pi == 1 && bi == 0 && i == 0 {
						midStart = ts
					}
					if pi == partsCount-2 && bi == blocksPerPart-1 && i == blockRows-1 {
						midEnd = ts
					}
					var sb strings.Builder
					sb.WriteString("http request completed status ok")
					if hasError && i%11 == 0 {
						sb.WriteString(" error")
					}
					if hasFailed && i%13 == 0 {
						sb.WriteString(" failed")
					}
					if hasCache && i%17 == 0 {
						sb.WriteString(" cache")
					}
					if hasCharge && i%19 == 0 {
						sb.WriteString(" charge")
					}
					if hasConn && i%9 == 0 {
						switch i % 3 {
						case 0:
							sb.WriteString(" connect")
						case 1:
							sb.WriteString(" connected")
						default:
							sb.WriteString(" connection")
						}
					}
					if bi%10 == 0 && i%23 == 0 {
						switch (bi + i) % 8 {
						case 0:
							sb.WriteString(" payment")
						case 1:
							sb.WriteString(" exception")
						case 2:
							sb.WriteString(" refused")
						case 3:
							sb.WriteString(" send")
						case 4:
							sb.WriteString(" confirmation")
						case 5:
							sb.WriteString(" email")
						case 6:
							sb.WriteString(" expected")
						default:
							sb.WriteString(" deadline")
						}
					}
					fmt.Fprintf(&sb, " req=%016x", rng.Uint64())
					doc := fmt.Sprintf(
						`{"ts":%d,"TraceId":"%016x%016x","SpanId":"%016x","TraceFlags":1,"SeverityText":"INFO","SeverityNumber":9,"ServiceName":"svc-%02d","Body":%q,"ScopeName":"svc","ScopeVersion":"1.0","r0":"v%d","r1":"v%d","r2":"v%d","r3":"v%d","r4":"v%d","r5":"v%d","r6":"v%d","r7":"v%d","r8":"v%d","r9":"v%d","a0":%d,"a1":%d,"a2":%d,"a3":%d,"a4":%d,"a5":"k%d","a6":"k%d","a7":"k%d","a8":"k%d","a9":"k%d"}`,
						ts, rng.Uint64(), rng.Uint64(), rng.Uint64(), rowIdx%12, sb.String(),
						rowIdx%7, rowIdx%11, rowIdx%13, rowIdx%17, rowIdx%19,
						rowIdx%23, rowIdx%29, rowIdx%31, rowIdx%37, rowIdx%41,
						rowIdx%100, rowIdx%200, rowIdx%300, rowIdx%400, rowIdx%500,
						rowIdx%5, rowIdx%6, rowIdx%7, rowIdx%8, rowIdx%9,
					)
					if err := bch.AddJSON([]byte(doc), ts); err != nil {
						return err
					}
					ts += 1_000_000
					nbytes += len(doc) + 1
				}
				bch.Bytes = nbytes
				if err := l.Put(bch); err != nil {
					return err
				}
			}

			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
	}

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
	or8 := exec.Or(
		mWord("payment"), mWord("exception"), mWord("refused"), mWord("send"),
		mWord("confirmation"), mWord("email"), mWord("expected"), mWord("deadline"),
	)

	cases := []struct {
		name string
		plan exec.Node
	}{
		{"OR_2Term", countOf(exec.Or(mWord("error"), mWord("failed")))},
		{"OR_8Term", countOf(or8)},
		{"Prefix_MultiWord", countOf(mPfx("conn"))},
		{"AndNot_Selective", countOf(exec.And(mWord("error"), exec.Not(mWord("cache"))))},
		{"OrAndNot", countOf(exec.And(exec.Or(mWord("error"), mWord("failed")), exec.Not(mWord("charge"))))},
		{"OR_8Term_Window", countOf(exec.And(
			or8,
			exec.Ge(exec.Time(), exec.Int(midStart)),
			exec.Le(exec.Time(), exec.Int(midEnd)),
		))},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 4, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// buildSelectiveGroupWordStore creates a single-part multi-group store where
// rare q02/q08/q18 tokens appear only in a small subset of blocks inside one
// filter group, matching selective ServiceName-sorted 10B log workloads.
func buildSelectiveGroupWordStore(tb testing.TB, blocks, blockRows, groupBlocks int) (*colstore.Store, int64, int64) {
	tb.Helper()
	s, err := colstore.OpenStore(filepath.Join(tb.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   128 << 20,
		MergeFanIn:    8,
		FlushInterval: -1,
		Part: part.Options{
			FilterGroupBlocks: groupBlocks,
			FilterGroupBytes:  part.CompactFilterGroupBytes,
		},
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewSource(10101))
	ts := int64(1_700_000_000_000_000_000)
	var midStart, midEnd int64
	err = s.Load(context.Background(), 0, 1, func(l *colstore.Loader) error {
		for bi := range blocks {
			bch := l.Batch()
			nbytes := 0
			// Place selective hits ONLY inside blocks [130..184] (group 2 when groupBlocks=64).
			hasQ02 := bi == 130 || bi == 131
			hasQ08 := bi == 130 || bi == 135 || bi == 140 || bi == 145
			hasQ18 := bi >= 132 && bi <= 184 && (bi-132)%8 == 0
			for i := range blockRows {
				if bi == 128 && i == 0 {
					midStart = ts
				}
				if bi == 191 && i == blockRows-1 {
					midEnd = ts
				}
				var sb strings.Builder
				sb.WriteString("http request completed status ok service gateway worker")
				if hasQ02 && i%32 == 0 {
					sb.WriteString(" payment")
				}
				if hasQ08 && i%32 == 1 {
					switch (bi + i) % 8 {
					case 0:
						sb.WriteString(" timeout")
					case 1:
						sb.WriteString(" exception")
					case 2:
						sb.WriteString(" refused")
					case 3:
						sb.WriteString(" send")
					case 4:
						sb.WriteString(" confirmation")
					case 5:
						sb.WriteString(" email")
					case 6:
						sb.WriteString(" expected")
					default:
						sb.WriteString(" deadline")
					}
				}
				if hasQ18 && i%16 == 2 {
					switch i % 3 {
					case 0:
						sb.WriteString(" connect")
					case 1:
						sb.WriteString(" connected")
					default:
						sb.WriteString(" connection")
					}
				}
				if bi%5 == 0 && i%11 == 0 {
					sb.WriteString(" error")
				}
				if bi%7 == 0 && i%13 == 0 {
					sb.WriteString(" failed")
				}
				fmt.Fprintf(&sb, " req=%016x", rng.Uint64())
				doc := fmt.Sprintf(`{"ts":%d,"ServiceName":"svc-%02d","Body":%q}`, ts, bi/64, sb.String())
				if err := bch.AddJSON([]byte(doc), ts); err != nil {
					return err
				}
				ts += 1_000_000
				nbytes += len(doc) + 1
			}
			bch.Bytes = nbytes
			if err := l.Put(bch); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}

	return s, midStart, midEnd
}

func overlapBytes(a, b [2]int) int64 {
	lo := max(a[0], b[0])
	hi := min(a[1], b[1])
	if hi <= lo {
		return 0
	}

	return int64(hi - lo)
}

func TestCountGroupWordsSelectiveReadAheadAndParity(t *testing.T) {
	t.Parallel()
	// 256 blocks = 4 filter groups x 64 blocks.
	s, midStart, midEnd := buildSelectiveGroupWordStore(t, 256, 1024, 64)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	parts := snap.Parts()
	if len(parts) != 1 {
		t.Fatalf("expected 1 part, got %d", len(parts))
	}
	p, lease, err := snap.PinPart(context.Background(), parts[0])
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if p.NumGroups() != 4 {
		t.Fatalf("NumGroups = %d, want 4", p.NumGroups())
	}
	bodyID, ok := p.PathID("Body")
	if !ok {
		t.Fatal("missing Body path")
	}

	// Discover exact GroupWordDirs byte ranges per group using AheadWordDirs.
	groupDirSpans := make([][2]int, p.NumGroups())
	var totalGroupWordDirs int64
	for gi := range p.NumGroups() {
		p.ForgetReadAhead()
		var span [2]int
		p.SetReadAhead(func(off, n int) { span = [2]int{off, off + n} })
		p.AheadWordDirs(gi, bodyID)
		p.SetReadAhead(nil)
		if span[1] <= span[0] {
			t.Fatalf("group %d missing GroupWordDirs for Body", gi)
		}
		groupDirSpans[gi] = span
		totalGroupWordDirs += int64(span[1] - span[0])
	}

	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}
	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Word(w).IgnoreCase()) }
	mPfx := func(pfx string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Prefix(pfx).IgnoreCase()) }
	mustRe := func(expr string) tokenfilter.Pattern {
		pat, err := tokenfilter.TokenRegexp(expr)
		if err != nil {
			t.Fatal(err)
		}

		return pat.IgnoreCase()
	}
	or8 := exec.Or(
		mWord("payment"), mWord("exception"), mWord("refused"), mWord("send"),
		mWord("confirmation"), mWord("email"), mWord("expected"), mWord("deadline"),
	)

	selectiveCases := []struct {
		name           string
		filter         *exec.Expr
		maxAdvisedFrac float64
		zeroGroups     []int
		activeGroup    int // >= 0 asserts this group actually advised > 0 GroupWordDirs bytes via countGroupWords
	}{
		{"q02_payment_and", exec.And(mWord("payment"), mWord("error")), 0.05, []int{0, 1, 3}, 2},
		{"q02_payment_and_tautology_pwc", exec.And(mWord("payment"), mWord("completed")), 0.0001, []int{0, 1, 2, 3}, -1},
		{"q08_or8", or8, 0.20, []int{0, 1, 3}, 2},
		{"q18_regexp_conn", exec.Match(anyOf("Body"), mustRe("conn.*")), 0.25, []int{0, 1, 3}, 2},
		{"prefix_conn", mPfx("conn"), 0.25, []int{0, 1, 3}, 2},
		{"zero_hit_word", exec.And(mWord("neverpresenttokenxyz"), mWord("completed")), 0.0001, []int{0, 1, 2, 3}, -1},
	}

	for _, tc := range selectiveCases {
		t.Run(tc.name, func(t *testing.T) {
			plan := countOf(tc.filter)
			// Verify bit-for-bit parity against standard scan.
			agreeCompare(t, snap, plan, false, tc.name)

			// Verify cold GroupWordDirs readAhead reduction with both Workers=4 and Workers=8 (sub-job split!).
			for _, workers := range []int{4, 8} {
				var mu sync.Mutex
				var asked [][2]int
				p.SetReadAhead(func(off, n int) {
					mu.Lock()
					asked = append(asked, [2]int{off, off + n})
					mu.Unlock()
				})
				p.ForgetReadAhead()

				if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: workers, Forgetful: true}); err != nil {
					t.Fatal(err)
				}
				p.SetReadAhead(nil)

				perGroup := make([]int64, len(groupDirSpans))
				var totalAdvised int64
				for _, sp := range asked {
					for gi, gs := range groupDirSpans {
						if ov := overlapBytes(sp, gs); ov > 0 {
							perGroup[gi] += ov
							totalAdvised += ov
						}
					}
				}
				for _, zgi := range tc.zeroGroups {
					if perGroup[zgi] != 0 {
						t.Fatalf("%s (workers=%d): non-matching group %d advised %d GroupWordDirs bytes, want 0",
							tc.name, workers, zgi, perGroup[zgi])
					}
				}
				if tc.activeGroup >= 0 && perGroup[tc.activeGroup] == 0 {
					t.Fatalf("%s (workers=%d): expected matching group %d to advise >0 GroupWordDirs bytes",
						tc.name, workers, tc.activeGroup)
				}
				frac := float64(totalAdvised) / float64(totalGroupWordDirs)
				if frac > tc.maxAdvisedFrac {
					t.Fatalf("%s (workers=%d): advised %d/%d GroupWordDirs bytes (%.2f%%), want <= %.2f%%",
						tc.name, workers, totalAdvised, totalGroupWordDirs, 100*frac, 100*tc.maxAdvisedFrac)
				}
			}
		})
	}

	// Verify >64-block groups (128 blocks/group), boundary time windows, AtLeast,
	// NOT, and Misses cache repeat runs all match standard scan exactly.
	sLarge, _, _ := buildSelectiveGroupWordStore(t, 256, 1024, 128)
	snapLarge, err := sLarge.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snapLarge.Release()
	pLarge, leaseLarge, err := snapLarge.PinPart(context.Background(), snapLarge.Parts()[0])
	if err != nil {
		t.Fatal(err)
	}
	defer leaseLarge.Release()
	if pLarge.NumGroups() != 2 {
		t.Fatalf("large-group NumGroups = %d, want 2", pLarge.NumGroups())
	}
	extraCases := []struct {
		name   string
		filter *exec.Expr
	}{
		{"128blk_q02", mWord("payment")},
		{"128blk_q08", or8},
		{"128blk_q18", exec.Match(anyOf("Body"), mustRe("conn.*"))},
		{"128blk_atleast_2of3", exec.AtLeast(2, mWord("error"), mWord("failed"), mWord("payment"))},
		{"128blk_not_payment", exec.Not(mWord("payment"))},
		{"128blk_straddling_window", exec.And(
			or8,
			exec.Ge(exec.Time(), exec.Int(midStart-500_000_000)),
			exec.Le(exec.Time(), exec.Int(midEnd+500_000_000)),
		)},
	}
	for _, tc := range extraCases {
		t.Run(tc.name, func(t *testing.T) {
			agreeCompare(t, snapLarge, countOf(tc.filter), false, tc.name)
			// Repeat with Workers=8 (triggers sub-job split across 128-block groups)
			// and Forgetful=false (populates and reuses Misses cache).
			r1, err := exec.Run(context.Background(), snapLarge, countOf(tc.filter), exec.Options{Workers: 8, Forgetful: false})
			if err != nil {
				t.Fatal(err)
			}
			r2, err := exec.Run(context.Background(), snapLarge, countOf(tc.filter), exec.Options{Workers: 8, Forgetful: false})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(resultRows(r1), resultRows(r2)) {
				t.Fatalf("%s Misses repeat mismatch: %v vs %v", tc.name, resultRows(r1), resultRows(r2))
			}
		})
	}
}

func BenchmarkCountGroupWordsSelectiveQ02Q08Q18(b *testing.B) {
	s, _, _ := buildSelectiveGroupWordStore(b, 256, 1024, 64)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	p, lease, err := snap.PinPart(context.Background(), snap.Parts()[0])
	if err != nil {
		b.Fatal(err)
	}
	defer lease.Release()
	bodyID, _ := p.PathID("Body")

	groupDirSpans := make([][2]int, p.NumGroups())
	var totalGroupWordDirs int64
	for gi := range p.NumGroups() {
		p.ForgetReadAhead()
		var span [2]int
		p.SetReadAhead(func(off, n int) { span = [2]int{off, off + n} })
		p.AheadWordDirs(gi, bodyID)
		p.SetReadAhead(nil)
		groupDirSpans[gi] = span
		totalGroupWordDirs += int64(span[1] - span[0])
	}

	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}
	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Word(w).IgnoreCase()) }
	mustRe := func(expr string) tokenfilter.Pattern {
		pat, err := tokenfilter.TokenRegexp(expr)
		if err != nil {
			b.Fatal(err)
		}

		return pat.IgnoreCase()
	}
	or8 := exec.Or(
		mWord("payment"), mWord("exception"), mWord("refused"), mWord("send"),
		mWord("confirmation"), mWord("email"), mWord("expected"), mWord("deadline"),
	)

	cases := []struct {
		name string
		plan exec.Node
	}{
		{"q02_payment_and", countOf(exec.And(mWord("payment"), mWord("error")))},
		{"q08_or8", countOf(or8)},
		{"q18_regexp_conn", countOf(exec.Match(anyOf("Body"), mustRe("conn.*")))},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			// Measure exact cold GroupWordDirs readAhead bytes once.
			var mu sync.Mutex
			var dirAdvised int64
			p.SetReadAhead(func(off, n int) {
				sp := [2]int{off, off + n}
				var ov int64
				for _, gs := range groupDirSpans {
					ov += overlapBytes(sp, gs)
				}
				if ov > 0 {
					mu.Lock()
					dirAdvised += ov
					mu.Unlock()
				}
			})
			p.ForgetReadAhead()
			if _, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 4, Forgetful: true}); err != nil {
				b.Fatal(err)
			}
			p.SetReadAhead(nil)

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 4, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(dirAdvised), "dir_advised_B/op")
			b.ReportMetric(100*float64(dirAdvised)/float64(totalGroupWordDirs), "dir_advised_%")
			b.ReportMetric(float64(totalGroupWordDirs), "dir_total_B/op")
		})
	}
}
