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
