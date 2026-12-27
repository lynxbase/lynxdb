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
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildFactorizedGroupStore(tb testing.TB, partsCount, blocksPerPart, blockRows int) *colstore.Store {
	tb.Helper()
	s, err := colstore.OpenStore(filepath.Join(tb.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 10,
		MergeFanIn:    8,
		FlushInterval: -1,
		Part:          part.Options{},
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewSource(7171))
	ts := int64(1_700_000_000_000_000_000)
	levels := [4]string{"info", "warn", "error", "debug"}
	templates := [32]string{
		"worker request dispatch gateway alpha beta",
		"worker request dispatch gateway alpha beta failed",
		"worker request dispatch gateway alpha beta error",
		"worker request dispatch gateway alpha beta failed error",
		"worker request dispatch gateway alpha beta timeout",
		"worker request dispatch gateway alpha beta failed timeout",
		"worker request dispatch gateway alpha beta retry",
		"worker request dispatch gateway alpha beta failed error timeout retry",
		"worker request dispatch gateway alpha beta connect",
		"worker request dispatch gateway alpha beta connected",
		"worker request dispatch gateway alpha beta connection",
		"worker request dispatch gateway alpha beta connect error",
		"worker request dispatch gateway alpha beta cache",
		"worker request dispatch gateway alpha beta failed cache",
		"worker request dispatch gateway alpha beta error cache",
		"worker request dispatch gateway alpha beta upstream downstream",
		"worker request dispatch gateway alpha beta failed order",
		"worker request dispatch gateway alpha beta order failed",
		"worker request dispatch gateway alpha beta failed retry order",
		"worker request dispatch gateway alpha beta payment charge",
		"worker request dispatch gateway alpha beta payment refused",
		"worker request dispatch gateway alpha beta payment error",
		"worker request dispatch gateway alpha beta deadline exceeded",
		"worker request dispatch gateway alpha beta upstream timeout retry",
		"worker request dispatch gateway alpha beta alpha0 beta0 gamma0 delta0",
		"worker request dispatch gateway alpha beta alpha0 beta0 gamma0 delta0 eps0 zeta0 eta0 theta0",
		"worker request dispatch gateway alpha beta alpha0 beta0 gamma0 delta0 eps0 zeta0",
		"worker request dispatch gateway alpha beta alpha0 beta0 gamma0 eps0 zeta0 eta0",
		"worker request dispatch gateway alpha beta alpha0 beta0 delta0 eps0 zeta0 theta0",
		"worker request dispatch gateway alpha beta alpha0 gamma0 delta0 eps0 eta0 theta0",
		"worker request dispatch gateway alpha beta beta0 gamma0 delta0 zeta0 eta0 theta0",
		"worker request dispatch gateway alpha beta connection reset peer failed",
	}

	for range partsCount {
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for range blocksPerPart {
				bch := l.Batch()
				nbytes := 0
				for i := range blockRows {
					var sb strings.Builder
					sb.WriteString(templates[i&31])
					// Unique hex token forces flat paged storage while keeping
					// listed word-set cardinality at ~32 groups per block.
					fmt.Fprintf(&sb, " req=%016x span=%016x", rng.Uint64(), rng.Uint64())
					doc := fmt.Sprintf(`{"ts":%d,"level":%q,"service":"svc-%02d","message":%q}`,
						ts, levels[i&3], i%8, sb.String())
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
	}

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		tb.Fatal(err)
	}
	defer snap.Release()
	groupedBlocks, totalBlocks := 0, 0
	for _, h := range snap.Parts() {
		pid, ok := h.PathID("message")
		if !ok {
			continue
		}
		var b part.Block
		for bi := range h.NumBlocks() {
			if err := h.OpenBlock(bi, &b); err != nil {
				tb.Fatal(err)
			}
			totalBlocks++
			if ref, ok := b.Column(pid, vec.KindString); ok {
				var wx part.WordIndex
				if has, err := b.WordIndex(ref, &wx); err == nil && has && wx.IsGrouped() {
					groupedBlocks++
				}
				wx.Release()
			}
		}
		b.Release()
	}
	if groupedBlocks == 0 || groupedBlocks != totalBlocks {
		tb.Fatalf("expected all %d blocks to use factorized grouped WordIndex, got %d", totalBlocks, groupedBlocks)
	}

	return s
}

func BenchmarkFactorizedGroupBooleanFilter(b *testing.B) {
	// 2 parts x 16 blocks x 8192 rows = 262,144 rows with factorized WordIndex.
	s := buildFactorizedGroupStore(b, 2, 16, 8192)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Word(w).IgnoreCase()) }
	mPfx := func(p string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Prefix(p).IgnoreCase()) }
	mPhrase := func(p string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Phrase(p, 0).IgnoreCase()) }
	groupByLevel := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Keys:  []exec.Named{named("level", anyOf("level"))},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}
	and8 := exec.And(
		mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
		mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("theta0"),
	)
	and8Empty := exec.And(
		mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
		mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("cache"),
	)

	cases := []struct {
		name string
		plan exec.Node
	}{
		{"GroupBy_AND_2", groupByLevel(exec.And(mWord("failed"), mWord("error")))},
		{"GroupBy_AND_8", groupByLevel(and8)},
		{"GroupBy_AND_8_Empty", groupByLevel(and8Empty)},
		{"GroupBy_AND_NOT", groupByLevel(exec.And(mWord("failed"), exec.Not(mWord("cache"))))},
		{"GroupBy_OR_AND_NOT", groupByLevel(exec.And(exec.Or(mWord("failed"), mWord("error")), exec.Not(mWord("cache"))))},
		{"GroupBy_AtLeast_2of4", groupByLevel(exec.AtLeast(2, mWord("failed"), mWord("error"), mWord("timeout"), mWord("retry")))},
		{"GroupBy_MixedCol_AND_8", groupByLevel(exec.And(
			exec.Eq(anyOf("level"), exec.Str("error")),
			mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
			mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("theta0"),
		))},
		{"GroupBy_Prefix_AND", groupByLevel(exec.And(mPfx("conn"), mWord("error")))},
		{"GroupBy_Phrase_3Tok", groupByLevel(mPhrase("connection reset peer"))},
		{"GroupBy_Phrase_3Tok_Empty", groupByLevel(mPhrase("connection payment cache"))},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkFactorizedGroupBooleanCount(b *testing.B) {
	// 2 parts x 16 blocks x 8192 rows = 262,144 rows with factorized WordIndex.
	s := buildFactorizedGroupStore(b, 2, 16, 8192)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Word(w).IgnoreCase()) }
	mPfx := func(p string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Prefix(p).IgnoreCase()) }
	mustRe := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.TokenRegexp(expr)
		if err != nil {
			b.Fatal(err)
		}

		return p.IgnoreCase()
	}
	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}
	and8 := exec.And(
		mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
		mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("theta0"),
	)
	or8 := exec.Or(
		mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
		mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("theta0"),
	)

	cases := []struct {
		name string
		plan exec.Node
	}{
		{"Count_AND_2", countOf(exec.And(mWord("failed"), mWord("error")))},
		{"Count_AND_8", countOf(and8)},
		{"Count_OR_2", countOf(exec.Or(mWord("failed"), mWord("error")))},
		{"Count_OR_8", countOf(or8)},
		{"Count_AND_NOT", countOf(exec.And(mWord("failed"), exec.Not(mWord("cache"))))},
		{"Count_OR_AND_NOT", countOf(exec.And(exec.Or(mWord("failed"), mWord("error")), exec.Not(mWord("cache"))))},
		{"Count_AtLeast_2of4", countOf(exec.AtLeast(2, mWord("failed"), mWord("error"), mWord("timeout"), mWord("retry")))},
		{"Count_Prefix_MultiWord", countOf(mPfx("conn"))},
		{"Count_Regexp_MultiWord", countOf(exec.Match(anyOf("message"), mustRe("conn.*")))},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
