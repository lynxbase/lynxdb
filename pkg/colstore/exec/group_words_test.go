package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildGroupedParityStore(t *testing.T, sparse, includeEmpty bool) *colstore.Store {
	t.Helper()
	const (
		partsCount    = 2
		blocksPerPart = 3
		blockRows     = 2048
	)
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

	rng := rand.New(rand.NewSource(8282))
	ts := int64(1_700_000_000_000_000_000)
	levels := [4]string{"info", "warn", "error", "debug"}
	templates := [24]string{
		"service dispatch alpha",
		"service dispatch alpha failed",
		"service dispatch alpha error",
		"service dispatch alpha failed error",
		"service dispatch alpha timeout",
		"service dispatch alpha failed timeout",
		"service dispatch alpha retry",
		"service dispatch alpha failed error timeout retry",
		"service dispatch alpha connect",
		"service dispatch alpha connected",
		"service dispatch alpha connection",
		"service dispatch alpha cache",
		"service dispatch alpha failed cache",
		"service dispatch alpha error cache",
		"service dispatch alpha failed order",
		"service dispatch alpha order failed",
		"service dispatch alpha connection reset peer",
		"service dispatch alpha alpha0 beta0 gamma0 delta0 eps0 zeta0 eta0 theta0",
		"service dispatch alpha alpha0 beta0 gamma0 delta0 eps0 zeta0",
		"service dispatch alpha alpha0 beta0 gamma0 eps0 zeta0 eta0",
		"service dispatch alpha payment charge",
		"service dispatch alpha payment refused",
		"service dispatch alpha deadline exceeded",
		"service dispatch alpha upstream downstream",
	}

	for range partsCount {
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for range blocksPerPart {
				bch := l.Batch()
				nbytes := 0
				for i := range blockRows {
					var doc string
					switch {
					case sparse && i%19 == 0:
						// Absent string column (null/missing).
						doc = fmt.Sprintf(`{"ts":%d,"level":%q}`, ts, levels[i&3])
					case includeEmpty && i%23 == 0:
						// Present empty string (assigned group 0).
						doc = fmt.Sprintf(`{"ts":%d,"level":%q,"message":""}`, ts, levels[i&3])
					case includeEmpty && i%29 == 0:
						// Present string with only unlisted unique tokens (also group 0).
						doc = fmt.Sprintf(`{"ts":%d,"level":%q,"message":"u%016x v%016x"}`, ts, levels[i&3], rng.Uint64(), rng.Uint64())
					default:
						msg := fmt.Sprintf("%s req=%016x span=%016x", templates[i%len(templates)], rng.Uint64(), rng.Uint64())
						doc = fmt.Sprintf(`{"ts":%d,"level":%q,"message":%q}`, ts, levels[i&3], msg)
					}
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
			t.Fatal(err)
		}
	}

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	grouped := 0
	for _, h := range snap.Parts() {
		pid, ok := h.PathID("message")
		if !ok {
			continue
		}
		var b part.Block
		for bi := range h.NumBlocks() {
			if err := h.OpenBlock(bi, &b); err != nil {
				t.Fatal(err)
			}
			if ref, ok := b.Column(pid, vec.KindString); ok {
				var wx part.WordIndex
				if has, err := b.WordIndex(ref, &wx); err == nil && has && wx.IsGrouped() {
					grouped++
				}
				wx.Release()
			}
		}
		b.Release()
	}
	if grouped == 0 {
		t.Fatal("expected factorized grouped WordIndex blocks in test store")
	}

	return s
}

func TestFactorizedGroupSpaceBooleanParity(t *testing.T) {
	t.Parallel()
	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Word(w).IgnoreCase()) }
	mPfx := func(p string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Prefix(p).IgnoreCase()) }
	mPhrase := func(p string, slop int) *exec.Expr {
		return exec.Match(anyOf("message"), tokenfilter.Phrase(p, slop).IgnoreCase())
	}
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
	mustFuzzy := func(word string, dist int) tokenfilter.Pattern {
		return tokenfilter.Fuzzy(word, dist, 0, true).IgnoreCase()
	}

	for _, mode := range []struct {
		name         string
		sparse       bool
		includeEmpty bool
	}{
		{"dense", false, false},
		{"dense_with_empty_rows", false, true},
		{"sparse_with_nulls_and_empty", true, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			s := buildGroupedParityStore(t, mode.sparse, mode.includeEmpty)
			snap, err := s.ReadSnapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Release()

			cases := []struct {
				name   string
				filter *exec.Expr
			}{
				{"and_2", exec.And(mWord("failed"), mWord("error"))},
				{"and_4", exec.And(mWord("failed"), mWord("error"), mWord("timeout"), mWord("retry"))},
				{"and_8", exec.And(
					mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
					mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("theta0"),
				)},
				{"and_8_empty", exec.And(
					mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
					mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("cache"),
				)},
				{"or_2", exec.Or(mWord("failed"), mWord("error"))},
				{"or_8", exec.Or(
					mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
					mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("theta0"),
				)},
				{"and_not", exec.And(mWord("failed"), exec.Not(mWord("cache")))},
				{"and_within_not", exec.And(mWord("failed"), exec.Eq(mWord("cache"), exec.Bool(false)))},
				{"not_single", exec.Not(mWord("failed"))},
				{"within_not_single", exec.Eq(mWord("failed"), exec.Bool(false))},
				{"not_or", exec.Not(exec.Or(mWord("failed"), mWord("error")))},
				{"not_and", exec.Not(exec.And(mWord("failed"), mWord("error")))},
				{"or_and_not", exec.And(exec.Or(mWord("failed"), mWord("error")), exec.Not(mWord("cache")))},
				{"atleast_2of4", exec.AtLeast(2, mWord("failed"), mWord("error"), mWord("timeout"), mWord("retry"))},
				{"atleast_3of5", exec.AtLeast(3, mWord("failed"), mWord("error"), mWord("timeout"), mWord("retry"), mWord("cache"))},
				{"atleast_4of5", exec.AtLeast(4, mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"), mWord("eps0"))},
				{"prefix_multiword", mPfx("conn")},
				{"prefix_and_word", exec.And(mPfx("conn"), mWord("reset"))},
				{"regexp_multiword", exec.Match(anyOf("message"), mustRe("conn.*"))},
				{"glob_suffix", exec.Match(anyOf("message"), mustGlob("*tion"))},
				{"fuzzy_word", exec.Match(anyOf("message"), mustFuzzy("faile", 1))},
				{"mixed_col_and_8", exec.And(
					exec.Eq(anyOf("level"), exec.Str("error")),
					mWord("alpha0"), mWord("beta0"), mWord("gamma0"), mWord("delta0"),
					mWord("eps0"), mWord("zeta0"), mWord("eta0"), mWord("theta0"),
				)},
				{"mixed_col_and_or_not", exec.And(
					exec.Eq(anyOf("level"), exec.Str("warn")),
					exec.Or(mWord("failed"), mWord("error")),
					exec.Not(mWord("cache")),
				)},
				{"mixed_col_within_not_only", exec.And(
					exec.Eq(anyOf("level"), exec.Str("info")),
					exec.Eq(mWord("failed"), exec.Bool(false)),
					exec.Eq(mWord("cache"), exec.Bool(false)),
				)},
				{"phrase_exact", mPhrase("connection reset peer", 0)},
				{"phrase_slop", mPhrase("failed order", 2)},
				{"phrase_empty_group_intersection", mPhrase("connection payment cache", 0)},
				{"mixed_col_phrase", exec.And(
					exec.Eq(anyOf("level"), exec.Str("error")),
					mPhrase("connection reset peer", 0),
				)},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					scan := &exec.Scan{Filter: tc.filter}
					plans := []struct {
						label string
						node  exec.Node
					}{
						{"count", &exec.Aggregate{Input: scan, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}},
						{"groupby", &exec.Aggregate{
							Input: scan,
							Keys:  []exec.Named{named("level", anyOf("level"))},
							Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
						}},
						{"project", &exec.Project{Input: scan, Exprs: []exec.Named{named("ts", num("ts"))}}},
					}
					for _, pl := range plans {
						idxRes, err := exec.Run(context.Background(), snap, pl.node, exec.Options{Workers: 2, Forgetful: true})
						if err != nil {
							t.Fatalf("%s indexed: %v", pl.label, err)
						}
						txtRes, err := exec.Run(context.Background(), snap, pl.node, exec.Options{Workers: 2, Forgetful: true, ScanText: true})
						if err != nil {
							t.Fatalf("%s text: %v", pl.label, err)
						}
						got, want := resultRows(idxRes), resultRows(txtRes)
						if pl.label != "count" {
							slices.Sort(got)
							slices.Sort(want)
						}
						if !slices.Equal(got, want) {
							t.Fatalf("%s mismatch: got %d rows (%v), want %d rows (%v)",
								pl.label, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
						}
					}
				})
			}
		})
	}
}

func TestFactorizedGroupWordIndexNoCodeLoadOnEmptyAndFull(t *testing.T) {
	t.Parallel()
	s := buildGroupedParityStore(t, false, false)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	h := snap.Parts()[0]
	pid, ok := h.PathID("message")
	if !ok {
		t.Fatal("missing message path")
	}
	var b part.Block
	if err := h.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	ref, ok := b.Column(pid, vec.KindString)
	if !ok {
		t.Fatal("missing message column")
	}
	var wx part.WordIndex
	defer wx.Release()
	has, err := b.WordIndex(ref, &wx)
	if err != nil || !has || !wx.IsGrouped() {
		t.Fatalf("expected grouped WordIndex, has=%v err=%v", has, err)
	}

	nGroups := wx.Groups()
	emptyMask := make(vec.Bitmap, vec.BitmapWords(nGroups))
	rowBits := make(vec.Bitmap, vec.BitmapWords(b.Rows))
	if err := wx.OrGroupBitmapToRows(emptyMask, rowBits); err != nil {
		t.Fatal(err)
	}
	if rowBits.Count() != 0 {
		t.Fatalf("expected 0 rows for empty group mask, got %d", rowBits.Count())
	}
	rows, err := wx.AppendGroupBitmapRows(emptyMask, nil)
	if err != nil || len(rows) != 0 {
		t.Fatalf("expected 0 rows from AppendGroupBitmapRows(empty), got %d err=%v", len(rows), err)
	}
	filtered, err := wx.FilterRowsByGroupBitmap(emptyMask, []uint32{0, 1, 2})
	if err != nil || len(filtered) != 0 {
		t.Fatalf("expected 0 rows from FilterRowsByGroupBitmap(empty), got %d err=%v", len(filtered), err)
	}

	// Verify OrGroupBitmapToRows, AppendGroupBitmapRows, and FilterRowsByGroupBitmap
	// agree identically on an intersected 2-word group mask.
	idA, okA := wx.Find([]byte("failed"))
	idB, okB := wx.Find([]byte("error"))
	if !okA || !okB {
		t.Fatalf("expected words failed & error in directory: okA=%v okB=%v", okA, okB)
	}
	maskA := make(vec.Bitmap, vec.BitmapWords(nGroups))
	maskB := make(vec.Bitmap, vec.BitmapWords(nGroups))
	if err := wx.OrWordsToGroups([]int{idA}, maskA); err != nil {
		t.Fatal(err)
	}
	if err := wx.OrWordsToGroups([]int{idB}, maskB); err != nil {
		t.Fatal(err)
	}
	for i := range maskA {
		maskA[i] &= maskB[i]
	}
	clear(rowBits)
	if err := wx.OrGroupBitmapToRows(maskA, rowBits); err != nil {
		t.Fatal(err)
	}
	gotRows, err := wx.AppendGroupBitmapRows(maskA, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantRows := rowBits.AppendSet(nil)
	if !slices.Equal(gotRows, wantRows) {
		t.Fatalf("AppendGroupBitmapRows mismatch: got %d, want %d", len(gotRows), len(wantRows))
	}
	allRows := make([]uint32, b.Rows)
	for i := range allRows {
		allRows[i] = uint32(i)
	}
	gotFiltered, err := wx.FilterRowsByGroupBitmap(maskA, allRows)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotFiltered, wantRows) {
		t.Fatalf("FilterRowsByGroupBitmap mismatch: got %d, want %d", len(gotFiltered), len(wantRows))
	}
}

func TestFactorizedGroupWordCountConstKeyAndMultiCol(t *testing.T) {
	t.Parallel()
	const blockRows = 2048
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

	rng := rand.New(rand.NewSource(9191))
	ts := int64(1_700_000_000_000_000_000)
	templates := [8]string{
		"worker dispatch alpha failed",
		"worker dispatch alpha error",
		"worker dispatch alpha failed error",
		"worker dispatch alpha timeout",
		"worker dispatch alpha failed cache",
		"worker dispatch alpha connect",
		"worker dispatch alpha connected",
		"worker dispatch alpha connection",
	}
	services := [3]string{"svc-a", "svc-b", "svc-c"}
	err = s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
		for bi, svc := range services {
			bch := l.Batch()
			nbytes := 0
			for i := range blockRows {
				msg := fmt.Sprintf("%s req=%016x span=%016x", templates[(i+bi)%len(templates)], rng.Uint64(), rng.Uint64())
				doc := fmt.Sprintf(`{"ts":%d,"service":%q,"message":%q}`, ts, svc, msg)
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
		t.Fatal(err)
	}

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Word(w).IgnoreCase()) }
	mPfx := func(p string) *exec.Expr { return exec.Match(anyOf("message"), tokenfilter.Prefix(p).IgnoreCase()) }
	mustRe := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.TokenRegexp(expr)
		if err != nil {
			t.Fatal(err)
		}

		return p.IgnoreCase()
	}

	filters := []struct {
		name   string
		filter *exec.Expr
	}{
		{"and_2", exec.And(mWord("failed"), mWord("error"))},
		{"or_2", exec.Or(mWord("failed"), mWord("error"))},
		{"and_not", exec.And(mWord("failed"), exec.Not(mWord("cache")))},
		{"prefix_multiword", mPfx("conn")},
		{"regexp_multiword", exec.Match(anyOf("message"), mustRe("conn.*"))},
		{"const_col_and_bool", exec.And(exec.Eq(anyOf("service"), exec.Str("svc-b")), mWord("failed"), exec.Not(mWord("cache")))},
		{"atleast_2of3", exec.AtLeast(2, mWord("failed"), mWord("error"), mWord("cache"))},
	}
	for _, tc := range filters {
		t.Run(tc.name, func(t *testing.T) {
			plans := []exec.Node{
				&exec.Aggregate{
					Input: &exec.Scan{Filter: tc.filter},
					Keys:  []exec.Named{named("service", anyOf("service"))},
					Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
				},
				&exec.Aggregate{
					Input: &exec.Scan{Filter: tc.filter},
					Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
				},
			}
			for _, pl := range plans {
				idxRes, err := exec.Run(context.Background(), snap, pl, exec.Options{Workers: 2, Forgetful: true})
				if err != nil {
					t.Fatal(err)
				}
				txtRes, err := exec.Run(context.Background(), snap, pl, exec.Options{Workers: 2, Forgetful: true, ScanText: true})
				if err != nil {
					t.Fatal(err)
				}
				got, want := resultRows(idxRes), resultRows(txtRes)
				slices.Sort(got)
				slices.Sort(want)
				if !slices.Equal(got, want) {
					t.Fatalf("mismatch: got %v, want %v", got, want)
				}
			}
		})
	}
}
