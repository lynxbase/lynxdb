package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TestWordIndexPrefixSettlement checks every WordIndex prefix path against
// ScanText: empty (skipped_by_stats), single word (counted_by_directory),
// multi-word union (flat, grouped, sparse, dict), above maxUnionLists,
// incomplete-summary fallback, Unicode İ/K fallback, compound predicates,
// and free-text MatchAny.
func TestWordIndexPrefixSettlement(t *testing.T) {
	t.Parallel()
	t.Run("flat_grouped_incomplete_and_exact_stats", func(t *testing.T) {
		r := rand.New(rand.NewSource(41))
		// Block 0 (rows 0..8191): has "charge", "charging", "charged", "password",
		// plus rare unlisted "raretoken<id>" and random hex tokens.
		// Block 1 (rows 8192..16383): has NO "charg*" words at all, only "connect", "connected",
		// "timeout", plus unlisted numeric/hex tokens.
		docs := make([][]byte, 16384)
		for i := range docs {
			var body string
			kind := "k0"
			if i%2 == 1 {
				kind = "k1"
			}
			if i < 8192 {
				var extra string
				switch i % 8 {
				case 0:
					extra = "charge charging" // two matching words in the same row
				case 1:
					extra = "charged"
				case 2:
					extra = "password"
				default:
					extra = "normal"
				}
				if i == 100 {
					extra += " rareomitword"
				}
				body = fmt.Sprintf("service request %s alpha beta gamma delta %016x %016x", extra, r.Uint64(), r.Uint64())
			} else {
				var extra string
				switch i % 4 {
				case 0:
					extra = "connect connected"
				case 1:
					extra = "connecting"
				default:
					extra = "timeout"
				}
				body = fmt.Sprintf("worker event %s alpha beta gamma delta %016x %016x", extra, r.Uint64(), r.Uint64())
			}
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"kind":%q,"body":%q}`, 1_700_000_000_000_000+int64(i)*1000, kind, body))
		}
		snap := buildTable(t, docs, "ts", layout{blockRows: 8192, parts: 1}).Snapshot()
		defer snap.Release()

		pfx := func(s string) *exec.Expr { return exec.Match(anyOf("body"), tokenfilter.Prefix(s).IgnoreCase()) }
		countOf := func(f *exec.Expr) exec.Node {
			return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
		}
		byKind := func(f *exec.Expr) exec.Node {
			return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Keys: keys("kind"), Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
		}
		rowsOf := func(f *exec.Expr) exec.Node {
			return &exec.Sort{
				Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
				By:    []exec.Order{{Column: "ts"}},
			}
		}

		// 1a. Short (< 4B) absent prefix -> not in prefix filter, settled empty via WordIndex summary (SkippedByStats == 2).
		s := agreeCompare(t, snap, countOf(pfx("zzz")), false, "short absent count")
		if s.SkippedByStats != 2 || s.WordsByText != 0 || s.BlocksMatched != 0 {
			t.Errorf("short absent prefix stats: %+v, want SkippedByStats=2 WordsByText=0 BlocksMatched=0", s)
		}
		agreeCompare(t, snap, rowsOf(pfx("zzz")), false, "short absent rows")

		// 1b. >= 4B absent prefix -> skipped before opening blocks by prefix token filter (SkippedByToken == 2).
		s = agreeCompare(t, snap, countOf(pfx("zzzz")), false, "absent count")
		if s.SkippedByToken != 2 || s.WordsByText != 0 || s.BlocksMatched != 0 {
			t.Errorf("absent prefix stats: %+v, want SkippedByToken=2 WordsByText=0 BlocksMatched=0", s)
		}
		agreeCompare(t, snap, rowsOf(pfx("zzzz")), false, "absent rows")

		// 2. Single matching word ("password") on block 0, absent on block 1.
		// Short "pas" skips block 1 via WordIndex summary; "passw" skips block 1 via prefix token filter.
		s = agreeCompare(t, snap, countOf(pfx("pas")), false, "short single word count")
		if s.CountedByDirectory != 1 || s.SkippedByStats != 1 || s.WordsByText != 0 {
			t.Errorf("short single-word prefix stats: %+v, want CountedByDirectory=1 SkippedByStats=1 WordsByText=0", s)
		}
		s = agreeCompare(t, snap, countOf(pfx("passw")), false, "single word count")
		if s.CountedByDirectory != 1 || s.SkippedByToken+s.SkippedByStats != 1 || s.WordsByText != 0 {
			t.Errorf("single-word prefix stats: %+v, want CountedByDirectory=1 skipped=1 WordsByText=0", s)
		}
		agreeCompare(t, snap, rowsOf(pfx("passw")), false, "single word rows")

		// 3. Multi-word prefix ("charg*" -> charge, charged, charging) on block 0, absent on block 1.
		// Rows with both "charge" and "charging" must be counted once.
		s = agreeCompare(t, snap, countOf(pfx("cha")), false, "short multi-word count")
		if s.WordsByList == 0 || s.WordsByText != 0 || s.SkippedByStats != 1 {
			t.Errorf("short multi-word prefix stats: %+v, want WordsByList>0 WordsByText=0 SkippedByStats=1", s)
		}
		s = agreeCompare(t, snap, countOf(pfx("charg")), false, "multi-word count")
		if s.WordsByList == 0 || s.WordsByText != 0 || s.SkippedByToken+s.SkippedByStats != 1 {
			t.Errorf("multi-word prefix stats: %+v, want WordsByList>0 WordsByText=0 skipped=1", s)
		}
		agreeCompare(t, snap, byKind(pfx("charg")), false, "multi-word by kind")
		agreeCompare(t, snap, rowsOf(pfx("charg")), false, "multi-word rows")

		// 4. Multi-word prefix ("conn*" -> connect, connected, connecting) on block 1, absent on block 0.
		s = agreeCompare(t, snap, countOf(pfx("con")), false, "short conn count")
		if s.WordsByList == 0 || s.WordsByText != 0 || s.SkippedByStats != 1 {
			t.Errorf("short conn prefix stats: %+v, want WordsByList>0 WordsByText=0 SkippedByStats=1", s)
		}
		s = agreeCompare(t, snap, countOf(pfx("conn")), false, "conn count")
		if s.WordsByList == 0 || s.WordsByText != 0 || s.SkippedByToken+s.SkippedByStats != 1 {
			t.Errorf("conn prefix stats: %+v, want WordsByList>0 WordsByText=0 skipped=1", s)
		}
		agreeCompare(t, snap, rowsOf(pfx("conn")), false, "conn rows")

		// 5. Omitted rare word ("rareomitword") -> summary must NOT rule out block 0; falls back to text and finds row 100.
		s = agreeCompare(t, snap, countOf(pfx("rareomit")), false, "omitted word count")
		if s.RowsMatched != 1 {
			t.Errorf("omitted prefix matched %d rows, want 1", s.RowsMatched)
		}
		agreeCompare(t, snap, rowsOf(pfx("rareomit")), false, "omitted word rows")

		// 6. Compound predicates: AND, OR, NOT, match = false, MatchAny.
		for _, f := range []*exec.Expr{
			exec.And(pfx("charg"), exec.Eq(anyOf("kind"), exec.Str("k0"))),
			exec.And(pfx("charg"), exec.Match(anyOf("body"), tokenfilter.Word("alpha").IgnoreCase())),
			exec.Or(pfx("charg"), pfx("conn")),
			exec.Not(pfx("zzzz")),
			exec.Not(pfx("charg")),
			exec.Eq(pfx("charg"), exec.Bool(false)),
			exec.MatchAny(tokenfilter.Prefix("charg").IgnoreCase()),
			exec.MatchAny(tokenfilter.Prefix("zzzz").IgnoreCase()),
		} {
			agreeCompare(t, snap, countOf(f), false, fmt.Sprintf("compound count %v", f))
			agreeCompare(t, snap, rowsOf(f), false, fmt.Sprintf("compound rows %v", f))
		}
	})

	t.Run("dictionary_and_sparse_columns", func(t *testing.T) {
		r := rand.New(rand.NewSource(43))
		// 300 distinct ~1000-byte strings -> raw dict entries ~300 KB > pagedFrom (256 KB),
		// <= maxDictSize (1024), so msg and note become paged dictionary columns with WordIndex (x.Entries() == true).
		templates := make([]string, 300)
		for i := range templates {
			var pad strings.Builder
			for range 60 {
				fmt.Fprintf(&pad, "%016x ", r.Uint64())
			}
			switch i % 5 {
			case 0:
				templates[i] = fmt.Sprintf("charge%d charging %s", i%12, pad.String())
			case 1:
				templates[i] = fmt.Sprintf("charged%d %s", i%12, pad.String())
			case 2:
				templates[i] = fmt.Sprintf("uniqueonly %s", pad.String())
			default:
				templates[i] = fmt.Sprintf("other%d %s", i%20, pad.String())
			}
		}
		docs := make([][]byte, 4096)
		for i := range docs {
			msg := templates[r.Intn(len(templates))]
			if i%2 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":%q,"note":%q}`, 1_700_000_000_000_000+int64(i)*1000, msg, msg))
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":%q}`, 1_700_000_000_000_000+int64(i)*1000, msg))
			}
		}
		snap := buildTable(t, docs, "ts", layout{blockRows: 4096, parts: 1}).Snapshot()
		defer snap.Release()

		// Confirm msg and note both have a paged dictionary WordIndex (x.Entries() == true).
		var b part.Block
		var x part.WordIndex
		p0 := snap.Parts()[0].Part
		if err := p0.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		for _, col := range []string{"msg", "note"} {
			id, _ := p0.PathID(col)
			ref, _ := b.Column(id, vec.KindString)
			if ok, err := b.WordIndex(ref, &x); err != nil || !ok || !x.Entries() {
				t.Fatalf("expected paged dict WordIndex on %s: ok=%v err=%v entries=%v", col, ok, err, x.Entries())
			}
		}

		for _, col := range []string{"msg", "note"} {
			for _, pre := range []string{"charg", "uniqueon", "zzz", "zzzz", "other1"} {
				f := exec.Match(anyOf(col), tokenfilter.Prefix(pre).IgnoreCase())
				count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
				rows := &exec.Sort{
					Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
					By:    []exec.Order{{Column: "ts"}},
				}
				st := agreeCompare(t, snap, count, false, col+"/"+pre+"/count")
				if pre == "zzzz" {
					if st.SkippedByToken != 1 || st.WordsByText != 0 {
						t.Errorf("%s/%s: expected prefix token filter skip, got %+v", col, pre, st)
					}
				} else if st.WordsByList == 0 && st.CountedByDirectory == 0 {
					t.Errorf("%s/%s: expected WordIndex settlement, got %+v", col, pre, st)
				}
				agreeCompare(t, snap, rows, false, col+"/"+pre+"/rows")
			}
		}
		// MatchAny across both dict and sparse columns.
		for _, pre := range []string{"charg", "uniqueon", "zzzz"} {
			f := exec.MatchAny(tokenfilter.Prefix(pre).IgnoreCase())
			count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
			agreeCompare(t, snap, count, false, "any/"+pre)
		}
	})

	t.Run("above_max_union_lists", func(t *testing.T) {
		r := rand.New(rand.NewSource(47))
		// 120 distinct words all starting with "pre" (> maxUnionLists = 64), all listed in WordIndex.
		docs := make([][]byte, 8192)
		for i := range docs {
			w1 := fmt.Sprintf("pre%03d", i%120)
			w2 := fmt.Sprintf("pre%03d", r.Intn(120))
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"body":"%s %s %s"}`,
				1_700_000_000_000_000+int64(i)*1000, w1, w2, strings.Repeat("filler ", 16)))
		}
		snap := diffStoreWith(t, docs, nil, "asasasc", part.Options{Codec: part.CodecNone}, 8192)
		defer snap.Release()

		for _, pre := range []string{"pre", "pre0", "pre00", "pre119", "zzzz"} {
			f := exec.Match(anyOf("body"), tokenfilter.Prefix(pre).IgnoreCase())
			count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
			rows := &exec.Sort{
				Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
				By:    []exec.Order{{Column: "ts"}},
			}
			st := agreeCompare(t, snap, count, false, pre+"/count")
			if pre == "pre00" && st.WordsByList == 0 {
				t.Errorf("%s: expected WordIndex settlement, got %+v", pre, st)
			}
			agreeCompare(t, snap, rows, false, pre+"/rows")
		}
	})

	t.Run("unicode_i_and_k_folding_agrees_with_text", func(t *testing.T) {
		// U+0130 (İ) and U+212A (K) in a token with another non-ASCII rune fold to 'i'/'k'
		// in WordIndex, while an ASCII-only prefix matcher does not fold them.
		samples := []string{
			"İstanbulü", "İstanbul", "istanbul", "ISTanbul",
			"Kelvinü", "Kelvin", "kelvin", "KELVIN",
			"café", "CAFÉ", "cafébar", "ошибка", "ОШИБКА",
		}
		docs := make([][]byte, 4096)
		for i := range docs {
			w := samples[i%len(samples)]
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"body":"%s %s"}`,
				1_700_000_000_000_000+int64(i)*1000, w, strings.Repeat("padding ", 16)))
		}
		snap := diffStoreWith(t, docs, nil, "asasasc", part.Options{Codec: part.CodecNone}, 4096)
		defer snap.Release()

		for _, pre := range []string{"ist", "kel", "İst", "Kel", "istü", "İstü", "kelvinü", "Kelvinü", "caf", "café", "ошиб", "zzz"} {
			for _, f := range []*exec.Expr{
				exec.Match(anyOf("body"), tokenfilter.Prefix(pre).IgnoreCase()),
				exec.MatchAny(tokenfilter.Prefix(pre).IgnoreCase()),
			} {
				count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
				rows := &exec.Sort{
					Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
					By:    []exec.Order{{Column: "ts"}},
				}
				agreeCompare(t, snap, count, false, pre+"/count")
				agreeCompare(t, snap, rows, false, pre+"/rows")
			}
		}
	})

	t.Run("legacy_format_parts_fall_back_safely", func(t *testing.T) {
		// Parts opened from format30/format31 have WordIndex flags==0 (no summary).
		// Confirm single-column prefix queries still return exact results.
		snap := diffStoreWith(t, wordyDocs(3000, 9, map[int][2]string{
			5: {"text", "chargeback"}, 1600: {"text", "charging"},
		}), nil, "asasasc", part.Options{NoWordIndex: true}, 1500)
		defer snap.Release()
		f := exec.Match(anyOf("text"), tokenfilter.Prefix("charg").IgnoreCase())
		res, err := exec.Run(context.Background(), snap, &exec.Aggregate{
			Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}, exec.Options{Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != 1 || res.Value(0, 0).Int != 2 {
			t.Fatalf("got %d rows (%v), want count 2", res.Rows, res.Value(0, 0))
		}
	})
}
