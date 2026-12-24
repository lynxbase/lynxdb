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

// TestWordIndexPatternSettlement verifies single-token glob, suffix,
// substring, fuzzy, and token-regex settlement against ScanText across flat,
// grouped, sparse, dictionary, incomplete-summary, Unicode, compound, and
// MatchAny queries.
func TestWordIndexPatternSettlement(t *testing.T) {
	t.Parallel()

	mustGlob := func(s string) tokenfilter.Pattern {
		t.Helper()
		p, err := tokenfilter.Glob(s)
		if err != nil {
			t.Fatalf("Glob(%q): %v", s, err)
		}

		return p
	}
	mustTokenRe := func(s string) tokenfilter.Pattern {
		t.Helper()
		p, err := tokenfilter.TokenRegexp(s)
		if err != nil {
			t.Fatalf("TokenRegexp(%q): %v", s, err)
		}

		return p
	}

	t.Run("flat_grouped_incomplete_and_stats", func(t *testing.T) {
		r := rand.New(rand.NewSource(51))
		// Block 0 (0..8191): has cache, connection, connections, conenction,
		// action, operation, failed, prefailed, plus omitted rare word and hex IDs.
		// Block 1 (8192..16383): has NONE of cache/tion/failed/nnec/connection,
		// only timeout, alpha, beta, gamma, plus hex IDs.
		docs := make([][]byte, 16384)
		for i := range docs {
			kind := "k0"
			if i%2 == 1 {
				kind = "k1"
			}
			var body string
			if i < 8192 {
				var extra string
				switch i % 16 {
				case 0:
					extra = "cache connection connections"
				case 1:
					extra = "connection action"
				case 2:
					extra = "operation failed"
				case 3:
					extra = "prefailed disconnect"
				case 4:
					extra = "conenction" // 1-transposition fuzzy match for connection
				case 5:
					extra = "ocnnectoin" // 2-transposition fuzzy match for connection
				default:
					extra = "normal"
				}
				if i == 77 {
					extra += " rareomitcacheword rareomittion"
				}
				body = fmt.Sprintf("service request %s alpha beta gamma %016x %016x", extra, r.Uint64(), r.Uint64())
			} else {
				var extra string
				switch i % 4 {
				case 0:
					extra = "timeout retry"
				case 1:
					extra = "healthy"
				default:
					extra = "steady"
				}
				body = fmt.Sprintf("worker event %s alpha beta gamma %016x %016x", extra, r.Uint64(), r.Uint64())
			}
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"kind":%q,"body":%q}`, 1_700_000_000_000_000+int64(i)*1000, kind, body))
		}
		snap := buildTable(t, docs, "ts", layout{blockRows: 8192, parts: 1}).Snapshot()
		defer snap.Release()

		mBody := func(p tokenfilter.Pattern) *exec.Expr { return exec.Match(anyOf("body"), p) }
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

		// 1. Body=c?che -> single matching word ("cache") in block 0, absent in block 1.
		// Block 0: CountedByDirectory, Block 1: SkippedByStats (0 WordsByText!).
		s := agreeCompare(t, snap, countOf(mBody(mustGlob("c?che"))), false, "c?che count")
		if s.CountedByDirectory != 1 || s.SkippedByStats != 1 || s.WordsByText != 0 {
			t.Errorf("c?che stats: %+v, want CountedByDirectory=1 SkippedByStats=1 WordsByText=0", s)
		}
		agreeCompare(t, snap, rowsOf(mBody(mustGlob("c?che"))), false, "c?che rows")
		agreeCompare(t, snap, byKind(mBody(mustGlob("c?che"))), false, "c?che by kind")

		// 2. Body=*tion -> multi-word match on block 0 (with unlisted "rareomittion"
		// forcing text fallback on block 0!), skipped on block 1 via summary/ngram!
		s = agreeCompare(t, snap, countOf(mBody(mustGlob("*tion"))), false, "*tion count")
		if s.SkippedByStats+s.SkippedByToken < 1 {
			t.Errorf("*tion stats: %+v, want block 1 skipped", s)
		}
		agreeCompare(t, snap, rowsOf(mBody(mustGlob("*tion"))), false, "*tion rows")

		// 3. Body=*failed -> listed words ("failed", "prefailed") on block 0, absent on block 1.
		s = agreeCompare(t, snap, countOf(mBody(mustGlob("*failed"))), false, "*failed count")
		if s.WordsByList == 0 || s.WordsByText != 0 {
			t.Errorf("*failed stats: %+v, want WordsByList>0 WordsByText=0", s)
		}
		agreeCompare(t, snap, rowsOf(mBody(mustGlob("*failed"))), false, "*failed rows")

		// 4. Body=*nnec* and Substring("nnec").IgnoreCase() -> multi-word union on block 0, skipped on block 1.
		for _, tc := range []struct {
			name string
			pat  tokenfilter.Pattern
		}{
			{"glob_*nnec*", mustGlob("*nnec*")},
			{"sub_nnec", tokenfilter.Substring("nnec").IgnoreCase()},
		} {
			s = agreeCompare(t, snap, countOf(mBody(tc.pat)), false, tc.name+" count")
			if s.WordsByList == 0 || s.WordsByText != 0 {
				t.Errorf("%s stats: %+v, want WordsByList>0 WordsByText=0", tc.name, s)
			}
			agreeCompare(t, snap, rowsOf(mBody(tc.pat)), false, tc.name+" rows")
		}

		// 5. Fuzzy(connection, 1) & Fuzzy(connection, 2) -> finds connection, connections,
		// conenction (k=1), ocnnectoin (k=2) on block 0, skips block 1 via summary.
		for _, edits := range []int{1, 2} {
			f := mBody(tokenfilter.Fuzzy("connection", edits, 0, true))
			s = agreeCompare(t, snap, countOf(f), false, fmt.Sprintf("fuzzy%d count", edits))
			if s.WordsByList == 0 || s.SkippedByStats != 1 || s.WordsByText != 0 {
				t.Errorf("fuzzy%d stats: %+v, want WordsByList>0 SkippedByStats=1 WordsByText=0", edits, s)
			}
			agreeCompare(t, snap, rowsOf(f), false, fmt.Sprintf("fuzzy%d rows", edits))
		}

		// 6. Fuzzy(cache, 1) -> single listed word ("cache") on block 0 -> CountedByDirectory!
		s = agreeCompare(t, snap, countOf(mBody(tokenfilter.Fuzzy("cache", 1, 0, true))), false, "fuzzy cache count")
		if s.CountedByDirectory != 1 || s.SkippedByStats != 1 || s.WordsByText != 0 {
			t.Errorf("fuzzy cache stats: %+v, want CountedByDirectory=1 SkippedByStats=1 WordsByText=0", s)
		}

		// 7. TokenRegexp("c.che") -> CountedByDirectory on block 0, SkippedByStats on block 1.
		s = agreeCompare(t, snap, countOf(mBody(mustTokenRe("c.che"))), false, "token_re c.che count")
		if s.CountedByDirectory != 1 || s.SkippedByStats != 1 || s.WordsByText != 0 {
			t.Errorf("token_re c.che stats: %+v, want CountedByDirectory=1 SkippedByStats=1 WordsByText=0", s)
		}
		agreeCompare(t, snap, rowsOf(mBody(mustTokenRe("c.che"))), false, "token_re c.che rows")

		// 8. Omitted rare word ("rareomitcacheword") must NOT be missed by *cacheword!
		s = agreeCompare(t, snap, countOf(mBody(mustGlob("*cacheword"))), false, "omitted *cacheword")
		if s.RowsMatched != 1 {
			t.Errorf("omitted *cacheword matched %d rows, want 1", s.RowsMatched)
		}

		// 9. Compound predicates: Q24 (fuzzy2 AND prefix conn), OR, NOT, match=false, MatchAny.
		for _, f := range []*exec.Expr{
			exec.And(mBody(tokenfilter.Fuzzy("connection", 2, 0, true)), mBody(tokenfilter.Prefix("conn").IgnoreCase())),
			exec.And(mBody(mustGlob("c?che")), exec.Eq(anyOf("kind"), exec.Str("k0"))),
			exec.Or(mBody(mustGlob("c?che")), mBody(mustGlob("*failed"))),
			exec.Not(mBody(mustGlob("c?che"))),
			exec.Not(mBody(mustGlob("z?zzz"))),
			exec.Eq(mBody(mustGlob("c?che")), exec.Bool(false)),
			exec.MatchAny(mustGlob("c?che")),
			exec.MatchAny(mustGlob("*failed")),
			exec.MatchAny(tokenfilter.Fuzzy("connection", 1, 0, true)),
			exec.MatchAny(mustGlob("z?zzz")),
		} {
			agreeCompare(t, snap, countOf(f), false, fmt.Sprintf("compound count %v", f))
			agreeCompare(t, snap, rowsOf(f), false, fmt.Sprintf("compound rows %v", f))
		}
	})

	t.Run("dictionary_and_sparse_columns", func(t *testing.T) {
		r := rand.New(rand.NewSource(53))
		templates := make([]string, 300)
		for i := range templates {
			var pad strings.Builder
			for range 60 {
				fmt.Fprintf(&pad, "%016x ", r.Uint64())
			}
			switch i % 5 {
			case 0:
				templates[i] = fmt.Sprintf("cache connection %s", pad.String())
			case 1:
				templates[i] = fmt.Sprintf("connections prefailed %s", pad.String())
			case 2:
				templates[i] = fmt.Sprintf("conenction operation %s", pad.String())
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

		pats := []struct {
			name string
			pat  tokenfilter.Pattern
		}{
			{"c?che", mustGlob("c?che")},
			{"*tion", mustGlob("*tion")},
			{"*failed", mustGlob("*failed")},
			{"*nnec*", mustGlob("*nnec*")},
			{"fuzzy1", tokenfilter.Fuzzy("connection", 1, 0, true)},
			{"fuzzy2", tokenfilter.Fuzzy("connection", 2, 0, true)},
			{"tre", mustTokenRe("c.che")},
			{"absent", mustGlob("z?zzz")},
		}
		for _, col := range []string{"msg", "note"} {
			for _, tc := range pats {
				f := exec.Match(anyOf(col), tc.pat)
				count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
				rows := &exec.Sort{
					Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
					By:    []exec.Order{{Column: "ts"}},
				}
				st := agreeCompare(t, snap, count, false, col+"/"+tc.name+"/count")
				if st.WordsByText != 0 {
					t.Errorf("%s/%s: expected zero text scans, got %+v", col, tc.name, st)
				}
				agreeCompare(t, snap, rows, false, col+"/"+tc.name+"/rows")
			}
		}
	})

	t.Run("unicode_and_whitespace_edges_agree_with_text", func(t *testing.T) {
		samples := []string{
			"İstanbulü", "İstanbul", "istanbul", "ISTanbul",
			"Kelvinü", "Kelvin", "kelvin", "KELVIN",
			"cäche", "cache", "café", "CAFÉ", "ошибка", "ОШИБКА",
			"ſome", "some", "aſk", "ask", "foo tion bar", "connection reset",
		}
		docs := make([][]byte, 4096)
		for i := range docs {
			w := samples[i%len(samples)]
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"body":"%s %s"}`,
				1_700_000_000_000_000+int64(i)*1000, w, strings.Repeat("padding ", 16)))
		}
		snap := diffStoreWith(t, docs, nil, "asasasc", part.Options{Codec: part.CodecNone}, 4096)
		defer snap.Release()

		mustRe := func(s string) tokenfilter.Pattern {
			p, err := tokenfilter.Regexp(s)
			if err != nil {
				t.Fatal(err)
			}

			return p
		}

		pats := []struct {
			name string
			pat  tokenfilter.Pattern
		}{
			{"c?che", mustGlob("c?che")},
			{"*ist*", mustGlob("*ist*")},
			{"*kel*", mustGlob("*kel*")},
			{"*bulü", mustGlob("*bulü")},
			{"*vinü", mustGlob("*vinü")},
			{"*café*", mustGlob("*café*")},
			{"*tion", mustGlob("*tion")},
			{"*foo bar*", mustGlob("*foo bar*")},
			{"like_end_tion", mustRe("(?i)(?s)^.*tion$")},
			{"sub_ist", tokenfilter.Substring("ist").IgnoreCase()},
			{"sub_kel", tokenfilter.Substring("kel").IgnoreCase()},
			{"sub_café", tokenfilter.Substring("café").IgnoreCase()},
			{"fuzzy_ist", tokenfilter.Fuzzy("istanbul", 1, 0, true)},
			{"fuzzy_kel", tokenfilter.Fuzzy("kelvin", 1, 0, true)},
			{"fuzzy_aie", tokenfilter.Fuzzy("aié", 1, 0, true)},
			{"tre_some", mustTokenRe("some")},
			{"tre_ask", mustTokenRe("as.*")},
			{"tre_ist", mustTokenRe("ist.*")},
			{"tre_cs_Cache", mustTokenRe("(?-i:Cache)")},
		}
		for _, tc := range pats {
			for _, f := range []*exec.Expr{
				exec.Match(anyOf("body"), tc.pat),
				exec.MatchAny(tc.pat),
			} {
				count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
				rows := &exec.Sort{
					Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
					By:    []exec.Order{{Column: "ts"}},
				}
				agreeCompare(t, snap, count, false, tc.name+"/count")
				agreeCompare(t, snap, rows, false, tc.name+"/rows")
			}
		}
	})

	t.Run("ppl_queries_and_no_word_index_fallback", func(t *testing.T) {
		snap := diffStoreWith(t, wordyDocs(3000, 9, map[int][2]string{
			5: {"text", "cache connection"}, 1600: {"text", "conenction prefailed"},
		}), nil, "asasasc", part.Options{NoWordIndex: true}, 1500)
		defer snap.Release()
		for _, pat := range []tokenfilter.Pattern{
			mustGlob("c?che"),
			mustGlob("*failed"),
			tokenfilter.Fuzzy("connection", 1, 0, true),
		} {
			f := exec.Match(anyOf("text"), pat)
			res, err := exec.Run(context.Background(), snap, &exec.Aggregate{
				Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
			}, exec.Options{Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			if res.Rows != 1 || res.Value(0, 0).Int == 0 {
				t.Fatalf("NoWordIndex fallback returned %d rows (%v)", res.Rows, res.Value(0, 0))
			}
		}
	})
}
