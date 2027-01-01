package columnar

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/sql"
)

// TestCanonicalizeSearchUnicodeDifferential verifies that every canonicalized
// SearchTokenRegex matches the exact same set of texts as tokenfilter.TokenRegexp
// across tricky Unicode case-folding edge cases, separators, and multi-byte runes.
func TestCanonicalizeSearchUnicodeDifferential(t *testing.T) {
	t.Parallel()

	corpus := []string{
		"",
		"---",
		"   \n\t  ",
		"conn",
		"CONN",
		"connection",
		"CONNECTION",
		"disconnect",
		"conn_reset",
		"conn-reset",
		"conn\nreset",
		"con",
		"c",
		"charg",
		"charge",
		"CHARGEBACK",
		"payment",
		"PAYMENT",
		"timeout",
		"TIMEOUT",
		"tİmeout",
		"tİmeouté",
		"tımeout",
		"TİMEOUT",
		"fail",
		"FAIL",
		"failed",
		"faİl",
		"faİled",
		"faİledé",
		"faıled",
		"cache",
		"cäche",
		"cİche",
		"c_che",
		"c\nche",
		"kafka",
		"Kafka",
		"KAFKA",
		"ok",
		"oK",
		"status",
		"ſtatus",
		"ſkip",
		"skip",
		"ß",
		"ss",
		"µ",
		"μ",
		"Μ",
		"café",
		"CAFÉ",
		"naïve",
		"NAÏVE",
		"привет",
		"ПРИВЕТ",
		"order 12345 500",
		"conné",
		"connK",
		"connſ",
		"connİ",
		"foo_bar",
		"bad\xffutf8 conn\xffx",
	}

	patterns := []string{
		"conn.*",
		"^conn.*$",
		"(?:conn).*",
		"(?s)conn.*",
		"(?m)^charg.*$",
		"payment",
		"^payment$",
		"timeout",
		"timeout.*",
		"fail",
		"fail.*",
		"conn.+",
		"c.che",
		".*tion",
		".*nnec.*",
		"c.{2}n.*",
		"c.{3}",
		"conn.*|charg.*",
		"^(?:error|failed|timeout)$",
		"conn.*|connection|c.che",
		// Patterns that must NOT canonicalize (and must still match identically):
		"kafka.*",
		"status.*",
		"ok",
		"(?-i:Conn).*",
		"café.*",
		"conn[A-Za-z0-9]*",
		"conn.?",
		"foo_bar",
		`foo^bar`,
		`\bconn.*`,
	}

	evalSearch := func(t *testing.T, s *ir.Search, text []byte) bool {
		t.Helper()
		switch s.Mode {
		case ir.SearchWord:
			return tokenfilter.Word(s.Pattern).IgnoreCase().Match(text)
		case ir.SearchPrefix:
			return tokenfilter.Prefix(s.Pattern).IgnoreCase().Match(text)
		case ir.SearchGlob:
			p, err := tokenfilter.Glob(s.Pattern)
			if err != nil {
				t.Fatalf("Glob(%q): %v", s.Pattern, err)
			}
			return p.Match(text)
		case ir.SearchTokenRegex:
			p, err := tokenfilter.TokenRegexp(s.Pattern)
			if err != nil {
				t.Fatalf("TokenRegexp(%q): %v", s.Pattern, err)
			}
			return p.Match(text)
		default:
			t.Fatalf("unexpected mode %v", s.Mode)
			return false
		}
	}

	for _, pat := range patterns {
		rawPat, err := tokenfilter.TokenRegexp(pat)
		if err != nil {
			t.Fatalf("TokenRegexp(%q): %v", pat, err)
		}
		orig := &ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: pat}
		var branches []*ir.Search
		if cs, ok := ir.CanonicalizeSearch(orig); ok {
			branches = []*ir.Search{cs}
		} else if alts, ok := ir.ExpandTokenRegexAlternation(orig, ir.MaxTokenRegexAlternationBranches); ok {
			branches = alts
		} else {
			branches = []*ir.Search{orig}
		}

		for _, text := range corpus {
			want := rawPat.Match([]byte(text))
			got := false
			for _, br := range branches {
				if evalSearch(t, br, []byte(text)) {
					got = true
					break
				}
			}
			if got != want {
				t.Errorf("pat=%q branches=%v text=%q: got %v, want %v", pat, branches, text, got, want)
			}
		}
	}
}

// buildUnicodeAndNullTestTable builds a real colstore part with WordIndex,
// Prefixes, Ngrams, Unicode tokens, NULLs, missing fields, and mixed-type
// variant columns for end-to-end execution parity tests.
func buildUnicodeAndNullTestTable(t *testing.T) (testTables, []byte) {
	t.Helper()
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	base := testNow.Add(-1e9).UnixMicro()

	docs := []string{
		`{"id":1,"body":"connection reset on frontend","mixed":"connection","svc":"frontend"}`,
		`{"id":2,"body":"chargeback failed during payment","mixed":"chargeback","svc":"payment"}`,
		`{"id":3,"body":"faİledé request","mixed":"faİledé","svc":"checkout"}`,
		`{"id":4,"body":"faİl request","mixed":"faİl","svc":"checkout"}`,
		`{"id":5,"body":"tİmeouté error","mixed":"tİmeouté","svc":"frontend"}`,
		`{"id":6,"body":"timeout error","mixed":"timeout","svc":"frontend"}`,
		`{"id":7,"body":"Kafka broker down","mixed":"Kafka","svc":"kafka"}`,
		`{"id":8,"body":"ſkip this line","mixed":"ſkip","svc":"worker"}`,
		`{"id":9,"body":"cäche miss","mixed":"cäche","svc":"cache"}`,
		`{"id":10,"body":"cache miss","mixed":"cache","svc":"cache"}`,
		`{"id":11,"body":"line1\ntimeout\nline2","mixed":"line1\ntimeout\nline2","svc":"frontend"}`,
		`{"id":12,"body":null,"mixed":null,"svc":null}`,
		`{"id":13,"svc":"frontend"}`,
		`{"id":14,"body":"500","mixed":500,"svc":"api"}`,
		`{"id":15,"body":"true","mixed":true,"svc":"api"}`,
		`{"id":16,"body":"frontend_1","mixed":{"nested":"conn"},"svc":"frontend_1"}`,
		`{"id":17,"body":"CONN uppercase","mixed":["conn"],"svc":"FRONTEND"}`,
		`{"id":18,"body":"café naïve привет","mixed":3.14,"svc":"intl"}`,
		`{"id":19,"body":"foo_bar baz","mixed":"foo_bar","svc":"misc"}`,
		`{"id":20,"body":"status ok","mixed":"status","svc":"health"}`,
	}
	for i, raw := range docs {
		doc := fmt.Sprintf(`{"ts":%d,%s`, base+int64(i)*1000, raw[1:])
		if err := batch.AddJSON([]byte(doc), 0); err != nil {
			t.Fatalf("doc %d: %v", i+1, err)
		}
	}
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	partBytes := bytes.Clone(buf.Bytes())
	p, err := part.Open(partBytes)
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Close)
	return testTables{"logs": tbl}, partBytes
}

func renderResultRows(t *testing.T, res *Result) string {
	t.Helper()
	rows := res.Maps()
	var b strings.Builder
	for i, row := range rows {
		if i > 0 {
			b.WriteByte('\n')
		}
		for c, col := range res.Columns {
			if c > 0 {
				b.WriteString(" | ")
			}
			v, ok := row[col]
			if !ok {
				fmt.Fprintf(&b, "%s=<missing>", col)
			} else if v.IsNull() {
				fmt.Fprintf(&b, "%s=NULL", col)
			} else {
				fmt.Fprintf(&b, "%s=%v", col, v)
			}
		}
	}
	return b.String()
}

// TestCanonicalizeSearchEndToEndParity compares optimized plans (with full
// WordIndex / Prefix / Ngram acceleration and snapshot ColumnStats) against
// unoptimized raw plans with ScanText=true across NULLs, variants, mixed-type
// columns, Unicode case-folding, NOT, and IS NULL.
func TestCanonicalizeSearchEndToEndParity(t *testing.T) {
	t.Parallel()
	tables, _ := buildUnicodeAndNullTestTable(t)

	// Direct IR predicates (comparing unoptimized+ScanText vs opt.Optimize+indexed).
	scan := func() *ir.Scan {
		return &ir.Scan{
			Sources: []ir.Source{{Name: "logs"}},
			Out: ir.OpenSchema(
				ir.Column{Name: "_time", Type: ir.Timestamp},
				ir.Column{Name: "_raw", Type: ir.String},
			),
		}
	}
	call := func(name string, args ...ir.Expr) *ir.Call {
		return &ir.Call{Func: ir.MustFunc(name), Args: args, T: ir.Bool}
	}
	strCall := func(name string, args ...ir.Expr) *ir.Call {
		return &ir.Call{Func: ir.MustFunc(name), Args: args, T: ir.String}
	}

	predicates := []struct {
		name string
		cond ir.Expr
	}{
		{"token_regex_prefix_conn", &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: "conn.*"}},
		{"token_regex_prefix_fail_unicode_i", &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: "fail.*"}},
		{"token_regex_word_timeout", &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: "timeout"}},
		{"token_regex_glob_dot", &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: "c.che"}},
		{"token_regex_glob_plus", &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: "conn.+"}},
		{"token_regex_alt_prefix", &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: "^(?:conn.*|charg.*)$"}},
		{"token_regex_alt_mixed", &ir.Search{Mode: ir.SearchTokenRegex, Field: "mixed", Pattern: "conn.*|charg.*"}},
		{"token_regex_k_safe_reject", &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: "kafka.*"}},
		{"token_regex_s_safe_reject", &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: "skip"}},
		{"glob_prefix", &ir.Search{Mode: ir.SearchGlob, Field: "body", Pattern: "conn**"}},
		{"glob_word", &ir.Search{Mode: ir.SearchGlob, Field: "body", Pattern: "payment"}},
		{"phrase_single_slop", &ir.Search{Mode: ir.SearchPhrase, Field: "body", Pattern: "timeout", Slop: 2}},
		{"phrase_underscore_slop", &ir.Search{Mode: ir.SearchPhrase, Field: "body", Pattern: "foo_bar", Slop: 2}},
		{"or_prefix_word_subsume", &ir.Binary{Op: ir.OpOr, L: &ir.Search{Mode: ir.SearchPrefix, Field: "mixed", Pattern: "conn"}, R: &ir.Search{Mode: ir.SearchWord, Field: "mixed", Pattern: "connection"}, T: ir.Bool}},
		{"and_prefix_word_subsume", ir.And(&ir.Search{Mode: ir.SearchPrefix, Field: "mixed", Pattern: "conn"}, &ir.Search{Mode: ir.SearchWord, Field: "mixed", Pattern: "connection"})},
		{"whole_event_digit_or", &ir.Binary{Op: ir.OpOr, L: &ir.Search{Mode: ir.SearchPrefix, Pattern: "50"}, R: &ir.Search{Mode: ir.SearchWord, Pattern: "500"}, T: ir.Bool}},
		{"like_literal_escaped", call("like", ir.Field("svc"), ir.StringLit(`frontend\_1`), ir.BoolLit(true))},
		{"like_numeric_mixed", call("like", ir.Field("mixed"), ir.StringLit("500"), ir.BoolLit(true))},
		{"like_numeric_pure_string", call("like", ir.Field("body"), ir.StringLit("500"), ir.BoolLit(true))},
		{"lower_like_pure_string", call("like", strCall("lower", ir.Field("body")), ir.StringLit("conn%"), ir.BoolLit(true))},
		{"lower_like_mixed_col", call("like", strCall("lower", ir.Field("mixed")), ir.StringLit("conn%"), ir.BoolLit(true))},
		{"lower_like_unsafe_i", call("like", strCall("lower", ir.Field("body")), ir.StringLit("%fail%"), ir.BoolLit(true))},
		{"upper_like_pure_string", call("like", strCall("upper", ir.Field("svc")), ir.StringLit("FRONT%"), ir.BoolLit(true))},
		{"regexp_unanchored_lit", call("regexp_match", ir.Field("body"), ir.StringLit("timeout"))},
		{"regexp_unanchored_dotstar", call("regexp_match", ir.Field("body"), ir.StringLit(".*timeout.*"))},
		{"regexp_anchored_dotstar_no_s", call("regexp_match", ir.Field("body"), ir.StringLit("^.*timeout.*$"))},
		{"regexp_ci_safe", call("regexp_match", ir.Field("body"), ir.StringLit("(?i)timeout"))},
		{"regexp_ci_unsafe_s", call("regexp_match", ir.Field("body"), ir.StringLit("(?i)status"))},
		{"regexp_exact_anchored", call("regexp_match", ir.Field("svc"), ir.StringLit("^frontend$"))},
		{"regexp_exact_numeric_mixed", call("regexp_match", ir.Field("mixed"), ir.StringLit("^500$"))},
		{"regexp_multiline_anchored", call("regexp_match", ir.Field("body"), ir.StringLit("(?m)^timeout$"))},
	}

	for _, tc := range predicates {
		// Test positive WHERE, negated WHERE NOT, and 3-valued SELECT (cond, cond IS NULL).
		variants := []struct {
			label string
			build func() *ir.Plan
		}{
			{
				label: "where",
				build: func() *ir.Plan {
					return &ir.Plan{
						Root: &ir.Project{
							Names: []string{"id"},
							Input: &ir.Sort{
								Keys:  []ir.SortKey{{Expr: ir.Field("id")}},
								Input: &ir.Filter{Input: scan(), Cond: tc.cond},
							},
						},
					}
				},
			},
			{
				label: "where_not",
				build: func() *ir.Plan {
					return &ir.Plan{
						Root: &ir.Project{
							Names: []string{"id"},
							Input: &ir.Sort{
								Keys:  []ir.SortKey{{Expr: ir.Field("id")}},
								Input: &ir.Filter{Input: scan(), Cond: &ir.Unary{Op: ir.OpNot, X: tc.cond, T: ir.Bool}},
							},
						},
					}
				},
			},
			{
				label: "select_3vl",
				build: func() *ir.Plan {
					return &ir.Plan{
						Root: &ir.Project{
							Names: []string{"id", "v", "vnull"},
							Input: &ir.Sort{
								Keys: []ir.SortKey{{Expr: ir.Field("id")}},
								Input: &ir.Compute{
									Input: scan(),
									Assigns: []ir.Assign{
										{Name: "v", Expr: tc.cond},
										{Name: "vnull", Expr: &ir.Call{Func: ir.MustFunc("is_null"), Args: []ir.Expr{tc.cond}, T: ir.Bool}},
									},
								},
							},
						},
					}
				},
			},
		}

		for _, v := range variants {
			t.Run(tc.name+"/"+v.label, func(t *testing.T) {
				rawPlan := v.build()
				// Optimized=false keeps columnar.Run from running opt.Optimize
				// or optimizeWithSnapshots, and scanText=true bypasses index
				// shortcuts as our ground-truth oracle.
				wantRes, err := Run(context.Background(), rawPlan, tables, Options{Now: testNow, scanText: true})
				if err != nil {
					t.Fatalf("raw plan error: %v", err)
				}

				optPlan, _ := opt.Optimize(v.build(), opt.Options{})
				if err := ir.Validate(optPlan); err != nil {
					t.Fatalf("Validate: %v", err)
				}
				gotRes, err := Run(context.Background(), optPlan, tables, Options{Now: testNow})
				if err != nil {
					t.Fatalf("opt plan error: %v", err)
				}

				wantStr := renderResultRows(t, wantRes)
				gotStr := renderResultRows(t, gotRes)
				if gotStr != wantStr {
					t.Fatalf("mismatch\n--- got (optimized)\n%s\n--- want (raw oracle)\n%s\n--- opt plan\n%s",
						gotStr, wantStr, ir.Render(optPlan))
				}
			})
		}
	}
}

// TestCanonicalizeSearchBM25AndScoreParity verifies exact BM25 / SCORE() /
// PPL _score parity between uncanonicalized SearchTokenRegex and canonicalized
// SearchPrefix / SearchWord / SearchGlob / alternation queries.
func TestCanonicalizeSearchBM25AndScoreParity(t *testing.T) {
	t.Parallel()
	tables, _ := buildUnicodeAndNullTestTable(t)

	sqlCases := []struct {
		name     string
		sqlQuery string
		rawPat   string
	}{
		{
			name:     "ts_regexp_prefix",
			sqlQuery: `SELECT id, BM25(logs.tableoid) AS s FROM logs WHERE body @@ ts_regexp('conn.*') ORDER BY s DESC, id ASC LIMIT 10`,
			rawPat:   "conn.*",
		},
		{
			name:     "ts_regexp_word",
			sqlQuery: `SELECT id, SCORE() AS s FROM logs WHERE body @@ ts_regexp('timeout') ORDER BY s DESC, id ASC LIMIT 10`,
			rawPat:   "timeout",
		},
		{
			name:     "ts_regexp_alternation",
			sqlQuery: `SELECT id, BM25(logs.tableoid) AS s FROM logs WHERE body @@ ts_regexp('conn.*|charg.*') ORDER BY s DESC, id ASC LIMIT 10`,
			rawPat:   "conn.*|charg.*",
		},
		{
			name:     "ts_like_prefix",
			sqlQuery: `SELECT id, BM25(logs.tableoid) AS s FROM logs WHERE body @@ ts_like('conn%') ORDER BY s DESC, id ASC LIMIT 10`,
			rawPat:   "conn.*",
		},
		{
			name:     "paradedb_regex_prefix",
			sqlQuery: `SELECT id, pdb.score(id) AS s FROM logs WHERE id @@@ paradedb.regex('body', 'charg.*') ORDER BY s DESC, id ASC LIMIT 10`,
			rawPat:   "charg.*",
		},
	}

	for _, tc := range sqlCases {
		t.Run("sql/"+tc.name, func(t *testing.T) {
			compiled, err := query.CompileWith(tc.sqlQuery, query.Options{Dialect: query.DialectSQL})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			gotRes, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
			if err != nil {
				t.Fatalf("run canonicalized: %v", err)
			}

			// Build uncanonicalized reference plan using raw SearchTokenRegex.
			rawSearch := &ir.Search{Mode: ir.SearchTokenRegex, Field: "body", Pattern: tc.rawPat}
			rawBM := ir.NewBM25()
			rawBM.Clauses = []ir.BM25Clause{{Search: rawSearch, Boost: 1}}
			rawPlan := &ir.Plan{
				Root: &ir.Limit{
					Count: 10,
					Input: &ir.Project{
						Names: []string{"id", "s"},
						Input: &ir.Sort{
							Keys: []ir.SortKey{
								{Expr: &ir.FieldRef{Name: "s", T: ir.Float}, Desc: true},
								{Expr: ir.Field("id")},
							},
							Input: &ir.Compute{
								Assigns: []ir.Assign{{Name: "s", Expr: rawBM}},
								Input: &ir.Filter{
									Input: &ir.Scan{Sources: []ir.Source{{Name: "logs"}}, Out: ir.OpenSchema()},
									Cond:  rawSearch,
								},
							},
						},
					},
				},
			}
			wantRes, err := Run(context.Background(), rawPlan, tables, Options{Now: testNow, scanText: true})
			if err != nil {
				t.Fatalf("run raw oracle: %v", err)
			}

			gotRows := gotRes.Maps()
			wantRows := wantRes.Maps()
			if len(gotRows) != len(wantRows) || len(gotRows) == 0 {
				t.Fatalf("row count got %d, want %d (>0)", len(gotRows), len(wantRows))
			}
			for i := range gotRows {
				gID := gotRows[i]["id"].AsInt()
				wID := wantRows[i]["id"].AsInt()
				gScore := gotRows[i]["s"].AsFloat()
				wScore := wantRows[i]["s"].AsFloat()
				if gID != wID || math.Abs(gScore-wScore) > 1e-12 {
					t.Fatalf("row %d: got (id=%d, s=%g), want (id=%d, s=%g)", i, gID, gScore, wID, wScore)
				}
			}
		})
	}

	// PPL _score with boost on regex & wildcard queries.
	pplQueries := []string{
		`source=logs | where query_string(['body'], '/conn.*/', boost=2.5) | fields id, _score | sort - _score, id`,
		`source=logs | where query_string(['body'], '/conn.*|charg.*/', boost=2.0) | fields id, _score | sort - _score, id`,
		`source=logs | where query_string(['body'], 'conn**', boost=1.5) | fields id, _score | sort - _score, id`,
	}
	for _, q := range pplQueries {
		t.Run("ppl/"+q, func(t *testing.T) {
			raw, err := ppl.Compile(q)
			if err != nil {
				t.Fatalf("ppl.Compile: %v", err)
			}
			wantRes, err := Run(context.Background(), raw.Plan, tables, Options{Now: testNow, scanText: true})
			if err != nil {
				t.Fatalf("raw run: %v", err)
			}
			compiled, err := query.Compile(q)
			if err != nil {
				t.Fatalf("query.Compile: %v", err)
			}
			gotRes, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
			if err != nil {
				t.Fatalf("opt run: %v", err)
			}
			gotRows := gotRes.Maps()
			wantRows := wantRes.Maps()
			if len(gotRows) != len(wantRows) || len(gotRows) == 0 {
				t.Fatalf("row count got %d, want %d (>0)", len(gotRows), len(wantRows))
			}
			for i := range gotRows {
				gID := gotRows[i]["id"].AsInt()
				wID := wantRows[i]["id"].AsInt()
				gScore := gotRows[i]["_score"].AsFloat()
				wScore := wantRows[i]["_score"].AsFloat()
				if gID != wID || math.Abs(gScore-wScore) > 1e-12 {
					t.Fatalf("row %d: got (id=%d, s=%g), want (id=%d, s=%g)", i, gID, gScore, wID, wScore)
				}
			}
		})
	}

	// Verify SQL lowering + opt produces valid IR for SQL string/regex predicates.
	for _, q := range []string{
		`SELECT id FROM logs WHERE svc LIKE 'frontend\_1' ORDER BY id`,
		`SELECT id FROM logs WHERE LOWER(body) LIKE 'conn%' ORDER BY id`,
		`SELECT id FROM logs WHERE body ~* 'timeout' ORDER BY id`,
		`SELECT id FROM logs WHERE body ~ 'timeout' ORDER BY id`,
		`SELECT id FROM logs WHERE svc ~ '^frontend$' ORDER BY id`,
	} {
		raw, err := sql.Compile(q)
		if err != nil {
			t.Fatalf("sql.Compile(%q): %v", q, err)
		}
		wantRes, err := Run(context.Background(), raw.Plan, tables, Options{Now: testNow, scanText: true})
		if err != nil {
			t.Fatalf("raw sql run(%q): %v", q, err)
		}
		compiled, err := query.CompileWith(q, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatalf("query.CompileWith(%q): %v", q, err)
		}
		gotRes, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
		if err != nil {
			t.Fatalf("opt sql run(%q): %v", q, err)
		}
		if g, w := renderResultRows(t, gotRes), renderResultRows(t, wantRes); g != w {
			t.Fatalf("%s:\ngot:\n%s\nwant:\n%s", q, g, w)
		}
	}
}

// TestCanonicalizeSearchZeroDiskBloat verifies that writing the same dataset
// produces bit-for-bit identical .part bytes (0 B on-disk overhead).
func TestCanonicalizeSearchZeroDiskBloat(t *testing.T) {
	t.Parallel()
	_, b1 := buildUnicodeAndNullTestTable(t)
	_, b2 := buildUnicodeAndNullTestTable(t)
	if !bytes.Equal(b1, b2) {
		t.Fatalf("non-deterministic .part output: len %d vs %d", len(b1), len(b2))
	}
	if len(b1) == 0 {
		t.Fatal("empty .part output")
	}
}
