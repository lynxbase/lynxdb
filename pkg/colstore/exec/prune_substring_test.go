package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	_ "github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/ppl"
)

func planPPL(tb testing.TB, query string) exec.Node {
	tb.Helper()
	res, err := ppl.Compile(query)
	if err != nil {
		tb.Fatalf("ppl.Compile(%q): %v", query, err)
	}
	plan, err := irplan.Plan(res.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0).UTC()})
	if err != nil {
		tb.Fatalf("irplan.Plan(%q): %v", query, err)
	}

	return plan
}

func TestSubstringPruningEndToEnd(t *testing.T) {
	t.Parallel()
	const (
		blockRows = 1024
		numBlocks = 8
	)
	rng := rand.New(rand.NewSource(103))
	baseTime := int64(1_700_000_000_000_000_000)
	docs := make([][]byte, 0, blockRows*numBlocks)
	for b := range numBlocks {
		for i := range blockRows {
			id := b*blockRows + i
			ts := baseTime + int64(id)*1000
			// High-entropy hex trace_id (>32,768 4-grams -> filterCharsOnly) and two
			// large text columns ("body" and "detail") plus small "svc" and mixed "mix".
			trace := fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
			body := fmt.Sprintf("req-%08x alpha beta steady heartbeat", rng.Uint32())
			detail := fmt.Sprintf("span-%08x gamma delta nominal state", rng.Uint32())
			svc := "worker-idle"
			mixField := `"mix":"nominal"`
			switch {
			case b == 0 && i == 17:
				body += " database deadlock_detected while connection pool_exhausted"
			case b == 1 && i == 42:
				detail += " Good night from serialization_failure handler"
			case b == 2 && i == 55:
				svc = "checkout-gateway"
			case b == 3 && i == 77:
				body += " İSTANBUL_NODE to\u212aen_auth ma\u017fk-payload CAF\u00c9_LATTE ошибкаСервера"
			case b == 4 && i == 99:
				mixField = `"mix":987654`
				body += " \u00e9error"
			case b == 5 && i == 101:
				mixField = `"mix":true`
				body = "GET /v1/health ok"
			case b == 6 && i == 120:
				mixField = `"mix":[{"objkey_unique":1},"array_deadlock_item"]`
				body = "ERROR\nsecond line"
			}
			docs = append(docs, []byte(fmt.Sprintf(
				`{"id":%d,"ts":%d,"k":"b%d","trace_id":%q,"body":%q,"detail":%q,"svc":%q,%s}`,
				id, ts, b, trace, body, detail, svc, mixField,
			)))
		}
	}

	for _, noNgram := range []bool{false, true} {
		mode := "with_ngrams"
		if noNgram {
			mode = "no_ngrams"
		}
		t.Run(mode, func(t *testing.T) {
			s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
				TimeFields:    []string{"ts"},
				BlockRows:     blockRows,
				MergeFanIn:    -1,
				FlushInterval: -1,
				FlushLevel:    part.LevelFast,
				Part:          part.Options{NoNgramFilter: noNgram},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			var raw []byte
			for _, d := range docs {
				raw = append(append(raw, d...), '\n')
			}
			if _, err := s.Append(raw); err != nil {
				t.Fatal(err)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := s.Compact(); err != nil {
				t.Fatal(err)
			}
			snap := s.Table().Snapshot()
			defer snap.Release()

			cases := []struct {
				name            string
				ppl             string
				wantRows        int64
				minSkipBlk      int64
				minSkipCols     int64
				allowNoNgramPrn bool
			}{
				// like and ilike
				{"like_substring", `source=logs | where like(body, '%eadloc%') | stats count() as n`, 1, 6, 0, false},
				{"like_case_mismatch", `source=logs | where like(body, '%EADLOC%') | stats count() as n`, 0, 6, 0, false},
				{"ilike_substring", `source=logs | where ilike(body, '%EADLOC%') | stats count() as n`, 1, 6, 0, false},
				{"like_multi_wildcard", `source=logs | where like(body, '%pool%exhaus%') | stats count() as n`, 1, 6, 0, false},
				{"like_short_3char", `source=logs | where like(body, '%req%') | stats count() as n`, blockRows*numBlocks - 2, 0, 0, false},

				// contains operator (case-insensitive via lower(col)) & mixed types
				{"contains_op_ascii", `source=logs | where body contains 'EADLOC' | stats count() as n`, 1, 6, 0, false},
				{"contains_op_exhaust", `source=logs | where body contains 'ExHaUsT' | stats count() as n`, 1, 6, 0, false},
				{"contains_op_istanbul", `source=logs | where body contains 'istanbul' | stats count() as n`, 1, 6, 0, false},
				{"contains_op_kelvin", `source=logs | where body contains 'token_auth' | stats count() as n`, 1, 6, 0, false},
				{"contains_op_cafe", `source=logs | where body contains 'café_latte' | stats count() as n`, 1, 6, 0, false},
				{"contains_op_cyrillic", `source=logs | where body contains 'ошибкасерв' | stats count() as n`, 1, 6, 0, false},
				{"contains_op_shared_svc", `source=logs | where svc contains 'eckout' | stats count() as n`, 1, 6, 0, false},
				{"contains_op_mixed_int", `source=logs | where mix contains '8765' | stats count() as n`, 1, 0, 0, false},
				{"contains_op_mixed_bool", `source=logs | where mix contains 'true' | stats count() as n`, 1, 0, 0, false},
				{"contains_op_mixed_variant_val", `source=logs | where mix contains 'array_deadlock' | stats count() as n`, 1, 5, 0, false},
				{"contains_op_mixed_variant_key", `source=logs | where mix contains 'objkey_unique' | stats count() as n`, 1, 5, 0, false},
				{"contains_op_cse_compaction", `source=logs | where body contains 'istanbul' | rex field=body "req-(?<rid>[0-9a-f]+)" | eval l1 = lower(body), l2 = lower(body) | where l1 = l2 and rid != "" | stats count() as n`, 1, 6, 0, false},

				// regexp_match with literal runs, (?i), char classes, word/line boundaries, and alternations
				{"regex_literal", `source=logs | where regexp_match(body, 'eadloc.*exhaus') | stats count() as n`, 1, 6, 0, false},
				{"regex_icase_kelvin", `source=logs | where regexp_match(body, '(?i)token_auth') | stats count() as n`, 1, 6, 0, true},
				{"regex_icase_long_s", `source=logs | where regexp_match(body, '(?i)mask-payload') | stats count() as n`, 1, 6, 0, true},
				{"regex_charclass_alt", `source=logs | where regexp_match(detail, '[Gg]ood (morning|night)') | stats count() as n`, 1, 6, 0, true},
				{"regex_pure_alt", `source=logs | where regexp_match(body, '(deadlock_detected|nonexistent_branch)') | stats count() as n`, 1, 6, 0, true},
				{"regex_bounded_short_alt", `source=logs | where regexp_match(body, '(?m)^(GET|POST|PUT) ') | stats count() as n`, 1, 6, 0, true},
				{"regex_multiline_bol_alt", `source=logs | where regexp_match(body, '(?m)^(ERROR|WARN|FATAL)$') | stats count() as n`, 1, 6, 0, true},
				{"regex_wb_unicode_alt", `source=logs | where regexp_match(body, '(?i)\b(error|warn|fatal)\b') | stats count() as n`, 2, 5, 0, false},
				{"regex_wb_unicode_single", `source=logs | where regexp_match(body, '\berror\b') | stats count() as n`, 1, 6, 0, false},

				// Free-text and field wildcard search (*text*, *tion, pre*mid*post)
				{"freetext_mid_wildcard", `source=logs *eadloc* | stats count() as n`, 2, 5, 2, false},
				{"freetext_suffix_wildcard", `source=logs *rialization_fail* | stats count() as n`, 1, 6, 1, true},
				{"field_wildcard", `source=logs body=*exhaust* | stats count() as n`, 1, 6, 0, false},
				{"not_substring_rules_out", `source=logs | where not like(body, '%eadloc%') | stats count() as n`, blockRows*numBlocks - 1, 0, 0, false},
				{"or_substrings", `source=logs | where like(body, '%eadloc%') or like(detail, '%rializ%') | stats count() as n`, 2, 5, 0, false},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					plan := planPPL(t, tc.ppl)
					st := agreeCompare(t, snap, plan, false, tc.name)
					if st.RowsMatched != tc.wantRows {
						t.Errorf("RowsMatched = %d, want %d (stats=%+v)", st.RowsMatched, tc.wantRows, st)
					}
					if noNgram {
						if !tc.allowNoNgramPrn && st.SkippedByToken != 0 {
							t.Errorf("NoNgramFilter unexpectedly skipped %d blocks on %s", st.SkippedByToken, tc.name)
						}
						if tc.allowNoNgramPrn && st.SkippedByToken < tc.minSkipBlk {
							t.Errorf("NoNgramFilter SkippedByToken = %d, want >= %d on %s", st.SkippedByToken, tc.minSkipBlk, tc.name)
						}

						return
					}
					if st.SkippedByToken < tc.minSkipBlk {
						t.Errorf("SkippedByToken = %d, want >= %d (stats=%+v)", st.SkippedByToken, tc.minSkipBlk, st)
					}
					if st.ColumnsSkippedByToken < tc.minSkipCols {
						t.Errorf("ColumnsSkippedByToken = %d, want >= %d (stats=%+v)", st.ColumnsSkippedByToken, tc.minSkipCols, st)
					}
				})
			}

			// Also verify shredded sub-objects are never falsely pruned by ScanOptions
			// pushdown when `contains` targets an object prefix.
			objStore, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
				TimeFields:    []string{"ts"},
				BlockRows:     64,
				MergeFanIn:    -1,
				FlushInterval: -1,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer objStore.Close()
			if _, err := objStore.Append([]byte(`{"ts":1700000000,"payload":{"nested":"deadlock_here"}}` + "\n")); err != nil {
				t.Fatal(err)
			}
			if err := objStore.Sync(); err != nil {
				t.Fatal(err)
			}
			objSnap := objStore.Table().Snapshot()
			defer objSnap.Release()
			objPlan := planPPL(t, `source=logs | where payload contains 'deadlock' | stats count() as n`)
			push := exec.Pushdown(objSnap, objPlan.(*exec.Aggregate).Input.(*exec.Scan).Filter)
			visited := 0
			st, err := objSnap.Scan(context.Background(), push, func(_ int, _ *part.Part, _ *part.Block) error {
				visited++

				return nil
			})
			if err != nil || visited != 1 || st.SkippedByToken != 0 {
				t.Fatalf("shredded object Scan: visited=%d skipped=%d err=%v; want visited=1 skipped=0", visited, st.SkippedByToken, err)
			}
		})
	}
}

func BenchmarkSubstringSearch(b *testing.B) {
	const (
		blockRows = 4096
		numBlocks = 16
	)
	rng := rand.New(rand.NewSource(1032026))
	baseTime := int64(1_700_000_000_000_000_000)
	docs := make([][]byte, 0, blockRows*numBlocks)
	pad := strings.Repeat("steady worker heartbeat nominal ", 4)
	for blk := range numBlocks {
		for i := range blockRows {
			id := blk*blockRows + i
			ts := baseTime + int64(id)*1000
			trace := fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
			body := fmt.Sprintf("request %08x %s", rng.Uint32(), pad)
			if blk == 5 && i == 200 {
				body += " database deadlock_detected pool_exhausted Good night"
			}
			docs = append(docs, []byte(fmt.Sprintf(
				`{"ts":%d,"trace_id":%q,"status":%d,"svc":"svc-%d","body":%q}`,
				ts, trace, 200+i%4, i%8, body,
			)))
		}
	}
	tbl := buildTable(b, docs, "ts", layout{blockRows: blockRows, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	queries := []struct {
		name string
		ppl  string
	}{
		{"LikeSubstring", `source=logs | where like(body, '%eadloc%') | stats count() as n`},
		{"IlikeSubstring", `source=logs | where ilike(body, '%EADLOC%') | stats count() as n`},
		{"ContainsOp", `source=logs | where body contains 'exhaust' | stats count() as n`},
		{"FreeTextWildcard", `source=logs *eadloc* | stats count() as n`},
		{"RegexAlt", `source=logs | where regexp_match(body, '[Gg]ood (morning|night)') | stats count() as n`},
	}

	for _, q := range queries {
		plan := planPPL(b, q.ppl)
		for _, scanText := range []bool{false, true} {
			mode := "Pruned"
			if scanText {
				mode = "ScanText"
			}
			b.Run(q.name+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				opts := exec.Options{Workers: 1, Forgetful: true, ScanText: scanText}
				for b.Loop() {
					res, err := exec.Run(context.Background(), snap, plan, opts)
					if err != nil {
						b.Fatal(err)
					}
					if res.Stats.RowsMatched != 1 {
						b.Fatalf("RowsMatched = %d, want 1", res.Stats.RowsMatched)
					}
				}
			})
		}
	}
}
