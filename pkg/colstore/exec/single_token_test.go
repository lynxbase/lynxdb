package exec_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func TestSingleTokenPruningAndFindEqualExecution(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(274, 1))
	const (
		blockRows = 2048
		totalRows = 2 * blockRows
		base32    = "abcdefghijklmnopqrstuvwxyz234567"
		base58    = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
	)
	makeCIDv1 := func() string {
		var b [59]byte
		copy(b[:7], "bafyrei")
		for i := 7; i < len(b); i++ {
			b[i] = base32[rng.IntN(len(base32))]
		}

		return string(b[:])
	}
	makeCIDv0 := func() string {
		var b [46]byte
		b[0], b[1] = 'Q', 'm'
		for i := 2; i < len(b); i++ {
			b[i] = base58[rng.IntN(len(base58))]
		}

		return string(b[:])
	}

	baseT := int64(1_700_000_000_000_000_000)
	docs := make([][]byte, totalRows)
	var targetCID, targetCIDv0, targetSpan, targetTrace, targetTimed, targetDict, targetMixed string
	for i := range totalRows {
		ts := baseT + int64(i)*1_000_000
		cid := makeCIDv1()
		if i == 17 || i == blockRows+33 {
			cid = makeCIDv0()
			if i == 17 {
				targetCIDv0 = cid
			}
		}
		if i == 500 {
			targetCID = cid
		}
		// Pure lowercase CIDv1 column with 1 shorter lowercase CID outlier (keeps exactLower == true).
		lowerCID := makeCIDv1()
		if i == 19 {
			lowerCID = "bafy" + strings.Repeat("a", 42)
		}
		if i == 500 {
			targetCID = lowerCID
		}
		span := fmt.Sprintf("%016x", rng.Uint64())
		trace := fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
		timed := fmt.Sprintf("%019d", ts+int64(i%5))
		k := i % 24
		dict := fmt.Sprintf("svc%02d%s", k, strings.Repeat("a", k%9))
		mixed := fmt.Sprintf("Mix%012x", rng.Uint64()&0xffffffffffff)
		if i == 500 {
			targetSpan = span
			targetTrace = trace
			targetTimed = timed
			targetDict = dict
			targetMixed = mixed
		}
		var body string
		switch {
		case i%400 == 77:
			body = fmt.Sprintf("fatal error timeout on seq=%d", i)
		case i%3 == 0:
			body = fmt.Sprintf("handled incoming request seq=%d status=ok", i)
		case i%3 == 1:
			body = fmt.Sprintf("flushed write buffer seq=%d", i)
		default:
			body = fmt.Sprintf("accepted client connection seq=%d latency=12ms", i)
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, `{"id":%d,"ts":%d,"cid_mixed":%q,"cid":%q,"span_id":%q,"trace_id":%q,"rkey":%q,"svc":%q,"mixed":%q,"body":%q`,
			i, ts, cid, lowerCID, span, trace, timed, dict, mixed, body)
		if i%3 != 0 {
			fmt.Fprintf(&sb, `,"sparse_span":%q`, span)
		}
		sb.WriteByte('}')
		docs[i] = []byte(sb.String())
	}

	rows := referenceRows(t, docs, "ts")
	tbl := buildTable(t, docs, "ts", layout{name: "arrival", blockRows: blockRows, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	queries := []struct {
		name             string
		filter           *exec.Expr
		wantZeroByText   bool
		wantZeroByFilter bool
	}{
		// Exact lowercase single-token OpMatch answered via FindEqual (words_by_text == 0).
		{"match_cid_outlier_packed", exec.Match(str("cid"), tokenfilter.Word(targetCID).IgnoreCase()), true, false},
		{"match_cid_short_outlier", exec.Match(str("cid"), tokenfilter.Word("bafy"+strings.Repeat("a", 42)).IgnoreCase()), true, false},
		{"match_span_packed", exec.Match(str("span_id"), tokenfilter.Word(targetSpan).IgnoreCase()), true, false},
		{"match_sparse_span", exec.Match(str("sparse_span"), tokenfilter.Word(targetSpan).IgnoreCase()), true, false},
		{"match_trace_packed", exec.Match(str("trace_id"), tokenfilter.Word(targetTrace).IgnoreCase()), true, false},
		{"match_rkey_timed", exec.Match(str("rkey"), tokenfilter.Word(targetTimed).IgnoreCase()), true, false},
		{"match_svc_dict", exec.Match(str("svc"), tokenfilter.Word(targetDict).IgnoreCase()), true, false},
		{"match_lower_cid", exec.Match(fn("lower", str("cid")), tokenfilter.Word(targetCID).IgnoreCase()), true, false},
		// Mismatched length / char class settles in O(1) without probing token filters!
		{"match_cid_short_error_pruned", exec.Match(str("cid"), tokenfilter.Word("error").IgnoreCase()), true, true},
		{"match_span_nonhex_pruned", exec.Match(str("span_id"), tokenfilter.Word("zzzzzzzzzzzzzzzz").IgnoreCase()), true, true},
		{"match_cid_phrase_pruned", exec.Match(str("cid"), tokenfilter.Word("foo bar").IgnoreCase()), true, true},
		{"match_cid_contains_sep_pruned", exec.Match(str("cid"), tokenfilter.Substring("bafy-rei")), true, true},
		{"match_cid_contains_upper_pruned", exec.Match(str("cid"), tokenfilter.Substring("BAFY")), true, true},
		// Mixed-case SingleToken (SingleTokenLower == false): still matches case-insensitively!
		{"match_mixed_case_insensitive", exec.Match(str("mixed"), tokenfilter.Word(strings.ToLower(targetMixed)).IgnoreCase()), false, false},
		{"match_cidv0_mixed_case", exec.Match(str("cid_mixed"), tokenfilter.Word(strings.ToLower(targetCIDv0)).IgnoreCase()), false, false},
		// Prefix & negation & OR & AND selective paths.
		{"match_cid_prefix", exec.Match(str("cid"), tokenfilter.Prefix(targetCID[:10]).IgnoreCase()), false, false},
		{"not_match_cid_error", exec.Not(exec.Match(str("cid"), tokenfilter.Word("error").IgnoreCase())), true, true},
		{"or_cid_mixed_len", exec.Or(exec.Match(str("cid"), tokenfilter.Word("error").IgnoreCase()), exec.Match(str("cid"), tokenfilter.Word(targetCID).IgnoreCase())), true, false},
		{"and_selective_match", exec.And(exec.Eq(str("svc"), exec.Str(targetDict)), exec.Match(str("cid"), tokenfilter.Word(targetCID).IgnoreCase())), true, false},
		// Free-text MatchAny: 'error' skips all single-token ID columns in O(1);
		// 'bafy...' / targetSpan / targetTimed answer via FindEqual.
		{"any_error_skips_single_token", exec.MatchAny(tokenfilter.Word("error").IgnoreCase()), false, false},
		{"any_target_cid", exec.MatchAny(tokenfilter.Word(targetCID).IgnoreCase()), true, false},
		{"any_target_span", exec.MatchAny(tokenfilter.Word(targetSpan).IgnoreCase()), true, false},
		{"any_target_timed", exec.MatchAny(tokenfilter.Word(targetTimed).IgnoreCase()), true, false},
		{"any_target_mixed", exec.MatchAny(tokenfilter.Word(strings.ToLower(targetMixed)).IgnoreCase()), false, false},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			rowsPlan := &exec.Sort{
				Input: &exec.Project{Input: &exec.Scan{Filter: tc.filter}, Exprs: []exec.Named{named("id", num("id"))}},
				By:    []exec.Order{{Column: "id"}},
			}
			check(t, snap, rows, rowsPlan, true, 4)

			countPlan := &exec.Aggregate{Input: &exec.Scan{Filter: tc.filter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			check(t, snap, rows, countPlan, true, 1)

			res, err := exec.Run(context.Background(), snap, countPlan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantZeroByText && res.Stats.WordsByText != 0 {
				t.Fatalf("%s: WordsByText = %d, want 0 (expected FindEqual or O(1) single-token prune)", tc.name, res.Stats.WordsByText)
			}
			if tc.wantZeroByFilter && res.Stats.WordsByFilter != 0 {
				t.Fatalf("%s: WordsByFilter = %d, want 0 (expected O(1) single-token prune before token filter)", tc.name, res.Stats.WordsByFilter)
			}
		})
	}

	// Verify free-text 'error' skips all 8 single-token columns per block and
	// only searches 'body' (2 blocks -> 2 columns searched, 16 skipped).
	errCount := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.MatchAny(tokenfilter.Word("error").IgnoreCase())},
		Aggs:  []exec.Agg{{Name: "count", Func: exec.Count}},
	}
	res, err := exec.Run(context.Background(), snap, errCount, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stats.ColumnsSearched != 0 {
		// body has a WordIndex listing "error", so anyListed settles body without decoding!
		// Every single-token column (cid_mixed, cid, span_id, sparse_span, trace_id, rkey, svc, mixed)
		// is skipped in O(1) without decoding or probing its token filter!
		t.Fatalf("any_error: ColumnsSearched = %d, want 0 (single-token cols skipped, body settled by WordIndex)", res.Stats.ColumnsSearched)
	}
	if res.Stats.ColumnsSkippedByToken != 16 {
		t.Fatalf("any_error: ColumnsSkippedByToken = %d, want 16 (8 single-token cols * 2 blocks)", res.Stats.ColumnsSkippedByToken)
	}
}
