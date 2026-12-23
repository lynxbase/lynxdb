package exec_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

// wideEventDocs generates GitHub-Archive-shaped wide JSON events with hundreds
// of sparse small string and variant columns (~40-45% of chunk bytes) alongside
// a few large text columns, matching issue #219's workload shape.
func wideEventDocs(n, smallColCount int) [][]byte {
	eventTypes := []string{"PushEvent", "PullRequestEvent", "IssuesEvent", "IssueCommentEvent", "WatchEvent", "CreateEvent"}
	orgs := []string{"golang", "kubernetes", "lynxbase", "apache", "prometheus", "envoyproxy"}
	repos := []string{"core", "runtime", "storage", "engine", "client", "docs", "website", "tools"}
	actions := []string{"opened", "closed", "reopened", "created", "published", "synchronized"}
	bodyPad := strings.Repeat("commit payload diff context ", 6)

	docs := make([][]byte, n)
	var sb strings.Builder
	for i := range docs {
		sb.Reset()
		et := eventTypes[i%len(eventTypes)]
		org := orgs[i%len(orgs)]
		repo := repos[(i/len(orgs))%len(repos)]
		fmt.Fprintf(&sb,
			`{"ts":%d,"id":%d,"type":"%s","public":"true","actor":{"login":"user-%04d","display":"User %04d"},"repo":{"name":"%s/%s","url":"https://api.github.com/repos/%s/%s"},"payload":{"action":"%s","ref":"refs/heads/main","message":"%s ref=%06x"`,
			1_700_000_000_000_000+int64(i)*1000, i, et,
			i%1024, i%1024, org, repo, org, repo,
			actions[i%len(actions)], bodyPad, i,
		)
		// Embed a rare word in a small column and a numeric token in another.
		if i%97 == 3 {
			sb.WriteString(`,"rare_note":"unicorn-needle-token"`)
		}
		if i%13 == 0 {
			sb.WriteString(`,"code_str":"40404"`)
		}
		if i%29 == 0 {
			sb.WriteString(`,"hidden_secret":"secret-only-token"`)
		}
		if i%31 == 0 {
			sb.WriteString(`,"visible_shared":"shared-hidden-tok"`)
		}
		if i%37 == 0 {
			sb.WriteString(`,"hidden_shared":"shared-hidden-tok"`)
		}
		if i%19 == 0 {
			sb.WriteString(`,"nonascii_note":"straße-über"`)
		}
		// Spread sparse small columns across rows so every block holds
		// smallColCount distinct small string/variant columns (< 16 KiB each).
		sb.WriteString(`,"ext":{`)
		first := true
		// Each row populates 12 small columns in a rotating window across
		// smallColCount total columns.
		baseCol := (i * 12) % smallColCount
		for j := range 12 {
			col := (baseCol + j) % smallColCount
			if !first {
				sb.WriteByte(',')
			}
			first = false
			switch {
			case col%25 == 0:
				// Variant array column.
				fmt.Fprintf(&sb, `"f_%03d":["label-%02d","prio-%d"]`, col, col%40, i%5)
			case col%17 == 0:
				// Single-token small column with an uppercase/mixed value.
				fmt.Fprintf(&sb, `"f_%03d":"Status%02d"`, col, (i+col)%12)
			case col%11 == 0:
				// Small column carrying frequent cross-column words ("error", "warning").
				if (i/7+col)%3 == 0 {
					fmt.Fprintf(&sb, `"f_%03d":"error timeout c%03d"`, col, col)
				} else {
					fmt.Fprintf(&sb, `"f_%03d":"ok healthy c%03d"`, col, col)
				}
			default:
				fmt.Fprintf(&sb, `"f_%03d":"val-%03d-%02d"`, col, col, (i+col)%16)
			}
		}
		sb.WriteString(`}}}`)
		docs[i] = append([]byte(nil), sb.String()...)
	}

	return docs
}

func TestSmallWordsQueryParityAndPruning(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	const smallCols = 240
	docs := wideEventDocs(blockRows, smallCols)
	rows := referenceRows(t, docs, "ts")
	tbl := buildTable(t, docs, "ts", layout{name: "wide_events", blockRows: blockRows, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	// Verify the part actually built a shared small-column WordIndex and has
	// many small string/variant columns.
	p := snap.Parts()[0].Part
	if !p.HasSharedWords(0) {
		t.Fatal("expected part to have a shared small-column WordIndex")
	}
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	var ownMask []uint64
	smallCount := blk.CountSmallStringColumns(ownMask, nil)
	blk.Release()
	if smallCount < 200 {
		t.Fatalf("expected >= 200 small string/variant columns, got %d", smallCount)
	}

	anyWord := func(s string) *exec.Expr { return exec.MatchAny(tokenfilter.Word(s).IgnoreCase()) }
	anyPrefix := func(s string) *exec.Expr { return exec.MatchAny(tokenfilter.Prefix(s)) }
	anyPhrase := func(s string) *exec.Expr { return exec.MatchAny(tokenfilter.Phrase(s, 0)) }
	countPlan := func(f *exec.Expr, hidden ir.HiddenFields) *exec.Aggregate {
		return &exec.Aggregate{Input: &exec.Scan{Filter: f, Hidden: hidden}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
	}

	cases := []struct {
		name               string
		filter             *exec.Expr
		hidden             ir.HiddenFields
		wantZeroColsSearch bool
		wantDirCount       bool
	}{
		{
			name:               "frequent word in small columns",
			filter:             anyWord("error"),
			wantZeroColsSearch: true,
			wantDirCount:       true,
		},
		{
			name:               "event type word in small column",
			filter:             anyWord("pushevent"),
			wantZeroColsSearch: true,
			wantDirCount:       true,
		},
		{
			name:               "variant array word in small columns",
			filter:             anyWord("prio"),
			wantZeroColsSearch: true,
			wantDirCount:       true,
		},
		{
			name:               "rare small-column word",
			filter:             anyWord("unicorn"),
			wantZeroColsSearch: false, // may be listed or unlisted depending on budget
		},
		{
			name:               "absent word settled without scanning small cols",
			filter:             anyWord("zzznosuchtokenzzz"),
			wantZeroColsSearch: true,
		},
		{
			name:   "word in both small and large columns",
			filter: anyWord("commit"),
		},
		{
			name:   "prefix in small columns",
			filter: anyPrefix("pushev"),
		},
		{
			name:   "short prefix across small columns",
			filter: anyPrefix("err"),
		},
		{
			name:   "non-ASCII word in small column",
			filter: anyWord("straße"),
		},
		{
			name:   "numeric token word in small column",
			filter: anyWord("40404"),
		},
		{
			name:               "phrase with absent word skips small columns",
			filter:             anyPhrase("error zzzmissingzzz"),
			wantZeroColsSearch: true,
		},
		{
			name:   "phrase present in small column",
			filter: anyPhrase("error timeout"),
		},
		{
			name:               "AND of two small-column words",
			filter:             exec.And(anyWord("error"), anyWord("pushevent")),
			wantZeroColsSearch: true,
		},
		{
			name:               "OR of two small-column words",
			filter:             exec.Or(anyWord("pushevent"), anyWord("watchevent")),
			wantZeroColsSearch: true,
		},
		{
			name:               "NOT of small-column word",
			filter:             exec.Not(anyWord("pushevent")),
			wantZeroColsSearch: true,
		},
		{
			name:   "hidden small column with only hidden hit",
			filter: anyWord("secret"),
			hidden: ir.HiddenFields{"payload.hidden_secret"},
		},
		{
			name:   "hidden small column with both visible and hidden hits",
			filter: anyWord("shared-hidden-tok"),
			hidden: ir.HiddenFields{"payload.hidden_shared"},
		},
		{
			name:               "hidden small column with absent word still skips",
			filter:             anyWord("zzznosuchtokenzzz"),
			hidden:             ir.HiddenFields{"payload.hidden_secret"},
			wantZeroColsSearch: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// 1. Count query parity against ScanText (and referenceRows when no hidden fields).
			res, err := exec.Run(context.Background(), snap, countPlan(tc.filter, tc.hidden), exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			raw, err := exec.Run(context.Background(), snap, countPlan(tc.filter, tc.hidden), exec.Options{Workers: 1, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(resultRows(res), resultRows(raw)) {
				t.Fatalf("count mismatch: indexed=%v scanText=%v", resultRows(res), resultRows(raw))
			}
			if len(tc.hidden) == 0 {
				check(t, snap, rows, countPlan(tc.filter, nil), true, 1)
			}
			if tc.wantZeroColsSearch && res.Stats.ColumnsSearched != 0 {
				t.Fatalf("expected 0 ColumnsSearched, got %+v", res.Stats)
			}
			if tc.wantDirCount && res.Stats.CountedByDirectory == 0 {
				t.Fatalf("expected CountedByDirectory > 0, got %+v", res.Stats)
			}

			// 2. Row-returning query parity (exercises selList fast path and row materialization).
			scanPlan := &exec.Sort{
				Input: &exec.Project{
					Input: &exec.Scan{Filter: tc.filter, Hidden: tc.hidden},
					Exprs: []exec.Named{named("id", num("id"))},
				},
				By: []exec.Order{{Column: "id"}},
			}
			rowRes, err := exec.Run(context.Background(), snap, scanPlan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			rowRaw, err := exec.Run(context.Background(), snap, scanPlan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			gotIDs := resultRows(rowRes)
			wantIDs := resultRows(rowRaw)
			if !slices.Equal(gotIDs, wantIDs) {
				t.Fatalf("row mismatch: got %d rows, want %d rows", len(gotIDs), len(wantIDs))
			}
			if tc.wantZeroColsSearch && rowRes.Stats.ColumnsSearched != 0 {
				t.Fatalf("row scan expected 0 ColumnsSearched, got %+v", rowRes.Stats)
			}
		})
	}
}

func BenchmarkEvalAnyWideEvents(b *testing.B) {
	const blocks = 4
	const blockRows = 16384
	const smallCols = 500
	docs := wideEventDocs(blocks*blockRows, smallCols)
	tbl := buildTable(b, docs, "ts", layout{name: "wide_events", blockRows: blockRows, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	type queryCase struct {
		name string
		plan exec.Node
	}
	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
	}
	rowsOf := func(f *exec.Expr) exec.Node {
		return &exec.Project{
			Input: &exec.Scan{Filter: f},
			Exprs: []exec.Named{named("id", num("id"))},
		}
	}

	queries := []queryCase{
		{"word_count/error", countOf(exec.MatchAny(tokenfilter.Word("error").IgnoreCase()))},
		{"word_rows/error", rowsOf(exec.MatchAny(tokenfilter.Word("error").IgnoreCase()))},
		{"word_count/pushevent", countOf(exec.MatchAny(tokenfilter.Word("pushevent").IgnoreCase()))},
		{"word_count/rare_unicorn", countOf(exec.MatchAny(tokenfilter.Word("unicorn").IgnoreCase()))},
		{"prefix_count/pushev", countOf(exec.MatchAny(tokenfilter.Prefix("pushev")))},
		{"and_count/error_pushevent", countOf(exec.And(
			exec.MatchAny(tokenfilter.Word("error").IgnoreCase()),
			exec.MatchAny(tokenfilter.Word("pushevent").IgnoreCase()),
		))},
	}

	for _, q := range queries {
		b.Run(q.name+"/hot", func(b *testing.B) {
			if _, err := exec.Run(context.Background(), snap, q.plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var last exec.Stats
			for b.Loop() {
				res, err := exec.Run(context.Background(), snap, q.plan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				last = res.Stats
			}
			b.ReportMetric(float64(last.HeldBytes), "held_B")
			b.ReportMetric(float64(last.ColumnsSearched), "cols_searched")
			b.ReportMetric(float64(last.CountedByDirectory), "dir_counted")
		})
		b.Run(q.name+"/cold_advise", func(b *testing.B) {
			var asks, askBytes atomic.Int64
			for _, h := range snap.Parts() {
				h.Part.SetReadAhead(func(_, n int) {
					asks.Add(1)
					askBytes.Add(int64(n))
				})
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				for _, h := range snap.Parts() {
					h.Part.ForgetReadAhead()
				}
				asks.Store(0)
				askBytes.Store(0)
				if _, err := exec.Run(context.Background(), snap, q.plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(asks.Load()), "advise_calls")
			b.ReportMetric(float64(askBytes.Load()), "advise_B")
		})
	}
}
