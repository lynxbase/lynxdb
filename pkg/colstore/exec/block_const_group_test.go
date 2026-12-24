package exec_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// buildBlockConstTestSnap builds a multi-block store exercising every shape
// relevant to block-constant group counting:
//   - blocks 0-1: constant ServiceName, int, bool(true), float(1.5), single 1m bucket
//   - block 2: constant ServiceName, int, bool(false), float(2.0), single 1m bucket, no "timeout"
//   - block 3: constant ServiceName, straddles 1m and 1h boundaries
//   - block 4: absent ServiceName (all null), single 1m bucket
//   - block 5: sparse ServiceName (half present, half null -> NOT constant), single 1m bucket
//   - block 6: mixed-kind key column (int and string in same block -> NOT constant), single 1m bucket
//   - block 7: hour(_time) wraparound: MinTime day1 05:10, mid row day1 12:00, MaxTime day2 05:20
//   - block 8: negative timestamps (pre-1970) inside a single 1m bucket
//   - block 9: negative timestamps straddling a 1m bucket boundary
func buildBlockConstTestSnap(t *testing.T) *colstore.Snapshot {
	t.Helper()
	const blockRows = 4096
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		TimeFields:    []string{"ts"},
		Partition:     366 * 24 * time.Hour,
		BlockRows:     blockRows,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	// 2023-11-14 23:00:00 UTC in microseconds.
	const baseUS = int64(1_700_002_800_000_000)
	const day1Hour5US = int64(1_700_024_400_000_000) // 2023-11-15 05:00:00 UTC
	const preEpochUS = int64(-3_600_000_000)         // 1969-12-31 23:00:00 UTC

	writeBlock := func(blk int) {
		var lines []byte
		for i := 0; i < blockRows; i++ {
			var ts int64
			var fields string
			tpl := i % 32
			sev := []string{"INFO", "INFO", "WARN", "ERROR"}[i%4]
			var body string
			switch {
			case tpl == 0:
				body = fmt.Sprintf("checkout error failed to charge tpl%02d req%06x", tpl, i)
			case tpl < 5:
				body = fmt.Sprintf("gateway upstream error request tpl%02d req%06x", tpl, i)
			case tpl < 8 && blk%2 == 0:
				body = fmt.Sprintf("gateway timeout upstream pool tpl%02d req%06x", tpl, i)
			case tpl == 9 && blk == 1:
				body = fmt.Sprintf("cache hit on error path tpl%02d req%06x", tpl, i)
			default:
				body = fmt.Sprintf("gateway upstream ok request tpl%02d req%06x", tpl, i)
			}
			opt := ""
			if i%3 == 0 {
				opt = `,"opt":"present"`
			}
			switch blk {
			case 0:
				ts = baseUS + 1_000_000 + int64(i)*1_000
				fields = fmt.Sprintf(`"svc":"svc-a","code":200,"ok":true,"rate":1.5,"mix":"s0"%s`, opt)
			case 1:
				ts = baseUS + 60_000_000 + 1_000_000 + int64(i)*1_000
				fields = fmt.Sprintf(`"svc":"svc-b","code":201,"ok":true,"rate":1.5,"mix":"s1"%s`, opt)
			case 2:
				ts = baseUS + 120_000_000 + 1_000_000 + int64(i)*1_000
				fields = fmt.Sprintf(`"svc":"svc-c","code":500,"ok":false,"rate":2.0,"mix":"s2"%s`, opt)
			case 3:
				// Straddles both 1m and 1h boundaries.
				ts = baseUS + 3_570_000_000 + int64(i)*15_000
				fields = fmt.Sprintf(`"svc":"svc-straddle","code":502,"ok":false,"rate":2.5,"mix":"s3"%s`, opt)
			case 4:
				// All-null svc, code, ok, rate.
				ts = baseUS + 180_000_000 + 1_000_000 + int64(i)*1_000
				fields = fmt.Sprintf(`"mix":"s4"%s`, opt)
			case 5:
				// Sparse svc (half present, half absent).
				ts = baseUS + 240_000_000 + 1_000_000 + int64(i)*1_000
				if i%2 == 0 {
					fields = fmt.Sprintf(`"svc":"svc-sparse","code":200,"ok":true,"rate":1.0,"mix":"s5"%s`, opt)
				} else {
					fields = fmt.Sprintf(`"mix":"s5"%s`, opt)
				}
			case 6:
				// Mixed kind in mix column (half int, half string).
				ts = baseUS + 300_000_000 + 1_000_000 + int64(i)*1_000
				if i%2 == 0 {
					fields = fmt.Sprintf(`"svc":"svc-mix","mix":42%s`, opt)
				} else {
					fields = fmt.Sprintf(`"svc":"svc-mix","mix":"42"%s`, opt)
				}
			case 7:
				// Same hourOfDay (5) at min and max, but 24h apart with hour 12 in between!
				switch {
				case i == 0:
					ts = day1Hour5US + 600_000_000 // day1 05:10
				case i == blockRows-1:
					ts = day1Hour5US + 86_400_000_000 + 1_200_000_000 // day2 05:20
				default:
					ts = day1Hour5US + 7*3_600_000_000 + int64(i)*1_000 // day1 12:00+
				}
				fields = fmt.Sprintf(`"svc":"svc-wrap","code":204,"ok":true,"rate":3.0,"mix":"s7"%s`, opt)
			case 8:
				// Negative timestamps inside one 1m bucket.
				ts = preEpochUS - 55_000_000 + int64(i)*1_000
				fields = fmt.Sprintf(`"svc":"svc-neg","code":-7,"ok":false,"rate":-0.0,"mix":"s8"%s`, opt)
			case 9:
				// Negative timestamps straddling a 1m boundary.
				ts = preEpochUS - 30_000_000 + int64(i)*15_000
				fields = fmt.Sprintf(`"svc":"svc-neg-straddle","code":-8,"ok":true,"rate":0.0,"mix":"s9"%s`, opt)
			}
			lines = fmt.Appendf(lines, `{"ts":%d,%s,"sev":%q,"Body":%q}`+"\n", ts, fields, sev, body)
		}
		if _, err := s.Append(lines); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	for blk := 0; blk < 10; blk++ {
		writeBlock(blk)
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(snap.Release)

	return snap
}

func TestBlockConstGroupCountParityAndStats(t *testing.T) {
	t.Parallel()
	snap := buildBlockConstTestSnap(t)

	const (
		oneMin  = int64(time.Minute)
		oneHour = int64(time.Hour)
		ninetyS = int64(90 * time.Second)
	)
	body := anyOf("Body")
	word := func(w string) *exec.Expr { return exec.Match(body, tokenfilter.Word(w).IgnoreCase()) }

	cases := []struct {
		name      string
		plan      exec.Node
		wantDir   bool // expect CountedByDirectory > 0
		wantNoDir bool // expect CountedByDirectory == 0
	}{
		{
			name:    "word by span 1m",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys:  []exec.Named{{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word by span 1h",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys:  []exec.Named{{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneHour))}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word by hour with 24h wraparound block",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys:  []exec.Named{{Name: "h", Expr: exec.HourOfDay(exec.Time())}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word by non-dividing span 90s",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys:  []exec.Named{{Name: "t", Expr: exec.Bin(exec.Time(), exec.Int(ninetyS))}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word by string column with null and sparse blocks",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys:  []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word by string and span 1m",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys: []exec.Named{
					{Name: "svc", Expr: anyOf("svc")},
					{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))},
				},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word by span 1m and string",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys: []exec.Named{
					{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))},
					{Name: "svc", Expr: anyOf("svc")},
				},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word by int bool float keys",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys: []exec.Named{
					{Name: "code", Expr: anyOf("code")},
					{Name: "ok", Expr: anyOf("ok")},
					{Name: "rate", Expr: anyOf("rate")},
				},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word by mixed-kind key",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys:  []exec.Named{{Name: "mix", Expr: anyOf("mix")}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "prefix by svc and 1m",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Match(body, tokenfilter.Prefix("erro").IgnoreCase())},
				Keys: []exec.Named{
					{Name: "svc", Expr: anyOf("svc")},
					{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))},
				},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "or words peeled on odd blocks and multi-word on even blocks",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Or(word("error"), word("timeout"))},
				Keys:  []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "not word by svc",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Not(word("error"))},
				Keys:  []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "word and not word by svc",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.And(word("error"), exec.Not(word("cache")))},
				Keys:  []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:      "phrase by span 1m",
			wantNoDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Match(body, tokenfilter.Phrase("failed to charge", 0).IgnoreCase())},
				Keys:  []exec.Named{{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:      "isnotnull presenceCount by svc and 1m",
			wantNoDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Not(exec.IsNull(anyOf("opt")))},
				Keys: []exec.Named{
					{Name: "svc", Expr: anyOf("svc")},
					{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))},
				},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:      "counted dict filter by svc and 1m",
			wantNoDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Eq(anyOf("sev"), exec.Str("ERROR"))},
				Keys: []exec.Named{
					{Name: "svc", Expr: anyOf("svc")},
					{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))},
				},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:    "distinct keys without agg functions (rows=-1)",
			wantDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys: []exec.Named{
					{Name: "svc", Expr: anyOf("svc")},
					{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))},
				},
			},
		},
		{
			name:      "absent word returns zero groups",
			wantNoDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("nonexistentwordxyz")},
				Keys:  []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:      "unfiltered count by span 90s",
			wantNoDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "t", Expr: exec.Bin(exec.Time(), exec.Int(ninetyS))}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name:      "unfiltered count by svc and code",
			wantNoDir: true,
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys: []exec.Named{
					{Name: "svc", Expr: anyOf("svc")},
					{Name: "code", Expr: anyOf("code")},
				},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			got, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			gotRows, wantRows := resultRows(got), resultRows(want)
			slices.Sort(gotRows)
			slices.Sort(wantRows)
			if !slices.Equal(gotRows, wantRows) {
				t.Fatalf("rows mismatch:\ngot:  %v\nwant: %v", gotRows, wantRows)
			}
			if tc.wantDir && got.Stats.CountedByDirectory == 0 {
				t.Fatalf("expected CountedByDirectory > 0, got %+v", got.Stats)
			}
			if tc.wantNoDir && got.Stats.CountedByDirectory != 0 {
				t.Fatalf("expected CountedByDirectory == 0, got %+v", got.Stats)
			}
		})
	}
}

func TestBlockConstGroupChartSeries(t *testing.T) {
	t.Parallel()
	snap := buildBlockConstTestSnap(t)
	castFn, err := irfunc.Cast(&ir.Cast{X: &ir.FieldRef{Name: "s", T: ir.Any}, To: ir.String})
	if err != nil {
		t.Fatal(err)
	}
	const oneMin = int64(time.Minute)
	word := exec.Match(anyOf("Body"), tokenfilter.Word("error").IgnoreCase())

	for _, seriesCol := range []string{"svc", "rate"} {
		for _, useNull := range []bool{false, true} {
			name := fmt.Sprintf("series=%s_useNull=%v", seriesCol, useNull)
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				plan := &exec.Sort{
					Input: &exec.Aggregate{
						Input: &exec.Scan{Filter: word},
						Keys: []exec.Named{
							{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))},
							{Name: seriesCol, Expr: anyOf(seriesCol)},
						},
						Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
						Chart: &exec.ChartSeries{
							SeriesKey: 1, ValueAgg: 0, Limit: 20,
							UseOther: true, UseNull: useNull,
							NullStr: "NULL", OtherStr: "OTHER",
							Format: castFn,
						},
					},
					By: []exec.Order{{Column: "_time", NullsFirst: true}, {Column: seriesCol, NullsFirst: true}},
				}
				want, err := exec.Run(context.Background(), snap, plan, exec.Options{ScanText: true})
				if err != nil {
					t.Fatal(err)
				}
				got, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
				if err != nil {
					t.Fatal(err)
				}
				if g, w := resultRows(got), resultRows(want); !slices.Equal(g, w) {
					t.Fatalf("chart mismatch:\ngot:  %v\nwant: %v", g, w)
				}
				if got.Stats.CountedByDirectory == 0 {
					t.Fatalf("expected CountedByDirectory > 0 for timechart, got %+v", got.Stats)
				}
			})
		}
	}
}

func TestBlockConstGroupReadAheadAndFilterUses(t *testing.T) {
	t.Parallel()
	snap := buildBlockConstTestSnap(t)

	// Verify Q28-style AND NOT keeps UseLists (does not split cold reads).
	q28Grouped := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.And(
			exec.Match(anyOf("Body"), tokenfilter.Word("error").IgnoreCase()),
			exec.Not(exec.Match(anyOf("Body"), tokenfilter.Word("cache").IgnoreCase())),
		)},
		Keys: []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
		Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
	}
	uses, err := exec.FilterUses(snap, q28Grouped)
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(uses, map[string]part.Use{"Body": part.UseLists}) {
		t.Fatalf("AND NOT grouped uses = %v, want map[Body:UseLists]", uses)
	}

	// Verify single-word grouped count reads far fewer bytes than ScanText.
	plan := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.Match(anyOf("Body"), tokenfilter.Word("error").IgnoreCase())},
		Keys: []exec.Named{
			{Name: "svc", Expr: anyOf("svc")},
			{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(int64(time.Minute)))},
		},
		Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
	}
	var ra atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, n int) { ra.Add(int64(n)) })
	}
	measure := func(scanText bool) (int64, exec.Stats) {
		for _, h := range snap.Parts() {
			h.Part.ForgetReadAhead()
		}
		ra.Store(0)
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: scanText})
		if err != nil {
			t.Fatal(err)
		}

		return ra.Load(), res.Stats
	}
	indexedBytes, st := measure(false)
	textBytes, _ := measure(true)
	if st.CountedByDirectory == 0 {
		t.Fatalf("expected CountedByDirectory > 0, got %+v", st)
	}
	// Compare against the same query with an extra sum(code), which disables
	// rowsOnly / directory counting and forces UseLists + _time read-ahead.
	listPlan := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.Match(anyOf("Body"), tokenfilter.Word("error").IgnoreCase())},
		Keys: []exec.Named{
			{Name: "svc", Expr: anyOf("svc")},
			{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(int64(time.Minute)))},
		},
		Aggs: []exec.Agg{
			{Name: "cnt", Func: exec.Count},
			{Name: "s", Func: exec.Sum, Arg: anyOf("code")},
		},
	}
	for _, h := range snap.Parts() {
		h.Part.ForgetReadAhead()
	}
	ra.Store(0)
	if _, err := exec.Run(context.Background(), snap, listPlan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
		t.Fatal(err)
	}
	listBytes := ra.Load()
	if indexedBytes >= textBytes || indexedBytes >= listBytes {
		t.Fatalf("expected directory-counted grouped read-ahead (%d B) < list-based (%d B) and ScanText (%d B)", indexedBytes, listBytes, textBytes)
	}
}

func TestEvalIntOpBinEdgeCases(t *testing.T) {
	t.Parallel()
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		TimeFields:    []string{"ts"},
		BlockRows:     64,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var lines []byte
	widths := []int64{10, 0, -5, 1, 8, 7}
	for i := 0; i < 120; i++ {
		val := int64(i*17 - 950)
		w := widths[i%len(widths)]
		if i%11 == 0 {
			lines = fmt.Appendf(lines, `{"ts":%d,"x":%d}`+"\n", 1_700_000_000_000_000+int64(i)*1_000, val)
		} else {
			lines = fmt.Appendf(lines, `{"ts":%d,"x":%d,"w":%d}`+"\n", 1_700_000_000_000_000+int64(i)*1_000, val, w)
		}
	}
	if _, err := s.Append(lines); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	xCol := exec.Col("x", vec.KindInt)
	wCol := exec.Col("w", vec.KindInt)
	plan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{
			{Name: "b1", Expr: exec.Bin(xCol, exec.Int(1))},
			{Name: "b8", Expr: exec.Bin(xCol, exec.Int(8))},
			{Name: "b10", Expr: exec.Bin(xCol, exec.Int(10))},
			{Name: "b0", Expr: exec.Bin(xCol, exec.Int(0))},
			{Name: "bneg", Expr: exec.Bin(xCol, exec.Int(-5))},
			{Name: "bdyn", Expr: exec.Bin(xCol, wCol)},
		},
	}
	got, err := exec.Run(context.Background(), snap, plan, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// Compare against non-ints path (KindAny column forces generic scalar/numeric path).
	xAny := anyOf("x")
	wAny := anyOf("w")
	refPlan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{
			{Name: "b1", Expr: exec.Bin(xAny, exec.Int(1))},
			{Name: "b8", Expr: exec.Bin(xAny, exec.Int(8))},
			{Name: "b10", Expr: exec.Bin(xAny, exec.Int(10))},
			{Name: "b0", Expr: exec.Bin(xAny, exec.Int(0))},
			{Name: "bneg", Expr: exec.Bin(xAny, exec.Int(-5))},
			{Name: "bdyn", Expr: exec.Bin(xAny, wAny)},
		},
	}
	want, err := exec.Run(context.Background(), snap, refPlan, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	g, w := resultRows(got), resultRows(want)
	slices.Sort(g)
	slices.Sort(w)
	if !slices.Equal(g, w) {
		t.Fatalf("OpBin evalInt mismatch:\ngot:  %v\nwant: %v", g[:min(10, len(g))], w[:min(10, len(w))])
	}
}
