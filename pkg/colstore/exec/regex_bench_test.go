package exec_test

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	clickBenchBlocks = 16
	clickBenchRows   = clickBenchBlocks * 16384 // 262,144 rows
)

const (
	clickBenchQ28PPL = `source=hits | where URL != ''` +
		` | eval t = regexp_replace(URL, '[\x00-\x7F]+', ''),` +
		` n = length(URL) + length(t) + length(regexp_replace(t, '[\x{80}-\x{7FF}]+', '')) + length(regexp_replace(t, '[\x{80}-\x{FFFF}]+', ''))` +
		` | stats avg(n) as l, count() as c by CounterID` +
		` | where c > 100000 | sort - l | head 25 | fields CounterID, l, c`

	clickBenchQ29PPL = `source=hits | where Referer != ''` +
		` | eval k = regexp_replace(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '$1'),` +
		` t = regexp_replace(Referer, '[\x00-\x7F]+', ''),` +
		` n = length(Referer) + length(t) + length(regexp_replace(t, '[\x{80}-\x{7FF}]+', '')) + length(regexp_replace(t, '[\x{80}-\x{FFFF}]+', ''))` +
		` | stats avg(n) as l, count() as c, min(Referer) by k` +
		` | where c > 100000 | sort - l | head 25 | fields k, l, c, ` + "`min(Referer)`"
)

func buildBenchHitsTable(b *testing.B, rows int, gen func(i int) []byte, wantCol string, wantLayout vec.Layout) *colstore.Table {
	b.Helper()
	docs := make([][]byte, rows)
	for i := range docs {
		docs[i] = gen(i)
	}
	tbl := buildTable(b, docs, "ts", layout{name: "hits", blockRows: 16384, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	p := snap.Parts()[0].Part
	pid, ok := p.PathID(wantCol)
	if !ok {
		b.Fatalf("column %q missing from bench table", wantCol)
	}
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatalf("open block 0: %v", err)
	}
	ref, ok := blk.Column(pid, vec.KindString)
	if !ok {
		b.Fatalf("string column %q missing from block 0", wantCol)
	}
	var col vec.Column
	if err := blk.Decode(ref, &col); err != nil {
		b.Fatalf("decode %q: %v", wantCol, err)
	}
	if col.Layout != wantLayout {
		b.Fatalf("column %q layout = %v, want %v (dictLen=%d)", wantCol, col.Layout, wantLayout, col.DictLen())
	}

	return tbl
}

func runPPLBenchWorkers(b *testing.B, tbl *colstore.Table, ppl string, workers, rows int) {
	b.Helper()
	plan, err := pplPlan(ppl, time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC))
	if err != nil {
		b.Fatalf("plan %q: %v", ppl, err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()
	opts := exec.Options{Workers: workers}
	warm, err := exec.Run(context.Background(), snap, plan, opts)
	if err != nil {
		b.Fatalf("warm %q: %v", ppl, err)
	}
	if warm.Rows == 0 {
		b.Fatalf("warm %q produced 0 rows", ppl)
	}
	var held int64
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := exec.Run(context.Background(), snap, plan, opts)
		if err != nil {
			b.Fatal(err)
		}
		held = res.Stats.HeldBytes
	}
	elapsed := b.Elapsed()
	b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N*rows), "ns/row")
	b.ReportMetric(float64(held), "held-B")
}

func q28CounterID(i int) int {
	if i%5 < 2 {
		return 1001
	}
	if i%5 < 4 {
		return 1002
	}

	return 2000 + (i % 64)
}

func BenchmarkRegexClickBenchQ28(b *testing.B) {
	flatASCII := buildBenchHitsTable(b, clickBenchRows, func(i int) []byte {
		return fmt.Appendf(nil,
			`{"ts":%d,"CounterID":%d,"URL":"http://news.example%02d.com/2026/02/article-slug-columnar-engine/item-%07d?ref=home&p=%d"}`,
			i+1, q28CounterID(i), i%37, i, i%97)
	}, "URL", vec.Flat)

	flatMixed := buildBenchHitsTable(b, clickBenchRows, func(i int) []byte {
		if i%10 == 0 {
			return fmt.Appendf(nil,
				`{"ts":%d,"CounterID":%d,"URL":"http://news.yandex.ru/yandsearch?text=новости+дня+россии&id=%07d&p=%d"}`,
				i+1, q28CounterID(i), i, i%97)
		}

		return fmt.Appendf(nil,
			`{"ts":%d,"CounterID":%d,"URL":"http://news.example%02d.com/2026/02/article-slug-columnar-engine/item-%07d?ref=home&p=%d"}`,
			i+1, q28CounterID(i), i%37, i, i%97)
	}, "URL", vec.Flat)

	flatMixedHighCard := buildBenchHitsTable(b, clickBenchRows, func(i int) []byte {
		if i%10 == 0 {
			// Distinct Cyrillic tokens per row (~1,638 distinct non-ASCII values per 16k block).
			r0 := rune(0x0430 + (i/10)%32)
			r1 := rune(0x0430 + (i/320)%32)
			r2 := rune(0x0430 + (i/10240)%32)

			return fmt.Appendf(nil,
				`{"ts":%d,"CounterID":%d,"URL":"http://news.yandex.ru/yandsearch?text=новости+%c%c%c+дня+россии&id=%07d&p=%d"}`,
				i+1, q28CounterID(i), r0, r1, r2, i, i%97)
		}

		return fmt.Appendf(nil,
			`{"ts":%d,"CounterID":%d,"URL":"http://news.example%02d.com/2026/02/article-slug-columnar-engine/item-%07d?ref=home&p=%d"}`,
			i+1, q28CounterID(i), i%37, i, i%97)
	}, "URL", vec.Flat)

	dictMixed := buildBenchHitsTable(b, clickBenchRows, func(i int) []byte {
		id := (i/4)%3900 + (i % 100)
		if id%10 == 0 {
			return fmt.Appendf(nil,
				`{"ts":%d,"CounterID":%d,"URL":"http://news.yandex.ru/yandsearch?text=новости+дня+россии&id=%04d&p=%d"}`,
				i+1, q28CounterID(i), id, id%97)
		}

		return fmt.Appendf(nil,
			`{"ts":%d,"CounterID":%d,"URL":"http://news.example%02d.com/2026/02/article-slug-columnar-engine/item-%04d?ref=home&p=%d"}`,
			i+1, q28CounterID(i), id%37, id, id%97)
	}, "URL", vec.Dict)

	procs := runtime.GOMAXPROCS(0)
	tables := []struct {
		name string
		tbl  *colstore.Table
	}{
		{"Flat/ASCII100", flatASCII},
		{"Flat/Mixed90_10", flatMixed},
		{"Flat/Mixed90_10HighCard", flatMixedHighCard},
		{"Dict/Mixed4k", dictMixed},
	}
	for _, tc := range tables {
		b.Run(tc.name+"/W1", func(b *testing.B) {
			runPPLBenchWorkers(b, tc.tbl, clickBenchQ28PPL, 1, clickBenchRows)
		})
		b.Run(tc.name+"/WMax", func(b *testing.B) {
			runPPLBenchWorkers(b, tc.tbl, clickBenchQ28PPL, procs, clickBenchRows)
		})
	}
}

func q29Referer(i int, unique bool) string {
	id := i
	if !unique {
		id = i % 4000
	}
	switch id % 20 {
	case 0:
		return ""
	case 1:
		return fmt.Sprintf("android-app://com.mobile.browser/open/%07d?src=feed", id)
	case 2:
		return fmt.Sprintf("https://news.yandex.ru/yandsearch?text=новости+дня+россии&id=%07d", id)
	case 3, 4, 5, 6, 7, 8, 9, 10:
		return fmt.Sprintf("http://www.yandex.ru/search/result-%07d/page?lr=213&clid=9582", id)
	case 11, 12, 13, 14:
		return fmt.Sprintf("https://www.google.com/url?sa=t&rct=j&q=&esrc=s&item=%07d", id)
	default:
		return fmt.Sprintf("https://site%02d.example.org/blog/2026/post-%07d/comments", id%40, id)
	}
}

func BenchmarkRegexClickBenchQ29(b *testing.B) {
	flatMixed := buildBenchHitsTable(b, clickBenchRows, func(i int) []byte {
		return fmt.Appendf(nil, `{"ts":%d,"Referer":%q}`, i+1, q29Referer(i, true))
	}, "Referer", vec.Flat)

	dictMixed := buildBenchHitsTable(b, clickBenchRows, func(i int) []byte {
		return fmt.Appendf(nil, `{"ts":%d,"Referer":%q}`, i+1, q29Referer(i, false))
	}, "Referer", vec.Dict)

	procs := runtime.GOMAXPROCS(0)
	tables := []struct {
		name string
		tbl  *colstore.Table
	}{
		{"Flat/Mixed", flatMixed},
		{"Dict/Mixed4k", dictMixed},
	}
	for _, tc := range tables {
		b.Run(tc.name+"/W1", func(b *testing.B) {
			runPPLBenchWorkers(b, tc.tbl, clickBenchQ29PPL, 1, clickBenchRows)
		})
		b.Run(tc.name+"/WMax", func(b *testing.B) {
			runPPLBenchWorkers(b, tc.tbl, clickBenchQ29PPL, procs, clickBenchRows)
		})
	}
}

func BenchmarkRegexFunctions(b *testing.B) {
	const rows = 65536
	logsArrival, _ := benchLogsTables(b, rows)
	procs := runtime.GOMAXPROCS(0)

	cases := []struct {
		name string
		ppl  string
	}{
		{
			name: "Flat/LiteralReplace",
			ppl:  `source=logs | eval r = replace(trace_id, 'trace', 'tr') | stats count() as c by r | head 10`,
		},
		{
			name: "Flat/CaptureReplace",
			ppl:  `source=logs | eval r = regexp_replace(trace_id, '([a-z]+)-([0-9a-f]{2})[0-9a-f]+', '$1-$2') | stats count() as c by r`,
		},
		{
			name: "Flat/ReplaceFirst",
			ppl:  `source=logs | rex field=trace_id mode=sed "s/([a-z]+)-([0-9a-f]{2})/\\1:\\2/" | stats count() as c by trace_id | head 10`,
		},
		{
			name: "Dict/GeneralReplace",
			ppl:  `source=logs | eval r = regexp_replace(msg, 'timeout after (\d+)ms waiting', 'to=$1') | stats count() as c by r`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/W1", func(b *testing.B) {
			runPPLBenchWorkers(b, logsArrival, tc.ppl, 1, rows)
		})
		b.Run(tc.name+"/WMax", func(b *testing.B) {
			runPPLBenchWorkers(b, logsArrival, tc.ppl, procs, rows)
		})
	}

	// IR-level regexp_extract benchmark (lowers via irplan).
	reExtractExpr, err := irplan.Expr(&ir.Call{
		Func: ir.MustFunc("regexp_extract"),
		Args: []ir.Expr{
			&ir.FieldRef{Name: "trace_id", T: ir.String},
			ir.StringLit(`[a-z]+-([0-9a-f]{2})`),
			ir.IntLit(1),
		},
		T: ir.String,
	}, irplan.Options{Now: time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)})
	if err != nil {
		b.Fatal(err)
	}
	reExtractPlan := &exec.Aggregate{
		Input: &exec.Scan{},
		Keys:  []exec.Named{{Name: "hi", Expr: reExtractExpr}},
		Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
	}
	for _, w := range []struct {
		name    string
		workers int
	}{{"W1", 1}, {"WMax", procs}} {
		b.Run("Flat/RegexpExtract/"+w.name, func(b *testing.B) {
			snap := logsArrival.Snapshot()
			defer snap.Release()
			opts := exec.Options{Workers: w.workers}
			warm, err := exec.Run(context.Background(), snap, reExtractPlan, opts)
			if err != nil {
				b.Fatal(err)
			}
			if warm.Rows == 0 {
				b.Fatal("0 rows")
			}
			var held int64
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				res, err := exec.Run(context.Background(), snap, reExtractPlan, opts)
				if err != nil {
					b.Fatal(err)
				}
				held = res.Stats.HeldBytes
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			b.ReportMetric(float64(held), "held-B")
		})
	}
}
