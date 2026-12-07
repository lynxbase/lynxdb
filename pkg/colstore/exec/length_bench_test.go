package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildBenchLengthTable(b *testing.B, rows int, gen func(i int) []byte) *colstore.Table {
	b.Helper()
	docs := make([][]byte, rows)
	for i := range docs {
		docs[i] = gen(i)
	}

	return buildTable(b, docs, "ts", layout{name: "bench", blockRows: 16384, parts: 1})
}

func BenchmarkLength(b *testing.B) {
	const rows = 65536
	logsArrival, _ := benchLogsTables(b, rows)

	utf8FlatTbl := buildBenchLengthTable(b, rows, func(i int) []byte {
		if i%3 == 0 {
			return fmt.Appendf(nil, `{"ts":%d,"kind":"post","text":"Bluesky post #%d about columnar engines 🚀✨ 日本語テスト %06d"}`, i+1, i, i%997)
		}

		return fmt.Appendf(nil, `{"ts":%d,"kind":"like","text":"Short ASCII payload #%d id=%08x"}`, i+1, i, i*2654435761)
	})

	uniformDictTbl := buildBenchLengthTable(b, rows, func(i int) []byte {
		return fmt.Appendf(nil, `{"ts":%d,"code":"id-%05d"}`, i+1, i%64)
	})

	cases := []struct {
		name string
		tbl  *colstore.Table
		ppl  string
	}{
		{
			name: "Dict/ASCII/AvgMax",
			tbl:  logsArrival,
			ppl:  `source=logs | stats avg(length(msg)) as avg_len, max(length(msg)) as max_len`,
		},
		{
			name: "Dict/Uniform/AvgMax",
			tbl:  uniformDictTbl,
			ppl:  `source=logs | stats avg(length(code)) as avg_len, max(length(code)) as max_len`,
		},
		{
			name: "Flat/ASCII/AvgMax",
			tbl:  logsArrival,
			ppl:  `source=logs | stats avg(length(trace_id)) as avg_len, max(length(trace_id)) as max_len`,
		},
		{
			name: "Flat/UTF8/AvgMax",
			tbl:  utf8FlatTbl,
			ppl:  `source=logs | stats avg(length(text)) as avg_len, max(length(text)) as max_len`,
		},
		{
			name: "Flat/UTF8/WhereAvgMax",
			tbl:  utf8FlatTbl,
			ppl:  `source=logs | where kind = 'post' | stats avg(length(text)) as avg_len, max(length(text)) as max_len`,
		},
		{
			name: "Flat/ASCII/WhereLengthStats",
			tbl:  logsArrival,
			ppl:  `source=logs | where length(trace_id) > 10 | stats avg(length(trace_id)) as avg_len, max(length(trace_id)) as max_len`,
		},
		{
			name: "Dict/OpFunc/CRC32AvgMax",
			tbl:  logsArrival,
			ppl:  `source=logs | stats avg(crc32(msg)) as avg_c, max(crc32(msg)) as max_c`,
		},
		{
			name: "Dict/OpFunc/ASCIIAvgMax",
			tbl:  logsArrival,
			ppl:  `source=logs | stats avg(ascii(msg)) as avg_a, max(ascii(msg)) as max_a`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			runPPLBenchWithHeld(b, tc.tbl, tc.ppl)
		})
	}
}

func buildQ28BenchTable(b *testing.B, blocks, blockRows int, dict bool) (*colstore.Table, *part.Part) {
	b.Helper()

	var dictURLs [][]byte
	if dict {
		dictURLs = make([][]byte, 4000)
		for i := range dictURLs {
			h1 := uint64(i+1) * 0x9e3779b97f4a7c15
			h2 := uint64(i+1) * 0xbf58476d1ce4e5b9
			switch {
			case i == 0:
				dictURLs[i] = nil
			case i%7 == 0:
				dictURLs[i] = fmt.Appendf(nil, "https://news-%03d.example.org/日本語/%08x/%08x?ref=%08x&t=%s",
					i%500, h1>>32, h2>>32, h1&0xffffffff, strings.Repeat("a", 8+i%25))
			case i%11 == 0:
				dictURLs[i] = fmt.Appendf(nil, "https://social-%03d.example.net/🚀/%08x/%08x?s=%s",
					i%500, h1>>32, h2>>32, strings.Repeat("b", 14+i%24))
			default:
				dictURLs[i] = fmt.Appendf(nil, "https://shop-%03d.example.com/c/%08x/item/%08x?utm=%08x&p=%s",
					i%500, h1>>32, h2>>32, h2&0xffffffff, strings.Repeat("c", 8+i%26))
			}
		}
	}

	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	batch := shred.NewBatch(shred.Options{})
	times := make([]int64, blockRows)
	var urlBuf []byte

	for blk := 0; blk < blocks; blk++ {
		batch.Reset()
		fCID := batch.FieldOf([]byte("CounterID"))
		fURL := batch.FieldOf([]byte("URL"))
		base := blk * blockRows
		for r := 0; r < blockRows; r++ {
			g := base + r
			times[r] = 1_700_000_000_000_000 + int64(g)*1000
			batch.NextRow()
			var cid int64
			if g%2 == 0 {
				cid = 1000 + int64((g/2)%100)
			} else {
				cid = 2000 + int64((g/2)%600)
			}
			batch.PutInt(fCID, r, cid)

			if dict {
				var dIdx int
				switch {
				case r%20 == 0:
					dIdx = 0
				case r < 512 && r%2 == 0:
					dIdx = 1 + (r/2)%32
				default:
					dIdx = 1 + ((r*17 + blk*131) % (len(dictURLs) - 1))
				}
				batch.PutString(fURL, r, dictURLs[dIdx])
			} else {
				urlBuf = urlBuf[:0]
				switch {
				case g%20 == 0:
					// empty string
				case g%7 == 0:
					urlBuf = fmt.Appendf(urlBuf, "https://news.example.org/日本語/post/%07d?q=%s&id=%08x",
						g, strings.Repeat("k", 10+g%24), uint32(g*2654435761))
				case g%11 == 0:
					urlBuf = fmt.Appendf(urlBuf, "https://social.example.net/🚀/item/%07d?s=%s&k=%08x",
						g, strings.Repeat("m", 12+g%22), uint32(g*2246822519))
				default:
					urlBuf = fmt.Appendf(urlBuf, "https://shop.example.com/p/%07d/view?session=%08x&ref=%s",
						g, uint32(g*2246822519), strings.Repeat("p", 10+g%28))
				}
				batch.PutString(fURL, r, urlBuf)
			}
		}
		batch.AppendRows(times, blockRows)
		if err := pw.WriteBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := pw.Close(); err != nil {
		b.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		b.Fatal(err)
	}

	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}
	urlID, ok := p.PathID("URL")
	if !ok {
		b.Fatal("missing URL path")
	}
	ref, ok := blk.Column(urlID, vec.KindString)
	if !ok {
		b.Fatal("missing URL column")
	}
	if !ref.Paged() || ref.Dict() != dict {
		b.Fatalf("URL column paged=%v dict=%v, want paged=true dict=%v", ref.Paged(), ref.Dict(), dict)
	}

	tbl := colstore.NewTable()
	b.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		b.Fatal(err)
	}

	return tbl, p
}

func BenchmarkClickBenchQ28(b *testing.B) {
	const (
		blocks    = 16
		blockRows = 16384
		totalRows = blocks * blockRows
	)
	now := time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)

	flatTbl, flatPart := buildQ28BenchTable(b, blocks, blockRows, false)
	dictTbl, dictPart := buildQ28BenchTable(b, blocks, blockRows, true)

	queries := []struct {
		name string
		ppl  string
	}{
		{
			name: "Regex3",
			ppl:  `source=hits | where URL != '' | eval b = length(regexp_replace(regexp_replace(regexp_replace(URL, '[\x{0080}-\x{07FF}]', 'xx'), '[\x{0800}-\x{FFFF}]', 'xxx'), '[\x{10000}-\x{10FFFF}]', 'xxxx')) | stats avg(b) as l, count() as c by CounterID | where c > 250 | sort - l | head 25 | fields CounterID, l, c`,
		},
		{
			name: "RuneLength",
			ppl:  `source=hits | where URL != '' | stats avg(length(URL)) as l, count() as c by CounterID | where c > 250 | sort - l | head 25 | fields CounterID, l, c`,
		},
		{
			name: "OctetLength",
			ppl:  `source=hits | where URL != '' | stats avg(octet_length(URL)) as l, count() as c by CounterID | where c > 250 | sort - l | head 25 | fields CounterID, l, c`,
		},
	}

	plans := make([]exec.Node, len(queries))
	for i, q := range queries {
		plan, err := pplPlan(q.ppl, now)
		if err != nil {
			b.Fatalf("plan %s: %v", q.name, err)
		}
		plans[i] = plan
	}

	tables := []struct {
		name string
		tbl  *colstore.Table
		p    *part.Part
	}{
		{"Flat", flatTbl, flatPart},
		{"Dict", dictTbl, dictPart},
	}

	workerCounts := []struct {
		name string
		n    int
	}{
		{"W1", 1},
		{fmt.Sprintf("W%d", runtime.GOMAXPROCS(0)), runtime.GOMAXPROCS(0)},
	}

	for _, tc := range tables {
		snap := tc.tbl.Snapshot()
		defer snap.Release()

		// Sanity-check that OctetLength matches the 3-regex emulation exactly.
		resRegex, err := exec.Run(context.Background(), snap, plans[0], exec.Options{Workers: 1})
		if err != nil {
			b.Fatalf("%s Regex3 sanity: %v", tc.name, err)
		}
		resOctet, err := exec.Run(context.Background(), snap, plans[2], exec.Options{Workers: 1})
		if err != nil {
			b.Fatalf("%s OctetLength sanity: %v", tc.name, err)
		}
		if resRegex.Rows != resOctet.Rows || resOctet.Rows == 0 {
			b.Fatalf("%s sanity rows mismatch: regex=%d octet=%d", tc.name, resRegex.Rows, resOctet.Rows)
		}
		for r := 0; r < resOctet.Rows; r++ {
			if resRegex.Value(r, 0).Int != resOctet.Value(r, 0).Int ||
				resRegex.Value(r, 2).Int != resOctet.Value(r, 2).Int ||
				math.Abs(resRegex.Value(r, 1).Float-resOctet.Value(r, 1).Float) > 1e-9 {
				b.Fatalf("%s sanity row %d mismatch: regex=(%v,%v,%v) octet=(%v,%v,%v)",
					tc.name, r,
					resRegex.Value(r, 0), resRegex.Value(r, 1), resRegex.Value(r, 2),
					resOctet.Value(r, 0), resOctet.Value(r, 1), resOctet.Value(r, 2))
			}
		}

		for qi, q := range queries {
			plan := plans[qi]

			// Measure read-ahead bytes per block on a cold-advised single-worker pass.
			var aheadBytes int64
			tc.p.SetReadAhead(func(_, n int) { aheadBytes += int64(n) })
			tc.p.ForgetReadAhead()
			if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1}); err != nil {
				b.Fatalf("%s/%s ahead pass: %v", tc.name, q.name, err)
			}
			tc.p.SetReadAhead(nil)

			for _, wc := range workerCounts {
				b.Run(tc.name+"/"+wc.name+"/"+q.name, func(b *testing.B) {
					opts := exec.Options{Workers: wc.n}
					if _, err := exec.Run(context.Background(), snap, plan, opts); err != nil {
						b.Fatal(err)
					}
					var held int64
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						res, err := exec.Run(context.Background(), snap, plan, opts)
						if err != nil {
							b.Fatal(err)
						}
						held = res.Stats.HeldBytes
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*totalRows), "ns/row")
					b.ReportMetric(float64(held), "held-B")
					b.ReportMetric(float64(aheadBytes)/float64(blocks), "ahead-B/block")
				})
			}
		}
	}
}
