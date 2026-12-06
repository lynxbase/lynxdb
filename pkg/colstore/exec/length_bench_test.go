package exec_test

import (
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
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
