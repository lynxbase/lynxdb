package exec_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func BenchmarkBM25Top10(b *testing.B) {
	docs := make([][]byte, 16*8192)
	for i := range docs {
		text := "debug completed request"
		if i%8 == 0 {
			text = "timeout connecting to server"
		}
		if i%13 == 0 {
			text = "retry payment failed"
		}
		if i < 128 {
			text = strings.Repeat("payment timeout failed retry ", 4)
		}
		docs[i] = fmt.Appendf(nil, `{"id":%d,"body":"%s request%d"}`, i, text, i)
	}
	snap := buildTable(b, docs, "", layout{blockRows: 8192, parts: 2}).Snapshot()
	defer snap.Release()
	for _, n := range []int{1, 2, 4} {
		plan := ranking(b, wordsScore([]string{"payment", "timeout", "failed", "retry"}[:n]...), 10, true)
		for _, scan := range []bool{false, true} {
			b.Run(fmt.Sprintf("terms=%d/scan=%t", n, scan), func(b *testing.B) {
				var res *exec.Result
				var err error
				for b.Loop() {
					res, err = exec.Run(b.Context(), snap, plan, exec.Options{Workers: 1, ScanText: scan})
					if err != nil || res.Rows != 10 {
						b.Fatalf("result %v err %v", res, err)
					}
				}
				b.ReportMetric(float64(res.Stats.BM25SkippedBlocks), "skipped/op")
				b.ReportMetric(float64(res.Stats.WordsByList), "lists/op")
			})
		}
	}
}
