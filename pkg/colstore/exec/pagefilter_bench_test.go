package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func rareWordDocs(blocks int) [][]byte {
	const rowsPerBlock = 16384
	rng := rand.New(rand.NewSource(99))
	common := strings.Fields(
		"the be to of and a in that have i it for not on with he as you do at this but his by from they we say her she or an will my one all would there their what so up out if about who get which go me when make can like time no just him know take people into year your good some could them see other than then now look only come its over think also back after use two how our work first well way even new want because any these give day most us love today morning night music news world",
	)
	vocab := make([]string, 12000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("tok%05d", i)
	}
	docs := make([][]byte, 0, blocks*rowsPerBlock)
	baseTime := int64(1700000000) * 1e9
	for blk := range blocks {
		for r := range rowsPerBlock {
			var txt strings.Builder
			if r%3 == 0 {
				txt.WriteString("love ")
			}
			for k := range 10 {
				if k > 0 {
					txt.WriteByte(' ')
				}
				txt.WriteString(common[rng.Intn(len(common))])
			}
			for range 4 {
				txt.WriteByte(' ')
				u := rng.Float64()
				idx := int(u * u * u * u * float64(len(vocab)))
				txt.WriteString(vocab[idx])
			}
			if blk%2 == 0 && (r == 1800 || r == 1803) {
				txt.WriteString(" earthquake")
			}
			if blk%2 == 1 && r == 11200 {
				txt.WriteString(" hurricane")
			}
			if blk%3 == 0 && r == 14500 {
				txt.WriteString(" volcano")
			}
			docs = append(docs, []byte(fmt.Sprintf(
				`{"ts":%d,"service":"bsky","lang":"en","did":"did:plc:%08x","kind":"commit","collection":"app.bsky.feed.post","commit":{"record":{"text":%q}},"tags":["social","post%d"]}`,
				baseTime+int64(blk*rowsPerBlock+r)*1000,
				rng.Uint32(),
				txt.String(),
				r%50,
			)))
		}
	}

	return docs
}

func BenchmarkPageFilterQueries(b *testing.B) {
	const blocks = 8
	const blockRows = 16384
	docs := rareWordDocs(blocks)
	tbl := buildTable(b, docs, "ts", layout{name: "bench", blockRows: blockRows, parts: 1, shared: true})
	snap := tbl.Snapshot()
	defer snap.Release()

	var totalDisk int64
	for _, h := range snap.Parts() {
		totalDisk += int64(h.Part.Size())
	}
	b.Logf("store: %d parts, %.2f MiB on disk", len(snap.Parts()), float64(totalDisk)/(1<<20))

	textCol := exec.Col("commit.record.text", exec.KindAny)
	queries := []struct {
		name   string
		filter *exec.Expr
	}{
		{
			name:   "rare_field_earthquake",
			filter: exec.Match(textCol, tokenfilter.Word("earthquake").IgnoreCase()),
		},
		{
			name:   "rare_field_hurricane",
			filter: exec.Match(textCol, tokenfilter.Word("hurricane").IgnoreCase()),
		},
		{
			name: "rare_or_two_words",
			filter: exec.Or(
				exec.Match(textCol, tokenfilter.Word("earthquake").IgnoreCase()),
				exec.Match(textCol, tokenfilter.Word("hurricane").IgnoreCase()),
			),
		},
		{
			name:   "free_text_earthquake",
			filter: exec.MatchAny(tokenfilter.Word("earthquake").IgnoreCase()),
		},
		{
			name:   "control_listed_love",
			filter: exec.Match(textCol, tokenfilter.Word("love").IgnoreCase()),
		},
	}

	for _, q := range queries {
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: q.filter},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		for _, mode := range []struct {
			name     string
			scanText bool
		}{
			{"pagefilter", false},
			{"scanText", true},
		} {
			b.Run(q.name+"/"+mode.name, func(b *testing.B) {
				opts := exec.Options{Workers: 1, Forgetful: true, ScanText: mode.scanText}
				res0, err := exec.Run(context.Background(), snap, plan, opts)
				if err != nil {
					b.Fatal(err)
				}
				var askBytes atomic.Int64
				for _, h := range snap.Parts() {
					h.Part.SetReadAhead(func(_, n int) { askBytes.Add(int64(n)) })
				}
				for _, h := range snap.Parts() {
					h.Part.ForgetReadAhead()
				}
				askBytes.Store(0)
				resCold, err := exec.Run(context.Background(), snap, plan, opts)
				if err != nil {
					b.Fatal(err)
				}
				coldAdvised := askBytes.Load()
				for _, h := range snap.Parts() {
					h.Part.SetReadAhead(nil)
				}
				b.ResetTimer()
				var last exec.Stats
				for range b.N {
					res, err := exec.Run(context.Background(), snap, plan, opts)
					if err != nil {
						b.Fatal(err)
					}
					if res.Rows != res0.Rows {
						b.Fatalf("row mismatch: %d vs %d", res.Rows, res0.Rows)
					}
					last = res.Stats
				}
				b.ReportMetric(float64(last.HeldBytes), "held_B")
				b.ReportMetric(float64(coldAdvised), "cold_adv_B")
				b.ReportMetric(float64(resCold.Stats.TextPagesRead), "pg_read")
				b.ReportMetric(float64(resCold.Stats.TextPagesSkipped), "pg_skip")
			})
		}
	}
}
