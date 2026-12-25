package exec_test

import (
	"bytes"
	"context"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func BenchmarkAggSettledFilterReadAhead(b *testing.B) {
	r := rand.New(rand.NewSource(31))
	const totalRows = 32768
	const blockRows = 4096
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for i := range totalRows {
		if err := batch.AddJSON(diffDoc(r, i, totalRows), 0); err != nil {
			b.Fatal(err)
		}
		if batch.Rows == blockRows {
			if err := pw.WriteBatch(batch); err != nil {
				b.Fatal(err)
			}
			batch.Reset()
		}
	}
	if batch.Rows > 0 {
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
	tbl := colstore.NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	queries := []struct {
		name string
		ppl  string
	}{
		{"word_and_settled_n_avg_n", `source=x | where match(msg, 'error') AND n >= 0 | stats avg(n)`},
		{"word_only_avg_n", `source=x | where match(msg, 'error') | stats avg(n)`},
		{"settled_n_avg_n_sum_code_by_kind", `source=x | where n >= 0 | stats avg(n), sum(code) by kind`},
		{"settled_n_count_n", `source=x | where n >= 0 | stats count(n)`},
		{"unsettled_n_avg_n_sum_code", `source=x | where n >= 25 | stats avg(n), sum(code)`},
	}

	ctx := context.Background()
	for _, qc := range queries {
		plan, err := pplPlan(qc.ppl, time.Time{})
		if err != nil {
			b.Fatal(err)
		}
		b.Run(qc.name+"/warm", func(b *testing.B) {
			p.SetReadAhead(nil)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(qc.name+"/cold_advise", func(b *testing.B) {
			var asks, askBytes atomic.Int64
			p.SetReadAhead(func(_, n int) {
				asks.Add(1)
				askBytes.Add(int64(n))
			})
			defer p.SetReadAhead(nil)
			b.ReportAllocs()
			b.ResetTimer()
			var iters int64
			for b.Loop() {
				p.ForgetReadAhead()
				if _, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
				iters++
			}
			if iters > 0 {
				b.ReportMetric(float64(asks.Load())/float64(iters), "advise_calls/op")
				b.ReportMetric(float64(askBytes.Load())/float64(iters), "advise_B/op")
			}
		})
	}
}
