package physical

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

type benchJoinIter struct {
	batches []*pipeline.Batch
	idx     int
}

func (s *benchJoinIter) Init(context.Context) error { s.idx = 0; return nil }
func (s *benchJoinIter) Next(context.Context) (*pipeline.Batch, error) {
	if s.idx >= len(s.batches) {
		return nil, nil
	}
	b := s.batches[s.idx]
	s.idx++
	return b, nil
}
func (s *benchJoinIter) Close() error { return nil }

func makeBenchJoinSide(prefix string, total, keySpace, padLen int, seed uint64) []*pipeline.Batch {
	rng := rand.New(rand.NewPCG(seed, 107))
	pad := strings.Repeat("x", padLen)
	const bs = 1024
	var out []*pipeline.Batch
	for base := 0; base < total; base += bs {
		n := min(bs, total-base)
		b := pipeline.NewBatch(n)
		idCol := make([]event.Value, n)
		valCol := make([]event.Value, n)
		padCol := make([]event.Value, n)
		kCol := make([]event.Value, n)
		for i := range n {
			id := base + i
			idCol[i] = event.IntValue(int64(id))
			valCol[i] = event.IntValue(int64(id % 7))
			padCol[i] = event.StringValue(fmt.Sprintf("%s-%05d-%s", prefix, id, pad))
			kCol[i] = event.StringValue(fmt.Sprintf("key-%05d", rng.IntN(keySpace)))
		}
		b.Columns[prefix+"_id"] = idCol
		b.Columns[prefix+"_val"] = valCol
		b.Columns[prefix+"_pad"] = padCol
		b.Columns["k"] = kCol
		b.Len = n
		out = append(out, b)
	}
	return out
}

func BenchmarkHashJoinInMem50Kx10K(b *testing.B) {
	leftBatches := makeBenchJoinSide("l", 50_000, 10_000, 32, 101)
	rightBatches := makeBenchJoinSide("r", 10_000, 10_000, 32, 202)
	lk, err := pipeline.NewExpr(&ir.FieldRef{Name: "k", T: ir.String}, time.Time{})
	if err != nil {
		b.Fatal(err)
	}
	rk, err := pipeline.NewExpr(&ir.FieldRef{Name: "k", T: ir.String}, time.Time{})
	if err != nil {
		b.Fatal(err)
	}
	spec := &ir.Join{Kind: ir.JoinInner}

	b.ReportAllocs()
	for b.Loop() {
		j := &joinIterator{
			left:      &benchJoinIter{batches: leftBatches},
			right:     &benchJoinIter{batches: rightBatches},
			spec:      spec,
			leftKeys:  []*pipeline.Expr{lk},
			rightKeys: []*pipeline.Expr{rk},
			batch:     1024,
		}
		if err := j.Init(context.Background()); err != nil {
			b.Fatal(err)
		}
		for {
			out, err := j.Next(context.Background())
			if err != nil {
				b.Fatal(err)
			}
			if out == nil {
				break
			}
		}
		if err := j.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
