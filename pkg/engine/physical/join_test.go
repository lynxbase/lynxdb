package physical

import (
	"context"
	"errors"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestCrossJoinResumesWithinRow(t *testing.T) {
	right := make([]map[string]event.Value, 513)
	for i := range right {
		right[i] = map[string]event.Value{"r": event.IntValue(int64(i))}
	}
	for _, limit := range []int64{0, 31} {
		budget := mem.NewBudget(1<<20, nil)
		ctx, cancel := context.WithCancel(mem.WithBudget(t.Context(), budget))
		left := []map[string]event.Value{{"l": event.IntValue(1)}, {"l": event.IntValue(2)}}
		j := &joinIterator{left: pipeline.NewRowScanIterator(left, 2), right: pipeline.NewRowScanIterator(right, 32), spec: &ir.Join{MaxMatches: limit}, batch: 17}
		if err := j.Init(ctx); err != nil {
			t.Fatal(err)
		}
		n := 0
		width := len(right)
		if limit > 0 {
			width = int(limit)
		}
		for {
			b, err := j.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if b == nil {
				break
			}
			if b.Len > 17 {
				t.Fatalf("oversized batch: %d", b.Len)
			}
			for i := 0; i < b.Len; i++ {
				if b.Value("l", i).AsInt() != int64(n/width+1) || b.Value("r", i).AsInt() != int64(n%width) {
					t.Fatalf("row %d: %v", n, b.Row(i))
				}
				n++
			}
			if n == 17 && limit == 0 {
				cancel()
				if _, err := j.Next(ctx); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
				break
			}
		}
		cancel()
		if limit > 0 && n != 2*width {
			t.Fatalf("rows: %d", n)
		}
		j.Close()
		if budget.Used() != 0 {
			t.Fatalf("held %d", budget.Used())
		}
	}
}
