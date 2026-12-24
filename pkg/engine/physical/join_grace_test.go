package physical

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
)

type sliceIter struct {
	batches []*pipeline.Batch
	idx     int
}

func (s *sliceIter) Init(context.Context) error { s.idx = 0; return nil }
func (s *sliceIter) Next(context.Context) (*pipeline.Batch, error) {
	if s.idx >= len(s.batches) {
		return nil, nil
	}
	b := s.batches[s.idx]
	s.idx++
	return b, nil
}
func (s *sliceIter) Close() error { return nil }

func makeJoinSide(prefix string, total, keySpace int, padLen int, includeNulls, zipfSkew bool, seed uint64) []*pipeline.Batch {
	rng := rand.New(rand.NewPCG(seed, 107))
	pad := strings.Repeat("x", padLen)
	const bs = 256
	var out []*pipeline.Batch
	for base := 0; base < total; base += bs {
		n := min(bs, total-base)
		b := pipeline.NewBatch(n)
		for i := range n {
			id := base + i
			row := map[string]event.Value{
				prefix + "_id":  event.IntValue(int64(id)),
				prefix + "_val": event.IntValue(int64(id % 7)),
				"shared":        event.StringValue(fmt.Sprintf("%s-%d", prefix, id%5)),
				prefix + "_pad": event.StringValue(fmt.Sprintf("%s-%05d-%s", prefix, id, pad)),
			}
			if includeNulls && id%19 == 0 {
				row["k"] = event.NullValue()
			} else if zipfSkew && rng.IntN(100) < 80 {
				row["k"] = event.StringValue("hot-key")
			} else {
				row["k"] = event.StringValue(fmt.Sprintf("key-%05d", rng.IntN(keySpace)))
			}
			b.AddRow(row)
		}
		out = append(out, b)
	}
	return out
}

func canonicalJoinRows(batches []*pipeline.Batch) []string {
	var rows []string
	for _, b := range batches {
		for i := range b.Len {
			r := b.Row(i)
			keys := make([]string, 0, len(r))
			for k := range r {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			var sb strings.Builder
			for idx, k := range keys {
				if idx > 0 {
					sb.WriteByte('|')
				}
				fmt.Fprintf(&sb, "%s=%s", k, r[k].String())
			}
			rows = append(rows, sb.String())
		}
	}
	slices.Sort(rows)
	return rows
}

func runJoinSpec(
	t *testing.T,
	leftBatches, rightBatches []*pipeline.Batch,
	spec *ir.Join,
	leftKeyName, rightKeyName string,
	condExpr ir.Expr,
	forceSpill bool,
	budgetBytes int64,
) ([]string, int64) {
	t.Helper()
	ctx := context.Background()
	var store *spill.LocalStore
	var pool *mem.BytePool
	var budget *mem.Budget
	if forceSpill {
		store = spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
		defer store.Close()
		pool = mem.NewBytePool("query", max(budgetBytes*4, 8<<20))
		pool.SetFixedLimit(max(budgetBytes*4, 8<<20))
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		budget = mem.NewBudgetWithPool(budgetBytes, pool, cancel)
		defer budget.Close()
		ctx = mem.WithBudget(ctx, budget)
		ctx = spill.WithStore(ctx, store)
	}

	j := &joinIterator{
		left:  &sliceIter{batches: leftBatches},
		right: &sliceIter{batches: rightBatches},
		spec:  spec,
		batch: 256,
	}
	if leftKeyName != "" {
		lk, err := pipeline.NewExpr(&ir.FieldRef{Name: leftKeyName, T: ir.Any}, time.Time{})
		if err != nil {
			t.Fatalf("compile leftKey: %v", err)
		}
		rk, err := pipeline.NewExpr(&ir.FieldRef{Name: rightKeyName, T: ir.Any}, time.Time{})
		if err != nil {
			t.Fatalf("compile rightKey: %v", err)
		}
		j.leftKeys = []*pipeline.Expr{lk}
		j.rightKeys = []*pipeline.Expr{rk}
	}
	if condExpr != nil {
		c, err := pipeline.NewCond(condExpr, time.Time{})
		if err != nil {
			t.Fatalf("compile cond: %v", err)
		}
		j.cond = c
	}

	if err := j.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	defer j.Close()

	var out []*pipeline.Batch
	for {
		b, err := j.Next(ctx)
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if b == nil {
			break
		}
		out = append(out, b)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var spilled int64
	if store != nil {
		if used, _ := store.Usage(); used != 0 {
			t.Fatalf("leaked spill bytes: %d", used)
		}
	}
	if budget != nil {
		spilled = budget.SpilledBytes()
		if budget.Used() != 0 {
			t.Fatalf("leaked budget bytes: %d", budget.Used())
		}
	}
	if pool != nil && pool.Used() != 0 {
		t.Fatalf("leaked pool bytes: %d", pool.Used())
	}
	return canonicalJoinRows(out), spilled
}

func TestHybridGraceJoinAllKindsDifferentialParity(t *testing.T) {
	// Right side ~2.4 MiB -> spills cleanly under 1.5 MiB budget (50% safeguard = 750 KiB).
	leftBatches := makeJoinSide("l", 1800, 1200, 80, true, false, 11)
	rightBatches := makeJoinSide("r", 4500, 1200, 200, true, false, 22)

	residualCond := &ir.Binary{
		Op: ir.OpGt,
		L:  &ir.FieldRef{Name: "l_val", T: ir.Int},
		R:  ir.IntLit(1),
		T:  ir.Bool,
	}

	kinds := []struct {
		name      string
		kind      ir.JoinKind
		cond      ir.Expr
		collision ir.JoinCollision
		lq, rq    string
		maxMatch  int64
	}{
		{name: "inner_role_swap", kind: ir.JoinInner, collision: ir.CollisionRight},
		{name: "inner_with_cond_and_qualifiers", kind: ir.JoinInner, cond: residualCond, collision: ir.CollisionLeft, lq: "L", rq: "R"},
		{name: "inner_max_matches", kind: ir.JoinInner, maxMatch: 2},
		{name: "left", kind: ir.JoinLeft, collision: ir.CollisionLeft},
		{name: "right", kind: ir.JoinRight, collision: ir.CollisionRight},
		{name: "full", kind: ir.JoinFull, lq: "left", rq: "right"},
		{name: "semi", kind: ir.JoinSemi},
		{name: "anti", kind: ir.JoinAnti},
		{name: "semi_with_cond", kind: ir.JoinSemi, cond: residualCond},
		{name: "anti_with_cond", kind: ir.JoinAnti, cond: residualCond},
	}

	for _, tc := range kinds {
		t.Run(tc.name, func(t *testing.T) {
			spec := &ir.Join{
				Kind:           tc.kind,
				Collision:      tc.collision,
				LeftQualifier:  tc.lq,
				RightQualifier: tc.rq,
				MaxMatches:     tc.maxMatch,
			}
			want, _ := runJoinSpec(t, leftBatches, rightBatches, spec, "k", "k", tc.cond, false, 0)
			got, spilled := runJoinSpec(t, leftBatches, rightBatches, spec, "k", "k", tc.cond, true, 1536<<10)
			if spilled == 0 {
				t.Fatalf("%s: expected Grace hash join to spill > 0 bytes", tc.name)
			}
			if !slices.Equal(want, got) {
				t.Fatalf("%s: parity mismatch (want %d rows, got %d rows)", tc.name, len(want), len(got))
			}
		})
	}
}

func TestHybridGraceJoinExtremeZipfianSkewAndBNLFallback(t *testing.T) {
	// 80% of rows share one massive duplicate key ("hot-key"), forcing both
	// recursive sub-partitioning AND BNL skew fallback under a tight budget!
	leftBatches := makeJoinSide("l", 300, 40, 120, true, true, 33)
	rightBatches := makeJoinSide("r", 1200, 40, 600, true, true, 44)

	for _, kind := range []ir.JoinKind{ir.JoinInner, ir.JoinLeft, ir.JoinRight, ir.JoinFull, ir.JoinSemi, ir.JoinAnti} {
		t.Run(fmt.Sprintf("skew_kind_%d", kind), func(t *testing.T) {
			spec := &ir.Join{Kind: kind}
			want, _ := runJoinSpec(t, leftBatches, rightBatches, spec, "k", "k", nil, false, 0)
			// 512 KiB budget -> maxPartBuild = 358 KiB, while "hot-key" alone is ~600 KiB -> forces BNL!
			got, spilled := runJoinSpec(t, leftBatches, rightBatches, spec, "k", "k", nil, true, 512<<10)
			if spilled == 0 {
				t.Fatalf("kind %d: expected spill > 0", kind)
			}
			if !slices.Equal(want, got) {
				t.Fatalf("kind %d: skew BNL parity mismatch (want %d rows, got %d rows)", kind, len(want), len(got))
			}
		})
	}
}

func TestHybridGraceJoinConcurrentCancellationsZeroLeak(t *testing.T) {
	leftBatches := makeJoinSide("l", 1200, 800, 80, true, false, 55)
	rightBatches := makeJoinSide("r", 3000, 800, 200, true, false, 66)
	store := spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
	defer store.Close()
	pool := mem.NewBytePool("query", 32<<20)
	pool.SetFixedLimit(32 << 20)

	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(1+idx%15)*time.Millisecond)
			defer cancel()
			budget := mem.NewBudgetWithPool(1<<20, pool, cancel)
			defer budget.Close()
			ctx = mem.WithBudget(ctx, budget)
			ctx = spill.WithStore(ctx, store)

			lk, _ := pipeline.NewExpr(&ir.FieldRef{Name: "k", T: ir.Any}, time.Time{})
			rk, _ := pipeline.NewExpr(&ir.FieldRef{Name: "k", T: ir.Any}, time.Time{})
			j := &joinIterator{
				left:      &sliceIter{batches: leftBatches},
				right:     &sliceIter{batches: rightBatches},
				spec:      &ir.Join{Kind: ir.JoinFull},
				leftKeys:  []*pipeline.Expr{lk},
				rightKeys: []*pipeline.Expr{rk},
				batch:     128,
			}
			if err := j.Init(ctx); err != nil {
				return
			}
			defer j.Close()
			for {
				b, err := j.Next(ctx)
				if err != nil || b == nil {
					return
				}
			}
		}(i)
	}
	wg.Wait()

	if used, _ := store.Usage(); used != 0 {
		t.Fatalf("leaked spill bytes: %d", used)
	}
	if pool.Used() != 0 {
		t.Fatalf("leaked pool bytes: %d", pool.Used())
	}
}
