package exec

import (
	"context"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// RunNoRowTop runs plan over snap with the dynamic numeric top-N bound disabled,
// for differential testing against Run.
func RunNoRowTop(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options) (*Result, error) {
	return run(ctx, snap, plan, opts, false, true, true, defaultLimits())
}

// RunNoSeededLimit runs plan over snap with two-phase seeded-key LIMIT
// aggregation disabled, for differential testing and benchmarking against Run.
func RunNoSeededLimit(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options) (*Result, error) {
	return run(ctx, snap, plan, opts, true, false, true, defaultLimits())
}

// RunNoTwoInt runs plan over snap with the flat two-integer group-by fast path
// disabled, for differential testing and benchmarking against Run.
func RunNoTwoInt(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options) (*Result, error) {
	return run(ctx, snap, plan, opts, true, true, false, defaultLimits())
}

// Pushdown exposes the scan options derived from a filter.
var Pushdown = pushdown

// FilterUses returns by path what plan reads of the paths of its filter.
func FilterUses(snap *colstore.Snapshot, plan Node) (map[string]part.Use, error) {
	q, err := compile(snap, plan)
	if err != nil {
		return nil, err
	}
	uses := map[string]part.Use{}
	for i := range q.filtered {
		uses[q.paths[i]], _ = q.use(i, false)
	}

	return uses, nil
}

// Limits lets differential tests force spills and small chunks for one run.
type Limits = aggLimits

func DefaultLimits() Limits { return defaultLimits() }

func (l aggLimits) Run(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options) (*Result, error) {
	return run(ctx, snap, plan, opts, true, true, true, l)
}

// ErrComputedStrings fails a query whose expression gives one block more
// than 4 GiB of strings.
var ErrComputedStrings = errComputedStrings

// HeldInts returns the number of integers that a column of a result holds.
func HeldInts(c *Column) int { return len(c.values.Ints) }

// DistinctHash returns the hash that ApproxDistinct gives a value.
func DistinctHash(v Value) uint64 {
	switch v.Kind {
	case vec.KindInt:
		return hashInt(v.Int)
	case vec.KindFloat:
		return hashFloat(v.Float)
	case vec.KindBool:
		return hashBool(v.Bool)
	}

	return hashBytes(v.Kind, v.Bytes)
}

// DistinctEstimate returns what ApproxDistinct gives for a set of hashes.
func DistinctEstimate(hashes map[uint64]struct{}) int64 {
	a := mem.NewArena()
	defer a.Free()
	var h stateHeap
	h.init(a)
	var ref stateRef
	for hash := range hashes {
		ref = hllAdd(&h, ref, hash)
	}

	return hllCount(h.get(ref))
}

// SketchExactValues is the number of distinct numbers other than zero up to
// which a Percentile is exact.
const SketchExactValues = ddExactMax

// SketchValue returns what a Percentile of more distinct numbers reports for
// a quantile whose exact value is x.
func SketchValue(x float64) float64 {
	switch {
	case x > 0:
		return ddValue(ddKey(x))
	case x < 0:
		return -ddValue(ddKey(-x))
	}

	return 0
}

// openStringColumn supplies one decoded column without a backing part.
// A pooled worker can still have path IDs from its last real block.
func openStringColumn(w *worker, path int, col vec.Column) {
	clear(w.pathOK)
	w.open(nil, &part.Block{Rows: col.Rows})
	slot := path*kindSlots + int(vec.KindString) - 1
	w.refs[slot] = &part.ColumnRef{Kind: vec.KindString, Count: col.Rows}
	w.state[slot] = slotDecoded
	w.cols[slot] = col
}
