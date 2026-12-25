package columnar

import (
	"strconv"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

func planHasDedupCount(n ir.Node) bool {
	if n == nil {
		return false
	}
	if agg, ok := n.(*ir.Aggregate); ok && isDedupCountAgg(agg) {
		return true
	}
	var buf [2]ir.Node
	for _, in := range ir.AppendInputs(buf[:0], n) {
		if planHasDedupCount(in) {
			return true
		}
	}

	return false
}

// isDedupCountAgg reports whether agg is an ungrouped count() (or count(key)
// when drop-nulls guarantees key is non-null) directly over a non-consecutive
// Dedup. Such queries depend only on per-key multiplicities capped at d.Count,
// so they run as a single columnar grouped count() without materializing rows.
func isDedupCountAgg(agg *ir.Aggregate) bool {
	if agg == nil || len(agg.Groups) != 0 || len(agg.Aggs) == 0 {
		return false
	}
	d, ok := agg.Input.(*ir.Dedup)
	if !ok || d.Count < 1 || d.Consecutive || len(d.Keys) == 0 {
		return false
	}
	if d.Count == 1 && d.Nulls == ir.DedupDropNulls {
		// Single-pass irplan firstRows / distinct_count handles dedup 1
		// drop-nulls directly without an extra subplan wrapper.
		return false
	}
	var keyStrs map[string]bool
	for _, a := range agg.Aggs {
		if a.Agg == nil || a.Agg.Func == nil || a.Agg.Func.Name != "count" || a.Agg.Filter != nil {
			return false
		}
		switch len(a.Agg.Args) {
		case 0:
		case 1:
			if d.Nulls != ir.DedupDropNulls {
				return false
			}
			if keyStrs == nil {
				keyStrs = make(map[string]bool, len(d.Keys))
				for _, k := range d.Keys {
					keyStrs[k.String()] = true
				}
			}
			if !keyStrs[a.Agg.Args[0].String()] {
				return false
			}
		default:
			return false
		}
	}

	return true
}

// resolveDedupCounts evaluates ungrouped count() over non-consecutive Dedup N
// via a columnar grouped count() by the dedup keys, summing min(count, N)
// (or uncapped counts for null-key groups under DedupKeepNulls).
func (r *run) resolveDedupCounts(n ir.Node) (ir.Node, error) {
	if r.opts.rows || n == nil || !planHasDedupCount(n) {
		return n, nil
	}
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}

	ins := n.Inputs()
	if len(ins) > 0 {
		changed := false
		nins := make([]ir.Node, len(ins))
		for i, in := range ins {
			out, err := r.resolveDedupCounts(in)
			if err != nil {
				return nil, err
			}
			nins[i] = out
			changed = changed || out != in
		}
		if changed {
			n = n.WithInputs(nins)
		}
	}

	agg, ok := n.(*ir.Aggregate)
	if !ok || !isDedupCountAgg(agg) {
		return n, nil
	}
	d := agg.Input.(*ir.Dedup)
	aggInput := d.Input
	if srt, ok := aggInput.(*ir.Sort); ok {
		aggInput = srt.Input
	}

	numKeys := len(d.Keys)
	groups := make([]ir.NamedExpr, numKeys)
	for i, k := range d.Keys {
		groups[i] = ir.NamedExpr{Name: "\x00dd_k" + strconv.Itoa(i), Expr: k}
	}
	countColName := "\x00dd_c"
	countPlan := &ir.Aggregate{
		Input:          aggInput,
		Groups:         groups,
		Aggs:           []ir.NamedAgg{{Name: countColName, Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
		DropNullGroups: d.Nulls == ir.DedupDropNulls,
	}

	subOpts := r.opts
	subOpts.pageRows = 0
	res, err := runPlan(r.ctx, &ir.Plan{Root: countPlan}, r.tables, subOpts, r.ran)
	if err != nil {
		return nil, r.budget.Check(err)
	}

	var total int64
	keepNull := d.Nulls == ir.DedupKeepNulls
	capCount := d.Count
	if res.table != nil {
		t := res.table
		for row := 0; row < t.Rows; row++ {
			if row&4095 == 0 {
				if err := r.ctx.Err(); err != nil {
					return nil, err
				}
			}
			c := t.Value(row, numKeys).Int
			if keepNull {
				hasNull := false
				for ki := 0; ki < numKeys; ki++ {
					if t.Value(row, ki).IsNull() {
						hasNull = true

						break
					}
				}
				if hasNull {
					total += c

					continue
				}
			}
			total += min(c, capCount)
		}
	} else {
		for row, m := range res.rows {
			if row&4095 == 0 {
				if err := r.ctx.Err(); err != nil {
					return nil, err
				}
			}
			c := m[countColName].AsInt()
			if keepNull {
				hasNull := false
				for ki := 0; ki < numKeys; ki++ {
					v, ok := m[groups[ki].Name]
					if !ok || v.IsNull() {
						hasNull = true

						break
					}
				}
				if hasNull {
					total += c

					continue
				}
			}
			total += min(c, capCount)
		}
	}

	aggNames := make([]string, len(agg.Aggs))
	for i, a := range agg.Aggs {
		aggNames[i] = a.Name
	}
	scalarRes := exec.NewScalarIntResult(aggNames, total)
	if st, ok := res.Stats(); ok {
		scalarRes.Stats = st
	}
	r.recordColdWarnings(aggInput)

	return r.registerPushed(scalarRes, agg.Schema()), nil
}
