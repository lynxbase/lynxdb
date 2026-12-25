package columnar

import (
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// MaxEventStatsGroups caps the number of distinct partitions materialized into
// a vectorized LookupTable for eventstats / partition Window rewrites before
// falling back to EventStatsIterator.
const MaxEventStatsGroups = 1_000_000

// maxEventStatsGroups is overridden in unit tests to exercise cap fallback.
var maxEventStatsGroups = MaxEventStatsGroups

func planHasWindow(n ir.Node) bool {
	if n == nil {
		return false
	}
	if w, ok := n.(*ir.Window); ok && (isPartitionWindow(w) || isRunningWindow(w)) {
		return true
	}
	var buf [2]ir.Node
	for _, in := range ir.AppendInputs(buf[:0], n) {
		if planHasWindow(in) {
			return true
		}
	}

	return false
}

func isRunningWindow(w *ir.Window) bool {
	return w != nil && w.Frame.Kind == ir.FrameRunning && len(w.OrderBy) == 0 && len(w.Funcs) > 0
}

func isPartitionWindow(w *ir.Window) bool {
	if w == nil || len(w.OrderBy) != 0 || len(w.Funcs) == 0 {
		return false
	}
	switch w.Frame.Kind {
	case ir.FramePartition:
	case ir.FrameBounds:
		if w.Frame.Start.Kind != ir.BoundUnboundedPreceding || w.Frame.End.Kind != ir.BoundUnboundedFollowing {
			return false
		}
	default:
		return false
	}
	for _, f := range w.Funcs {
		if f.Agg == nil || f.Agg.Func == nil || f.Agg.Func.Kind != ir.AggregateFunc {
			return false
		}
	}

	return true
}

// isAggregateTotalWindow reports whether w is handled in a single pass by
// irplan's exec.Total optimization (ungrouped sum(col) directly over an Aggregate).
func isAggregateTotalWindow(w *ir.Window) bool {
	if w.Frame.Kind != ir.FramePartition || len(w.PartitionBy) != 0 || len(w.OrderBy) != 0 {
		return false
	}
	if _, ok := w.Input.(*ir.Aggregate); !ok {
		return false
	}
	for _, f := range w.Funcs {
		call := f.Agg
		if call == nil || call.Func == nil || call.Func.Name != "sum" || len(call.Args) != 1 || call.Filter != nil {
			return false
		}
		if _, ok := call.Args[0].(*ir.FieldRef); !ok {
			return false
		}
	}

	return true
}

func hasOrderSensitiveAgg(funcs []ir.NamedAgg) bool {
	for _, f := range funcs {
		if f.Agg == nil || f.Agg.Func == nil {
			continue
		}
		switch f.Agg.Func.Name {
		case "first", "last", "list", "take":
			return true
		}
	}

	return false
}

func (r *run) planHasExternalScan(n ir.Node) bool {
	if n == nil {
		return false
	}
	_, hasExternal := r.tables.(ExternalTables)
	found := false
	ir.WalkPlan(n, func(cur ir.Node) bool {
		if found {
			return false
		}
		scan, ok := cur.(*ir.Scan)
		if !ok {
			return true
		}
		if scan.TableFunc != nil {
			found = true

			return false
		}
		if !hasExternal {
			return true
		}
		for _, src := range scan.Sources {
			if r.ran[src.Name] != nil {
				continue
			}
			if snap, ok := r.tables.Snapshot(src.Name); ok {
				snap.Release()

				continue
			}
			found = true

			return false
		}
		if len(scan.Sources) == 0 {
			name := r.opts.DefaultSource
			if name == "" {
				name = defaultIndex
			}
			if snap, ok := r.tables.Snapshot(name); ok {
				snap.Release()
			} else {
				found = true

				return false
			}
		}

		return true
	})

	return found
}

func planHasVolatile(n ir.Node) bool {
	if n == nil {
		return false
	}
	found := false
	ir.WalkPlan(n, func(cur ir.Node) bool {
		if found {
			return false
		}
		for _, root := range ir.NodeExprs(cur) {
			ir.WalkExpr(root, func(e ir.Expr) bool {
				if found {
					return false
				}
				if call, ok := e.(*ir.Call); ok && call.Func != nil && call.Func.Volatile {
					found = true

					return false
				}

				return true
			})
			if found {
				break
			}
		}

		return !found
	})

	return found
}

// resolveWindows walks n bottom-up, rewriting eligible partition-wide Window
// operators into a multi-core columnar Aggregate pass + Compute lookups, and
// pushing outer Limits through causal running Windows (streamstats | head N)
// onto the underlying Sort so TopN executes in the columnar engine.
func (r *run) resolveWindows(n ir.Node) (ir.Node, error) {
	if r.opts.rows || n == nil || !planHasWindow(n) {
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
			out, err := r.resolveWindows(in)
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

	if l, ok := n.(*ir.Limit); ok {
		return pushLimitBelowRunningWindow(l), nil
	}

	w, ok := n.(*ir.Window)
	if !ok || !isPartitionWindow(w) || isAggregateTotalWindow(w) {
		return n, nil
	}

	return r.resolvePartitionWindow(w)
}

// pushLimitBelowRunningWindow pushes Limit(count, offset) through a chain of
// 1-to-1 causal operators containing at least one FrameRunning Window without
// ORDER BY, turning a direct underlying Sort into a TopN(count+offset).
func pushLimitBelowRunningWindow(l *ir.Limit) ir.Node {
	if l.Count < 0 || l.Offset < 0 {
		return l
	}
	need := l.Count + l.Offset
	if need < l.Count || need == 0 {
		return l
	}
	var chain []ir.Node
	crossedWindow := false
	cur := l.Input
	for cur != nil {
		switch x := cur.(type) {
		case *ir.Window:
			if !isRunningWindow(x) {
				return l
			}
			crossedWindow = true
			chain = append(chain, x)
			cur = x.Input
		case *ir.Project, *ir.RenameColumns, *ir.Compute, *ir.FillNull, *ir.Extract:
			chain = append(chain, x)
			cur = x.Inputs()[0]
		default:
			goto done
		}
	}
done:
	if !crossedWindow || cur == nil {
		return l
	}
	var bottom ir.Node
	switch b := cur.(type) {
	case *ir.Sort:
		bottom = &ir.TopN{Input: b.Input, Keys: b.Keys, Count: need}
	case *ir.TopN:
		if b.Offset != 0 || b.Count <= need {
			return l
		}
		cp := *b
		cp.Count = need
		bottom = &cp
	case *ir.Limit:
		if b.Offset != 0 || b.Count <= need {
			return l
		}
		cp := *b
		cp.Count = need
		bottom = &cp
	default:
		bottom = &ir.Limit{Input: cur, Count: need}
	}
	rebuilt := bottom
	for i := len(chain) - 1; i >= 0; i-- {
		rebuilt = chain[i].WithInputs([]ir.Node{rebuilt})
	}
	if l.Offset == 0 {
		return rebuilt
	}

	return &ir.Limit{Input: rebuilt, Count: l.Count, Offset: l.Offset}
}

func (r *run) resolvePartitionWindow(w *ir.Window) (ir.Node, error) {
	if spill.StoreFrom(r.ctx) != nil && r.budget != nil && r.budget.ShouldSpill() {
		return w, nil
	}
	if planHasVolatile(w.Input) || r.planHasExternalScan(w.Input) {
		return w, nil
	}

	aggInput := w.Input
	if !hasOrderSensitiveAgg(w.Funcs) {
		// Strip a redundant top-level Sort (such as eventOrder's Sort(_time DESC))
		// for order-independent partition aggregates so Pass 1 scans in parallel.
		if srt, ok := aggInput.(*ir.Sort); ok {
			aggInput = srt.Input
		}
	}

	numKeys := len(w.PartitionBy)
	numFuncs := len(w.Funcs)
	groups := make([]ir.NamedExpr, numKeys)
	keyNames := make([]string, numKeys)
	for i, p := range w.PartitionBy {
		name := "\x00es_k" + strconv.Itoa(i)
		keyNames[i] = name
		groups[i] = ir.NamedExpr{Name: name, Expr: p.Expr}
	}
	aggs := make([]ir.NamedAgg, numFuncs)
	valNames := make([]string, numFuncs)
	for i, f := range w.Funcs {
		name := "\x00es_v" + strconv.Itoa(i)
		valNames[i] = name
		aggs[i] = ir.NamedAgg{Name: name, Agg: f.Agg}
	}

	aggPlan := &ir.Aggregate{
		Input:          aggInput,
		Groups:         groups,
		Aggs:           aggs,
		DropNullGroups: w.DropNullPartitions,
	}

	limit := maxEventStatsGroups
	if limit <= 0 {
		limit = MaxEventStatsGroups
	}

	var runRoot ir.Node = aggPlan
	if numKeys > 0 {
		runRoot = &ir.Limit{Input: aggPlan, Count: int64(limit) + 1}
	}

	aggOpts := r.opts
	aggOpts.pageRows = 0
	res, err := runPlan(r.ctx, &ir.Plan{Root: runRoot}, r.tables, aggOpts, r.ran)
	if err != nil {
		return nil, r.budget.Check(err)
	}
	if numKeys > 0 && res.Len() > limit {
		return w, nil
	}

	// Ungrouped eventstats: attach scalar literals directly (unlocking constant
	// folding and block pruning downstream), or a 1-row constant LookupTable
	// for variant (array/object) outputs such as list() / values().
	if numKeys == 0 {
		return r.buildUngroupedWindowCompute(w, res, valNames)
	}

	keyCols := make([]int, numKeys)
	for i := range keyCols {
		keyCols[i] = i
	}
	valCols := make([]int, numFuncs)
	for i := range valCols {
		valCols[i] = numKeys + i
	}
	matchNull := !w.DropNullPartitions

	var lt *exec.LookupTable
	if res.table != nil {
		lt, err = exec.BuildLookupTableFromResultWithNulls(r.ctx, r.budget, res.table, keyCols, valCols, false, matchNull, limit)
	} else {
		lt, err = buildLookupTableFromRowsWithNulls(r, res.rows, keyNames, valNames, false, matchNull, limit)
	}
	if err != nil {
		if errors.Is(err, exec.ErrLookupTooLarge) {
			return w, nil
		}

		return nil, r.budget.Check(err)
	}
	r.lookups = append(r.lookups, lt)

	keyExprs := make([]ir.Expr, numKeys)
	keyReadCols := map[string]bool{}
	for i, p := range w.PartitionBy {
		keyExprs[i] = p.Expr
		for _, col := range ir.ColumnsRead(p.Expr) {
			keyReadCols[col] = true
		}
	}

	keyOverwrites := 0
	for _, f := range w.Funcs {
		if keyReadCols[f.Name] {
			keyOverwrites++
		}
	}

	if keyOverwrites <= 1 {
		assigns := make([]ir.Assign, 0, numFuncs)
		var late []ir.Assign
		for i, f := range w.Funcs {
			a := ir.Assign{
				Name: f.Name,
				Expr: &ir.Lookup{Keys: keyExprs, Table: lt, Col: i, T: f.Agg.Type()},
			}
			if keyReadCols[f.Name] {
				late = append(late, a)
			} else {
				assigns = append(assigns, a)
			}
		}
		assigns = append(assigns, late...)

		return &ir.Compute{Input: w.Input, Assigns: assigns}, nil
	}

	// Multiple output aliases overwrite partition key columns: stash original
	// key expressions into temporary columns, evaluate lookups, then drop temps.
	tempAssigns := make([]ir.Assign, numKeys, numKeys+numFuncs)
	tempNames := make([]string, numKeys)
	tempRefs := make([]ir.Expr, numKeys)
	for i, p := range w.PartitionBy {
		tn := "\x00es_t" + strconv.Itoa(i)
		tempNames[i] = tn
		tempAssigns[i] = ir.Assign{Name: tn, Expr: p.Expr}
		tempRefs[i] = &ir.FieldRef{Name: tn, T: p.Expr.Type()}
	}
	for i, f := range w.Funcs {
		tempAssigns = append(tempAssigns, ir.Assign{
			Name: f.Name,
			Expr: &ir.Lookup{Keys: tempRefs, Table: lt, Col: i, T: f.Agg.Type()},
		})
	}
	comp := &ir.Compute{Input: w.Input, Assigns: tempAssigns}

	return &ir.Project{Input: comp, Names: tempNames, Drop: true}, nil
}

func (r *run) buildUngroupedWindowCompute(w *ir.Window, res *Result, valNames []string) (ir.Node, error) {
	numFuncs := len(w.Funcs)
	vals := make([]exec.Value, numFuncs)
	var vbuf []byte
	if res.Len() > 0 {
		for i, vn := range valNames {
			if res.table != nil {
				vals[i] = res.table.Value(0, i)
			} else if ev, ok := res.rows[0][vn]; ok && !ev.IsNull() {
				var v exec.Value
				v, vbuf = pipeline.ExecValue(ev, vbuf)
				vals[i] = v
			} else {
				vals[i] = exec.Value{Kind: vec.KindNull}
			}
		}
	} else {
		for i := range vals {
			vals[i] = exec.Value{Kind: vec.KindNull}
		}
	}

	var variantIdxs []int
	for i, v := range vals {
		if v.Kind == vec.KindVariant {
			variantIdxs = append(variantIdxs, i)
		}
	}

	var variantLT *exec.LookupTable
	if len(variantIdxs) > 0 {
		b := exec.NewLookupBuilderHint(r.budget, 1, len(variantIdxs), false, 1, 1)
		defer b.Close()
		vvals := make([]exec.Value, len(variantIdxs))
		for vi, fi := range variantIdxs {
			vvals[vi] = vals[fi]
		}
		if err := b.AddRow([]exec.Value{{Kind: vec.KindInt, Int: 0}}, vvals); err != nil {
			return nil, r.budget.Check(err)
		}
		var err error
		variantLT, err = b.Freeze()
		if err != nil {
			return nil, r.budget.Check(err)
		}
		r.lookups = append(r.lookups, variantLT)
	}

	assigns := make([]ir.Assign, numFuncs)
	varSlot := 0
	for i, f := range w.Funcs {
		v := vals[i]
		if v.Kind == vec.KindVariant {
			assigns[i] = ir.Assign{
				Name: f.Name,
				Expr: &ir.Lookup{
					Keys:  []ir.Expr{ir.IntLit(0)},
					Table: variantLT,
					Col:   varSlot,
					T:     f.Agg.Type(),
				},
			}
			varSlot++

			continue
		}
		assigns[i] = ir.Assign{
			Name: f.Name,
			Expr: execValueToLiteral(v, f.Agg.Type()),
		}
	}

	return &ir.Compute{Input: w.Input, Assigns: assigns}, nil
}

func execValueToLiteral(v exec.Value, target ir.Type) *ir.Literal {
	if v.IsNull() {
		return ir.NullLit()
	}
	switch v.Kind {
	case vec.KindBool:
		return ir.BoolLit(v.Bool)
	case vec.KindInt:
		switch target.Kind {
		case ir.KindTimestamp:
			return &ir.Literal{V: time.Unix(0, v.Int).UTC(), T: ir.Timestamp}
		case ir.KindDuration:
			return &ir.Literal{V: time.Duration(v.Int), T: ir.Duration}
		default:
			return ir.IntLit(v.Int)
		}
	case vec.KindFloat:
		return ir.FloatLit(v.Float)
	case vec.KindString:
		return ir.StringLit(string(slices.Clone(v.Bytes)))
	default:
		return ir.NullLit()
	}
}

func buildLookupTableFromRowsWithNulls(
	r *run,
	rows []map[string]event.Value,
	keyNames, valNames []string,
	rejectDuplicates, matchNull bool,
	limit int,
) (*exec.LookupTable, error) {
	b := exec.NewLookupBuilderHint(r.budget, len(keyNames), len(valNames), rejectDuplicates, limit, len(rows))
	b.SetMatchNullKeys(matchNull)
	defer b.Close()

	keys := make([]exec.Value, len(keyNames))
	vals := make([]exec.Value, len(valNames))
	var kbuf, vbuf []byte
	for i, row := range rows {
		if i&1023 == 0 {
			if err := r.ctx.Err(); err != nil {
				return nil, err
			}
		}
		kbuf = kbuf[:0]
		for ki, kn := range keyNames {
			v, exists := row[kn]
			if !exists || v.IsNull() {
				keys[ki] = exec.Value{Kind: vec.KindNull}

				continue
			}
			var ev exec.Value
			ev, kbuf = pipeline.ExecValue(v, kbuf)
			keys[ki] = ev
		}
		vbuf = vbuf[:0]
		for vi, vn := range valNames {
			v, exists := row[vn]
			if !exists {
				vals[vi] = exec.Value{}

				continue
			}
			if v.IsNull() {
				vals[vi] = exec.Value{Kind: vec.KindNull}

				continue
			}
			var ev exec.Value
			ev, vbuf = pipeline.ExecValue(v, vbuf)
			vals[vi] = ev
		}
		if err := b.AddRow(keys, vals); err != nil {
			return nil, err
		}
	}

	return b.Freeze()
}
