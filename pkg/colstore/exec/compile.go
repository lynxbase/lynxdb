package exec

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/regex"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ErrUnsupported reports a plan the executor cannot run.
var ErrUnsupported = errors.New("exec: unsupported plan")

func unsupported(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnsupported, fmt.Sprintf(format, args...))
}

// kindSlots is the number of column slots a path takes, one per kind.
const kindSlots = 6

// Per-path scan read-ahead flags packed into query.ahead so filter and
// post-filter read modes stay distinct without extra heap allocations.
const (
	aheadFilter uint8 = 1 << iota
	aheadFilterValues
	aheadFilterLengths
	aheadPost
	aheadPostValues
	aheadPostLengths
)

// query is a plan bound to the snapshot it runs over.
type query struct {
	scores   []*scorePlan
	wand     *wandPlan
	excluded ir.HiddenFields
	snap     *colstore.Snapshot
	extPaths []string
	objects  map[string][]int
	paths    []string
	pathIdx  map[string]int
	// values, words, and lengths mark, by path, the paths whose values the plan
	// reads while scanning blocks, those whose words the filter looks up in an
	// index, and those whose string byte lengths alone suffice. ahead packs
	// filter and post-filter read-ahead flags per path, backed by aheadBuf for
	// queries with at most 24 paths.
	values, words, lengths []bool
	ahead                  []uint8
	aheadBuf               [24]uint8
	filter                 *pred
	// filtered is the number of paths, first among paths, that the filter
	// reads.
	filtered   int
	opts       colstore.ScanOptions
	minT, maxT int64
	agg        *aggPlan
	// ordered is set when the aggregation can run in key order.
	ordered *orderedPlan
	// timeKeys is set for row-count aggregates whose keys are each a
	// non-_time column or a time bucket (hour(_time) or bin(_time, width)),
	// enabling block-constant group counting and timeCounts shortcuts. cut is
	// set when the filter limits the row time.
	timeKeys []timeKey
	cut      *timeCut
	// timeGranule is what the buckets of time that count the rows must
	// divide, the greatest divisor of the granules of the time keys; zero
	// without a time key, when the narrowest buckets of a block count it.
	timeGranule int64
	// rowExprs are the columns of a plan without an aggregate.
	rowExprs []*sexpr
	// having filters the rows of the aggregate, with havingIDs comparisons.
	having    *hpred
	havingIDs int
	// post computes the final columns from an aggregate's; nil keeps them.
	post  []*pexpr
	names []string
	// fields marks the named columns that hold a stored field as it is.
	fields []bool
	// under, when set, names the objects whose members alone follow the
	// named columns.
	under []string
	order []orderSpec
	limit int
	// probes counts the filter nodes with a probe of the token filters;
	// predCount counts all compiled filter nodes for per-block verdict caching.
	probes    int
	predCount int
	// depth bounds the nesting of the filter and of scalar expressions, and
	// slots counts the computed nodes of the scalar expressions.
	depth int
	slots int
	// funcs counts the OpFunc nodes of the scalar expressions.
	funcs int
	// regexGroups coalesces OpExtract nodes that share a source, pattern,
	// miss behavior, and evaluation branch so the regex runs once per row
	// or dictionary entry across all captured groups.
	regexGroups []regexGroup
	// jsonGroups coalesces OpJSONExtract nodes sharing a source and branch so
	// each JSON text or binary variant value is scanned once across all paths.
	jsonGroups []jsonGroup
	// located holds, per column of the aggregate, the column whose value in
	// a row that the aggregate picked it stands for, or nil; nil when none
	// does. The values are read for the rows of the result alone, which
	// final names by output column, unless a filter, a function or the order
	// above the aggregate reads one: early is then set, and they are read
	// for every group before those run.
	located []*sexpr
	final   []*sexpr
	// Group the flags to avoid padding into a larger allocation size class.
	// early is set when having or a sort reads a located pick or total.
	early bool
	// postAfterTop is set when q.post can be deferred until after Top-K
	// selection because every sort key maps directly to an aggregate column.
	postAfterTop bool
	// timed is set when the filter asks only for a time from minT to maxT.
	timed bool
	// countsWords is set when a row-count query can reduce its filter to a
	// single WordIndex directory count on some or all blocks.
	countsWords    bool
	twoInt         bool
	oneInt         bool
	hasExtract     bool
	hasJSONExtract bool
	// places is set when a plan without an aggregate records where its rows
	// are. rest is set when its last column is those places, which the
	// result replaces by the rows' fields other than hidden.
	places bool
	rest   bool
	hidden []string
	// hide names the columns that the result leaves out.
	hide []string
	// byTime is set for rows that a limit keeps the first of by their time:
	// negative for the latest first, positive for the earliest; timeCol is
	// the column of the time. The scan then takes the blocks in that order
	// and leaves out those that the rows kept so far rule out.
	byTime   int
	timeCol  int
	restPath int
	rowTop   *rowTopPlan
	// least is set for an aggregate that a sort with a limit orders by its
	// groups' earliest or latest times.
	least        *leastPlan
	seeded       *seededLimitPlan
	dedup        *dedupPlan
	stream       *streamPlan
	firstRowSkip *firstRowSkipPlan
	fusedDC      *fusedDCPlan
	// ranked is the order that a sort with a limit keeps its rows in: the
	// sort's, then for an aggregate its other columns in turn, so that the
	// groups kept do not depend on the order they are found in.
	ranked []orderSpec
}

type orderSpec struct {
	col        int
	desc       bool
	nullsFirst bool
	lexical    bool
}

// sexpr is a scalar expression over the columns of a block.
type sexpr struct {
	path    int
	members []int
	lit     Value
	pat     tokenfilter.Pattern
	args    []*sexpr
	depth   int
	bin     binDiv
	// slot numbers the buffers of a computed node or a literal.
	slot int
	// newFunc makes the function of an OpFunc node, which fn numbers among
	// those of the query and name identifies, as Expr.Name does. strict is
	// set when the node gives no value if any argument has none.
	newFunc func() Func
	fn      int
	name    string
	// refs counts incoming DAG edges to this node; memoize is set when the
	// worker should cache this node's output per block/selection. parentMemo
	// links a narrowed-branch copy to the top-level canonical node so it can
	// reuse a full-block result without aliasing top-level buffers. height
	// bounds evalInt recursion depth beneath this node.
	refs       int
	parentMemo *sexpr
	height     int
	// regex, regexProg, group, emptyOnMiss, irText configure an OpExtract node;
	// extractGroup and extractOut link it to query.regexGroups.
	regex        *RegexSpec
	regexProg    *regex.Program
	group        int
	extractGroup int
	extractOut   int
	// replace and replacer configure an OpRegexpReplace node.
	replace  *ReplaceSpec
	replacer *regex.Replacer
	// json configures an OpJSONExtract node; jsonGroup and jsonOut link it to
	// query.jsonGroups. shred configures an opShredJSON node.
	json      *JSONSpec
	jsonGroup int
	jsonOut   int
	shred     *shredJSONPlan
	// lookup, lookupCol, and lookupField configure an OpLookup node.
	lookup *LookupTable
	// Packed small fields to avoid alignment padding on every scalar node.
	lookupCol   int32
	streamCol   int32
	lookupField bool
	op          Op
	kind        vec.Kind
	// kinds is the set of kinds the expression can give, a bit per kind.
	kinds uint8
	// ints is set for a tree of integer columns, integer literals and
	// integer functions, which evalInt computes at depth.
	ints        bool
	strict      bool
	memoize     bool
	emptyOnMiss bool
	irText      bool
}

func compile(snap *colstore.Snapshot, plan Node) (*query, error) {
	return compilePlan(context.Background(), snap, plan, false)
}
func compileContext(ctx context.Context, snap *colstore.Snapshot, plan Node) (*query, error) {
	q, err := compilePlan(ctx, snap, plan, false)
	if err == nil && len(q.scores) > 0 {
		return nil, unsupported("snapshot statistics required for BM25")
	}
	return q, err
}

func compilePlan(ctx context.Context, snap *colstore.Snapshot, plan Node, forEstimate bool) (*query, error) {
	return compilePlanWithExt(ctx, snap, plan, forEstimate, nil)
}

func compilePlanWithExt(ctx context.Context, snap *colstore.Snapshot, plan Node, forEstimate bool, extPaths []string) (*query, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q := &query{snap: snap, extPaths: extPaths, pathIdx: map[string]int{}, restPath: -1}
	n := plan
	srt, _ := n.(*Sort)
	if srt != nil {
		n = srt.Input
	}
	prj, _ := n.(*Project)
	if prj != nil {
		n = prj.Input
	}
	flt, _ := n.(*Filter)
	if flt != nil {
		n = flt.Input
	}
	agg, _ := n.(*Aggregate)
	if agg != nil {
		n = agg.Input
	}
	if flt != nil && agg == nil {
		return nil, unsupported("a filter node goes above an aggregate; a scan carries its own")
	}
	ss, _ := n.(*StreamStats)
	if ss != nil {
		if extPaths != nil {
			return nil, unsupported("streamstats over external source")
		}
		n = ss.Input
	}
	scan, ok := n.(*Scan)
	if !ok || scan == nil {
		return nil, unsupported("a plan is a scan, then an optional streamstats, aggregate, projection and sort")
	}
	q.excluded = scan.Hidden
	// An object with partially visible members needs recursive projection.
	// Neither a word list nor a raw variant can answer for that object.
	if len(scan.Hidden) > 0 && snap != nil {
		for _, h := range snap.Parts() {
			for _, path := range h.MetaPaths() {
				if path == shred.RestPath || scan.Hidden.Partial(path) {
					return nil, unsupported("hide inside a stored object")
				}
			}
		}
	}
	if q.hasRest() {
		q.restPath = q.path(shred.RestPath)
	}
	filter := q.rewriteShreddedFilter(scan.Filter)
	q.minT, q.maxT, q.timed = timeRange(filter)
	if filter != nil {
		p, err := q.pred(filter, 0)
		if err != nil {
			return nil, err
		}
		q.numberPreds(p)
		q.filter, q.filtered = p, len(q.paths)
		q.opts = pushdown(snap, filter)
		if !forEstimate {
			// A filter with a long name costs more to look up than it saves.
			if name, ok := condition(nil, filter); ok && len(scan.Hidden) == 0 && len(name) <= maxCondition {
				q.opts.Condition = string(name)
			}
		}
	}
	if forEstimate {
		if agg == nil && prj == nil {
			return nil, unsupported("a plan without an aggregate needs a projection")
		}

		return q, nil
	}
	if ss != nil {
		if err := q.planStreamStats(ss); err != nil {
			return nil, err
		}
	}

	switch {
	case agg != nil:
		if err := q.aggregate(agg); err != nil {
			return nil, err
		}
		if q.stream == nil && q.agg.chart == nil && !q.agg.chartDrop && q.restPath < 0 {
			q.ordered = q.planOrdered(ctx, snap, filter)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if q.stream == nil && !q.agg.chartDrop {
			if keys := timeKeysOf(q); keys != nil {
				if err := q.planTimeCut(filter); err != nil {
					return nil, err
				}
				if len(keys) > 0 || q.cut != nil {
					q.timeKeys = keys
				}
			}
		}
		q.names, q.final = q.agg.names, q.located
		q.early = flt != nil && ((q.located != nil && reads(flt.Cond, q.names, q.located)) || uses(flt.Cond, OpTotal))
		if flt != nil {
			if err := q.filterAbove(flt); err != nil {
				return nil, err
			}
		}
		if prj != nil {
			if err := q.project(prj); err != nil {
				return nil, err
			}
		}
	case prj != nil:
		if len(prj.Exprs) == 0 && !prj.Rest {
			return nil, unsupported("a projection of no columns")
		}
		sortsBy := func(name string) bool {
			return srt != nil && slices.ContainsFunc(srt.By, func(o Order) bool { return o.Column == name })
		}
		for _, e := range prj.Exprs {
			var s *sexpr
			var err error
			if prj.Rest && e.Expr != nil && e.Expr.Op == OpColumn && e.Expr.Path == e.Name &&
				slices.Contains(prj.Under, e.Name) && !sortsBy(e.Name) {
				q.deeper(0)
				s, err = q.columnExpr(e.Expr, 0, true)
			} else {
				s, err = q.scanExpr(e.Expr, 0, true)
			}
			if err != nil {
				return nil, err
			}
			q.rowExprs = append(q.rowExprs, s)
			isField := e.Expr.Op == OpColumn || (e.Expr.Op == OpLookup && e.Expr.LookupField) || (e.Expr.Op == OpJSONExtract && e.Expr.JSON != nil && e.Expr.JSON.AsVariant)
			q.names, q.fields = append(q.names, e.Name), append(q.fields, isField)
		}
	default:
		return nil, unsupported("a plan without an aggregate needs a projection")
	}

	if srt != nil {
		if srt.Limit < 0 {
			return nil, unsupported("negative limit")
		}
		if srt.Dedup != nil && agg != nil {
			return nil, unsupported("dedup on a sort with an aggregate")
		}
		q.limit = srt.Limit
		for _, o := range srt.By {
			col := -1
			for i, name := range q.names {
				if name == o.Column {
					col = i
				}
			}
			if col < 0 {
				return nil, unsupported("sort by unknown column %q", o.Column)
			}
			q.early = q.early || (q.final != nil && q.final[col] != nil)
			q.order = append(q.order, orderSpec{col: col, desc: o.Desc, nullsFirst: o.NullsFirst, lexical: o.Lexical})
		}
	}
	q.ranked = q.order
	if agg != nil && q.stream == nil && q.limit > 0 && len(q.order) > 0 {
		q.ranked = tiesBroken(q.order, len(q.names))
		if q.agg.chart == nil && !q.agg.chartDrop {
			if q.least = q.planLeast(); q.least != nil {
				q.ordered = nil
			}
		}
		q.planPostAfterTop()
	}
	if agg != nil && q.stream == nil && q.limit > 0 && len(q.order) == 0 {
		q.seeded = q.planSeededLimit()
	}
	if agg == nil {
		if q.stream == nil && len(q.order) > 0 && (q.limit > 0 || (srt != nil && srt.Dedup != nil)) {
			by := q.order[0]
			if e := q.rowExprs[by.col]; e.op == OpColumn && q.paths[e.path] == part.TimePath && (e.kind == vec.KindInt || e.kind == KindAny) {
				q.byTime, q.timeCol = 1, by.col
				if by.desc {
					q.byTime = -1
				}
			}
		}
		if srt != nil && srt.Dedup != nil {
			if q.stream != nil {
				return nil, unsupported("dedup above streamstats")
			}
			if err := q.planDedup(scan.Filter, srt.Dedup); err != nil {
				return nil, err
			}
		}
		q.lateRows(snap, prj)
		if len(q.order) != 0 {
			// After the user keys tie, prefer the earlier row of the pinned
			// snapshot, independent of which worker received its block.
			if !q.rest {
				q.rowExprs = append(q.rowExprs, &sexpr{op: opPlace})
				q.names = append(q.names, placeName)
				q.places = true
			}
			q.order = append(q.order, orderSpec{col: len(q.names) - 1})
			q.ranked = q.order
		}
		if q.stream == nil && q.restPath < 0 {
			q.planRowTop()
		}
	}
	if srt != nil {
		for _, name := range srt.Hide {
			if !slices.Contains(q.names, name) || name == placeName {
				return nil, unsupported("no column %q to hide", name)
			}
		}
		q.hide = srt.Hide
	}
	if q.stream == nil && q.agg != nil && q.agg.chart == nil && !q.agg.chartDrop && q.restPath < 0 {
		q.firstRowSkip = q.planFirstRowSkip(scan.Filter)
	}
	if q.stream == nil && q.restPath < 0 {
		if q.fusedDC = q.planFusedDC(); q.fusedDC != nil {
			q.ordered = nil
			q.timeKeys = nil
			q.firstRowSkip = nil
		}
	}
	if len(q.scores) > 0 {
		q.opts.Condition = ""
		q.planWand(prj, scan.Filter)
	}
	q.optimizeScalars()
	q.markScanAhead()
	q.countsWords = countsWords(q)
	q.twoInt = twoIntEligible(q)
	q.oneInt = oneIntEligible(q)

	return q, nil
}

// planPostAfterTop defers post-aggregate projection until after Top-K
// selection when every sort key maps directly to an aggregate column and no
// projected column needs cross-group totals.
func (q *query) planPostAfterTop() {
	if q.agg == nil || q.post == nil || q.early || q.limit <= 0 || len(q.order) == 0 ||
		q.located != nil || q.rest || q.agg.chart != nil || q.agg.chartDrop || q.stream != nil {
		return
	}
	for _, pe := range q.post {
		if postUses(pe, OpTotal) {
			return
		}
	}
	for _, o := range q.order {
		if o.col < 0 || o.col >= len(q.post) || q.post[o.col].op != OpColumn {
			return
		}
	}
	remapped := make([]orderSpec, len(q.order))
	for i, o := range q.order {
		o.col = q.post[o.col].col
		remapped[i] = o
	}
	q.order = remapped
	q.ranked = tiesBroken(q.order, len(q.agg.names))
	q.postAfterTop = true
}

// markScanAhead records which paths the surviving filter and post-filter block
// scan read, recomputing q.values so late-projected (opPlace) or located-only
// columns never enter read-ahead during block scanning, and so post-filter
// read-ahead covers filter columns that block statistics settle.
func (q *query) markScanAhead() {
	if q.agg == nil && q.filter == nil && q.dedup == nil && q.stream == nil && q.final == nil {
		return
	}
	n := len(q.paths)
	if n <= len(q.aheadBuf) {
		q.ahead = q.aheadBuf[:n]
	} else {
		q.ahead = make([]uint8, n)
	}
	if q.filter != nil {
		markPredAhead(q.filter, q.ahead)
	}
	if q.restPath >= 0 {
		q.ahead[q.restPath] |= aheadPost | aheadPostValues
		if q.filter != nil {
			q.ahead[q.restPath] |= aheadFilter | aheadFilterValues
		}
	}
	if q.stream != nil {
		for _, k := range q.stream.keys {
			markExprAhead(k, q.ahead, aheadPost, aheadPostValues, aheadPostLengths)
		}
		for _, a := range q.stream.args {
			markExprAhead(a.expr, q.ahead, aheadPost, aheadPostValues, aheadPostLengths)
		}
		if q.stream.postFilter != nil {
			markExprAhead(q.stream.postFilter, q.ahead, aheadPost, aheadPostValues, aheadPostLengths)
		}
	}
	switch {
	case q.dedup != nil:
		if q.dedup.timePath >= 0 {
			q.ahead[q.dedup.timePath] |= aheadPost | aheadPostValues
		}
		for _, k := range q.dedup.keys {
			markExprAhead(k, q.ahead, aheadPost, aheadPostValues, aheadPostLengths)
		}
	case q.agg != nil:
		for _, k := range q.agg.keys {
			markExprAhead(k, q.ahead, aheadPost, aheadPostValues, aheadPostLengths)
		}
		for _, a := range q.agg.args {
			if q.restPath < 0 && q.extPaths == nil && a.expr.op == OpColumn && (a.counted || a.placed) {
				q.ahead[a.expr.path] |= aheadPost
				for _, m := range a.expr.members {
					q.ahead[m] |= aheadPost
				}
				continue
			}
			markExprAhead(a.expr, q.ahead, aheadPost, aheadPostValues, aheadPostLengths)
		}
		for _, o := range q.agg.orders {
			markExprAhead(o.expr, q.ahead, aheadPost, aheadPostValues, aheadPostLengths)
		}
		if q.agg.timePath >= 0 {
			q.ahead[q.agg.timePath] |= aheadPost | aheadPostValues
		}
		if q.least != nil {
			q.ahead[q.least.path] |= aheadPost | aheadPostValues
		}
		if q.cut != nil {
			q.ahead[q.cut.path] |= aheadPost | aheadPostValues
		}
	default:
		for _, e := range q.rowExprs {
			markExprAhead(e, q.ahead, aheadPost, aheadPostValues, aheadPostLengths)
		}
	}
	for i, f := range q.ahead {
		q.values[i] = f&(aheadFilterValues|aheadPostValues) != 0
		q.lengths[i] = f&(aheadFilterLengths|aheadPostLengths) != 0
	}
}

func markExprAhead(e *sexpr, flags []uint8, readBit, valBit, lenBit uint8) {
	if e == nil {
		return
	}
	switch e.op {
	case opPlace, OpLiteral:
		return
	case OpColumn:
		flags[e.path] |= readBit | valBit
		for _, m := range e.members {
			flags[m] |= readBit
		}

		return
	case opShredJSON:
		if e.shred.target >= 0 {
			flags[e.shred.target] |= readBit | valBit
		}
		for _, pref := range e.shred.prefixes {
			flags[pref.path] |= readBit | valBit
		}
		if e.shred.restPath >= 0 {
			flags[e.shred.restPath] |= readBit | valBit
		}
		return
	case OpIsNull, OpIsMissing:
		if len(e.args) == 1 && e.args[0] != nil && e.args[0].op == OpColumn {
			col := e.args[0]
			flags[col.path] |= readBit
			for _, m := range col.members {
				flags[m] |= readBit
			}

			return
		}
	case OpByteLength:
		if len(e.args) == 1 && e.args[0] != nil && e.args[0].op == OpColumn {
			col := e.args[0]
			if col.kind == KindAny || col.kind == vec.KindString {
				flags[col.path] |= readBit | lenBit
			} else {
				flags[col.path] |= readBit | valBit
			}

			return
		}
	}
	for _, a := range e.args {
		markExprAhead(a, flags, readBit, valBit, lenBit)
	}
}

func markPredAhead(p *pred, flags []uint8) {
	if p == nil {
		return
	}
	switch p.kind {
	case predConst, predAny:
		return
	case predAnd, predOr, predAtLeast:
		for _, a := range p.args {
			markPredAhead(a, flags)
		}
	case predNot:
		if p.within {
			flags[p.path] |= aheadFilter
		}
		for _, a := range p.args {
			markPredAhead(a, flags)
		}
	case predStrEq:
		if len(p.lit.Bytes) == 0 {
			flags[p.path] |= aheadFilter | aheadFilterLengths
		} else {
			flags[p.path] |= aheadFilter | aheadFilterValues
		}
	case predNum, predNumIn, predBool:
		flags[p.path] |= aheadFilter | aheadFilterValues
	case predStr:
		if p.lowerFallback != nil {
			markPredAhead(p.lowerFallback, flags)
		}
		if p.op == OpNe && p.lit.Kind == vec.KindString && len(p.lit.Bytes) == 0 {
			flags[p.path] |= aheadFilter | aheadFilterLengths
		} else if p.op != OpMatch || (!p.exact && !p.prefixed && !p.wordPat) {
			flags[p.path] |= aheadFilter | aheadFilterValues
		} else {
			flags[p.path] |= aheadFilter
		}
	case predHas:
		flags[p.path] |= aheadFilter
		for _, m := range p.members {
			flags[m] |= aheadFilter
		}
	case predInts:
		markExprAhead(p.left, flags, aheadFilter, aheadFilterValues, aheadFilterLengths)
		markExprAhead(p.right, flags, aheadFilter, aheadFilterValues, aheadFilterLengths)
	case predExpr:
		markExprAhead(p.left, flags, aheadFilter, aheadFilterValues, aheadFilterLengths)
	}
}

// tiesBroken returns order followed by the other columns of n, ascending.
func tiesBroken(order []orderSpec, n int) []orderSpec {
	out := append([]orderSpec(nil), order...)
	for c := 0; c < n; c++ {
		if !slices.ContainsFunc(order, func(o orderSpec) bool { return o.col == c }) {
			out = append(out, orderSpec{col: c})
		}
	}

	return out
}

// placeName names the column of places, which no result shows.
const placeName = "\x00place"

// lateRows leaves what a plan of rows need not read for every row that
// passes the filter to be read for the rows of the result alone: under a
// sort with a limit, the columns the sort does not read, and every field
// that the projection does not name.
func (q *query) lateRows(snap *colstore.Snapshot, prj *Project) {
	if snap != nil && q.limit > 0 && len(q.order) > 0 {
		for i, e := range q.rowExprs {
			sorts := false
			for _, o := range q.order {
				sorts = sorts || o.col == i
			}
			if e.op != OpColumn || sorts {
				continue
			}
			if q.final == nil {
				q.final = make([]*sexpr, len(q.rowExprs))
			}
			q.final[i], q.rowExprs[i], q.places = e, &sexpr{op: opPlace}, true
		}
	}
	if !prj.Rest {
		return
	}
	if len(prj.Under) > 0 {
		// Objects that no part holds members of leave nothing to read,
		// unless a part carries _rest overflow that may hold them.
		held := q.restPath >= 0
		for i := 0; !held && snap != nil && i < len(snap.Parts()); i++ {
			for _, path := range prj.Under {
				held = held || snap.Parts()[i].MetaHasObject(path)
			}
		}
		if !held {
			return
		}
		q.under = prj.Under
	}
	q.hidden = append(append(q.hidden, q.names...), prj.Except...)
	q.rowExprs, q.names = append(q.rowExprs, &sexpr{op: opPlace}), append(q.names, placeName)
	q.places, q.rest = true, true
}

// path returns the number of the path name, which the plan reads the
// values of.
func (q *query) path(name string) int {
	i := q.pathAt(name)
	q.values[i] = true

	return i
}

// wordPath returns the number of the path name, whose words the filter
// looks up in an index.
func (q *query) wordPath(name string) int {
	i := q.pathAt(name)
	q.words[i] = true

	return i
}

// lengthPath returns the number of the path name, of which the plan reads
// string byte lengths without requiring full string text.
func (q *query) lengthPath(name string) int {
	i := q.pathAt(name)
	q.lengths[i] = true

	return i
}

func (q *query) wantsLengths(i int) bool {
	return i < len(q.lengths) && q.lengths[i]
}

// pathAt returns the number of the path name among the paths of the plan.
func (q *query) pathAt(name string) int {
	if i, ok := q.pathIdx[name]; ok {
		return i
	}
	i := len(q.paths)
	q.paths = append(q.paths, name)
	q.values, q.words, q.lengths = append(q.values, false), append(q.words, false), append(q.lengths, false)
	q.pathIdx[name] = i

	return i
}

// hasObject reports whether a part of the snapshot holds a member of the
// object at name.
func (q *query) hasObject(name string) bool {
	if q.snap == nil {
		for _, p := range q.extPaths {
			if len(p) > len(name) && p[len(name)] == '.' && strings.HasPrefix(p, name) {
				return true
			}
		}

		return false
	}
	for _, h := range q.snap.Parts() {
		if h.MetaHasObject(name) {
			return true
		}
	}

	return false
}

// hasRest reports whether any part of the snapshot carries a _rest column.
func (q *query) hasRest() bool {
	if q.snap == nil {
		return false
	}
	for _, h := range q.snap.Parts() {
		if h.MetaHasRest() {
			return true
		}
	}

	return false
}

// hasColumn reports whether any part of the snapshot holds a column at name.
func (q *query) hasColumn(name string) bool {
	if q.snap == nil {
		return slices.Contains(q.extPaths, name)
	}
	for _, h := range q.snap.Parts() {
		if _, ok := h.MetaPathID(name); ok {
			return true
		}
	}

	return false
}

// shredDirectColumn reports whether e is an OpJSONExtract over a shredded
// object column that resolves directly to a single stored leaf column with no
// prefix columns, no _rest overflow, and no trailing array/wildcard steps.
func (q *query) shredDirectColumn(e *Expr) (col *Expr, asVariant bool, ok bool) {
	if e == nil || e.Op != OpJSONExtract || e.JSON == nil || len(e.Args) != 1 || e.Args[0] == nil {
		return nil, false, false
	}
	src := e.Args[0]
	if src.Op != OpColumn || (src.Kind != KindAny && src.Kind != vec.KindVariant) || !q.hasObject(src.Path) {
		return nil, false, false
	}
	if q.hasColumn(shred.RestPath) {
		return nil, false, false
	}
	spec := e.JSON
	if spec.Invalid || len(spec.Paths) != 1 || spec.Paths[0].Wildcard {
		return nil, false, false
	}
	steps := spec.Paths[0].Steps
	if len(steps) == 0 {
		return nil, false, false
	}
	cur := src.Path
	for _, st := range steps {
		if !st.IsKey || st.Key == "" || strings.ContainsRune(st.Key, '.') {
			return nil, false, false
		}
		if q.hasColumn(cur) {
			return nil, false, false
		}
		cur += "." + st.Key
	}
	if q.hasObject(cur) || !q.hasColumn(cur) {
		return nil, false, false
	}

	return Col(cur, KindAny), spec.AsVariant, true
}

// nonContainerJSONString reports whether b cannot equal a JSON array or object
// serialized from a shredded KindVariant leaf.
func nonContainerJSONString(b []byte) bool {
	return len(b) == 0 || (b[0] != '[' && b[0] != '{')
}

// rewriteShreddedFilter replaces filter predicates over directly-addressable
// shredded-object OpJSONExtract leaves with direct OpColumn references so both
// scan-level pushdown (sort key, token filters) and block-level predicates
// (predStrEq, predNum, predBool, predNumIn) apply without changing semantics.
func (q *query) rewriteShreddedFilter(e *Expr) *Expr {
	if e == nil || q.snap == nil {
		return e
	}
	switch e.Op {
	case OpAnd, OpOr, OpNot, OpAtLeast:
		var args []*Expr
		for i, a := range e.Args {
			ra := q.rewriteShreddedFilter(a)
			if ra != a && args == nil {
				args = make([]*Expr, len(e.Args))
				copy(args[:i], e.Args[:i])
			}
			if args != nil {
				args[i] = ra
			}
		}
		if args == nil {
			return e
		}
		cp := *e
		cp.Args = args

		return &cp
	case OpJSONExtract:
		if col, _, ok := q.shredDirectColumn(e); ok {
			return col
		}

		return e
	case OpIn:
		if len(e.Args) == 1 {
			if col, asVar, ok := q.shredDirectColumn(e.Args[0]); ok {
				if !asVar {
					for s := range e.Set {
						if !nonContainerJSONString([]byte(s)) {
							return e
						}
					}
				}
				cp := *e
				cp.Args = []*Expr{col}

				return &cp
			}
		}

		return e
	case OpInNum:
		if len(e.Args) == 1 {
			if col, _, ok := q.shredDirectColumn(e.Args[0]); ok {
				cp := *e
				cp.Args = []*Expr{col}

				return &cp
			}
		}

		return e
	case OpInSet:
		if len(e.Args) == 1 {
			if col, asVar, ok := q.shredDirectColumn(e.Args[0]); ok && asVar {
				cp := *e
				cp.Args = []*Expr{col}

				return &cp
			}
		}

		return e
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		if len(e.Args) != 2 || e.Args[0] == nil || e.Args[1] == nil {
			return e
		}
		a, b, op, flipped := e.Args[0], e.Args[1], e.Op, false
		if a.Op == OpLiteral && b.Op == OpJSONExtract {
			a, b, op, flipped = b, a, flip(op), true
		}
		if a.Op != OpJSONExtract || b.Op != OpLiteral {
			return e
		}
		col, asVar, ok := q.shredDirectColumn(a)
		if !ok {
			return e
		}
		safe := asVar ||
			b.Value.Kind == vec.KindBool ||
			b.Value.Kind == vec.KindInt ||
			b.Value.Kind == vec.KindFloat ||
			(b.Value.Kind == vec.KindString && op == OpEq && nonContainerJSONString(b.Value.Bytes))
		if !safe {
			return e
		}
		cp := *e
		if flipped {
			cp.Args = []*Expr{e.Args[0], col}
		} else {
			cp.Args = []*Expr{col, e.Args[1]}
		}

		return &cp
	}

	return e
}

// compileShreddedJSON resolves an OpJSONExtract over a shredded object column
// directly to its stored leaf subcolumn, plus any prefix columns or _rest
// overflow present in the snapshot.
func (q *query) compileShreddedJSON(col *Expr, spec *JSONSpec, depth int) (*sexpr, error) {
	if spec.Invalid {
		s := &sexpr{op: OpLiteral, depth: depth, slot: q.slots}
		q.slots++

		return s, nil
	}
	if len(spec.Paths) != 1 || spec.Paths[0].Wildcard {
		return nil, unsupported("column %q holds an object", col.Path)
	}
	steps := spec.Paths[0].Steps
	k := 0
	for k < len(steps) && steps[k].IsKey {
		if steps[k].Key == "" || strings.ContainsRune(steps[k].Key, '.') {
			return nil, unsupported("column %q holds an object", col.Path)
		}
		k++
	}
	if k == 0 {
		return nil, unsupported("column %q holds an object", col.Path)
	}
	prefixNames := make([]string, k)
	cur := col.Path
	for i := 0; i < k; i++ {
		prefixNames[i] = cur
		cur += "." + steps[i].Key
	}
	targetName := cur
	if q.hasObject(targetName) {
		return nil, unsupported("column %q holds an object", col.Path)
	}

	targetIdx := -1
	if q.hasColumn(targetName) {
		targetIdx = q.path(targetName)
	}
	var prefixes []shredPrefix
	for i := k - 1; i >= 0; i-- {
		if !q.hasColumn(prefixNames[i]) {
			continue
		}
		subSpec := &JSONSpec{
			Paths:     []JSONPath{{Steps: steps[i:]}},
			AsVariant: spec.AsVariant,
		}
		subSpec.Key = buildJSONSpecKey(subSpec)
		prefixes = append(prefixes, shredPrefix{
			path:   q.path(prefixNames[i]),
			isRoot: i == 0,
			trie:   compileJSONTrie([]*JSONSpec{subSpec}),
		})
	}
	restIdx := -1
	if q.hasColumn(shred.RestPath) {
		restIdx = q.path(shred.RestPath)
	}
	if targetIdx < 0 && len(prefixes) == 0 && restIdx < 0 {
		s := &sexpr{op: OpLiteral, depth: depth, slot: q.slots}
		q.slots++

		return s, nil
	}
	tail := steps[k:]
	var tailTrie *jsonTrie
	if len(tail) > 0 {
		tailSpec := &JSONSpec{
			Paths:     []JSONPath{{Steps: tail}},
			AsVariant: spec.AsVariant,
		}
		tailSpec.Key = buildJSONSpecKey(tailSpec)
		tailTrie = compileJSONTrie([]*JSONSpec{tailSpec})
	}
	s := &sexpr{
		op: opShredJSON,
		shred: &shredJSONPlan{
			target:    targetIdx,
			targetKey: targetName,
			tail:      tail,
			tailTrie:  tailTrie,
			prefixes:  prefixes,
			restPath:  restIdx,
			asVariant: spec.AsVariant,
		},
		json:   spec,
		strict: true,
		depth:  depth,
		slot:   q.slots,
		kinds:  spec.resultKinds(),
	}
	q.slots++

	return s, nil
}

// objectMembers returns the plan path numbers of every stored member of the
// object at name across the snapshot.
func (q *query) objectMembers(name string) []int {
	if q.snap == nil {
		if len(q.extPaths) == 0 {
			return nil
		}
		if ids, ok := q.objects[name]; ok {
			return ids
		}
		var ids []int
		seen := map[int]bool{}
		for _, pName := range q.extPaths {
			if len(pName) > len(name) && pName[len(name)] == '.' && strings.HasPrefix(pName, name) {
				p := q.pathAt(pName)
				if !seen[p] {
					seen[p] = true
					ids = append(ids, p)
				}
			}
		}
		if q.objects == nil {
			q.objects = map[string][]int{}
		}
		q.objects[name] = ids

		return ids
	}
	if ids, ok := q.objects[name]; ok {
		return ids
	}
	var ids []int
	seen := map[int]bool{}
	for _, h := range q.snap.Parts() {
		paths := h.MetaPaths()
		for _, id := range h.MetaObjectPaths(name) {
			p := q.pathAt(paths[id])
			if !seen[p] {
				seen[p] = true
				ids = append(ids, p)
			}
		}
	}
	if q.objects == nil {
		q.objects = map[string][]int{}
	}
	q.objects[name] = ids

	return ids
}

func (q *query) deeper(depth int) {
	if depth+1 > q.depth {
		q.depth = depth + 1
	}
}

func (q *query) columnExpr(e *Expr, depth int, allowObject bool) (*sexpr, error) {
	if e.Kind > vec.KindVariant {
		return nil, unsupported("column %q of unknown kind", e.Path)
	}
	if !allowObject && (e.Kind == KindAny || e.Kind == vec.KindVariant) && q.hasObject(e.Path) {
		return nil, unsupported("column %q holds an object", e.Path)
	}
	s := &sexpr{op: OpColumn, path: q.path(e.Path), kind: e.Kind, kinds: kindBit(e.Kind), ints: e.Kind == vec.KindInt, depth: depth}
	if e.Kind == KindAny {
		s.kinds = allKinds
	}

	return s, nil
}

func (q *query) presenceColumnExpr(e *Expr, depth int) (*sexpr, error) {
	if e.Kind > vec.KindVariant {
		return nil, unsupported("column %q of unknown kind", e.Path)
	}
	s := &sexpr{op: OpColumn, path: q.pathAt(e.Path), kind: e.Kind, kinds: kindBit(e.Kind), depth: depth}
	if e.Kind == KindAny {
		s.kinds = allKinds | nullBit
	}

	return s, nil
}

func (q *query) lengthColumnExpr(e *Expr, depth int) (*sexpr, error) {
	if e.Kind > vec.KindVariant {
		return nil, unsupported("column %q of unknown kind", e.Path)
	}
	if (e.Kind == KindAny || e.Kind == vec.KindVariant) && q.hasObject(e.Path) {
		return nil, unsupported("column %q holds an object", e.Path)
	}
	var p int
	if e.Kind == KindAny || e.Kind == vec.KindString {
		p = q.lengthPath(e.Path)
	} else {
		p = q.path(e.Path)
	}
	s := &sexpr{op: OpColumn, path: p, kind: e.Kind, kinds: kindBit(e.Kind), ints: e.Kind == vec.KindInt, depth: depth}
	if e.Kind == KindAny {
		s.kinds = allKinds
	}

	return s, nil
}

// objectPresenceFunc reports whether the named IR function gives the same
// result for every object, so member presence suffices without reconstructing
// the object's fields.
func objectPresenceFunc(name string) bool {
	switch name {
	case "typeof", "typeof(any)", "typeof(object)",
		"is_empty", "is_empty(any)", "is_empty(object)",
		"is_blank", "is_blank(any)", "is_blank(object)",
		"is_null", "is_null(any)", "is_null(object)":
		return true
	}

	return false
}

// scanExpr binds a value expression to the table's paths; readsObject is set
// when the caller inspects object values rather than scalars alone.
func (q *query) scanExpr(e *Expr, depth int, readsObject bool) (*sexpr, error) {
	if e == nil {
		return nil, unsupported("missing expression")
	}
	inOp := e.Op == OpIn || e.Op == OpInNum || e.Op == OpInSet
	switch e.Op {
	case opBM25:
		var err error
		e, err = q.bindScore(e)
		if err != nil {
			return nil, err
		}
	case OpIn:
		e = inCall(e)
	case OpInNum:
		e = inNumCall(e)
	case OpInSet:
		e = inSetCall(e)
	}
	q.deeper(depth)
	switch e.Op {
	case OpColumn:
		return q.columnExpr(e, depth, !readsObject)
	case OpLiteral:
		s := &sexpr{op: OpLiteral, lit: e.Value, ints: e.Value.Kind == vec.KindInt, depth: depth, slot: q.slots}
		if !e.Value.IsNull() {
			s.kinds = kindBit(e.Value.Kind)
		}
		q.slots++

		return s, nil
	}
	if e.Op == OpFunc {
		if e.NewFunc == nil || len(e.Args) == 0 {
			return nil, unsupported("a function without an implementation or without arguments")
		}
		kinds := uint8(allKinds)
		if e.Kind >= vec.KindBool && e.Kind <= vec.KindVariant {
			kinds = kindBit(e.Kind)
		}
		s := &sexpr{op: OpFunc, newFunc: e.NewFunc, fn: q.funcs, name: e.Name, strict: e.Strict, depth: depth, slot: q.slots, kinds: kinds}
		q.slots++
		q.funcs++
		for i, a := range e.Args {
			var arg *sexpr
			var err error
			if i == 0 && len(e.Args) == 1 && a != nil && a.Op == OpColumn && a.Kind == KindAny && objectPresenceFunc(e.Name) {
				q.deeper(depth + 1 + i)
				arg, err = q.columnExpr(a, depth+1+i, true)
				if err != nil {
					return nil, err
				}
				arg.kinds |= nullBit
				arg.members = q.objectMembers(a.Path)
				if len(arg.members) > 0 {
					arg.slot = q.slots
					q.slots++
				}
			} else {
				arg, err = q.scanExpr(a, depth+1+i, !inOp)
				if err != nil {
					return nil, err
				}
				// A non-strict function may tell a null from a field that is
				// not there.
				if !e.Strict && arg.op == OpColumn && arg.kind == KindAny {
					arg.kinds |= nullBit
				}
			}
			s.args = append(s.args, arg)
		}

		return s, nil
	}
	if e.Op == OpStreamCol {
		if q.stream == nil || e.StreamCol < 0 || e.StreamCol >= len(q.stream.outs) {
			return nil, unsupported("invalid stream column %d", e.StreamCol)
		}
		kinds := e.StreamKinds
		if kinds == 0 {
			kinds = allKinds
		}
		s := &sexpr{
			op:        OpStreamCol,
			streamCol: int32(e.StreamCol),
			depth:     depth,
			slot:      q.slots,
			kinds:     kinds,
			ints:      kinds == kindBit(vec.KindInt),
		}
		q.slots++

		return s, nil
	}
	if e.Op == OpLookup {
		if e.Lookup == nil || len(e.Args) == 0 || len(e.Args) != e.Lookup.NumKeys() {
			return nil, unsupported("invalid lookup expression")
		}
		if e.LookupCol != LookupMatchCol && (e.LookupCol < 0 || e.LookupCol >= e.Lookup.NumCols()) {
			return nil, unsupported("invalid lookup column %d", e.LookupCol)
		}
		s := &sexpr{
			op:          OpLookup,
			lookup:      e.Lookup,
			lookupCol:   int32(e.LookupCol),
			lookupField: e.LookupField,
			strict:      !e.Lookup.MatchNullKeys(),
			depth:       depth,
			slot:        q.slots,
			kinds:       e.Lookup.ColKinds(e.LookupCol),
		}
		q.slots++
		for i, a := range e.Args {
			arg, err := q.scanExpr(a, depth+1+i, false)
			if err != nil {
				return nil, err
			}
			s.args = append(s.args, arg)
		}

		return s, nil
	}
	if e.Op == OpExtract {
		if e.Regex == nil || (e.Regex.Re == nil && e.Regex.Prog == nil) || len(e.Args) != 1 || e.Args[0] == nil {
			return nil, unsupported("invalid regex extract expression")
		}
		prog, err := ensureRegexProg(e.Regex)
		if err != nil || e.Group < 0 || e.Group > prog.NumSubexp() {
			return nil, unsupported("invalid regex extract expression")
		}
		arg, err := q.scanExpr(e.Args[0], depth+1, true)
		if err != nil {
			return nil, err
		}
		s := &sexpr{
			op:          OpExtract,
			regex:       e.Regex,
			regexProg:   prog,
			group:       e.Group,
			emptyOnMiss: e.EmptyOnMiss,
			irText:      e.IRText,
			strict:      !e.EmptyOnMiss,
			depth:       depth,
			slot:        q.slots,
			kinds:       kindBit(vec.KindString),
			args:        []*sexpr{arg},
		}
		q.slots++
		q.hasExtract = true

		return s, nil
	}
	if e.Op == OpRegexpReplace {
		if e.Replace == nil || len(e.Args) != 1 || e.Args[0] == nil {
			return nil, unsupported("invalid regexp replace expression")
		}
		rc, err := ensureReplacer(e.Replace)
		if err != nil {
			return nil, unsupported("invalid regexp replace expression")
		}
		arg, err := q.scanExpr(e.Args[0], depth+1, true)
		if err != nil {
			return nil, err
		}
		s := &sexpr{
			op:       OpRegexpReplace,
			replace:  e.Replace,
			replacer: rc,
			strict:   true,
			depth:    depth,
			slot:     q.slots,
			kinds:    kindBit(vec.KindString),
			args:     []*sexpr{arg},
		}
		q.slots++

		return s, nil
	}
	if e.Op == OpJSONExtract {
		if e.JSON == nil || len(e.Args) != 1 || e.Args[0] == nil {
			return nil, unsupported("invalid json_extract expression")
		}
		if col := e.Args[0]; col.Op == OpColumn && (col.Kind == KindAny || col.Kind == vec.KindVariant) &&
			(q.hasObject(col.Path) || (!q.hasColumn(col.Path) && q.hasColumn(shred.RestPath))) {
			return q.compileShreddedJSON(col, e.JSON, depth)
		}
		arg, err := q.scanExpr(e.Args[0], depth+1, true)
		if err != nil {
			return nil, err
		}
		s := &sexpr{
			op:     OpJSONExtract,
			json:   e.JSON,
			strict: true,
			depth:  depth,
			slot:   q.slots,
			kinds:  e.JSON.resultKinds(),
			args:   []*sexpr{arg},
		}
		q.slots++
		q.hasJSONExtract = true

		return s, nil
	}
	least, most := arity(e.Op)
	if least == 0 {
		return nil, unsupported("expression is not a value")
	}
	if len(e.Args) < least || (most >= 0 && len(e.Args) > most) {
		return nil, unsupported("wrong number of arguments")
	}
	s := &sexpr{op: e.Op, pat: e.Pattern, strict: strict(e.Op), depth: depth, slot: q.slots}
	q.slots++
	switch e.Op {
	case OpHourOfDay, OpMinuteOfHour, OpSecondOfMinute, OpDayOfMonth, OpMonthOfYear, OpYear,
		OpAdd, OpSub, OpNeg, OpMul, OpDiv, OpMod, OpBin:
		s.ints = true
	}
	for i, a := range e.Args {
		var arg *sexpr
		var err error
		if (e.Op == OpIsNull || e.Op == OpIsMissing) && a != nil && a.Op == OpColumn {
			q.deeper(depth + 1 + i)
			arg, err = q.presenceColumnExpr(a, depth+1+i)
			if err != nil {
				return nil, err
			}
			if e.Op == OpIsMissing && (arg.kind == KindAny || arg.kind == vec.KindVariant) {
				arg.members = q.objectMembers(a.Path)
			}
		} else if e.Op == OpByteLength && a != nil && a.Op == OpColumn {
			q.deeper(depth + 1 + i)
			arg, err = q.lengthColumnExpr(a, depth+1+i)
			if err != nil {
				return nil, err
			}
		} else {
			childReadsObject := false
			switch e.Op {
			case OpIsNull, OpIsMissing, OpLength, OpByteLength, OpConcat, OpLower, OpUpper, OpSubstr:
				childReadsObject = true
			case OpIf:
				childReadsObject = i > 0 && readsObject
			case OpCase:
				childReadsObject = (i%2 == 1 || i == len(e.Args)-1) && readsObject
			case OpCoalesce:
				childReadsObject = readsObject
			}
			arg, err = q.scanExpr(a, depth+1+i, childReadsObject)
			if err != nil {
				return nil, err
			}
		}
		s.ints = s.ints && arg.ints
		s.args = append(s.args, arg)
	}
	s.kinds = resultKinds(e.Op, s.args)
	if e.Op == OpBin && len(s.args) == 2 && s.args[1].op == OpLiteral && s.args[1].lit.Kind == vec.KindInt && s.args[1].lit.Int > 0 {
		s.bin = makeBinDiv(s.args[1].lit.Int)
	}
	if e.Op == OpLength || e.Op == OpByteLength {
		a := s.args[0]
		s.ints = a.op == OpColumn || a.op == OpLiteral || a.ints
	}
	if s.ints {
		s.kinds = kindBit(vec.KindInt)
	}

	return s, nil
}

type predKind uint8

const (
	predConst predKind = iota
	predAnd
	predOr
	predNot
	// predAtLeast is true where at least need of its arguments are.
	predAtLeast
	// predStrEq compares a string column with a literal for equality.
	predStrEq
	// predStr applies any other string comparison or a text match.
	predStr
	predNum
	// predNumIn tests integer and float columns against a NumberSet.
	predNumIn
	predBool
	// predInts compares two integer expressions row by row.
	predInts
	// predExpr is true where a scalar expression gives true.
	predExpr
	// predHas is true where a path holds a value of one of the kinds of a
	// set, or where it holds none of them when ne is set.
	predHas
	// predAny is true where any string column of the block matches a
	// pattern.
	predAny
)

// pred is a filter node bound to the table's paths.
type pred struct {
	kind    predKind
	op      Op
	path    int
	members []int
	lit     Value
	pat     tokenfilter.Pattern
	// tokens holds the hashes of the tokens that a string matching the
	// pattern has, and tokenWords their words, the bytes that an index of
	// words keys them by; numbered is set when the pattern is a word of
	// digits, which the numbers of a row match as well, and number is what
	// it spells.
	tokens     []uint64
	prefixes   []uint64
	ngrams     []uint64
	chars      []uint64
	tokenWords [][]byte
	number     int64
	numbered   bool
	// word, when exact is set, is the one word that a string holds exactly
	// when it matches, a whole word: lists of its rows answer it. prefix,
	// when prefixed is set, is the folded single-token prefix that a string
	// holds when it matches; prefixIK marks an all-ASCII prefix containing
	// 'i' or 'k', which falls back to text if matched words are non-ASCII.
	word      []byte
	exact     bool
	prefix    []byte
	prefixed  bool
	prefixIK  bool
	wordPat   bool
	wordPatIK bool
	exactSub  []byte
	args      []*pred
	// onInt and onFloat say which numeric columns a predNum reads; lo, hi
	// and ne state the comparison for integers, and none that no integer
	// satisfies it.
	onInt, onFloat bool
	lo, hi         int64
	ne, none       bool
	f              float64
	left, right    *sexpr
	// kinds is the set of kinds a predHas looks for.
	kinds uint8
	// need is the number of its arguments that a predAtLeast asks for.
	need int
	// cost orders the arguments of an And, cheapest first.
	cost int
	// set holds the strings of a predStr for OpIn.
	set map[string]struct{}
	// nums holds the numbers of a predNumIn for OpInNum.
	nums *NumberSet
	// vset holds the immutable set of a predStr for OpInSet.
	vset *ValueSet
	// not negates membership in predNumIn and OpInSet.
	not bool
	// words holds, for a predOr, its arguments that search one column for an
	// ASCII word, by column, for a block to search in one pass.
	words []wordPass
	// within makes a predNot the complement of its argument within the rows
	// that hold a string at path, as a field search under NOT is.
	within bool
	// probe, when not zero, numbers a text match whose tokens the token
	// filters of an opened block can rule out. An equality goes without:
	// its column's dictionary answers it for less than the filter pages
	// cost to read. id numbers each filter node in q.filter (1..q.predCount)
	// for per-block decide verdict caching.
	probe int
	id    int
	// lowerFallback holds the scalar predExpr fallback for an OpMatch over
	// lower(col) when a block contains a variant column at path or non-ASCII
	// strings that could fold U+0130/U+212A or invalid UTF-8 differently.
	lowerFallback *pred
	// restFallback holds the scalar predExpr fallback used only on blocks that
	// carry a _rest overflow column.
	restFallback   *pred
	lowerAnyKind   bool
	lowerASCIISafe bool
}

// stringInOrCost reports whether args is a per-kind string IN disjunction on
// one column path (one OpIn/OpInSet plus numeric-set checks on the same path)
// and returns the string predicate's cost. Only one kind matches per row, and
// on string-only blocks decide settles the numeric branches in O(1).
func stringInOrCost(args []*pred) (int, bool) {
	if len(args) < 2 {
		return 0, false
	}
	path := -1
	strCost := -1
	for _, a := range args {
		switch {
		case a.kind == predStr && (a.op == OpIn || a.op == OpInSet):
			if strCost >= 0 {
				return 0, false
			}
			strCost = a.cost
		case a.kind == predNumIn:
		default:
			return 0, false
		}
		if path < 0 {
			path = a.path
		} else if a.path != path {
			return 0, false
		}
	}

	return strCost, strCost >= 0
}

// longestToken returns the length of the longest token that a text match
// requires, or 0 for another node.
func longestToken(p *pred) int {
	if p.kind != predStr || p.op != OpMatch {
		return 0
	}

	return p.pat.LongestToken()
}

// minPass is the fewest surviving unlisted words of one column that an Or
// searches in a single tokenfilter.Words pass rather than per-word passes.
// On BenchmarkWords (16,384 log-like 80-byte values, scalar SWAR), one pass
// beats per-word from k=2 upward for both rare (12.4 vs 2.5 GB/s at k=2,
// 5.3 vs 0.8 GB/s at k=8) and frequent sets (4.8 vs 1.9 GB/s at k=2, 2.3 vs
// 0.4 GB/s at k=8), and grouping from k=2 also enables listed-first entry
// bitset accumulation on indexed blocks.
const minPass = 2

// wordPass is the arguments of an Or that search the string column at
// path for an ASCII word or case-folded ASCII substring each, and their
// single-pass matcher.
type wordPass struct {
	path       int
	args       []int
	words      *tokenfilter.Words
	substrings bool
}

// wordGroups returns the groups of at least minPass arguments of an Or that
// search one column for ASCII words or for case-folded ASCII substrings of
// length >= 2.
func wordGroups(args []*pred) []wordPass {
	var groups []wordPass
	var needles [][]string
	for i, a := range args {
		if a.kind != predStr || a.op != OpMatch || a.lowerFallback != nil {
			continue
		}
		w, ok := a.pat.ASCIIWord()
		substrings := false
		if !ok {
			w, ok = a.pat.ASCIISubstring()
			if !ok || len(w) < 2 {
				continue
			}
			substrings = true
		}
		g := slices.IndexFunc(groups, func(g wordPass) bool {
			return g.path == a.path && g.substrings == substrings && len(g.args) < tokenfilter.MaxWords
		})
		if g < 0 {
			g = len(groups)
			groups = append(groups, wordPass{path: a.path, substrings: substrings})
			needles = append(needles, nil)
		}
		groups[g].args = append(groups[g].args, i)
		needles[g] = append(needles[g], w)
	}
	out := groups[:0]
	for g := range groups {
		if len(groups[g].args) >= minPass {
			if groups[g].substrings {
				groups[g].words = tokenfilter.NewSubstrings(needles[g])
			} else {
				groups[g].words = tokenfilter.NewWords(needles[g])
			}
			out = append(out, groups[g])
		}
	}

	return out
}

// newProbe numbers a filter node whose tokens an opened block's token
// filters can rule out.
func (q *query) newProbe() int {
	q.probes++

	return q.probes
}

func (q *query) numberPreds(p *pred) {
	if p == nil || p.id != 0 {
		return
	}
	q.predCount++
	p.id = q.predCount
	for _, a := range p.args {
		q.numberPreds(a)
	}
	if p.lowerFallback != nil {
		q.numberPreds(p.lowerFallback)
	}
	if p.restFallback != nil {
		q.numberPreds(p.restFallback)
	}
}

// presence returns the filter node for Exists, IsNull or IsMissing of a
// column, which block statistics can settle.
func (q *query) presence(e *Expr) *pred {
	col := e.Args[0]
	if len(e.Args) != 1 || col == nil || col.Op != OpColumn || col.Kind > vec.KindVariant {
		return nil
	}
	if e.Op == OpIsNull && col.Kind != KindAny {
		return &pred{kind: predConst}
	}
	p := &pred{kind: predHas, path: q.pathAt(col.Path), kinds: kindBit(col.Kind), ne: e.Op == OpIsMissing, cost: 1}
	switch {
	case col.Kind == KindAny && e.Op == OpIsNull:
		p.kinds = nullBit
	case col.Kind == KindAny:
		p.kinds = allKinds | nullBit
		p.members = q.objectMembers(col.Path)
	case col.Kind == vec.KindVariant:
		p.members = q.objectMembers(col.Path)
	}

	return p
}

func (q *query) pred(e *Expr, depth int) (*pred, error) {
	p, err := q.predInner(e, depth)
	if err != nil || p == nil || q.restPath < 0 {
		return p, err
	}
	q.attachRestFallback(p, e, depth)

	return p, nil
}

// attachRestFallback compiles a scalar predExpr fallback for leaf predicates
// when the snapshot carries a _rest overflow column. Blocks without _rest never
// touch restFallback; blocks with _rest probe restTokens (if any) and fall back
// to restFallback so overflowed fields evaluate identically to native columns.
func (q *query) attachRestFallback(p *pred, e *Expr, depth int) {
	if p.restFallback != nil || e == nil {
		return
	}
	switch e.Op {
	case OpAnd, OpOr, OpAtLeast, OpMatchAny, OpLiteral:
		return
	case OpNot:
		if !p.within {
			return
		}
	}
	if p.kind == predConst || p.kind == predExpr || p.kind == predInts {
		return
	}
	if p.kind != predOr && (p.path == q.restPath || (p.path >= 0 && p.path < len(q.paths) && q.paths[p.path] == part.TimePath)) {
		return
	}
	if p.kind == predStrEq && p.lit.Kind == vec.KindString && len(p.lit.Bytes) > 0 && len(p.tokens) == 0 {
		p.tokens = tokenfilter.AppendHashesLongestFirst(nil, p.lit.Bytes)
	}
	if fb, err := q.predExpr(e, depth); err == nil {
		p.restFallback = fb
	}
}

func (q *query) predInner(e *Expr, depth int) (*pred, error) {
	if e == nil {
		return nil, unsupported("missing filter expression")
	}
	q.deeper(depth)
	switch e.Op {
	case OpAnd, OpOr:
		kind := predAnd
		if e.Op == OpOr {
			kind = predOr
		}
		args, err := q.appendFlatPredArgs(e.Op, kind, e.Args, depth, make([]*pred, 0, flatExprCount(e.Op, e.Args)))
		if err != nil {
			return nil, err
		}
		if kind == predAnd {
			args = mergeRanges(args)
			if len(args) == 1 {
				return args[0], nil
			}
			slices.SortStableFunc(args, comparePredCost)
		} else if len(args) == 1 {
			return args[0], nil
		}
		p := &pred{kind: kind, args: args}
		for _, arg := range p.args {
			p.cost += arg.cost
		}
		if kind == predOr {
			if cost, ok := stringInOrCost(p.args); ok {
				p.cost = cost
			}
			if len(p.args) <= 64 {
				p.words = wordGroups(p.args)
			}
		}

		return p, nil
	case OpNot:
		if len(e.Args) != 1 {
			return nil, unsupported("not takes one argument")
		}
		arg, err := q.pred(e.Args[0], depth)
		if err != nil {
			return nil, err
		}

		if arg.kind == predNot && !arg.within {
			return arg.args[0], nil
		}

		return &pred{kind: predNot, args: []*pred{arg}, cost: arg.cost}, nil
	case OpAtLeast:
		if len(e.Args) > MaxAtLeast {
			return nil, unsupported("more than %d alternatives to count", MaxAtLeast)
		}
		p := &pred{kind: predAtLeast, need: int(min(e.Value.Int, MaxAtLeast+1))}
		for _, a := range e.Args {
			arg, err := q.pred(a, depth+1)
			if err != nil {
				return nil, err
			}
			p.args = append(p.args, arg)
			p.cost += arg.cost
		}

		return p, nil
	case OpMatch:
		if len(e.Args) != 1 || e.Args[0] == nil {
			return nil, unsupported("match takes one argument")
		}
		if e.Args[0].Op != OpColumn {
			if p, ok, err := q.lowerMatchPred(e, depth); ok || err != nil {
				return p, err
			}

			return q.predExpr(e, depth)
		}
		col := e.Args[0]
		if col.Kind != vec.KindString && col.Kind != KindAny {
			return &pred{kind: predConst}, nil
		}

		p := &pred{
			kind: predStr, op: OpMatch, pat: e.Pattern,
			tokens: e.Pattern.Tokens(nil), prefixes: e.Pattern.PrefixHashes(nil),
			ngrams: e.Pattern.NgramHashes(nil), chars: e.Pattern.CharHashes(nil),
			tokenWords: e.Pattern.AppendTokenWords(nil), cost: 16,
		}
		p.exactSub, _ = e.Pattern.ExactSubstring()
		if len(p.tokens) != 0 {
			p.probe = q.newProbe()
			p.word, p.exact = e.Pattern.AppendWord(nil)
		} else if pre, ok := e.Pattern.AppendPrefix(nil); ok {
			p.prefix, p.prefixed, p.prefixIK = pre, true, e.Pattern.PrefixHasIK()
			p.probe = q.newProbe()
		} else {
			if len(p.prefixes) != 0 || len(p.ngrams) != 0 {
				p.probe = q.newProbe()
			}
			if e.Pattern.IsWordPattern() {
				p.wordPat = true
				p.wordPatIK = e.Pattern.WordPatternHasIK()
				if p.probe == 0 {
					p.probe = q.newProbe()
				}
			}
		}
		// A whole word, single-token prefix, or single-token pattern is looked
		// up in the lists; another match with tokens, as a phrase, narrows the
		// values to test by their lists and reads text pages, so it stays
		// costlier than a selective OpInSet.
		switch {
		case p.exact, p.prefixed, p.wordPat:
			p.path = q.wordPath(col.Path)
		case len(p.tokens) != 0:
			p.path = q.path(col.Path)
			q.wordPath(col.Path)
			p.cost = 28
		default:
			p.path = q.path(col.Path)
			p.cost = 28
		}

		return p, nil
	case OpIn:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == OpJSONExtract {
			return q.predExpr(e, depth)
		}
		if len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != OpColumn {
			return nil, unsupported("a list holds a column")
		}
		col := e.Args[0]
		if (col.Kind != vec.KindString && col.Kind != KindAny) || len(e.Set) == 0 {
			return &pred{kind: predConst}, nil
		}

		return &pred{kind: predStr, op: OpIn, path: q.path(col.Path), set: e.Set, cost: 2}, nil
	case OpInNum:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == OpJSONExtract {
			return q.predExpr(e, depth)
		}
		if len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != OpColumn {
			return nil, unsupported("a numeric list holds a column")
		}
		col := e.Args[0]
		if !e.Not && (e.Nums == nil || e.Nums.Empty()) {
			return &pred{kind: predConst}, nil
		}
		onInt := (col.Kind == vec.KindInt || col.Kind == KindAny) && (e.Not || e.Nums.HasInts())
		onFloat := (col.Kind == vec.KindFloat || col.Kind == KindAny) && (e.Not || e.Nums.HasFloats())
		if !onInt && !onFloat {
			return &pred{kind: predConst}, nil
		}

		return &pred{
			kind: predNumIn, op: OpInNum, path: q.path(col.Path),
			onInt: onInt, onFloat: onFloat, nums: e.Nums, not: e.Not, cost: 3,
		}, nil
	case OpInSet:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == OpJSONExtract {
			return q.predExpr(e, depth)
		}
		if len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != OpColumn {
			return nil, unsupported("a value set holds a column")
		}
		col := e.Args[0]
		if col.Kind != vec.KindString && col.Kind != KindAny {
			return &pred{kind: predConst}, nil
		}
		if e.ValueSet == nil || e.ValueSet.StringLen() == 0 {
			if !e.Not {
				return &pred{kind: predConst}, nil
			}

			return &pred{kind: predHas, path: q.pathAt(col.Path), kinds: kindBit(vec.KindString), cost: 1}, nil
		}

		cost := 2
		if e.ValueSet.Len() > 256 {
			cost = 24
			if e.Not {
				cost = 32
			}
		}

		return &pred{kind: predStr, op: OpInSet, path: q.path(col.Path), vset: e.ValueSet, not: e.Not, cost: cost}, nil
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		if len(e.Args) != 2 || e.Args[0] == nil || e.Args[1] == nil {
			return nil, unsupported("a comparison takes two arguments")
		}
		if m := falseMatch(e); m != nil {
			arg, err := q.pred(m, depth)
			if err != nil {
				return nil, err
			}

			return &pred{kind: predNot, within: true, path: arg.path, args: []*pred{arg}, cost: arg.cost}, nil
		}

		return q.comparison(e.Op, e.Args[0], e.Args[1], depth)
	case OpColumn:
		if e.Kind != vec.KindBool && e.Kind != KindAny {
			return &pred{kind: predConst}, nil
		}

		return &pred{kind: predBool, op: OpEq, path: q.path(e.Path), lit: Value{Kind: vec.KindBool, Bool: true}, cost: 2}, nil
	case OpLiteral:
		if e.Value.Kind != vec.KindBool {
			return nil, unsupported("a filter literal must be a boolean")
		}

		return &pred{kind: predConst, lit: e.Value}, nil
	case OpMatchAny:
		p := &pred{
			kind: predAny, pat: e.Pattern,
			tokens: e.Pattern.Tokens(nil), prefixes: e.Pattern.PrefixHashes(nil),
			ngrams: e.Pattern.NgramHashes(nil), chars: e.Pattern.CharHashes(nil),
			tokenWords: e.Pattern.AppendTokenWords(nil), cost: 64,
		}
		p.exactSub, _ = e.Pattern.ExactSubstring()
		p.number, p.numbered = e.Pattern.Number()
		p.word, p.exact = e.Pattern.AppendWord(nil)
		if !p.exact {
			if pre, ok := e.Pattern.AppendPrefix(nil); ok {
				p.prefix, p.prefixed, p.prefixIK = pre, true, e.Pattern.PrefixHasIK()
			} else if e.Pattern.IsWordPattern() {
				p.wordPat = true
				p.wordPatIK = e.Pattern.WordPatternHasIK()
			}
		}
		if len(p.tokens) != 0 || len(p.prefixes) != 0 || len(p.ngrams) != 0 || p.numbered || p.wordPat {
			p.probe = q.newProbe()
		}

		return p, nil
	case OpIsNull, OpIsMissing:
		if len(e.Args) == 1 {
			if p := q.presence(e); p != nil {
				return p, nil
			}
		}
	}
	if least, _ := arity(e.Op); least == 0 && e.Op != OpFunc {
		return nil, unsupported("expression is not a filter")
	}

	return q.predExpr(e, depth)
}

// falseMatch returns the match of a string column that e, an equality of
// it with false, asks to be false, or nil. A match gives no value where the
// column holds no string, so the equality holds where the column holds a
// string without the pattern, which is how a field search reads under NOT.
func falseMatch(e *Expr) *Expr {
	if e.Op != OpEq {
		return nil
	}
	m, lit := e.Args[0], e.Args[1]
	if m.Op == OpLiteral {
		m, lit = lit, m
	}
	if m.Op != OpMatch || lit.Op != OpLiteral || lit.Value.Kind != vec.KindBool || lit.Value.Bool ||
		len(m.Args) != 1 || m.Args[0] == nil || m.Args[0].Op != OpColumn ||
		(m.Args[0].Kind != vec.KindString && m.Args[0].Kind != KindAny) {
		return nil
	}

	return m
}

// predExpr returns the filter node that is true where the scalar expression
// e gives true.
func (q *query) predExpr(e *Expr, depth int) (*pred, error) {
	s, err := q.scanExpr(e, depth+1, false)
	if err != nil {
		return nil, err
	}
	if s.kinds&kindBit(vec.KindBool) == 0 {
		return &pred{kind: predConst}, nil
	}

	return &pred{kind: predExpr, left: s, cost: 12}, nil
}

func flatExprCount(op Op, args []*Expr) int {
	n := 0
	for _, a := range args {
		if a != nil && a.Op == op {
			n += flatExprCount(op, a.Args)
		} else {
			n++
		}
	}

	return n
}

func comparePredCost(a, b *pred) int {
	if a.cost != b.cost {
		return cmp.Compare(a.cost, b.cost)
	}
	// Of two words, the longer is rarer as a rule: a block searched for it
	// first leaves fewer rows to search for the other.
	return cmp.Compare(longestToken(b), longestToken(a))
}

// appendFlatPredArgs compiles the children of an OpAnd or OpOr expression
// into dst, flattening nested nodes of the same operator before range merging,
// cost sorting, or word-group construction.
func (q *query) appendFlatPredArgs(op Op, kind predKind, args []*Expr, depth int, dst []*pred) ([]*pred, error) {
	for _, a := range args {
		if a == nil {
			return nil, unsupported("missing filter expression")
		}
		if a.Op == op {
			var err error
			dst, err = q.appendFlatPredArgs(op, kind, a.Args, depth, dst)
			if err != nil {
				return nil, err
			}

			continue
		}
		arg, err := q.pred(a, depth+1)
		if err != nil {
			return nil, err
		}
		// Preserve a child node that carries its own _rest scalar fallback
		// (such as either() over a KindAny comparison) so _rest blocks still
		// dispatch through that fallback.
		if arg.kind == kind && arg.restFallback == nil {
			dst = append(dst, arg.args...)
		} else {
			dst = append(dst, arg)
		}
	}

	return dst, nil
}

// mergeRanges folds the integer range comparisons of one column among the
// arguments of an And into one, so that a block is read once for them.
func mergeRanges(args []*pred) []*pred {
	n := 0
	for _, a := range args {
		if a.kind == predNum && a.onInt && !a.onFloat && !a.ne && a.restFallback == nil {
			merged := false
			for _, b := range args[:n] {
				if b.kind != predNum || b.path != a.path || !b.onInt || b.onFloat || b.ne || b.restFallback != nil {
					continue
				}
				b.lo, b.hi, b.none = max(b.lo, a.lo), min(b.hi, a.hi), b.none || a.none
				b.none = b.none || b.lo > b.hi
				merged = true

				break
			}
			if merged {
				continue
			}
		}
		args[n] = a
		n++
	}

	return args[:n]
}

// flip returns the comparison that holds for (b, a) when op holds for (a, b).
func flip(op Op) Op {
	switch op {
	case OpLt:
		return OpGt
	case OpLe:
		return OpGe
	case OpGt:
		return OpLt
	case OpGe:
		return OpLe
	}

	return op
}

func (q *query) comparison(op Op, a, b *Expr, depth int) (*pred, error) {
	if a.Op == OpLiteral && b.Op == OpColumn {
		a, b, op = b, a, flip(op)
	}
	if a.Op != OpColumn || b.Op != OpLiteral {
		left, err := q.scanExpr(a, depth+1, false)
		if err != nil {
			return nil, err
		}
		right, err := q.scanExpr(b, depth+2, false)
		if err != nil {
			return nil, err
		}
		if !left.ints || !right.ints {
			return q.predExpr(pair(op, a, b), depth)
		}

		return &pred{kind: predInts, op: op, left: left, right: right, cost: 8}, nil
	}
	any := a.Kind == KindAny
	switch b.Value.Kind {
	case vec.KindString:
		var p *pred
		if a.Kind == vec.KindString || any {
			var path int
			if (op == OpEq || op == OpNe) && len(b.Value.Bytes) == 0 {
				path = q.lengthPath(a.Path)
			} else {
				path = q.path(a.Path)
			}
			p = &pred{kind: predStr, op: op, path: path, lit: b.Value, cost: 4}
			if op == OpEq {
				p.kind, p.cost = predStrEq, 1
			} else if op == OpNe && len(b.Value.Bytes) > 0 {
				if hashes := tokenfilter.AppendHashesLongestFirst(nil, b.Value.Bytes); len(hashes) != 0 {
					p.tokens = hashes
					p.probe = q.newProbe()
				}
			}
		}
		// The numbers of the column compare with the number the string
		// holds.
		if n, ok := numberText(b.Value.Bytes); ok {
			p = either(p, q.numberComparison(op, a, n))
		}
		if p == nil {
			return &pred{kind: predConst}, nil
		}

		return p, nil
	case vec.KindInt, vec.KindFloat:
		p := q.numberComparison(op, a, b.Value)
		// The strings of the column compare as the numbers they hold.
		if a.Kind == vec.KindString || any {
			p = either(p, &pred{kind: predStr, op: op, path: q.path(a.Path), lit: b.Value, cost: 5})
		}
		if p == nil {
			return &pred{kind: predConst}, nil
		}

		return p, nil
	case vec.KindBool:
		if op != OpEq && op != OpNe {
			return nil, unsupported("booleans compare for equality only")
		}
		if a.Kind != vec.KindBool && !any {
			return &pred{kind: predConst}, nil
		}

		return &pred{kind: predBool, op: op, path: q.path(a.Path), lit: b.Value, cost: 2}, nil
	case vec.KindNull, KindAny:
		return &pred{kind: predConst}, nil
	}

	return nil, unsupported("comparison with a literal of kind %s", b.Value.Kind)
}

// numberComparison returns the filter node that compares the integers and
// floats of a column with a number, or nil for a column of another kind.
func (q *query) numberComparison(op Op, col *Expr, v Value) *pred {
	any := col.Kind == KindAny
	p := &pred{kind: predNum, op: op, path: q.path(col.Path), cost: 3}
	p.onInt = col.Kind == vec.KindInt || any
	p.onFloat = col.Kind == vec.KindFloat || any
	if !p.onInt && !p.onFloat {
		return nil
	}
	if v.Kind == vec.KindInt {
		p.intRange(op, v.Int)
		if p.onFloat {
			p.floatFromInt(op, v.Int)
		}
	} else {
		p.f = v.Float
		p.floatRange(op, v.Float)
	}
	if !p.onInt && !p.onFloat {
		return nil
	}

	return p
}

// either returns the filter node that holds where a or b does; a row holds a
// value of one kind, so the two never both hold. Either may be nil.
func either(a, b *pred) *pred {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}

	return &pred{kind: predOr, args: []*pred{a, b}, cost: a.cost + b.cost}
}

// intRange states x op v as lo <= x <= hi, negated when ne is set.
func (p *pred) intRange(op Op, v int64) {
	p.lo, p.hi = math.MinInt64, math.MaxInt64
	switch op {
	case OpEq:
		p.lo, p.hi = v, v
	case OpNe:
		p.lo, p.hi, p.ne = v, v, true
	case OpLt:
		if v == math.MinInt64 {
			p.none = true
		}
		p.hi = v - 1
	case OpLe:
		p.hi = v
	case OpGt:
		if v == math.MaxInt64 {
			p.none = true
		}
		p.lo = v + 1
	case OpGe:
		p.lo = v
	}
}

// floatFromInt configures the float-column predicate (p.op, p.f, p.onFloat)
// so float values x satisfy x op v under exact mathematical comparison.
func (p *pred) floatFromInt(op Op, v int64) {
	f := float64(v)
	cmp := compareIntFloat(v, f)
	if cmp == 0 {
		p.op, p.f = op, f

		return
	}
	switch op {
	case OpEq:
		p.onFloat = false
	case OpNe:
		// No float64 equals v; NaN literal with OpNe matches all floats.
		p.op, p.f = OpNe, math.NaN()
	case OpLt, OpLe:
		if cmp > 0 {
			p.op, p.f = OpLe, f
		} else {
			p.op, p.f = OpLt, f
		}
	case OpGt, OpGe:
		if cmp > 0 {
			p.op, p.f = OpGt, f
		} else {
			p.op, p.f = OpGe, f
		}
	}
}

// floatRange states x op f for an integer x as an integer range.
func (p *pred) floatRange(op Op, f float64) {
	p.lo, p.hi = math.MinInt64, math.MaxInt64
	if math.IsNaN(f) {
		p.none = op != OpNe

		return
	}
	// Floats at or beyond these bounds are outside the integers.
	const limit = 9223372036854775808.0
	below, above := f < -limit, f >= limit
	whole := f == math.Floor(f) && !below && !above
	switch op {
	case OpEq:
		if !whole {
			p.none = true

			return
		}
		p.lo, p.hi = int64(f), int64(f)
	case OpNe:
		if whole {
			p.lo, p.hi, p.ne = int64(f), int64(f), true
		}
	case OpLt, OpLe:
		switch {
		case below:
			p.none = true
		case above:
		case whole && op == OpLt:
			p.intRange(OpLt, int64(f))
		default:
			p.hi = int64(math.Floor(f))
		}
	case OpGt, OpGe:
		switch {
		case above:
			p.none = true
		case below:
		case whole && op == OpGt:
			p.intRange(OpGt, int64(f))
		default:
			p.lo = int64(math.Ceil(f))
		}
	}
}

// conjuncts appends the arguments of the top-level And of e, which every
// matching row satisfies.
func conjuncts(e *Expr, out []*Expr) []*Expr {
	if e == nil {
		return out
	}
	if e.Op != OpAnd {
		return append(out, e)
	}
	for _, a := range e.Args {
		out = conjuncts(a, out)
	}

	return out
}

// columnLiteral splits a comparison of a column with a literal, in either
// order, into its parts.
func columnLiteral(e *Expr) (col *Expr, lit Value, op Op, ok bool) {
	if len(e.Args) != 2 || e.Args[0] == nil || e.Args[1] == nil {
		return nil, Value{}, 0, false
	}
	a, b, op := e.Args[0], e.Args[1], e.Op
	if a.Op == OpLiteral && b.Op == OpColumn {
		a, b, op = b, a, flip(op)
	}
	if a.Op != OpColumn || b.Op != OpLiteral {
		return nil, Value{}, 0, false
	}

	return a, b.Value, op, true
}

// textEquality reports whether a column equals a literal only where it
// holds the literal's string: a string that holds a number also equals the
// numbers of a column that reads them.
func textEquality(col *Expr, lit Value) bool {
	if lit.Kind != vec.KindString || (col.Kind != vec.KindString && col.Kind != KindAny) {
		return false
	}
	_, number := numberText(lit.Bytes)

	return col.Kind == vec.KindString || !number
}

// lowerColumnSubstring recognizes OpMatch(lower(col), Substring(needle)) where
// needle is already lowercase, as produced by PPL's case-insensitive contains
// operator. It reports the underlying column, needle, whether only KindString
// values are read, and whether needle is ASCII without 'i' or 'k' (so no
// non-ASCII rune can lower into needle).
func lowerColumnSubstring(e *Expr) (col *Expr, needle []byte, stringOnly, asciiSafe, ok bool) {
	if e == nil || e.Op != OpMatch || len(e.Args) != 1 || e.Args[0] == nil {
		return nil, nil, false, false, false
	}
	needle, isSub := e.Pattern.ExactSubstring()
	if !isSub || !utf8.Valid(needle) {
		return nil, nil, false, false, false
	}
	ascii := true
	hasIK := false
	for i := 0; i < len(needle); {
		c := needle[i]
		if c < utf8.RuneSelf {
			if c >= 'A' && c <= 'Z' {
				return nil, nil, false, false, false
			}
			if c == 'i' || c == 'k' {
				hasIK = true
			}
			i++

			continue
		}
		ascii = false
		r, sz := utf8.DecodeRune(needle[i:])
		if unicode.ToLower(r) != r {
			return nil, nil, false, false, false
		}
		i += sz
	}
	fn := e.Args[0]
	isLower := fn.Op == OpLower || (fn.Op == OpFunc && (fn.Name == "lower(string)" || fn.Name == "lower(any)"))
	if !isLower || len(fn.Args) != 1 || fn.Args[0] == nil || fn.Args[0].Op != OpColumn {
		return nil, nil, false, false, false
	}
	col = fn.Args[0]
	if (col.Kind != vec.KindString && col.Kind != KindAny) || col.Path == part.TimePath {
		return nil, nil, false, false, false
	}
	stringOnly = col.Kind == vec.KindString || (fn.Op == OpFunc && fn.Name == "lower(string)")
	if !stringOnly && canMatchScalarNonString(needle) {
		return nil, nil, false, false, false
	}

	return col, needle, stringOnly, ascii && !hasIK, true
}

// canMatchScalarNonString reports whether lowerNeedle could appear in the
// lowered string representation of an integer, float, or boolean value.
func canMatchScalarNonString(lowerNeedle []byte) bool {
	if bytes.Contains([]byte("true"), lowerNeedle) ||
		bytes.Contains([]byte("false"), lowerNeedle) ||
		bytes.Contains([]byte("nan"), lowerNeedle) ||
		bytes.Contains([]byte("-inf"), lowerNeedle) {
		return true
	}
	for _, b := range lowerNeedle {
		switch {
		case b >= '0' && b <= '9':
		case b == '-', b == '+', b == '.', b == 'e':
		default:
			return false
		}
	}

	return true
}

// lowerContainsMatcher returns a counted-column value predicate matching
// strings.Contains(lower(v), string(lowerNeedle)).
func lowerContainsMatcher(lowerNeedle []byte, foldPat tokenfilter.Pattern, asciiSafe bool) func([]byte) bool {
	if asciiSafe {
		return foldPat.Match
	}
	sub := string(lowerNeedle)

	return func(v []byte) bool {
		if !hasHighBit(v) {
			return foldPat.Match(v)
		}

		return strings.Contains(strings.ToLower(string(v)), sub)
	}
}

func (q *query) lowerMatchPred(e *Expr, depth int) (*pred, bool, error) {
	col, needle, stringOnly, asciiSafe, ok := lowerColumnSubstring(e)
	if !ok {
		return nil, false, nil
	}
	if !stringOnly && (q.hasObject(col.Path) || q.hasColumn(shred.RestPath)) {
		return nil, false, nil
	}
	foldPat := tokenfilter.Substring(string(needle)).IgnoreCase()
	var fallback *pred
	if !stringOnly || !asciiSafe {
		var err error
		if fallback, err = q.predExpr(e, depth); err != nil {
			return nil, false, err
		}
	}
	isWordPat := asciiSafe && foldPat.IsWordPattern()
	pathIdx := q.path(col.Path)
	cost := 28
	if isWordPat {
		if fallback == nil {
			pathIdx = q.wordPath(col.Path)
		} else {
			q.wordPath(col.Path)
		}
		cost = 16
	}
	p := &pred{
		kind:           predStr,
		op:             OpMatch,
		path:           pathIdx,
		pat:            foldPat,
		ngrams:         foldPat.NgramHashes(nil),
		chars:          foldPat.CharHashes(nil),
		wordPat:        isWordPat,
		cost:           cost,
		lowerFallback:  fallback,
		lowerAnyKind:   !stringOnly,
		lowerASCIISafe: asciiSafe,
	}
	if len(p.ngrams) != 0 || p.wordPat {
		p.probe = q.newProbe()
	}

	return p, true, nil
}

// conjunctTokens appends the tokens that the block of a row satisfying the
// conjunct c holds in one column: those of a text match or of a string
// equality, in the column they read, or in any for a match of every column.
func conjunctTokens(c *Expr, dst []colstore.ColumnTokens) []colstore.ColumnTokens {
	var set colstore.ColumnTokens
	switch c.Op {
	case OpMatchAny:
		if n, number := c.Pattern.Number(); number {
			set.Hashes = c.Pattern.Tokens(nil)
			set.Numbered, set.Number = true, n
		} else {
			set.Hashes = c.Pattern.Tokens(nil)
			set.Prefixes = c.Pattern.PrefixHashes(nil)
			set.Ngrams = c.Pattern.NgramHashes(nil)
			set.Chars = c.Pattern.CharHashes(nil)
		}
	case OpMatch:
		if len(c.Args) == 1 && c.Args[0] != nil && c.Args[0].Op == OpColumn &&
			(c.Args[0].Kind == vec.KindString || c.Args[0].Kind == KindAny) {
			set.Path = c.Args[0].Path
			set.Hashes = c.Pattern.Tokens(nil)
			set.Prefixes = c.Pattern.PrefixHashes(nil)
			set.Ngrams = c.Pattern.NgramHashes(nil)
			set.Chars = c.Pattern.CharHashes(nil)
			set.Match = c.Pattern.Match
		} else if col, needle, stringOnly, asciiSafe, ok := lowerColumnSubstring(c); ok {
			foldPat := tokenfilter.Substring(string(needle)).IgnoreCase()
			set.Path = col.Path
			set.AnyKind = !stringOnly
			set.Ngrams = foldPat.NgramHashes(nil)
			set.Chars = foldPat.CharHashes(nil)
			set.Match = lowerContainsMatcher(needle, foldPat, asciiSafe)
		}
	case OpEq:
		col, lit, op, ok := columnLiteral(c)
		if ok && op == OpEq && textEquality(col, lit) {
			set.Path, set.Hashes, set.Value = col.Path, tokenfilter.AppendHashesLongestFirst(nil, lit.Bytes), lit.Bytes
		}
	}
	if len(set.Hashes) == 0 && len(set.Prefixes) == 0 && len(set.Ngrams) == 0 && !set.Numbered && set.Match == nil {
		return dst
	}

	return append(dst, set)
}

// maxTestLeaves bounds the token sets of one alternative test that a scan
// probes per block. A probe takes 21 ns with its filter page in memory
// (BenchmarkMayContainToken, Apple M4 Pro), so 256 of them take 5 us, about
// a twentieth of what decoding one column of a block of 16,384 rows takes,
// even where only the last set admits the block. A longer list, as a
// subsearch gives up to 1,024 values, reads every block.
const maxTestLeaves = 256

// maxInSetTokenProbes bounds the number of ValueSet token hashes probed per
// block via ScanOptions.Either (Any: true). Above 1,024 hashes, a per-block
// bloom filter has >99.97% false-positive rate and cannot prune blocks while
// spending O(len(hashes)) probes per block.
const maxInSetTokenProbes = 1024

// tokenTest returns the test of the token filters that every block holding
// a row for which e is true passes, and whether e has one. An And needs its
// arguments that have a test, an Or needs one of its arguments and has no
// test when one of them has none, an AtLeast needs its number of them less
// those that have no test, and a leaf is what conjunctTokens finds.
// Anything else, negations, short prefixes, leading wildcards and
// regular expressions without a literal among them, passes every block.
func tokenTest(e *Expr) (colstore.TokenTest, bool) {
	if e == nil {
		return colstore.TokenTest{}, false
	}
	switch e.Op {
	case OpAnd, OpOr, OpAtLeast:
		need := 1
		if e.Op == OpAtLeast {
			need = int(min(e.Value.Int, MaxAtLeast+1))
		}
		t := colstore.TokenTest{Or: e.Op != OpAnd}
		for _, a := range e.Args {
			at, ok := tokenTest(a)
			switch {
			case !ok && t.Or:
				// An argument without a test may hold in any block.
				need--
			case !ok:
				continue
			case len(at.Args) != 0 && at.Or == t.Or && at.Need <= 1 && e.Op != OpAtLeast:
				// An Or of Ors, or an And of Ands, is one test.
				t.Args = append(t.Args, at.Args...)
			default:
				t.Args = append(t.Args, at)
			}
		}
		switch {
		case len(t.Args) == 0 || t.Or && need < 1:
			return colstore.TokenTest{}, false
		case t.Or && need == 1 && len(t.Args) >= 2 && len(t.Args) <= maxTestLeaves:
			t.Args = collapseOrTokens(t.Args)
		}
		if len(t.Args) == 1 && (!t.Or || need == 1) {
			return t.Args[0], true
		}
		if t.Or {
			t.Need = need
		}

		return t, true
	}
	if e.Op == OpInSet && !e.Not && len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == OpColumn &&
		(e.Args[0].Kind == vec.KindString || e.Args[0].Kind == KindAny) && e.ValueSet != nil &&
		e.ValueSet.StringLen() <= maxInSetTokenProbes {
		if hashes := e.ValueSet.TokenHashes(); len(hashes) > 0 && len(hashes) <= maxInSetTokenProbes {
			return colstore.TokenTest{Set: colstore.ColumnTokens{
				Path:   e.Args[0].Path,
				Hashes: hashes,
				Match:  e.ValueSet.ContainsBytes,
				Any:    true,
			}}, true
		}
	}
	if path, values, ok := inList(e); ok {
		// A string of the list holds its tokens.
		t := colstore.TokenTest{Or: true}
		for _, v := range values {
			hashes := tokenfilter.AppendHashesLongestFirst(nil, v)
			if len(hashes) == 0 {
				return colstore.TokenTest{}, false
			}
			t.Args = append(t.Args, colstore.TokenTest{Set: colstore.ColumnTokens{Path: path, Hashes: hashes, Value: v}})
		}
		if len(t.Args) == 1 {
			return t.Args[0], true
		}

		return t, true
	}
	sets := conjunctTokens(e, nil)
	if branches, path, ok := patternBranchSets(e); ok {
		orTest := colstore.TokenTest{Or: true, Args: make([]colstore.TokenTest, len(branches))}
		for i, br := range branches {
			orTest.Args[i] = colstore.TokenTest{Set: colstore.ColumnTokens{
				Path:     path,
				Hashes:   br.Hashes,
				Prefixes: br.Prefixes,
				Ngrams:   br.Ngrams,
				Chars:    br.Chars,
			}}
		}
		if len(orTest.Args) >= 2 && len(orTest.Args) <= maxTestLeaves {
			orTest.Args = collapseOrTokens(orTest.Args)
			if len(orTest.Args) == 1 {
				orTest = orTest.Args[0]
			}
		}
		if len(sets) > 0 && (len(sets[0].Hashes) > 0 || len(sets[0].Prefixes) > 0 || len(sets[0].Ngrams) > 0 || sets[0].Numbered) {
			return colstore.TokenTest{Args: []colstore.TokenTest{{Set: sets[0]}, orTest}}, true
		}

		return orTest, true
	}
	if len(sets) == 0 || (len(sets[0].Hashes) == 0 && len(sets[0].Prefixes) == 0 && len(sets[0].Ngrams) == 0 && !sets[0].Numbered) {
		return colstore.TokenTest{}, false
	}

	return colstore.TokenTest{Set: sets[0]}, true
}

func patternBranchSets(e *Expr) ([]tokenfilter.ProbeBranch, string, bool) {
	switch e.Op {
	case OpMatchAny:
		branches := e.Pattern.Branches()

		return branches, "", len(branches) >= 2
	case OpMatch:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == OpColumn &&
			(e.Args[0].Kind == vec.KindString || e.Args[0].Kind == KindAny) {
			branches := e.Pattern.Branches()

			return branches, e.Args[0].Path, len(branches) >= 2
		}
	}

	return nil, "", false
}

// collapsibleOrLeaf reports whether t can merge into a same-path Any-token
// leaf without changing counted-column or prefix-filter semantics.
func collapsibleOrLeaf(t *colstore.TokenTest) bool {
	if len(t.Args) != 0 || t.Set.Numbered || len(t.Set.Prefixes) != 0 || len(t.Set.Ngrams) != 0 || t.Set.AnyKind || t.Set.Value != nil {
		return false
	}

	return len(t.Set.Hashes) == 1 || (t.Set.Any && len(t.Set.Hashes) > 0)
}

// collapseOrTokens merges collapsible leaves of a Need==1 OpOr that target the
// same column path into one ColumnTokens{Any: true} leaf per path so block
// admission calls MayContainAnyTokenIn once instead of MayContainTokensIn per
// leaf.
func collapseOrTokens(args []colstore.TokenTest) []colstore.TokenTest {
	type group struct {
		path      string
		first     int
		leaves    int
		hashes    []uint64
		matches   []func([]byte) bool
		allMatch  bool
		overLimit bool
	}
	var groups []group
	for i := range args {
		a := &args[i]
		if !collapsibleOrLeaf(a) {
			continue
		}
		g := -1
		for k := range groups {
			if groups[k].path == a.Set.Path {
				g = k

				break
			}
		}
		if g < 0 {
			g = len(groups)
			groups = append(groups, group{path: a.Set.Path, first: i, allMatch: true})
		}
		gr := &groups[g]
		gr.leaves++
		if gr.overLimit {
			continue
		}
		for _, h := range a.Set.Hashes {
			if !slices.Contains(gr.hashes, h) {
				if len(gr.hashes) >= maxTestLeaves {
					gr.overLimit = true

					break
				}
				gr.hashes = append(gr.hashes, h)
			}
		}
		if a.Set.Match == nil {
			gr.allMatch = false
		} else if gr.allMatch {
			gr.matches = append(gr.matches, a.Set.Match)
		}
	}
	merged := false
	for k := range groups {
		if groups[k].leaves >= 2 && !groups[k].overLimit {
			merged = true

			break
		}
	}
	if !merged {
		return args
	}
	out := make([]colstore.TokenTest, 0, len(args))
	for i := range args {
		a := &args[i]
		if !collapsibleOrLeaf(a) {
			out = append(out, *a)

			continue
		}
		var gr *group
		for k := range groups {
			if groups[k].path == a.Set.Path {
				gr = &groups[k]

				break
			}
		}
		if gr.leaves < 2 || gr.overLimit {
			out = append(out, *a)

			continue
		}
		if i != gr.first {
			continue
		}
		var match func([]byte) bool
		if gr.allMatch && len(gr.matches) > 0 {
			fns := gr.matches
			match = func(v []byte) bool {
				for _, fn := range fns {
					if fn(v) {
						return true
					}
				}

				return false
			}
		}
		out = append(out, colstore.TokenTest{Set: colstore.ColumnTokens{
			Path:   gr.path,
			Hashes: gr.hashes,
			Match:  match,
			Any:    true,
		}})
	}

	return out
}

// inList returns the path and the strings, ascending, of an OpIn of a
// string column of at most maxTestLeaves strings, which a scan can look up
// in token filters; a longer list costs more to probe per block than reading
// the blocks.
func inList(e *Expr) (path string, values [][]byte, ok bool) {
	path, ok = inColumnPath(e)
	if !ok || len(e.Set) > maxTestLeaves {
		return "", nil, false
	}
	for _, v := range slices.Sorted(maps.Keys(e.Set)) {
		values = append(values, []byte(v))
	}

	return path, values, true
}

// inColumnPath returns the column path of an OpIn over a string or KindAny
// column with a non-empty set, regardless of list length.
func inColumnPath(e *Expr) (string, bool) {
	if e == nil || e.Op != OpIn || len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != OpColumn ||
		(e.Args[0].Kind != vec.KindString && e.Args[0].Kind != KindAny) || len(e.Set) == 0 {
		return "", false
	}

	return e.Args[0].Path, true
}

// inKeyValues packs the string keys of an OpIn set into one contiguous byte
// buffer for sort-key range pruning. KeyFilter.ranges sorts and deduplicates
// the encoded keys, so keys are not sorted here.
func inKeyValues(e *Expr) [][]byte {
	total := 0
	for v := range e.Set {
		total += len(v)
	}
	buf := make([]byte, 0, total)
	values := make([][]byte, 0, len(e.Set))
	for v := range e.Set {
		off := len(buf)
		buf = append(buf, v...)
		values = append(values, buf[off:len(buf):len(buf)])
	}

	return values
}

// timeBound returns the row times that a comparison with a time allows.
func timeBound(op Op, t int64) (lo, hi int64) {
	var p pred
	if p.intRange(op, t); p.none {
		return math.MaxInt64, math.MinInt64
	}

	return p.lo, p.hi
}

// timeRange returns the row times a filter allows and whether it asks nothing else.
func timeRange(filter *Expr) (minT, maxT int64, only bool) {
	minT, maxT = math.MinInt64, math.MaxInt64
	if filter == nil {
		return minT, maxT, true
	}
	for _, c := range conjuncts(filter, nil) {
		switch c.Op {
		case OpEq, OpLt, OpLe, OpGt, OpGe:
		default:
			return 0, 0, false
		}
		col, lit, op, ok := columnLiteral(c)
		if !ok || lit.Kind != vec.KindInt || col.Path != part.TimePath || (col.Kind != vec.KindInt && col.Kind != KindAny) {
			return 0, 0, false
		}
		lo, hi := timeBound(op, lit.Int)
		minT, maxT = max(minT, lo), min(maxT, hi)
	}

	return minT, maxT, true
}

// pushdown derives what the scan can skip from the conjuncts of the filter:
// string equalities on the leading sort key paths of the snapshot's ordered
// parts, and a list of strings on the path after them, become a key filter,
// string equalities and text matches contribute the tokens a column of a
// block must hold, alternatives a test of the token filters that one of
// them must pass, and comparisons of the row time bound it.
func pushdown(snap *colstore.Snapshot, filter *Expr) colstore.ScanOptions {
	var opts colstore.ScanOptions
	minT, maxT := int64(math.MinInt64), int64(math.MaxInt64)
	equal := map[string][]byte{}
	lists := map[string][][]byte{}
	inExprs := map[string]*Expr{}
	ranges := map[string][2][]byte{}
	matchers := map[string][]func([]byte) bool{}
	for _, c := range conjuncts(filter, nil) {
		opts.ColumnTokens = conjunctTokens(c, opts.ColumnTokens)
		if c.Op == OpOr || c.Op == OpIn || c.Op == OpInSet || c.Op == OpAtLeast ||
			((c.Op == OpMatch || c.Op == OpMatchAny) && len(c.Pattern.Branches()) >= 2) {
			if t, ok := tokenTest(c); ok && t.Leaves() <= maxTestLeaves {
				opts.Either = append(opts.Either, t)
			}
		}
		if path, ok := inColumnPath(c); ok {
			if prev, dup := inExprs[path]; !dup || len(c.Set) < len(prev.Set) {
				inExprs[path] = c
			}

			continue
		}
		if c.Op == OpInSet && !c.Not && len(c.Args) == 1 && c.Args[0] != nil && c.Args[0].Op == OpColumn &&
			(c.Args[0].Kind == vec.KindString || c.Args[0].Kind == KindAny) && c.ValueSet != nil && c.ValueSet.StringLen() > 0 {
			path := c.Args[0].Path
			if c.ValueSet.StringLen() > maxInSetTokenProbes || len(c.ValueSet.TokenHashes()) == 0 {
				opts.ColumnTokens = append(opts.ColumnTokens, colstore.ColumnTokens{
					Path:  path,
					Match: c.ValueSet.ContainsBytes,
					Any:   true,
				})
			}
			if c.ValueSet.StringLen() <= maxTestLeaves {
				if _, dup := lists[path]; !dup {
					lists[path] = c.ValueSet.AllKeys()
				}
			} else if _, dup := ranges[path]; !dup {
				ranges[path] = [2][]byte{c.ValueSet.MinKey(), c.ValueSet.MaxKey()}
			}

			continue
		}
		if path, values, ok := stringList(c); ok {
			if _, dup := lists[path]; !dup {
				lists[path] = values
			}

			continue
		}
		if path, fn, ok := matchList(c); ok {
			matchers[path] = append(matchers[path], fn)

			continue
		}
		switch c.Op {
		case OpMatch:
			if len(c.Args) == 1 && c.Args[0] != nil && c.Args[0].Op == OpColumn &&
				(c.Args[0].Kind == vec.KindString || c.Args[0].Kind == KindAny) {
				matchers[c.Args[0].Path] = append(matchers[c.Args[0].Path], c.Pattern.Match)
			}
		case OpEq, OpLt, OpLe, OpGt, OpGe:
			col, lit, op, ok := columnLiteral(c)
			if !ok {
				continue
			}
			switch {
			case op == OpEq && textEquality(col, lit):
				if _, dup := equal[col.Path]; !dup {
					equal[col.Path] = lit.Bytes
				}
			case lit.Kind == vec.KindInt && col.Path == part.TimePath && (col.Kind == vec.KindInt || col.Kind == KindAny):
				lo, hi := timeBound(op, lit.Int)
				minT, maxT = max(minT, lo), min(maxT, hi)
			}
		}
	}
	if minT != math.MinInt64 || maxT != math.MaxInt64 {
		opts.MinTime, opts.MaxTime = minT, maxT
	}
	if snap != nil && len(matchers) > 0 {
		for path, fns := range matchers {
			if _, dup := equal[path]; dup {
				continue
			}
			vals, ok := countedSortValues(snap, path, fns)
			if !ok {
				continue
			}
			switch len(vals) {
			case 0:
			case 1:
				equal[path] = vals[0]
			default:
				if cur, has := lists[path]; !has || len(vals) < len(cur) {
					lists[path] = vals
				}
			}
		}
	}
	if (len(equal) == 0 && len(lists) == 0 && len(inExprs) == 0 && len(ranges) == 0) || snap == nil {
		return opts
	}
	// The longest sort key prefix that the equalities cover prunes the most,
	// and more with a list or range on the path after it. OpIn keys are
	// materialized only for the winning sort-key path so large IN lists on
	// non-key columns allocate nothing here.
	best := 0
	var bestKey []string
	bestN := 0
	bestInPath := ""
	for _, h := range snap.Parts() {
		if !h.MetaOrdered() {
			continue
		}
		key := h.MetaSortKey()
		n := 0
		for n < len(key) {
			if _, ok := equal[key[n]]; !ok {
				break
			}
			n++
		}
		inPath := ""
		if n < len(key) {
			_, hasRng := ranges[key[n]]
			if lists[key[n]] != nil || inExprs[key[n]] != nil || hasRng {
				inPath = key[n]
			}
		}
		score := 2 * n
		if inPath != "" {
			score++
		}
		if score <= best {
			continue
		}
		best, bestKey, bestN, bestInPath = score, key, n, inPath
	}
	if best == 0 {
		return opts
	}
	opts.Key = colstore.KeyFilter{Paths: bestKey[:bestN]}
	for _, path := range bestKey[:bestN] {
		opts.Key.Values = append(opts.Key.Values, equal[path])
	}
	if bestInPath != "" {
		in := lists[bestInPath]
		if e := inExprs[bestInPath]; e != nil && (in == nil || len(e.Set) < len(in)) {
			in = inKeyValues(e)
		}
		if in != nil {
			opts.Key.InPath, opts.Key.In = bestInPath, in
		} else if rng, ok := ranges[bestInPath]; ok {
			opts.Key.InPath, opts.Key.InMin, opts.Key.InMax, opts.Key.InRange = bestInPath, rng[0], rng[1], true
		}
	}

	return opts
}

// stringList returns the path and the strings of a conjunct that holds only
// where the string at the path is one of them: string equalities on one
// column joined by or, as a list of values becomes.
func stringList(c *Expr) (path string, values [][]byte, ok bool) {
	if c == nil || c.Op != OpOr {
		return "", nil, false
	}
	seen := false
	var walk func(e *Expr) bool
	walk = func(e *Expr) bool {
		if e == nil {
			return false
		}
		if e.Op == OpOr {
			for _, a := range e.Args {
				if !walk(a) {
					return false
				}
			}

			return len(e.Args) > 0
		}
		col, lit, op, ok := columnLiteral(e)
		if !ok || e.Op != OpEq || op != OpEq || !textEquality(col, lit) || (seen && col.Path != path) {
			return false
		}
		path, seen = col.Path, true
		values = append(values, lit.Bytes)

		return true
	}
	if !walk(c) {
		return "", nil, false
	}

	return path, values, true
}

// matchList returns the path and combined matcher of an OpOr tree whose every
// leaf is an OpMatch on the same string or KindAny column.
func matchList(c *Expr) (path string, fn func([]byte) bool, ok bool) {
	if c == nil || c.Op != OpOr || len(c.Args) == 0 {
		return "", nil, false
	}
	var fns []func([]byte) bool
	seen := false
	var walk func(e *Expr) bool
	walk = func(e *Expr) bool {
		if e == nil {
			return false
		}
		if e.Op == OpOr {
			for _, a := range e.Args {
				if !walk(a) {
					return false
				}
			}

			return len(e.Args) > 0
		}
		if e.Op != OpMatch || len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != OpColumn ||
			(e.Args[0].Kind != vec.KindString && e.Args[0].Kind != KindAny) {
			return false
		}
		col := e.Args[0]
		if seen && col.Path != path {
			return false
		}
		path, seen = col.Path, true
		fns = append(fns, e.Pattern.Match)

		return true
	}
	if !walk(c) {
		return "", nil, false
	}

	return path, func(v []byte) bool {
		for _, m := range fns {
			if m(v) {
				return true
			}
		}

		return false
	}, true
}

// countedSortValues returns the deduplicated values across all ordered parts
// whose SortKey includes path that satisfy every matcher in fns, when every
// such part counts path in its footer and at most maxTestLeaves values match.
func countedSortValues(snap *colstore.Snapshot, path string, fns []func([]byte) bool) ([][]byte, bool) {
	ordered := false
	var vals [][]byte
	seen := map[string]struct{}{}
	for _, h := range snap.Parts() {
		if !h.MetaOrdered() || !slices.Contains(h.MetaSortKey(), path) {
			continue
		}
		ordered = true
		id, hasPath := h.MetaPathID(path)
		if !hasPath {
			continue
		}
		p, lease, err := snap.PinPart(context.Background(), h)
		if err != nil {
			return nil, false
		}
		counts, counted := p.Counts(id)
		if !counted {
			lease.Release()
			return nil, false
		}
		for _, v := range counts.Values {
			if _, dup := seen[string(v)]; dup {
				continue
			}
			matched := true
			for _, fn := range fns {
				if !fn(v) {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			// Copy value bytes before releasing the part lease so counted
			// sort values never alias an evictable mmap.
			vc := bytes.Clone(v)
			seen[string(vc)] = struct{}{}
			vals = append(vals, vc)
			if len(vals) > maxTestLeaves {
				lease.Release()
				return nil, false
			}
		}
		lease.Release()
	}
	if !ordered {
		return nil, false
	}

	return vals, true
}
