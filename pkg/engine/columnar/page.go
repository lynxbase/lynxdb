package columnar

import (
	"context"
	"math"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
)

// QueryPage reads up to bound output rows. If a job needs the complete
// result after its request times out, accept returns false and execution
// continues against the same pinned sources.
func (db *DB) QueryPage(ctx context.Context, plan *ir.Plan, opts Options, bound int, accept func() bool) (*Result, error) {
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	if opts.Workers <= 0 && opts.MaxWorkers <= 0 {
		opts.MaxWorkers = db.QueryWorkersCap()
	}
	if bound <= 0 || bound == math.MaxInt {
		return db.Query(ctx, plan, opts)
	}
	page, capRows := pagePlan(plan, bound+1)
	if page == nil {
		return db.Query(ctx, plan, opts)
	}
	sources, err := db.querySourcesAllowed(ctx, plan, opts.DefaultSource, opts.AllowIndex)
	defer sources.release()
	if err != nil {
		return nil, err
	}
	paged := opts
	paged.pageRows = bound
	res, err := Run(ctx, page, sources, paged)
	if err != nil || res.Len() <= bound && (res.table == nil || !res.table.HasMore) {
		return res, err
	}
	res.total, res.partial = bound+1, true
	if res.table != nil && res.table.MatchedAll {
		res.total = int(min(res.table.Stats.RowsMatched, capRows))
		res.partial = false
	}
	if accept != nil && !accept() {
		if !res.partial && res.total == res.Len() {
			return res, nil
		}
		return Run(ctx, plan, sources, opts)
	}
	if res.Len() > bound {
		if res.table != nil {
			res.table.Rows = bound
		} else {
			res.rows = res.rows[:bound]
		}
	}
	return res, nil
}

// pagePlan bounds the output of a single event pipeline. capRows is its
// original maximum after PPL head. Aggregates and combining commands keep
// their complete result, including its count.
func pagePlan(plan *ir.Plan, bound int) (*ir.Plan, int64) {
	if bound <= 0 {
		return nil, 0
	}
	capRows := int64(math.MaxInt64)
	for n := plan.Root; ; n = n.Inputs()[0] {
		switch x := n.(type) {
		case *ir.Limit:
			if x.Count >= 0 {
				capRows = min(capRows, x.Count)
			}
		case *ir.TopN:
			capRows = min(capRows, x.Count)
		case *ir.Project, *ir.Filter, *ir.Compute, *ir.RenameColumns, *ir.Sort, *ir.Extract, *ir.FillNull, *ir.Hide:
		case *ir.Scan:
			if capRows <= int64(bound) {
				return nil, 0
			}
			if top, ok := opt.BoundSort(plan.Root, int64(bound)); ok {
				return &ir.Plan{Root: top}, capRows
			}
			return &ir.Plan{Root: &ir.Limit{Input: plan.Root, Count: int64(bound)}}, capRows
		default:
			return nil, 0
		}
	}
}

// Total returns the number of rows before API pagination and whether the
// count is exact. An early stop or unavailable cold partitions report exact=false.
func (r *Result) Total() (int, bool) {
	return max(r.total, r.Len()), !r.partial && !r.incomplete
}
