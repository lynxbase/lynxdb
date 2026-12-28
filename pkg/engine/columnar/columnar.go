// Package columnar runs queries in the canonical IR over tables of the
// columnar store. The columnar executor runs every part of a plan that it
// can, from the scans upwards, and the row operators of the physical engine
// run what is above those parts over their rows. A scan that the executor
// cannot take with the operators above it gives its events as rows.
package columnar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/engine/physical"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Tables gives the tables that the sources of a query name.
type Tables interface {
	// Snapshot returns the rows that the table name holds now, for the
	// caller to release, or false when there is no such table.
	Snapshot(name string) (*colstore.Snapshot, bool)
	// Names lists the tables.
	Names() []string
}

// TableFuncResolver opens a row iterator for an external table-function scan
// such as s3(), parquet(), iceberg(), or ndjson(). Callers attach external
// Parquet/Iceberg scanners through Options.TableFuncResolver.
type TableFuncResolver func(ctx context.Context, scan *ir.Scan) (pipeline.Iterator, error)

// ExternalTables is an optional extension of Tables that resolves quoted
// external URIs (s3://..., file://...) and registered external tables into
// zero-copy exec.ExternalSource scanners.
type ExternalTables interface {
	External(ctx context.Context, name string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error)
}

// Options sets how a query runs.
type Options struct {
	// DefaultSource is the table that a scan without sources reads.
	DefaultSource string
	// TableFuncResolver handles external table-function scans (ir.Scan.TableFunc).
	TableFuncResolver TableFuncResolver
	// Now is the time that relative times count from; the zero time means
	// the time of the call.
	Now time.Time
	// Workers is the number of goroutines of a columnar scan; zero lets
	// the executor share the CPUs among the queries that run.
	Workers int
	// MaxWorkers optionally caps automatic per-query scan parallelism when
	// Workers <= 0. Zero uses GOMAXPROCS.
	MaxWorkers int
	// BatchSize is the number of rows the row operators take at a time;
	// zero means their default.
	BatchSize int
	// rows leaves every operator above the scans to the row operators, for
	// the tests that require both ways of running a plan to agree.
	rows bool
	// noValueSet disables the IN-subquery ValueSet streaming path, for
	// differential tests against the legacy InList path.
	noValueSet bool
	scanText   bool
	// pageRows is the visible prefix of a bounded event result.
	pageRows int
	// ResultCache enables per-part and aligned-chunk partial aggregate reuse
	// across repeated queries when non-nil and enabled.
	ResultCache *exec.ResultCache
	// ResultScope cryptographically isolates cached entries across access
	// policies (e.g. query.Policy.ID()).
	ResultScope [32]byte
	// NoCache bypasses reading from and writing to ResultCache for this query.
	NoCache bool
	// OnUnavailable selects fail (default) or partial when cold S3 parts are unreachable.
	OnUnavailable colstore.OnUnavailablePolicy
	// AllowIndex optionally filters which indexes wildcard scans may expand to.
	// Nil leaves all non-system indexes eligible with zero hot-path overhead.
	AllowIndex func(name string) bool
	// OnStreamSchema receives projected footer kinds before direct scan batches.
	OnStreamSchema func(exec.StreamSchema)
	// OnIdleFlush, when non-nil, is invoked by Stream during direct exec.Each
	// execution when waiting for the next batch exceeds the idle flush delay.
	OnIdleFlush func() error
}

// Result is the rows of a query. Maps gives them as maps and AppendJSON as
// JSON objects; a result that the columnar executor produced whole is kept
// in its columns until one of them asks.
type Result struct {
	// Columns names the columns in their order when the plan fixes them.
	Columns []string
	// Columnar is set when the columnar executor ran the whole plan.
	Columnar bool
	// Warnings tells the caller what the query could not know to be an
	// error, such as a field that none of the indexes it reads holds.
	Warnings []string

	total      int
	partial    bool
	incomplete bool
	rows       []map[string]event.Value
	rowBytes   int64
	table      *exec.Result
	schema     ir.Schema
	stats      *exec.Stats
}

// pushedSource starts the name of the source that stands for a part of a
// plan the columnar executor ran.
const pushedSource = "\x00columnar"

// ErrNoIndex reports a source that names an index there is not; a pattern
// of names that matches none is not one.
var ErrNoIndex = errors.New("no such index")

// defaultIndex is the index that is there before its first event.
const defaultIndex = "main"

// Run executes plan over tables and returns its rows.
func Run(ctx context.Context, plan *ir.Plan, tables Tables, opts Options) (*Result, error) {
	return runPlan(ctx, plan, tables, opts, nil)
}

func runPlan(ctx context.Context, plan *ir.Plan, tables Tables, opts Options, inheritedRan map[string]*pushed) (*Result, error) {
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	if opts.OnUnavailable == colstore.OnUnavailablePartial && colstore.SkippedS3TrackerFrom(ctx) == nil {
		ctx = colstore.WithSkippedS3Tracker(ctx, colstore.NewSkippedS3Tracker(colstore.OnUnavailablePartial))
	}
	budget := mem.BudgetFrom(ctx)
	var ran map[string]*pushed
	if len(inheritedRan) > 0 {
		ran = make(map[string]*pushed, len(inheritedRan))
		maps.Copy(ran, inheritedRan)
	}
	r := &run{
		ctx:    ctx,
		budget: budget,
		acct:   mem.NewAccount(budget, "query"),
		tables: tables,
		opts:   opts,
		ran:    ran,
	}
	defer r.release()
	planRoot, hasSystem := bindSystemTables(r, plan.Root)
	if plan.Optimized {
		planRoot, _ = r.optimizeWithSnapshots(planRoot)
	}
	planSchema := planRoot.Schema()
	if fused, ok, err := tryFusedSemiJoinDC(r, planRoot); err != nil {
		return nil, budget.Check(err)
	} else if ok {
		if unavailWarnings, unavailInc := r.unavailableWarnings(); unavailInc {
			fused.Warnings = append(fused.Warnings, unavailWarnings...)
			fused.incomplete = true
		}
		return fused, nil
	}
	root, warnings, err := resolved(r, planRoot)
	if err != nil {
		return nil, budget.Check(err)
	}
	root, lookupWarnings, err := r.resolveLookups(root, nil)
	if err != nil {
		return nil, budget.Check(err)
	}
	warnings = append(warnings, lookupWarnings...)
	warnings = append(warnings, r.absentFields(root)...)
	root, err = r.resolveWindows(root)
	if err != nil {
		return nil, budget.Check(err)
	}
	root, err = r.resolveDedupCounts(root)
	if err != nil {
		return nil, budget.Check(err)
	}
	coldWarnings, coldIncomplete := r.missingColdWarnings(root)
	unavailWarnings, unavailIncomplete := r.unavailableWarnings()
	warnings = append(warnings, r.coldWarnings...)
	warnings = append(warnings, coldWarnings...)
	warnings = append(warnings, unavailWarnings...)
	coldIncomplete = coldIncomplete || r.coldIncomplete || unavailIncomplete
	if root, err = r.push(prepareAggs(root), true); err != nil {
		return nil, budget.Check(err)
	}
	for _, p := range r.ran {
		if p == nil || p.table == nil || len(p.table.RestResolved) == 0 {
			continue
		}
		maxCols := r.maxColumnsOf(r.opts.DefaultSource)
		if p.maxColumns > 0 {
			maxCols = p.maxColumns
		}
		for _, field := range p.table.RestResolved {
			msg := fmt.Sprintf("field %s resolved from _rest overflow (max_columns=%d)", field, maxCols)
			if !slices.Contains(warnings, msg) {
				warnings = append(warnings, msg)
			}
		}
	}
	out := &Result{Warnings: warnings, incomplete: coldIncomplete, schema: planSchema}
	applySkippedS3 := func() {
		if tracker := colstore.SkippedS3TrackerFrom(r.ctx); tracker != nil && tracker.HasSkipped() {
			out.Warnings = append(out.Warnings, tracker.Warnings()...)
			out.incomplete = true
		}
	}
	if !planSchema.Open {
		out.Columns = planSchema.Names()
	}
	if scan, ok := root.(*ir.Scan); ok && len(scan.Sources) == 1 && r.ran[scan.Sources[0].Name] != nil && r.ran[scan.Sources[0].Name].table != nil {
		out.table, out.schema, out.Columnar = r.ran[scan.Sources[0].Name].table, planSchema, true
		if hasSystem && !planSchema.Open && out.table != nil {
			for i := range out.table.Columns {
				out.table.Columns[i].Field = false
			}
		}
		applySkippedS3()

		return out, nil
	}
	// A row sort breaks ties by input position. Read its source in snapshot
	// order when the sort could not run in the columnar executor.
	for at := root; len(at.Inputs()) == 1; at = at.Inputs()[0] {
		switch at.(type) {
		case *ir.Sort, *ir.TopN:
			r.opts.Workers = 1
		}
	}
	root = irplan.BindScanTime(root, opts.Now)
	iter, err := r.build(root)
	if err != nil {
		return nil, budget.Check(err)
	}
	// Transfer the estimate with the rows. Recounting all fields at job
	// completion would delay cancellation after the last batch.
	rows := mem.NewAccount(budget, "query")
	defer rows.ReleaseAll()
	if out.rows, err = pipeline.CollectAllInto(ctx, iter, &rows); err != nil {
		return nil, budget.Check(err)
	}
	if hasSystem && !planSchema.Open && len(out.Columns) > 0 {
		for _, row := range out.rows {
			for _, col := range out.Columns {
				if _, ok := row[col]; !ok {
					row[col] = event.NullValue()
				}
			}
		}
	}
	out.rowBytes = rows.Held()
	if st, ok := r.combinedStats(root); ok {
		out.stats = &st
	}
	applySkippedS3()

	return out, nil
}

// combinedStats sums exec.Stats across all pushed columnar scans in root when
// every Scan in root ran through the columnar executor.
func (r *run) combinedStats(root ir.Node) (exec.Stats, bool) {
	if len(r.ran) == 0 {
		return exec.Stats{}, false
	}
	allColumnar := true
	anyStats := false
	var combined exec.Stats
	ir.WalkPlan(root, func(n ir.Node) bool {
		if !allColumnar {
			return false
		}
		scan, ok := n.(*ir.Scan)
		if !ok {
			return true
		}
		if scan.TableFunc != nil || len(scan.Sources) != 1 {
			allColumnar = false
			return false
		}
		part, ok := r.ran[scan.Sources[0].Name]
		if !ok {
			allColumnar = false
			return false
		}
		var st exec.Stats
		switch {
		case part.table != nil:
			st = part.table.Stats
		case part.plan != nil:
			if part.stats == nil {
				return true
			}
			st = *part.stats
		default:
			allColumnar = false
			return false
		}
		if !anyStats {
			combined = st
			anyStats = true
		} else {
			combined.Add(st)
		}
		return true
	})

	return combined, allColumnar && anyStats
}

// run is the state of one query.
type run struct {
	ctx    context.Context
	budget *mem.Budget
	acct   mem.Account
	tables Tables
	opts   Options
	// ran holds the parts of the plan that the columnar executor runs, by
	// the name of the source that stands for each.
	ran map[string]*pushed
	// snaps are the tables' rows that the query reads until it ends.
	snaps  []*colstore.Snapshot
	pinned map[string]*colstore.Snapshot
	// extClosers are external sources opened during this query, closed on release.
	extClosers []io.Closer
	// sets are the IN-subquery ValueSets held alive until the outer query ends.
	sets []*exec.ValueSet
	// lookups are small-join LookupTables held alive until the outer query ends.
	lookups []*exec.LookupTable
	// coldWarnings and coldIncomplete carry missing-cold diagnostics from
	// scans replaced during subquery resolution (e.g. partitioned semi-joins).
	coldWarnings   []string
	coldIncomplete bool
	// streaming leaves root handsOver plans deferred for direct exec.Each
	// execution in Stream rather than buffering into exec.Run.
	streaming bool
}

// pushed is a part of the plan that the columnar executor runs: its rows,
// or for a part whose rows the row operators take block by block the plan
// that gives them and the rows of the tables it reads.
type pushed struct {
	table      *exec.Result
	rows       []map[string]event.Value
	hasRows    bool
	plan       exec.Node
	snap       *colstore.Snapshot
	ext        exec.ExternalSource
	schema     ir.Schema
	maxColumns int
	stats      *exec.Stats
}

func (r *run) release() {
	for _, lt := range r.lookups {
		lt.Release()
	}
	r.lookups = nil
	for _, vs := range r.sets {
		vs.Release()
	}
	r.sets = nil
	r.acct.ReleaseAll()
	for _, snap := range r.snaps {
		snap.Release()
	}
	for _, snap := range r.pinned {
		if snap != nil {
			snap.Release()
		}
	}
	r.pinned = nil
	for _, c := range r.extClosers {
		_ = c.Close()
	}
	r.extClosers = nil
}

// handsOver reports whether plan gives rows as it scans them: a projection
// of a scan, with at most a limit above it.
func handsOver(plan exec.Node) bool {
	if limit, ok := plan.(*exec.Sort); ok && len(limit.By) == 0 && limit.Dedup == nil {
		plan = limit.Input
	}
	rows, ok := plan.(*exec.Project)
	if !ok {
		return false
	}
	_, scans := rows.Input.(*exec.Scan)

	return scans
}

func (r *run) registerPushed(table *exec.Result, schema ir.Schema) *ir.Scan {
	name := pushedSource + strconv.Itoa(len(r.ran))
	if r.ran == nil {
		r.ran = map[string]*pushed{}
	}
	r.ran[name] = &pushed{table: table, schema: schema}

	return &ir.Scan{Sources: []ir.Source{{Name: name}}, Out: schema}
}

func (r *run) recordColdWarnings(n ir.Node) {
	w, inc := r.missingColdWarnings(n)
	r.coldWarnings = append(r.coldWarnings, w...)
	r.coldIncomplete = r.coldIncomplete || inc
}

// push returns the plan under n with every part that the columnar executor
// can run, from a scan upwards, replaced by a scan of that part's rows; root
// is set for the whole plan, whose rows are the result.
func (r *run) push(n ir.Node, root bool) (ir.Node, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, r.budget.Check(err)
	}
	if scan, ok := n.(*ir.Scan); ok && len(scan.Sources) == 1 && r.ran[scan.Sources[0].Name] != nil {
		return n, nil
	}
	if schema, ok := n.(*ir.SourceSchema); ok && schema.Input != nil {
		return r.visibleSchema(schema)
	}
	if part, err := r.columnar(n, root); err != nil {
		return nil, err
	} else if part != nil {
		name := pushedSource + strconv.Itoa(len(r.ran))
		if r.ran == nil {
			r.ran = map[string]*pushed{}
		}
		r.ran[name] = part

		return &ir.Scan{Sources: []ir.Source{{Name: name}}, Out: n.Schema()}, nil
	}
	if cs, ok := n.(*ir.ChartSeries); ok {
		if agg, ok := cs.Input.(*ir.Aggregate); ok {
			out, err := r.push(agg.Input, false)
			if err != nil {
				return nil, err
			}
			if out != agg.Input {
				return cs.WithInputs([]ir.Node{agg.WithInputs([]ir.Node{out})}), nil
			}

			return n, nil
		}
	}
	ins := n.Inputs()
	if len(ins) == 0 {
		return n, nil
	}
	outs := make([]ir.Node, len(ins))
	for i, in := range ins {
		out, err := r.push(in, false)
		if err != nil {
			return nil, err
		}
		outs[i] = out
	}

	return n.WithInputs(outs), nil
}

// singleInputScan returns the scan below a chain of unary operators.
// A join or union has no unambiguous single scoring corpus.
func singleInputScan(n ir.Node) *ir.Scan {
	for n != nil {
		if scan, ok := n.(*ir.Scan); ok {
			return scan
		}
		in := n.Inputs()
		if len(in) != 1 {
			break
		}
		n = in[0]
	}
	return nil
}

// columnar gives the plan under n to the columnar executor, or returns nil
// for a plan that the executor does not take. A part of a larger plan that
// gives rows as it scans them is left to hand them over block by block;
// anything else runs here.
func (r *run) columnar(n ir.Node, root bool) (*pushed, error) {
	if r.opts.rows {
		return nil, nil
	}
	scan := singleInputScan(n)
	if scan == nil || scan.TableFunc != nil || (len(scan.Sources) == 1 && r.ran[scan.Sources[0].Name] != nil) {
		return nil, nil
	}
	before := r.acct.Held()
	plan, err := irplan.Plan(&ir.Plan{Root: n}, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
	if err != nil {
		_ = r.acct.Set(before)
		var le *mem.LimitError
		if errors.As(err, &le) || r.budget.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, r.budget.Check(err)
		}
		// What the planner does not take, or takes for an error, is for the
		// row operators to run or to refuse.
		return nil, nil
	}
	if ext, isExt, err := r.externalSource(scan); err != nil {
		_ = r.acct.Set(before)

		return nil, err
	} else if isExt {
		if (!root || r.streaming) && handsOver(plan) {
			if exec.SupportsExternal(ext, plan) != nil {
				_ = r.acct.Set(before)

				return nil, nil
			}

			return &pushed{plan: plan, ext: ext, schema: n.Schema(), maxColumns: shred.DefaultMaxColumns}, nil
		}
		opts := exec.Options{
			ScanText:   r.opts.scanText,
			Workers:    r.opts.Workers,
			MaxWorkers: r.opts.MaxWorkers,
			Budget:     r.budget,
			Spill:      spill.StoreFrom(r.ctx),
		}
		if root {
			opts.PageRows = r.opts.pageRows
		}
		res, err := exec.RunExternal(r.ctx, ext, plan, opts)
		switch {
		case errors.Is(err, exec.ErrUnsupported):
			_ = r.acct.Set(before)

			return nil, nil
		case err != nil:
			_ = r.acct.Set(before)

			return nil, r.budget.Check(err)
		}
		if err := r.acct.ReserveNow(res.RetainedBytes()); err != nil {
			return nil, err
		}

		return &pushed{table: res, schema: n.Schema(), maxColumns: shred.DefaultMaxColumns}, nil
	}
	snap, err := r.snapshot(scan)
	if err != nil {
		_ = r.acct.Set(before)

		return nil, err
	}
	if hasNonNumericArgBy(snap, plan) {
		_ = r.acct.Set(before)

		return nil, nil
	}
	if (!root || r.streaming) && handsOver(plan) {
		if exec.Supports(snap, plan) != nil {
			_ = r.acct.Set(before)

			return nil, nil
		}
		maxCols := shred.DefaultMaxColumns
		if names, _ := r.sources(scan); len(names) > 0 {
			maxCols = r.maxColumnsOf(names[0])
		}

		return &pushed{plan: plan, snap: snap, schema: n.Schema(), maxColumns: maxCols}, nil
	}
	opts := exec.Options{
		ScanText:      r.opts.scanText,
		Workers:       r.opts.Workers,
		MaxWorkers:    r.opts.MaxWorkers,
		Budget:        r.budget,
		Spill:         spill.StoreFrom(r.ctx),
		ResultCache:   r.opts.ResultCache,
		ResultScope:   r.opts.ResultScope,
		NoResultReuse: r.opts.NoCache,
	}
	if root {
		opts.PageRows = r.opts.pageRows
	}
	res, err := exec.Run(r.ctx, snap, plan, opts)
	switch {
	case errors.Is(err, exec.ErrUnsupported):
		_ = r.acct.Set(before)

		return nil, nil
	case err != nil:
		_ = r.acct.Set(before)

		return nil, r.budget.Check(err)
	}
	if err := r.acct.ReserveNow(res.RetainedBytes()); err != nil {
		return nil, err
	}

	maxCols := shred.DefaultMaxColumns
	if names, _ := r.sources(scan); len(names) > 0 {
		maxCols = r.maxColumnsOf(names[0])
	}

	return &pushed{table: res, snap: snap, schema: n.Schema(), maxColumns: maxCols}, nil
}

// externalSource resolves scan against ExternalTables when scan names a
// single external URI (s3://..., file://...) or registered external table.
func (r *run) externalSource(scan *ir.Scan) (exec.ExternalSource, bool, error) {
	et, ok := r.tables.(ExternalTables)
	if !ok || scan == nil {
		return nil, false, nil
	}
	var name string
	switch len(scan.Sources) {
	case 0:
		name = r.opts.DefaultSource
		if name == "" {
			name = defaultIndex
		}
	case 1:
		name = scan.Sources[0].Name
		if strings.HasPrefix(name, pushedSource) {
			return nil, false, nil
		}
	default:
		return nil, false, nil
	}
	src, found, err := et.External(r.ctx, name, scan, r.opts.Now)
	if err != nil {
		return nil, true, err
	}
	if !found {
		return nil, false, nil
	}
	if cl, ok := src.(io.Closer); ok {
		r.extClosers = append(r.extClosers, cl)
	}

	return src, true, nil
}

// snapshot returns the rows of the tables that a scan reads, which stay
// until the query ends; it fails for a name of a table that is not there.
func (r *run) snapshot(scan *ir.Scan) (*colstore.Snapshot, error) {
	all, err := r.openSnapshot(scan)
	if err != nil {
		return nil, err
	}
	r.snaps = append(r.snaps, all)

	return all, nil
}

// sources returns the names of the tables that a scan reads, and which of
// them it names as they are rather than by a pattern.
func (r *run) sources(scan *ir.Scan) ([]string, map[string]bool) {
	return sourceNames(scan.Sources, r.opts.DefaultSource, r.tables.Names)
}

func isExternalURISource(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))

	return strings.HasPrefix(lower, "s3://") ||
		strings.HasPrefix(lower, "file://") ||
		strings.HasPrefix(lower, "iceberg://") ||
		strings.HasPrefix(lower, "iceberg:rest://") ||
		strings.HasPrefix(lower, "iceberg:rest+http://") ||
		strings.HasPrefix(lower, "iceberg:rest+https://")
}

// sourceNames returns the names of the tables that sources name, those of
// tables that match a pattern among them, or the default source for none;
// and which of the names sources give as they are.
func sourceNames(sources []ir.Source, defaultSource string, tables func() []string) ([]string, map[string]bool) {
	if len(sources) == 0 {
		name := defaultSource
		if name == "" {
			name = defaultIndex
		}

		return []string{name}, map[string]bool{name: true}
	}
	named := map[string]bool{}
	var out []string
	seen := map[string]bool{}
	add := func(name string) {
		if !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	var all []string
	for _, s := range sources {
		if !s.Pattern && s.Name != "*" {
			add(s.Name)
			named[s.Name] = true

			continue
		}
		if all == nil {
			all = tables()
		}
		explicitSystem := strings.HasPrefix(s.Name, "system.")
		for _, name := range all {
			if !explicitSystem && strings.HasPrefix(name, "system.") {
				continue
			}
			if s.Name == "*" || ir.MatchName(s.Name, name) {
				add(name)
			}
		}
	}

	return out, named
}

// source gives the row operators the rows of a scan: those of a part of the
// plan that the columnar executor runs, or the events of the scan's tables
// as its hints ask for them. Rows that need no order come block by block.
func (r *run) source(scan *ir.Scan) (pipeline.Iterator, error) {
	if scan.TableFunc != nil {
		if r.opts.TableFuncResolver == nil {
			return nil, fmt.Errorf("columnar: external table function %s() requires a TableFuncResolver", scan.TableFunc.Name)
		}
		return r.opts.TableFuncResolver(r.ctx, scan)
	}
	if len(scan.Sources) == 1 {
		if part, ok := r.ran[scan.Sources[0].Name]; ok {
			if part.plan != nil {
				return &stream{r: r, part: part, snap: part.snap, ext: part.ext, plan: part.plan, schema: part.schema}, nil
			}
			if part.hasRows {
				copied := make([]map[string]event.Value, len(part.rows))
				for i, row := range part.rows {
					copied[i] = maps.Clone(row)
				}
				return pipeline.NewRowScanIterator(copied, r.opts.BatchSize), nil
			}

			rows, err := rowsOfChecked(r.ctx, part.table, part.schema, &r.acct)
			if err != nil {
				return nil, r.budget.Check(err)
			}

			return pipeline.NewRowScanIterator(rows, r.opts.BatchSize), nil
		}
	}
	if ext, isExt, err := r.externalSource(scan); err != nil {
		return nil, err
	} else if isExt {
		plan, err := irplan.Rows(scan, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
		if err != nil {
			return nil, r.budget.Check(err)
		}
		if handsOver(plan) {
			return &stream{r: r, ext: ext, plan: plan, schema: ir.Schema{Open: true}}, nil
		}
		res, err := exec.RunExternal(r.ctx, ext, plan, exec.Options{ScanText: r.opts.scanText, Workers: r.opts.Workers, MaxWorkers: r.opts.MaxWorkers, Budget: r.budget})
		if err != nil {
			return nil, r.budget.Check(err)
		}
		rows, err := rowsOfChecked(r.ctx, res, ir.Schema{Open: true}, &r.acct)
		if err != nil {
			return nil, r.budget.Check(err)
		}

		return pipeline.NewRowScanIterator(rows, r.opts.BatchSize), nil
	}
	snap, err := r.snapshot(scan)
	if err != nil {
		return nil, err
	}
	rowScan := scan
	if len(scan.Columns) > 0 && !slices.Contains(scan.Columns, shred.RestPath) && snapshotHasPath(snap, shred.RestPath) {
		copied := *scan
		copied.Columns = append(slices.Clone(scan.Columns), shred.RestPath)
		rowScan = &copied
	}
	plan, err := irplan.Rows(rowScan, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
	if err != nil {
		return nil, r.budget.Check(err)
	}
	if handsOver(plan) {
		return &stream{r: r, snap: snap, plan: plan, schema: ir.Schema{Open: true}}, nil
	}
	res, err := exec.Run(r.ctx, snap, plan, exec.Options{ScanText: r.opts.scanText, Workers: r.opts.Workers, MaxWorkers: r.opts.MaxWorkers, Budget: r.budget})
	if err != nil {
		return nil, r.budget.Check(err)
	}
	rows, err := rowsOfChecked(r.ctx, res, ir.Schema{Open: true}, &r.acct)
	if err != nil {
		return nil, r.budget.Check(err)
	}

	return pipeline.NewRowScanIterator(rows, r.opts.BatchSize), nil
}

func snapshotHasPath(snap *colstore.Snapshot, name string) bool {
	if snap == nil {
		return false
	}
	for _, h := range snap.Parts() {
		p, lease, ok := h.TryPin()
		if !ok {
			continue
		}
		_, found := p.PathID(name)
		lease.Release()
		if found {
			return true
		}
	}

	return false
}

// stream hands the rows of a plan to the row operators as the columnar
// executor scans them.
type stream struct {
	r      *run
	part   *pushed
	snap   *colstore.Snapshot
	ext    exec.ExternalSource
	plan   exec.Node
	schema ir.Schema

	parent  context.Context
	batches chan *pipeline.Batch
	cancel  context.CancelFunc
	done    chan struct{}
	err     error
}

// Init starts the scan; the row operators may call it again, and Close more
// than once.
func (s *stream) Init(ctx context.Context) error {
	if s.cancel != nil {
		return nil
	}
	s.parent = ctx
	ctx, s.cancel = context.WithCancel(ctx)
	s.batches, s.done = make(chan *pipeline.Batch, 2), make(chan struct{})
	size := s.r.opts.BatchSize
	if size <= 0 {
		size = pipeline.DefaultBatchSize
	}
	go func() {
		defer close(s.done)
		defer close(s.batches)
		defer func() {
			if v := recover(); v != nil {
				s.err = panicerr.New(v)
			}
		}()
		emitFn := func(res *exec.Result) error {
			batch, err := batchOf(ctx, res, s.schema)
			if err != nil {
				return err
			}
			for from := 0; from < batch.Len; from += size {
				select {
				case s.batches <- batch.Slice(from, min(from+size, batch.Len)):
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			return nil
		}
		execOpts := exec.Options{ScanText: s.r.opts.scanText, Workers: s.r.opts.Workers, MaxWorkers: s.r.opts.MaxWorkers, Budget: s.r.budget}
		if s.part != nil {
			var st exec.Stats
			execOpts.Stats = &st
			s.part.stats = &st
		}
		if s.ext != nil {
			s.err = exec.EachExternal(ctx, s.ext, s.plan, execOpts, emitFn)
		} else {
			s.err = exec.Each(ctx, s.snap, s.plan, execOpts, emitFn)
		}
	}()

	return nil
}

func (s *stream) Next(ctx context.Context) (*pipeline.Batch, error) {
	if s.batches == nil {
		if err := s.Init(ctx); err != nil {
			return nil, err
		}
	}
	select {
	case batch, ok := <-s.batches:
		// A closed channel and cancellation can both win the select. Only
		// the private cancellation by Close is normal early termination.
		if err := ctx.Err(); err != nil {
			return nil, s.r.budget.Check(err)
		}
		if s.parent != nil && s.parent.Err() != nil {
			return nil, s.r.budget.Check(s.parent.Err())
		}
		if ok {
			return batch, nil
		}
		<-s.done
		if err := s.r.budget.Check(s.err); err != nil && !errors.Is(err, context.Canceled) {
			s.err = nil
			return nil, err
		}

		return nil, nil
	case <-ctx.Done():
		return nil, s.r.budget.Check(ctx.Err())
	}
}

func (s *stream) Close() error {
	if s.cancel == nil {
		// A scan that never started has nothing to end, and does not
		// start afterwards.
		s.cancel = func() {}
		s.batches, s.done = make(chan *pipeline.Batch), make(chan struct{})
		close(s.batches)
		close(s.done)

		return nil
	}
	s.cancel()
	for range s.batches {
	}
	<-s.done
	// A limit may have stopped reading before Next saw the failure.
	var p *panicerr.Error
	if errors.As(s.err, &p) {
		err := s.err
		s.err = nil
		return err
	}
	return nil
}

// batchOf turns the columns of a result into a batch of the row operators,
// by the rules of rowsOfChecked.
func batchOf(ctx context.Context, res *exec.Result, schema ir.Schema) (*pipeline.Batch, error) {
	batch := &pipeline.Batch{Columns: make(map[string][]event.Value, len(res.Columns)), Len: res.Rows}
	for c := range res.Columns {
		name := res.Columns[c].Name
		kind := kindOf(schema, name)
		vals := make([]event.Value, res.Rows)
		var present []bool
		for i := range vals {
			if i&1023 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			v := res.Value(i, c)
			switch {
			case v.Kind == exec.KindAny && res.Columns[c].Field:
				if present == nil {
					present = make([]bool, res.Rows)
					for j := 0; j < i; j++ {
						present[j] = true
					}
				}

				continue
			default:
				vals[i] = pipeline.RowValue(v, kind)
			}
			if present != nil {
				present[i] = true
			}
		}
		batch.Columns[name] = vals
		if present != nil {
			if batch.Present == nil {
				batch.Present = map[string][]bool{}
			}
			batch.Present[name] = present
		}
	}

	return batch, nil
}

// describedBlocks is the most blocks of one part that describe opens to
// learn the kinds of its fields.
const describedBlocks = 16

// describe returns one row per field that the rows of a table hold, in the
// order of the fields' names: the table, the field, the type of its values
// as far as the blocks looked at tell, and its place in that order.
func (r *run) describe(src ir.Source) ([]map[string]event.Value, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if schema, ok := schemaOfTable(r.tables, src.Name); ok && !schema.Open {
		return describeClosedSchema(src.Name, schema), nil
	}
	snap, ok := r.tableSnapshot(src.Name)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNoIndex, src.Name)
	}
	defer snap.Release()
	kinds := map[string]uint8{}
	var names []string
	var b part.Block
	b.SetContext(r.ctx)
	defer b.Release()
	var restCol vec.Column
	for _, h := range snap.Parts() {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		p, lease, err := h.Pin(r.ctx)
		if err != nil {
			return nil, err
		}
		paths := p.Paths()
		for _, path := range paths {
			if _, seen := kinds[path]; !seen {
				kinds[path] = 0
				names = append(names, path)
			}
		}
		restID, hasRest := p.PathID(shred.RestPath)
		// The first and the last block, then blocks spread between them.
		n := p.NumBlocks()
		for _, i := range spread(n, describedBlocks) {
			if err := r.ctx.Err(); err != nil {
				b.Release()
				lease.Release()
				return nil, err
			}
			if err := p.OpenBlock(i, &b); err != nil {
				b.Release()
				lease.Release()
				return nil, err
			}
			for _, ref := range b.Columns() {
				if ref.Count > 0 {
					kinds[paths[ref.PathID]] |= 1 << ref.Kind
				}
			}
			if hasRest {
				if ref, ok := b.Column(restID, vec.KindVariant); ok && ref.Count > 0 {
					if err := b.Decode(ref, &restCol); err == nil {
						for row := 0; row < restCol.Rows; row++ {
							if !restCol.IsValid(row) {
								continue
							}
							variant.ForEachObjectKey(restCol.Bytes(row), func(k []byte, tag byte) bool {
								ks := string(k)
								if _, seen := kinds[ks]; !seen {
									names = append(names, ks)
								}
								kinds[ks] |= 1 << variant.KindOfTag(tag)

								return true
							})
						}
					}
				}
			}
		}
		b.Release()
		lease.Release()
	}
	sort.Strings(names)
	rows := make([]map[string]event.Value, len(names))
	for i, name := range names {
		if i&1023 == 0 && r.ctx.Err() != nil {
			return nil, r.ctx.Err()
		}
		rows[i] = map[string]event.Value{
			"TABLE_NAME":       event.StringValue(src.Name),
			"COLUMN_NAME":      event.StringValue(name),
			"TYPE_NAME":        event.StringValue(typeName(name, kinds[name])),
			"ORDINAL_POSITION": event.IntValue(int64(i + 1)),
		}
	}

	return rows, nil
}

// spread returns up to most of the numbers below n, the first and the last
// among them.
func spread(n, most int) []int {
	if n <= most {
		out := make([]int, n)
		for i := range out {
			out[i] = i
		}

		return out
	}
	out := make([]int, most)
	for i := range out {
		out[i] = i * (n - 1) / (most - 1)
	}

	return out
}

// typeName names the type of a field that holds values of kinds, a bit per
// kind: numbers of both kinds are doubles, and any other mix is text.
func typeName(path string, kinds uint8) string {
	if path == ir.TimeColumn {
		return "timestamp"
	}
	switch kinds &^ (1 << vec.KindNull) {
	case 1 << vec.KindBool:
		return "boolean"
	case 1 << vec.KindInt:
		return "bigint"
	case 1 << vec.KindFloat, 1<<vec.KindInt | 1<<vec.KindFloat:
		return "double"
	case 1 << vec.KindVariant:
		return "array"
	}

	return "string"
}

// rowsOfChecked turns the columns of a result into rows while charging their
// memory to acct and checking ctx for cancellation.
func rowsOfChecked(ctx context.Context, res *exec.Result, schema ir.Schema, acct *mem.Account) ([]map[string]event.Value, error) {
	if res == nil {
		return nil, nil
	}
	if acct != nil && res.Rows > 0 {
		perRow := int64(64 + len(res.Columns)*48)
		if err := acct.ReserveNow(int64(res.Rows)*perRow + res.RetainedBytes()); err != nil {
			return nil, err
		}
	}
	rows := make([]map[string]event.Value, res.Rows)
	for i := range rows {
		if i&4095 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		rows[i] = make(map[string]event.Value, len(res.Columns))
	}
	for c := range res.Columns {
		name := res.Columns[c].Name
		kind := kindOf(schema, name)
		for i := range rows {
			if i&4095 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if v := res.Value(i, c); v.Kind != exec.KindAny || !res.Columns[c].Field {
				rows[i][name] = pipeline.RowValue(v, kind)
			}
		}
	}

	return rows, nil
}

// kindOf returns the IR kind of the values of a column: that of the time
// for the time, and that which schema gives a column it lists.
func kindOf(schema ir.Schema, name string) ir.Kind {
	if name == ir.TimeColumn {
		return ir.KindTimestamp
	}
	if col, listed := schema.Lookup(name); listed {
		return col.Type.Kind
	}

	return ir.KindAny
}

func (r *run) build(root ir.Node) (pipeline.Iterator, error) {
	before := len(r.snaps)
	return physical.Build(&ir.Plan{Root: root}, physical.Options{
		Source: r.source,
		ScoreSnapshot: func() *colstore.Snapshot {
			scan := singleInputScan(root)
			if scan == nil {
				return nil
			}
			if len(scan.Sources) == 1 {
				if part := r.ran[scan.Sources[0].Name]; part != nil {
					return part.snap
				}
			}
			if len(r.snaps) == before+1 {
				return r.snaps[before]
			}
			return nil
		},
		Describe:  r.describe,
		BatchSize: r.opts.BatchSize,
		Now:       r.opts.Now,
		Ctx:       r.ctx,
		Account:   &r.acct,
	})
}

// visibleSchema streams the same input as an event query. Sampling raw
// block directories would include names and types from rejected events.
func (r *run) visibleSchema(schema *ir.SourceSchema) (ir.Node, error) {
	root, err := r.push(schema.Input, false)
	if err != nil {
		return nil, err
	}
	it, err := r.build(root)
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	if err = it.Init(r.ctx); err != nil {
		return nil, err
	}
	kinds := map[string]uint8{}
	for {
		batch, err := it.Next(r.ctx)
		if err != nil {
			return nil, err
		}
		if batch == nil {
			break
		}
		for name, col := range batch.Columns {
			if err := r.ctx.Err(); err != nil {
				return nil, err
			}
			for i, v := range col {
				if !batch.IsPresent(name, i) {
					continue
				}
				kind := vec.KindString
				switch v.Type() {
				case event.FieldTypeInt:
					kind = vec.KindInt
				case event.FieldTypeFloat:
					kind = vec.KindFloat
				case event.FieldTypeArray, event.FieldTypeObject:
					kind = vec.KindVariant
				case event.FieldTypeBool:
					kind = vec.KindBool
				case event.FieldTypeNull:
					kind = vec.KindNull
				}
				kinds[name] |= 1 << kind
				if name == shred.RestPath && v.Type() == event.FieldTypeObject {
					collectRestVisibleKinds("", v.AsObject(), kinds)
				}
			}
		}
	}
	out := &ir.Values{Out: schema.Schema()}
	for i, name := range slices.Sorted(maps.Keys(kinds)) {
		out.Rows = append(out.Rows, []ir.Expr{ir.StringLit(schema.Source.Name), ir.StringLit(name), ir.StringLit(typeName(name, kinds[name])), ir.IntLit(int64(i + 1))})
	}
	return out, nil
}

func collectRestVisibleKinds(prefix string, obj map[string]event.Value, kinds map[string]uint8) {
	for k, v := range obj {
		full := k
		if prefix != "" {
			full = prefix + "." + k
		}
		if v.Type() == event.FieldTypeObject && len(v.AsObject()) > 0 {
			collectRestVisibleKinds(full, v.AsObject(), kinds)
			continue
		}
		kind := vec.KindString
		switch v.Type() {
		case event.FieldTypeInt:
			kind = vec.KindInt
		case event.FieldTypeFloat:
			kind = vec.KindFloat
		case event.FieldTypeArray, event.FieldTypeObject:
			kind = vec.KindVariant
		case event.FieldTypeBool:
			kind = vec.KindBool
		case event.FieldTypeNull:
			kind = vec.KindNull
		}
		kinds[full] |= 1 << kind
	}
}

// hasNonNumericArgBy reports whether plan contains an ArgMin/ArgMax aggregate
// whose ordering column holds string values in snap. Columnar exec.ArgMin and
// exec.ArgMax only compare numeric values, so string-ordered ArgMin/ArgMax
// falls back to the physical row engine.
func hasNonNumericArgBy(snap *colstore.Snapshot, n exec.Node) bool {
	for n != nil {
		switch x := n.(type) {
		case *exec.Aggregate:
			for _, a := range x.Aggs {
				if (a.Func == exec.ArgMin || a.Func == exec.ArgMax) && a.By != nil && a.By.Op == exec.OpColumn {
					if snapshotStringOnly(snap, a.By.Path) {
						return true
					}
				}
			}
			n = x.Input
		case *exec.Filter:
			n = x.Input
		case *exec.Project:
			n = x.Input
		case *exec.Sort:
			n = x.Input
		case *exec.StreamStats:
			n = x.Input
		default:
			return false
		}
	}
	return false
}
