package database

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// ErrTimeRangeTooWide reports a query refused at admission because at least one
// scan covers a wider time span than query.max_time_range (or an index-level
// max_time_range override) allows, or has no lower time bound.
var ErrTimeRangeTooWide = errors.New("database: query time range too wide")

// TimeRangeError carries structured details for a query rejected by the time
// range limit before acquiring an execution slot or opening data blocks.
type TimeRangeError struct {
	// Range is the effective scan width that exceeded Limit; zero when Unbounded.
	Range time.Duration
	// Limit is the effective maximum time range that was exceeded.
	Limit time.Duration
	// Unbounded is true when a scan has no lower time bound.
	Unbounded bool
	// Index is non-empty when the limit came from a per-index max_time_range override.
	Index string
	// Subsearch is true when the offending scan is inside a subsearch or subquery.
	Subsearch bool
}

func (e *TimeRangeError) Error() string {
	subject := "the query"
	if e.Subsearch {
		subject = "a subsearch in the query"
	}
	source := "query.max_time_range"
	if e.Index != "" {
		source = fmt.Sprintf("index %q max_time_range", e.Index)
	}
	limitStr := formatRangeDuration(e.Limit)
	if e.Unbounded {
		return fmt.Sprintf("%s has no lower time bound, exceeding the %s allowed by %s; narrow it with from and to, or earliest=",
			subject, limitStr, source)
	}
	return fmt.Sprintf("%s covers %s, more than the %s allowed by %s; narrow it with from and to, or earliest=",
		subject, formatRangeDuration(e.Range), limitStr, source)
}

func (e *TimeRangeError) Unwrap() error { return ErrTimeRangeTooWide }

// SetMaxTimeRange updates the server-wide query time range limit for subsequent
// queries. Zero disables the server-wide limit (per-index overrides still apply).
func (db *DB) SetMaxTimeRange(limit time.Duration) {
	db.timeRangeMu.Lock()
	db.maxTimeRange.Store(int64(limit))
	db.refreshTimeRangeActiveLocked()
	db.timeRangeMu.Unlock()
}

// MaxTimeRange returns the current server-wide query time range limit, or zero
// if unlimited.
func (db *DB) MaxTimeRange() time.Duration { return time.Duration(db.maxTimeRange.Load()) }

// SetIndexMaxTimeRange updates an existing index's query max_time_range
// override. Nil restores inheritance of query.max_time_range and zero disables
// the limit for that index.
func (db *DB) SetIndexMaxTimeRange(index string, limit *time.Duration) (bool, error) {
	found, err := db.core.SetMaxTimeRange(index, limit)
	if found {
		db.refreshTimeRangeActive()
	}
	return found, db.writeError(err)
}

// UpdateIndexPolicy atomically updates retention and/or max_time_range overrides
// on an existing index.
func (db *DB) UpdateIndexPolicy(index string, retention *time.Duration, setRetention bool, maxTimeRange *time.Duration, setMaxTimeRange bool) (bool, error) {
	return db.UpdateIndexSettings(index, columnar.SettingsPatch{
		SetRetention:    setRetention,
		Retention:       retention,
		SetMaxTimeRange: setMaxTimeRange,
		MaxTimeRange:    maxTimeRange,
	})
}

// SetIndexWordIndex changes whether subsequent merges and loads of an existing
// index build word lists.
func (db *DB) SetIndexWordIndex(index string, on bool) (bool, error) {
	return db.UpdateIndexSettings(index, columnar.SettingsPatch{WordIndex: &on})
}

// UpdateIndexSettings atomically updates mutable settings (retention,
// max_time_range, and/or word_index) on an existing index.
func (db *DB) UpdateIndexSettings(index string, patch columnar.SettingsPatch) (bool, error) {
	found, err := db.core.UpdateSettings(index, patch)
	if found {
		db.refreshTimeRangeActive()
	}
	return found, db.writeError(err)
}

func (db *DB) refreshTimeRangeActive() {
	db.timeRangeMu.Lock()
	db.refreshTimeRangeActiveLocked()
	db.timeRangeMu.Unlock()
}

func (db *DB) refreshTimeRangeActiveLocked() {
	active := db.maxTimeRange.Load() > 0
	if !active && db.core != nil {
		if snap := db.core.MaxTimeRangeSnapshot(); snap != nil && snap.HasPositive {
			active = true
		}
	}
	if active {
		db.timeRangeActive.Store(1)
	} else {
		db.timeRangeActive.Store(0)
	}
}

// timeRangeLimitActive is a single-atomic-load fast-path gate that reports
// whether any server-wide, per-query, or per-index time range limit applies.
func (db *DB) timeRangeLimitActive(opts QueryOptions) bool {
	return opts.MaxTimeRange >= 0 && (db.timeRangeActive.Load() != 0 || opts.MaxTimeRange > 0)
}

// checkTimeRangeAdmission is the out-of-line slow path invoked only when a
// server-wide, per-index, or per-query time range limit is active.
//
//go:noinline
func (db *DB) checkTimeRangeAdmission(c *query.Compiled, opts *QueryOptions) error {
	if opts.MaxTimeRange < 0 {
		return nil
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	return db.checkTimeRange(c, *opts)
}

// timeRangeCheck holds immutable per-query admission parameters in one
// stack-allocated struct so recursive tree walks pass a single pointer instead
// of three 24-byte time.Time values.
type timeRangeCheck struct {
	from          time.Time
	to            time.Time
	now           time.Time
	serverLimit   time.Duration
	snap          *columnar.MaxTimeRangeSnapshot
	allowIndex    func(string) bool
	explicitLimit bool
}

// checkTimeRange validates every scan in c.Plan (including subqueries, joins,
// and unions) against the effective time range limit before slot admission or
// data block access. It allocates nothing on the permitted path.
func (db *DB) checkTimeRange(c *query.Compiled, opts QueryOptions) error {
	if opts.MaxTimeRange < 0 || c == nil || c.Plan == nil || c.Plan.Root == nil {
		return nil
	}
	rc := timeRangeCheck{
		from:       opts.From,
		to:         opts.To,
		now:        opts.Now,
		allowIndex: opts.AllowIndex,
	}
	if opts.MaxTimeRange > 0 {
		rc.serverLimit = opts.MaxTimeRange
		rc.explicitLimit = true
	} else {
		rc.serverLimit = time.Duration(db.maxTimeRange.Load())
		rc.snap = db.core.MaxTimeRangeSnapshot()
		if rc.serverLimit <= 0 && (rc.snap == nil || !rc.snap.HasPositive) {
			return nil
		}
	}
	return db.checkNodeTimeRange(c.Plan.Root, &rc, false)
}

func (db *DB) checkNodeTimeRange(n ir.Node, rc *timeRangeCheck, subsearch bool) error {
	if n == nil {
		return nil
	}
	switch x := n.(type) {
	case *ir.Scan:
		return db.checkScanTimeRange(x, nil, rc, subsearch)
	case *ir.Filter:
		if scan, ok := x.Input.(*ir.Scan); ok {
			if err := db.checkScanTimeRange(scan, x.Cond, rc, subsearch); err != nil {
				return err
			}
			return db.checkExprSubqueries(x.Cond, rc)
		}
		if err := db.checkExprSubqueries(x.Cond, rc); err != nil {
			return err
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.Compute:
		for i := range x.Assigns {
			if err := db.checkExprSubqueries(x.Assigns[i].Expr, rc); err != nil {
				return err
			}
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.Aggregate:
		for i := range x.Groups {
			if err := db.checkExprSubqueries(x.Groups[i].Expr, rc); err != nil {
				return err
			}
		}
		for i := range x.Aggs {
			if err := db.checkExprSubqueries(x.Aggs[i].Agg, rc); err != nil {
				return err
			}
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.Window:
		for i := range x.PartitionBy {
			if err := db.checkExprSubqueries(x.PartitionBy[i].Expr, rc); err != nil {
				return err
			}
		}
		for i := range x.Funcs {
			if err := db.checkExprSubqueries(x.Funcs[i].Agg, rc); err != nil {
				return err
			}
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.Sort:
		for i := range x.Keys {
			if err := db.checkExprSubqueries(x.Keys[i].Expr, rc); err != nil {
				return err
			}
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.TopN:
		for i := range x.Keys {
			if err := db.checkExprSubqueries(x.Keys[i].Expr, rc); err != nil {
				return err
			}
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.Dedup:
		for _, k := range x.Keys {
			if err := db.checkExprSubqueries(k, rc); err != nil {
				return err
			}
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.Join:
		for _, k := range x.LeftKeys {
			if err := db.checkExprSubqueries(k, rc); err != nil {
				return err
			}
		}
		for _, k := range x.RightKeys {
			if err := db.checkExprSubqueries(k, rc); err != nil {
				return err
			}
		}
		if err := db.checkExprSubqueries(x.Cond, rc); err != nil {
			return err
		}
		if err := db.checkNodeTimeRange(x.Left, rc, subsearch); err != nil {
			return err
		}
		return db.checkNodeTimeRange(x.Right, rc, true)
	case *ir.Extract:
		if err := db.checkExprSubqueries(x.Source, rc); err != nil {
			return err
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.Patterns:
		if err := db.checkExprSubqueries(x.Source, rc); err != nil {
			return err
		}
		for _, g := range x.GroupBy {
			if err := db.checkExprSubqueries(g, rc); err != nil {
				return err
			}
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.FillNull:
		for i := range x.Fields {
			if err := db.checkExprSubqueries(x.Fields[i].Expr, rc); err != nil {
				return err
			}
		}
		if err := db.checkExprSubqueries(x.Default, rc); err != nil {
			return err
		}
		return db.checkNodeTimeRange(x.Input, rc, subsearch)
	case *ir.Values:
		for _, row := range x.Rows {
			for _, cell := range row {
				if err := db.checkExprSubqueries(cell, rc); err != nil {
					return err
				}
			}
		}
		return nil
	case *ir.Union:
		for i, in := range x.Sources {
			if err := db.checkNodeTimeRange(in, rc, subsearch || i > 0); err != nil {
				return err
			}
		}
		return nil
	}

	var inBuf [2]ir.Node
	for _, in := range ir.AppendInputs(inBuf[:0], n) {
		if err := db.checkNodeTimeRange(in, rc, subsearch); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) checkExprSubqueries(e ir.Expr, rc *timeRangeCheck) error {
	switch x := e.(type) {
	case nil, *ir.Literal, *ir.FieldRef, *ir.RelativeTime, *ir.Search, *ir.LambdaParam:
		return nil
	case *ir.Binary:
		if err := db.checkExprSubqueries(x.L, rc); err != nil {
			return err
		}
		return db.checkExprSubqueries(x.R, rc)
	case *ir.Unary:
		return db.checkExprSubqueries(x.X, rc)
	case *ir.Call:
		for _, a := range x.Args {
			if err := db.checkExprSubqueries(a, rc); err != nil {
				return err
			}
		}
		return nil
	case *ir.AggCall:
		for _, a := range x.Args {
			if err := db.checkExprSubqueries(a, rc); err != nil {
				return err
			}
		}
		return db.checkExprSubqueries(x.Filter, rc)
	case *ir.Subquery:
		if err := db.checkNodeTimeRange(x.Plan, rc, true); err != nil {
			return err
		}
		for _, a := range x.Args {
			if err := db.checkExprSubqueries(a, rc); err != nil {
				return err
			}
		}
		return nil
	}
	var buf [4]ir.Expr
	for _, c := range ir.AppendExprChildren(buf[:0], e) {
		if err := db.checkExprSubqueries(c, rc); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) checkScanTimeRange(scan *ir.Scan, cond ir.Expr, rc *timeRangeCheck, subsearch bool) error {
	if len(scan.Sources) > 0 {
		allSys := true
		for _, s := range scan.Sources {
			if !auth.IsSystemIndex(s.Name) {
				allSys = false
				break
			}
		}
		if allSys {
			return nil
		}
	}
	limit := rc.serverLimit
	var limitIndex string
	if !rc.explicitLimit && rc.snap != nil {
		limit, limitIndex = db.core.ResolveMaxTimeRangeAllowed(scan.Sources, DefaultSource, rc.serverLimit, rc.allowIndex)
	}
	if limit <= 0 {
		return nil
	}

	earliest, latest, empty := irplan.ScanTimeRange(scan, cond, rc.now)
	if empty {
		return nil
	}
	if !rc.from.IsZero() && (earliest.IsZero() || rc.from.After(earliest)) {
		earliest = rc.from
	}
	if !rc.to.IsZero() && (latest.IsZero() || rc.to.Before(latest)) {
		latest = rc.to
	}

	if earliest.IsZero() {
		return &TimeRangeError{
			Limit:     limit,
			Unbounded: true,
			Index:     limitIndex,
			Subsearch: subsearch,
		}
	}

	upper := latest
	if upper.IsZero() {
		upper = rc.now
	}
	if !upper.After(earliest) {
		return nil
	}

	width := upper.Sub(earliest)
	if width > limit {
		return &TimeRangeError{
			Range:     width,
			Limit:     limit,
			Index:     limitIndex,
			Subsearch: subsearch,
		}
	}
	return nil
}

func formatRangeDuration(d time.Duration) string {
	if d == math.MaxInt64 {
		return ">292y"
	}
	if d <= 0 {
		return "0s"
	}
	const day = 24 * time.Hour
	if d >= day {
		days := d / day
		rem := d % day
		if rem == 0 {
			return fmt.Sprintf("%dd", days)
		}
		return fmt.Sprintf("%dd%s", days, formatSubDayDuration(rem))
	}
	return formatSubDayDuration(d)
}

func formatSubDayDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = s[:len(s)-2]
		if strings.HasSuffix(s, "h0m") {
			s = s[:len(s)-2]
		}
	}
	return s
}
