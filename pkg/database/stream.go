package database

import (
	"context"
	"errors"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// QueryStream acquires a query slot and memory budget, runs c incrementally,
// and invokes consume for each batch before releasing the slot.
func (db *DB) QueryStream(
	ctx context.Context,
	c *query.Compiled,
	opts QueryOptions,
	consume columnar.BatchConsumer,
) (meta columnar.StreamMeta, err error) {
	if db.timeRangeLimitActive(opts) {
		if err := db.checkTimeRangeAdmission(c, &opts); err != nil {
			return columnar.StreamMeta{}, err
		}
	}
	release, err := db.acquire(ctx, opts)
	if err != nil {
		return columnar.StreamMeta{}, err
	}
	defer release()

	start := time.Now()
	limit := db.executionLimit(opts.Timeout)
	execCtx, cancel, budget := db.queryContext(ctx, opts, start, limit)
	defer budget.Close()
	defer cancel()
	defer func() {
		if v := recover(); v != nil {
			cancel()
			err = db.QueryPanic("", v)
		}
	}()

	if opts.Now.IsZero() {
		opts.Now = start
	}
	plan := c.Plan
	if !opts.From.IsZero() || !opts.To.IsZero() {
		plan = &ir.Plan{Root: narrow(plan.Root, opts.From, opts.To, opts.Now)}
	}

	maxWorkers := db.core.QueryWorkersCap()
	if opts.Class == ClassBackground {
		maxWorkers = db.core.QueryWorkersCapForBackground()
	}

	meta, err = db.core.QueryStream(execCtx, plan, columnar.Options{
		DefaultSource: DefaultSource,
		Now:           opts.Now,
		MaxWorkers:    maxWorkers,
		ResultCache:   db.resultCache,
		ResultScope:   c.PolicyID,
		NoCache:       opts.NoCache,
		OnUnavailable: db.cfg.OnUnavailable,
		AllowIndex:    opts.AllowIndex,
		OnIdleFlush:   opts.OnIdleFlush,
	}, consume)
	if err != nil {
		if _, ok := errors.AsType[*panicerr.Error](err); ok {
			err = db.reportPanics("", err)
		}
	}

	elapsed := time.Since(start)
	if db.fastScheduler != nil && err == nil {
		db.fastScheduler.ObserveDuration(elapsed)
	}
	err = limit.queryError(execCtx, budget, err, elapsed, "")
	cancel()
	if err != nil {
		return meta, err
	}
	if opts.OnStreamComplete != nil {
		if err = opts.OnStreamComplete(meta); err != nil {
			return meta, err
		}
	}

	return meta, nil
}
