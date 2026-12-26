package database

import (
	"context"
	"errors"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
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
	return db.queryStream(ctx, c, opts, consume, nil)
}

// QueryStreamParallel acquires a query slot and memory budget, runs c in
// parallel across scan workers, and invokes consume concurrently with stable
// workerIDs before releasing the slot.
func (db *DB) QueryStreamParallel(
	ctx context.Context,
	c *query.Compiled,
	opts QueryOptions,
	consume columnar.ParallelBatchConsumer,
) (meta columnar.StreamMeta, err error) {
	return db.queryStream(ctx, c, opts, nil, consume)
}

func (db *DB) queryStream(
	ctx context.Context,
	c *query.Compiled,
	opts QueryOptions,
	consume columnar.BatchConsumer,
	parallel columnar.ParallelBatchConsumer,
) (meta columnar.StreamMeta, err error) {
	if db.timeRangeLimitActive(opts) {
		if err := db.checkTimeRangeAdmission(c, &opts); err != nil {
			return columnar.StreamMeta{}, err
		}
	}
	release, queueWait, err := db.acquireWithWait(ctx, opts)
	if err != nil {
		return columnar.StreamMeta{}, err
	}
	defer release()

	start := time.Now()
	queryID := opts.QueryID
	if queryID == "" {
		queryID = newJobID()
	}
	limit := db.executionLimit(opts.Timeout)
	execCtx, cancel, budget := db.queryContext(ctx, opts, start, limit)
	defer budget.Close()
	defer cancel()

	keyID := opts.KeyID
	if keyID == "" {
		if p := auth.PrincipalFromContext(execCtx); p != nil {
			keyID = p.ID
		}
	}
	dialect := "ppl"
	var querySrc string
	if c != nil {
		dialect = c.Dialect.String()
		querySrc = c.Source
	}
	proc := &directQueryProc{
		id:        queryID,
		dialect:   dialect,
		keyID:     keyID,
		query:     querySrc,
		started:   start,
		queueWait: queueWait,
		budget:    budget,
		ioStats:   opts.IOStats,
	}
	db.directProcs.add(proc)
	defer db.directProcs.remove(queryID)

	db.recordQueryStart(execCtx, c, opts, queryID, queueWait)

	defer func() {
		if v := recover(); v != nil {
			cancel()
			err = db.QueryPanic(queryID, v)
			db.recordQueryStreamFinish(execCtx, c, opts, queryID, time.Since(start), queueWait, budget, opts.IOStats, meta, err)
		}
	}()

	if c != nil && c.SystemFlushLogs {
		if p := auth.PrincipalFromContext(execCtx); p != nil && !p.IsRoot && !p.Allows(auth.ScopeAdmin) {
			err = ErrSystemFlushForbidden
		} else {
			err = db.FlushSystemLogs(execCtx)
		}
		elapsed := time.Since(start)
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
	if c != nil && c.LakeIndexerOp != nil {
		tbl, schema, _, opErr := db.execLakeIndexerOp(execCtx, c.LakeIndexerOp)
		err = opErr
		if err == nil && tbl != nil && tbl.Rows > 0 && consume != nil {
			meta.Rows = int64(tbl.Rows)
			err = consume(tbl, schema)
		}
		elapsed := time.Since(start)
		err = limit.queryError(execCtx, budget, err, elapsed, "")
		db.recordQueryStreamFinish(execCtx, c, opts, queryID, elapsed, queueWait, budget, opts.IOStats, meta, err)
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

	if opts.Now.IsZero() {
		opts.Now = start
	}
	plan := c.Plan
	if !opts.From.IsZero() || !opts.To.IsZero() {
		plan = &ir.Plan{Root: db.narrowNode(plan.Root, opts.From, opts.To, opts.Now)}
	}

	maxWorkers := db.core.QueryWorkersCap()
	if opts.Class == ClassBackground {
		maxWorkers = db.core.QueryWorkersCapForBackground()
	}

	colOpts := columnar.Options{
		DefaultSource:  DefaultSource,
		Now:            opts.Now,
		MaxWorkers:     maxWorkers,
		ResultCache:    db.resultCache,
		ResultScope:    c.PolicyID,
		NoCache:        opts.NoCache,
		OnUnavailable:  db.cfg.OnUnavailable,
		AllowIndex:     opts.AllowIndex,
		OnStreamSchema: opts.OnStreamSchema,
		OnIdleFlush:    opts.OnIdleFlush,
	}
	if parallel != nil {
		meta, err = db.core.QueryStreamParallel(execCtx, plan, colOpts, parallel)
	} else {
		meta, err = db.core.QueryStream(execCtx, plan, colOpts, consume)
	}
	if err != nil {
		if _, ok := errors.AsType[*panicerr.Error](err); ok {
			err = db.reportPanics(queryID, err)
		}
	}

	elapsed := time.Since(start)
	if db.fastScheduler != nil && err == nil {
		db.fastScheduler.ObserveDuration(elapsed)
	}
	err = limit.queryError(execCtx, budget, err, elapsed, "")
	db.recordQueryStreamFinish(execCtx, c, opts, queryID, elapsed, queueWait, budget, opts.IOStats, meta, err)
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
