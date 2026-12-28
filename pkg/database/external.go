package database

import (
	"context"
	"math"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// SetLakeCatalog attaches an external table catalog (such as *lake.Registry or
// an enterprise Iceberg/Glue catalog) to db so queries referencing quoted
// s3:// / file:// URIs or registered external table names execute directly
// through pkg/colstore/exec.RunExternal.
func (db *DB) SetLakeCatalog(cat lake.Catalog) {
	if db == nil {
		return
	}
	db.lakeMu.Lock()
	db.lakeCatalog = cat
	db.lakeMu.Unlock()

	if cat == nil {
		db.core.SetExternalResolver(nil)

		return
	}
	db.core.SetExternalResolver(func(ctx context.Context, name string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error) {
		var principal auth.KeyInfo
		if k := auth.KeyInfoFromContext(ctx); k != nil {
			principal = *k
		}
		filter := lake.RowFilter{
			Prune:   scan.Prune,
			Columns: scan.Columns,
			Limit:   scan.Limit,
			Now:     now,
			Budget:  mem.BudgetFrom(ctx),
		}
		if scan.Time != nil && !scan.Time.IsZero() {
			hasLo, lo, hasHi, hi, empty := scan.Time.ResolveNanos(now)
			if empty {
				filter.MinTime = math.MaxInt64
				filter.MaxTime = math.MinInt64
				filter.HasMinTime = true
				filter.HasMaxTime = true
			} else {
				if hasLo {
					filter.MinTime = lo
					filter.HasMinTime = true
				}
				if hasHi {
					// ir.TimeRange Latest is exclusive; convert to inclusive upper bound.
					filter.MaxTime = hi - 1
					filter.HasMaxTime = true
				}
			}
		}

		return cat.Resolve(ctx, principal, name, filter)
	})
}

// LakeCatalog returns the configured external lake catalog, or nil if unset.
func (db *DB) LakeCatalog() lake.Catalog {
	if db == nil {
		return nil
	}
	db.lakeMu.RLock()
	cat := db.lakeCatalog
	db.lakeMu.RUnlock()

	return cat
}

// SetLakeIndexerManager attaches the server-side LakeIndexerManager and an
// optional teardown hook invoked when db closes.
func (db *DB) SetLakeIndexerManager(mgr *indexer.LakeIndexerManager, cleanup func()) {
	if db == nil {
		return
	}
	db.lakeMu.Lock()
	db.lakeIndexers = mgr
	db.lakeCleanupFn = cleanup
	db.lakeMu.Unlock()
}

// LakeIndexerManager returns the attached LakeIndexerManager, or nil if unset.
func (db *DB) LakeIndexerManager() *indexer.LakeIndexerManager {
	if db == nil {
		return nil
	}
	db.lakeMu.RLock()
	mgr := db.lakeIndexers
	db.lakeMu.RUnlock()

	return mgr
}
