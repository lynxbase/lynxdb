package database

import (
	"context"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
)

// ListPartitions describes the live partitions of an index in time order.
// While space is low it lists only committed parts, leaving buffered rows
// to the flusher.
func (db *DB) ListPartitions(ctx context.Context, index string) ([]colstore.PartitionStats, error) {
	if db.pressure.Load() == nil {
		parts, err := db.core.ListPartitions(ctx, index)
		if !colstore.IsDiskFull(err) {
			return parts, err
		}
		db.noteFull(err)
	}
	return db.core.StoredPartitions(ctx, index)
}

// DropPartition removes a partition and reports the events and bytes removed.
func (db *DB) DropPartition(ctx context.Context, index string, start time.Time) (colstore.PartitionStats, error) {
	stats, err := db.core.DropPartition(ctx, index, start)
	return stats, db.writeError(err)
}

// DetachPartition archives a partition before removing it from index.
func (db *DB) DetachPartition(ctx context.Context, index string, start time.Time, dest string) (colstore.PartitionStats, error) {
	return db.core.DetachPartition(ctx, index, start, dest)
}

// AttachPartition imports a partition subject to the index's usual retention.
func (db *DB) AttachPartition(ctx context.Context, index, src string) (colstore.PartitionStats, error) {
	if db.pressure.Load() != nil {
		return colstore.PartitionStats{}, ErrLowSpace
	}
	stats, err := db.core.AttachPartition(ctx, index, src)
	return stats, db.writeError(err)
}

// MovePartition atomically moves the partition starting at start between the
// hot volume (LocationLocal), cold_local_dir (LocationLocalCold), and S3
// (LocationS3).
func (db *DB) MovePartition(ctx context.Context, index string, start time.Time, target manifest.Location) (colstore.PartitionStats, error) {
	switch target {
	case manifest.LocationLocalCold:
		if db.cfg.ColdLocalDir == "" {
			return colstore.PartitionStats{}, colstore.ErrColdVolumeNotConfigured
		}
		if db.core.HasUnavailableColdVolume() {
			return colstore.PartitionStats{}, colstore.ErrColdVolumeUnavailable
		}
		if db.coldLowSpace.Load() {
			return colstore.PartitionStats{}, ErrLowSpace
		}
	case manifest.LocationLocal:
		if db.pressure.Load() != nil {
			return colstore.PartitionStats{}, ErrLowSpace
		}
	case manifest.LocationS3:
		if db.cfg.ObjStore == nil {
			return colstore.PartitionStats{}, colstore.ErrS3Unavailable
		}
	default:
		return colstore.PartitionStats{}, colstore.ErrInvalidTier
	}

	var opts []colstore.MoveOptions
	if db.storageIOBudget != nil {
		opts = []colstore.MoveOptions{{
			CopyFile:   db.storageIOBudget.CopyFile,
			UploadFile: db.storageIOBudget.UploadPartFile,
		}}
	}
	started := time.Now()
	stats, err := db.core.MovePartition(ctx, index, start, target, opts...)
	if db.cfg.TierObserver != nil {
		dir := tier.DirectionHotToCold
		var movedBytes int64
		switch target {
		case manifest.LocationLocal:
			dir = tier.DirectionColdToHot
			if err == nil {
				movedBytes = stats.Bytes
			}
		case manifest.LocationS3:
			dir = tier.DirectionHotToS3
			if err == nil {
				movedBytes = stats.S3Bytes
			}
		default:
			if err == nil {
				movedBytes = stats.Bytes
			}
		}
		db.cfg.TierObserver.ObserveTierMove(dir, time.Since(started), movedBytes, err)
	}
	if target == manifest.LocationLocal {
		return stats, db.writeError(err)
	}
	if target == manifest.LocationLocalCold && colstore.IsDiskFull(err) {
		db.coldLowSpace.Store(true)
		return stats, ErrLowSpace
	}
	return stats, err
}

// RunTieringOnce triggers one synchronous evaluation of automatic tiering
// policies across all indexes.
func (db *DB) RunTieringOnce(ctx context.Context) ([]tier.MovedPartition, error) {
	if db.tierManager == nil {
		return nil, nil
	}
	return db.tierManager.RunOnce(ctx)
}

// DrainStagingOnce synchronously drains queued s3_primary staged files FIFO.
func (db *DB) DrainStagingOnce(ctx context.Context) error {
	return db.core.DrainStagingOnce(ctx)
}
