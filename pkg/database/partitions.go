package database

import (
	"context"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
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
