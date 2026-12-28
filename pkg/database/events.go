package database

import (
	"context"
	"errors"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ingest/ndjson"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

// AppendBatch adds the rows of b to index, creating the index only when at
// least one row survives retention. An empty index routes to DefaultSource.
func (db *DB) AppendBatch(ctx context.Context, index string, b *shred.Batch) (colstore.Appended, error) {
	if index == "" {
		index = DefaultSource
	}
	if b == nil || b.Rows == 0 {
		return colstore.Appended{}, nil
	}
	if db.pressure.Load() != nil {
		done := colstore.Appended{Unprocessed: int64(b.Rows)}
		db.core.RecordIngest(index, done.IngestTotals(b.Bytes))
		return done, ErrLowSpace
	}
	if db.cfg.StorageMode == colstore.StorageModeS3Primary && db.cfg.StagingMaxBytes > 0 &&
		(db.core.StagingFull() || db.core.StagingBacklogBytes() >= db.cfg.StagingMaxBytes) {
		done := colstore.Appended{Unprocessed: int64(b.Rows)}
		db.core.RecordIngest(index, done.IngestTotals(b.Bytes))
		return done, colstore.ErrStagingFull
	}
	done, err := db.core.AppendBatchContext(ctx, index, b)
	if err != nil {
		panicerr.ReportAll(db.log, "ingest panicked", err, "index", index)
	}
	if done.Expired > 0 {
		db.expired.Add(done.Expired)
	}

	return done, db.writeError(err)
}

// AppendEvents adds events to the indexes they name, each written as one
// JSON object; an event without an index goes to DefaultSource.
func (db *DB) AppendEvents(events []*event.Event) error {
	_, err := db.AppendEventsWithStatsContext(context.Background(), events)
	return err
}

// AppendEventsWithStats reports each index's contribution even if another
// index failed. Bytes counts the encoded NDJSON presented to AppendLines.
func (db *DB) AppendEventsWithStats(events []*event.Event) (colstore.IngestTotals, error) {
	return db.AppendEventsWithStatsContext(context.Background(), events)
}

// AppendEventsWithStatsContext is AppendEventsWithStats honoring ctx
// cancellation while waiting for shared ingest buffer headroom.
func (db *DB) AppendEventsWithStatsContext(ctx context.Context, events []*event.Event) (colstore.IngestTotals, error) {
	return db.AppendEventsWithDurability(ctx, events, wal.DurabilityMemory)
}

// AppendEventsWithDurability encodes events per index and appends them under
// durability mode dur.
func (db *DB) AppendEventsWithDurability(ctx context.Context, events []*event.Event, dur wal.Durability) (colstore.IngestTotals, error) {
	var totals colstore.IngestTotals
	if len(events) == 0 {
		return totals, nil
	}
	byIndex := map[string][]byte{}
	var order []string
	for _, ev := range events {
		index := ev.Index
		if index == "" {
			index = DefaultSource
		}
		buf, ok := byIndex[index]
		if !ok {
			order = append(order, index)
		}
		byIndex[index] = append(ndjson.AppendEvent(buf, ev), '\n')
	}
	if dur == wal.DurabilityMemory {
		var errs []error
		for _, index := range order {
			lines := byIndex[index]
			done, err := db.AppendLinesContext(ctx, index, lines)
			t := done.IngestTotals(len(lines))
			totals.Events += t.Events
			totals.Bytes += t.Bytes
			totals.Refused += t.Refused
			totals.Expired += t.Expired
			if err != nil {
				errs = append(errs, err)
			}
		}
		return totals, errors.Join(errs...)
	}

	inputs := make([]DurableIndexInput, len(order))
	for i, index := range order {
		inputs[i] = DurableIndexInput{Index: index, Lines: byIndex[index], Text: true}
	}
	results, _, err := db.AppendMultiWithDurability(ctx, inputs, dur)
	for i, done := range results {
		t := done.IngestTotals(len(inputs[i].Lines))
		totals.Events += t.Events
		totals.Bytes += t.Bytes
		totals.Refused += t.Refused
		totals.Expired += t.Expired
	}
	return totals, err
}
