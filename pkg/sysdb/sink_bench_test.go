package sysdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func BenchmarkLogSinkAppend(b *testing.B) {
	ctx := context.Background()
	spec := testLogSpec(1)
	ts := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC).UnixNano()

	b.Run("disabled", func(b *testing.B) {
		sink := newLogSink(spec, sinkConfig{mode: ModeDisabled})
		defer sink.Close(ctx)
		b.ReportAllocs()
		for b.Loop() {
			if w, ok := sink.BeginRow(); ok {
				w.PutTimestampNs(0, ts)
				w.PutString(1, "finish")
				w.PutString(2, "SELECT count(*) FROM logs")
				w.PutInt(3, 12)
				sink.CommitRow(w)
			}
		}
	})

	b.Run("ring", func(b *testing.B) {
		ring := newRingBuffer(spec, 8192, nil)
		sink := newLogSink(spec, sinkConfig{mode: ModeRing, ring: ring})
		defer sink.Close(ctx)
		// Warm ring pages so steady-state wraparound is measured.
		for i := 0; i < 8192; i++ {
			if w, ok := sink.BeginRow(); ok {
				w.PutTimestampNs(0, ts)
				w.PutString(1, "finish")
				w.PutString(2, "SELECT count(*) FROM logs")
				w.PutInt(3, 12)
				sink.CommitRow(w)
			}
		}
		b.ReportAllocs()
		for b.Loop() {
			if w, ok := sink.BeginRow(); ok {
				w.PutTimestampNs(0, ts)
				w.PutString(1, "finish")
				w.PutString(2, "SELECT count(*) FROM logs")
				w.PutInt(3, 12)
				sink.CommitRow(w)
			}
		}
	})

	b.Run("persisted_buffer", func(b *testing.B) {
		sink := newLogSink(spec, sinkConfig{
			mode:           ModePersisted,
			store:          nil,
			flushInterval:  50 * time.Millisecond,
			flushBatchRows: 4096,
			maxBufferRows:  65536,
		})
		defer sink.Close(ctx)
		// Warm chunk pool.
		for i := 0; i < 16384; i++ {
			if w, ok := sink.BeginRow(); ok {
				w.PutTimestampNs(0, ts)
				w.PutString(1, "finish")
				w.PutString(2, "SELECT count(*) FROM logs")
				w.PutInt(3, 12)
				sink.CommitRow(w)
			}
		}
		_ = sink.Flush(ctx)
		b.ReportAllocs()
		for b.Loop() {
			if w, ok := sink.BeginRow(); ok {
				w.PutTimestampNs(0, ts)
				w.PutString(1, "finish")
				w.PutString(2, "SELECT count(*) FROM logs")
				w.PutInt(3, 12)
				sink.CommitRow(w)
			}
		}
	})
}

func BenchmarkQueryHash(b *testing.B) {
	q := `SELECT host, status, count(*) AS cnt FROM app_logs WHERE status >= 500 AND region = 'eu-north-1' GROUP BY host, status ORDER BY cnt DESC LIMIT 25`
	b.ReportAllocs()
	for b.Loop() {
		_ = QueryHash(q)
	}
}

func BenchmarkVirtualProviderScan(b *testing.B) {
	ctx := context.Background()
	names := make([]string, 128)
	summaries := make(map[string]UserTableSummary, 128)
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	for i := range names {
		n := fmt.Sprintf("tenant_logs_%03d", i)
		names[i] = n
		summaries[n] = UserTableSummary{
			Name:              n,
			StorageMode:       "local",
			Status:            "ready",
			TotalRows:         1_000_000,
			TotalBytes:        64 << 20,
			UncompressedBytes: 256 << 20,
			PartsCount:        4,
			PartitionsCount:   2,
			MinTime:           now.Add(-24 * time.Hour),
			MaxTime:           now,
			Retention:         "30d",
			SortKey:           "_time,host",
			PartDictionary:    true,
			WordIndex:         true,
			NgramFilter:       true,
		}
	}
	snapshotCalls := 0
	src := &DataSources{
		ListTableNames: func() []string { return names },
		TableSummary: func(name string, wantExtras bool) (UserTableSummary, bool) {
			if wantExtras {
				snapshotCalls++
			}
			s, ok := summaries[name]
			return s, ok
		},
	}
	spec := tablesSpec(src)

	b.Run("all_128_tables", func(b *testing.B) {
		req := ScanRequest{}
		b.ReportAllocs()
		for b.Loop() {
			_ = spec.Provider.Scan(ctx, req, func(*vec.Batch) error { return nil })
		}
	})

	b.Run("projected_and_pruned_1_table", func(b *testing.B) {
		req := ScanRequest{
			Columns: []string{"name", "total_rows"},
			Prune: []ir.Expr{
				&ir.Binary{
					Op: ir.OpEq,
					L:  &ir.FieldRef{Name: "name", T: ir.String},
					R:  ir.StringLit("tenant_logs_042"),
					T:  ir.Bool,
				},
			},
		}
		b.ReportAllocs()
		for b.Loop() {
			snapshotCalls = 0
			_ = spec.Provider.Scan(ctx, req, func(*vec.Batch) error { return nil })
			if snapshotCalls != 0 {
				b.Fatalf("expected 0 snapshot extra probes when unprojected, got %d", snapshotCalls)
			}
		}
	})
}
