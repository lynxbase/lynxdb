package sysdb

import (
	"context"
	"testing"
	"time"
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
