package colstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildTestBatch(rows int, baseTime time.Time, step time.Duration, payloadSize int) *shred.Batch {
	b := shred.Get(shred.Options{})
	fID := b.FieldOfString("id")
	fMsg := b.FieldOfString("msg")
	msg := make([]byte, payloadSize)
	for i := range msg {
		msg[i] = 'a' + byte(i%26)
	}
	times := make([]int64, rows)
	for i := 0; i < rows; i++ {
		b.NextRow()
		b.PutInt(fID, i, int64(i))
		if payloadSize > 0 {
			b.PutString(fMsg, i, msg)
		}
		times[i] = baseTime.Add(time.Duration(i) * step).UnixNano()
	}
	b.AppendRows(times, rows*(16+payloadSize))
	return b
}

func TestStoreAppendBatch_LiveAndExpiredAndVisibility(t *testing.T) {
	t.Parallel()
	s, err := OpenStore(t.TempDir(), StoreOptions{
		Partition:     time.Hour,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	now := time.Now().UTC().Truncate(time.Hour)
	since := now.Add(-2 * time.Hour).UnixNano()

	b := shred.Get(shred.Options{})
	defer shred.Put(b)
	fTag := b.FieldOfString("tag")
	times := []int64{
		now.Add(-5 * time.Hour).UnixNano(), // expired
		now.UnixNano(),                     // live
		now.Add(-4 * time.Hour).UnixNano(), // expired
		now.Add(time.Minute).UnixNano(),    // live
	}
	for i := range times {
		b.NextRow()
		b.PutInt(fTag, i, int64(i))
	}
	b.AppendRows(times, 128)

	done, err := s.AppendBatchContext(context.Background(), b, since)
	if err != nil {
		t.Fatalf("AppendBatchContext: %v", err)
	}
	if done.Rows != 2 || done.Expired != 2 {
		t.Fatalf("done = %+v, want Rows=2 Expired=2", done)
	}

	// Buffered rows must be immediately visible via ReadSnapshot before Sync.
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}
	var bufferedRows uint64
	for _, h := range snap.Parts() {
		bufferedRows += h.Rows
	}
	snap.Release()
	if bufferedRows != 2 {
		t.Fatalf("buffered ReadSnapshot rows = %d, want 2", bufferedRows)
	}

	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	snap, err = s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatalf("ReadSnapshot after Sync: %v", err)
	}
	defer snap.Release()
	var diskRows uint64
	for _, h := range snap.Parts() {
		diskRows += h.Rows
	}
	if diskRows != 2 {
		t.Fatalf("committed rows = %d, want 2", diskRows)
	}
}

func TestStoreAppendBatch_BackpressureAndPoolReleaseOnError(t *testing.T) {
	t.Parallel()
	pool := mem.NewBytePool("ingest", 4096)
	budget := NewIngestBudget(IngestBudgetConfig{
		Pool:        pool,
		WaitTimeout: -1, // reject immediately when full
	})
	s, err := OpenStore(t.TempDir(), StoreOptions{
		BufferBytes:   4096,
		FlushInterval: -1,
		IngestBudget:  budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Single 4 KiB row requires 8 KiB budget (> 4 KiB pool limit) -> ErrIngestBufferFull with 0 leaked reservation.
	big := buildTestBatch(1, time.Now(), time.Millisecond, 4096)
	done, err := s.AppendBatchContext(context.Background(), big, 0)
	shred.Put(big)
	if !errors.Is(err, ErrIngestBufferFull) {
		t.Fatalf("err = %v, want ErrIngestBufferFull", err)
	}
	if done.Rows != 0 || done.Unprocessed != 1 {
		t.Fatalf("done = %+v, want Rows=0 Unprocessed=1", done)
	}
	if pool.Used() != 0 {
		t.Fatalf("pool.Used = %d after rejected AppendBatch, want 0", pool.Used())
	}

	// Multi-row batch partially fits (1 row accepted), remainder hits ErrIngestBufferFull cleanly.
	multi := buildTestBatch(10, time.Now(), time.Millisecond, 1024)
	done, err = s.AppendBatchContext(context.Background(), multi, 0)
	shred.Put(multi)
	if !errors.Is(err, ErrIngestBufferFull) {
		t.Fatalf("multi err = %v, want ErrIngestBufferFull", err)
	}
	if done.Rows < 1 || done.Rows+done.Unprocessed != 10 {
		t.Fatalf("multi done = %+v, want Rows>=1 and Rows+Unprocessed==10", done)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync after partial AppendBatch: %v", err)
	}

	// Closed store returns ErrClosed cleanly.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	small := buildTestBatch(2, time.Now(), time.Millisecond, 16)
	done, err = s.AppendBatchContext(context.Background(), small, 0)
	shred.Put(small)
	if !errors.Is(err, ErrClosed) || done.Unprocessed != 2 {
		t.Fatalf("closed store: done=%+v err=%v", done, err)
	}
}

func TestStoreAppendBatch_LargeRecordBypassesMaxLineBytes(t *testing.T) {
	t.Parallel()
	s, err := OpenStore(t.TempDir(), StoreOptions{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 2 MiB single record payload (exceeds 1 MiB NDJSON MaxLineBytes).
	b := buildTestBatch(1, time.Now(), time.Second, 2<<20)
	defer shred.Put(b)

	done, err := s.AppendBatchContext(context.Background(), b, 0)
	if err != nil || done.Rows != 1 {
		t.Fatalf("AppendBatch 2 MiB: done=%+v err=%v", done, err)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	if len(snap.Parts()) == 0 {
		t.Fatal("expected committed part")
	}
	p := snap.Parts()[0].Part
	if p.Rows != 1 {
		t.Fatalf("part rows = %d, want 1", p.Rows)
	}
	id, ok := p.PathID("msg")
	if !ok {
		t.Fatal("missing msg path")
	}
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatalf("OpenBlock: %v", err)
	}
	ref, ok := blk.Column(id, vec.KindString)
	if !ok {
		t.Fatal("missing msg string column in block 0")
	}
	var col vec.Column
	if err := blk.Decode(ref, &col); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got := len(col.Bytes(0)); got != 2<<20 {
		t.Fatalf("decoded msg len = %d, want %d", got, 2<<20)
	}
}
