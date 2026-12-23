package objstore

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestMetricsRecorderAndEnums(t *testing.T) {
	t.Parallel()

	if got := SizeClassForBytes(256 << 10); got != SizeClassLE256K || got.String() != "le_256k" {
		t.Fatalf("256 KiB size class = %v (%s), want le_256k", got, got.String())
	}
	if got := SizeClassForBytes((256 << 10) + 1); got != SizeClass256K2M || got.String() != "256k_2m" {
		t.Fatalf("256 KiB+1 size class = %v (%s), want 256k_2m", got, got.String())
	}
	if got := SizeClassForBytes(2 << 20); got != SizeClass256K2M {
		t.Fatalf("2 MiB size class = %v, want 256k_2m", got)
	}
	if got := SizeClassForBytes((2 << 20) + 1); got != SizeClassGT2M || got.String() != "gt_2m" {
		t.Fatalf("2 MiB+1 size class = %v (%s), want gt_2m", got, got.String())
	}

	wantOps := [NumStoreOps]string{"get_range", "put", "multipart_put", "head", "list", "delete"}
	for i, want := range wantOps {
		if got := StoreOp(i).String(); got != want {
			t.Fatalf("StoreOp(%d) = %q, want %q", i, got, want)
		}
	}
	wantStatuses := [NumGetStatuses]string{"ok", "404", "412", "429", "503", "err"}
	for i, want := range wantStatuses {
		if got := GetStatus(i).String(); got != want {
			t.Fatalf("GetStatus(%d) = %q, want %q", i, got, want)
		}
	}
	wantReasons := [NumRetryReasons]string{"503_slowdown", "429", "5xx", "timeout", "reset"}
	for i, want := range wantReasons {
		if got := RetryReason(i).String(); got != want {
			t.Fatalf("RetryReason(%d) = %q, want %q", i, got, want)
		}
	}
	wantOutcomes := [NumHedgeOutcomes]string{"won", "lost", "aborted"}
	for i, want := range wantOutcomes {
		if got := HedgeOutcome(i).String(); got != want {
			t.Fatalf("HedgeOutcome(%d) = %q, want %q", i, got, want)
		}
	}

	var rec MetricsRecorder
	rec.BeginOp(StoreOpGetRange)
	if snap := rec.Snapshot(128); snap.Inflight[StoreOpGetRange] != 1 || snap.AIMDLimit != 128 {
		t.Fatalf("inflight snapshot = %+v", snap)
	}
	rec.EndOp(StoreOpGetRange, SizeClassLE256K, int64(12*time.Millisecond))
	rec.BeginOp(StoreOpGetRange)
	rec.EndOp(StoreOpGetRange, SizeClassLE256K, int64(15*time.Second))

	rec.RecordGet(ClassIndex, GetStatusOK, 65536)
	rec.AddCoalescedHoleBytes(ClassIndex, 16384)
	rec.RecordRetry(RetryReason503SlowDown)
	rec.RecordHedge(HedgeOutcomeWon)

	snap := rec.Snapshot(96)
	if snap.Inflight[StoreOpGetRange] != 0 {
		t.Fatalf("Inflight[get_range] = %d, want 0", snap.Inflight[StoreOpGetRange])
	}
	if snap.S3Gets[ClassIndex][GetStatusOK] != 1 || snap.S3BytesFetched[ClassIndex] != 65536 {
		t.Fatalf("S3Gets/Bytes = (%d, %d), want (1, 65536)",
			snap.S3Gets[ClassIndex][GetStatusOK], snap.S3BytesFetched[ClassIndex])
	}
	if snap.CoalescedHoleBytes[ClassIndex] != 16384 {
		t.Fatalf("CoalescedHoleBytes = %d, want 16384", snap.CoalescedHoleBytes[ClassIndex])
	}
	if snap.Retries[RetryReason503SlowDown] != 1 || snap.Hedges[HedgeOutcomeWon] != 1 {
		t.Fatalf("Retries/Hedges = (%d, %d), want (1, 1)",
			snap.Retries[RetryReason503SlowDown], snap.Hedges[HedgeOutcomeWon])
	}

	hist := snap.RequestDuration[StoreOpGetRange][SizeClassLE256K]
	if hist.Count != 2 {
		t.Fatalf("hist.Count = %d, want 2", hist.Count)
	}
	// 12ms falls in <= 25ms bucket (index 2); 15s falls in +Inf overflow.
	if hist.Buckets[0] != 0 || hist.Buckets[1] != 0 || hist.Buckets[2] != 1 || hist.Buckets[NumDurationBuckets-1] != 1 {
		t.Fatalf("unexpected cumulative histogram buckets: %v", hist.Buckets)
	}
}

func TestFaultStoreMetricsSnapshotAndIOStatsEmpty(t *testing.T) {
	t.Parallel()

	var zero IOStatsSnapshot
	if !zero.Empty() {
		t.Fatal("zero IOStatsSnapshot reported non-empty")
	}
	nonZero := IOStatsSnapshot{L1HitBlocks: 1}
	if nonZero.Empty() {
		t.Fatal("non-zero IOStatsSnapshot reported empty")
	}

	fs := NewFaultStore(NewMemStore())
	ctx := WithIOStats(context.Background(), &IOStats{})
	payload := bytes.Repeat([]byte{0x42}, 128<<10)
	if _, err := fs.Put(ctx, "k1", bytes.NewReader(payload), PutOptions{ContentLength: int64(len(payload))}); err != nil {
		t.Fatal(err)
	}

	ranges := []ByteRange{
		{Offset: 0, Length: 32 << 10},
		{Offset: 48 << 10, Length: 32 << 10}, // 16 KiB hole coalesced
	}
	err := fs.GetRangesCoalesced(ctx, "k1", ranges, GetOptions{Class: ClassMetadata}, func(_ int, _ []byte) error {
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	fs.SetHook(func(op Op, _ string, _ int64) FaultAction {
		if op == OpGetRange {
			return FaultAction{Err: ErrNotFound}
		}
		return FaultAction{}
	})
	var dst [16]byte
	if _, err := fs.GetRange(ctx, "missing", ByteRange{Offset: 0, Length: 16}, dst[:], GetOptions{Class: ClassMetadata}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got err=%v, want ErrNotFound", err)
	}

	ms := fs.MetricsSnapshot()
	if ms.S3Gets[ClassMetadata][GetStatusOK] != 1 || ms.S3Gets[ClassMetadata][GetStatus404] != 1 {
		t.Fatalf("S3Gets[metadata] = %v, want ok=1, 404=1", ms.S3Gets[ClassMetadata])
	}
	if ms.S3BytesFetched[ClassMetadata] != 80<<10 || ms.CoalescedHoleBytes[ClassMetadata] != 16<<10 {
		t.Fatalf("bytes=%d holes=%d, want %d and %d",
			ms.S3BytesFetched[ClassMetadata], ms.CoalescedHoleBytes[ClassMetadata], 80<<10, 16<<10)
	}
}
