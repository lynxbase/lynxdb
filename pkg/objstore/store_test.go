package objstore

import (
	"bytes"
	"context"
	"errors"
	"hash/crc32"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMemStoreConditionalWritesAndRanges(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := &IOStats{}
	ctx = WithIOStats(ctx, st)

	ms := NewMemStore()
	fixedNow := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	ms.SetClock(func() time.Time { return fixedNow })

	payload1 := []byte("abcdefghijklmnopqrstuvwxyz0123456789")
	crc1 := crc32.Checksum(payload1, crc32.MakeTable(crc32.Castagnoli))

	// Bad CRC32C is rejected.
	_, err := ms.Put(ctx, "indexes/idx1/manifest/0001.manifest", bytes.NewReader(payload1), PutOptions{
		CRC32C:    crc1 ^ 0x1,
		HasCRC32C: true,
	})
	if !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("bad crc32c: got %v, want ErrChecksumMismatch", err)
	}

	// PutIfNoneMatch succeeds on new key and fails on duplicate.
	m1, err := ms.PutIfNoneMatch(ctx, "indexes/idx1/manifest/0001.manifest", bytes.NewReader(payload1), PutOptions{
		ContentType:   "application/octet-stream",
		CRC32C:        crc1,
		HasCRC32C:     true,
		ContentLength: int64(len(payload1)),
	})
	if err != nil {
		t.Fatalf("PutIfNoneMatch initial: %v", err)
	}
	if m1.Size != int64(len(payload1)) || !m1.LastModified.Equal(fixedNow) || m1.ETag == "" {
		t.Fatalf("unexpected meta: %+v", m1)
	}

	_, err = ms.PutIfNoneMatch(ctx, "indexes/idx1/manifest/0001.manifest", bytes.NewReader(payload1), PutOptions{})
	if !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("PutIfNoneMatch existing: got %v, want ErrPreconditionFailed", err)
	}

	// PutIfMatch fails with stale ETag and succeeds with current (quoted or unquoted).
	_, err = ms.PutIfMatch(ctx, "indexes/idx1/manifest/0001.manifest", "stale-etag", strings.NewReader("updated"), PutOptions{})
	if !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("PutIfMatch stale: got %v, want ErrPreconditionFailed", err)
	}

	payload2 := []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	m2, err := ms.PutIfMatch(ctx, "indexes/idx1/manifest/0001.manifest", FormatETagHeader(m1.ETag), bytes.NewReader(payload2), PutOptions{})
	if err != nil {
		t.Fatalf("PutIfMatch valid: %v", err)
	}
	if m2.ETag == m1.ETag {
		t.Fatalf("expected new ETag after CAS update, got %q", m2.ETag)
	}

	// GetRange with stale IfMatchETag fails with ErrPreconditionFailed.
	buf := make([]byte, 10)
	_, err = ms.GetRange(ctx, "indexes/idx1/manifest/0001.manifest", ByteRange{Offset: 10, Length: 10}, buf, GetOptions{
		IfMatchETag: m1.ETag,
	})
	if !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("GetRange stale etag: got %v, want ErrPreconditionFailed", err)
	}

	n, err := ms.GetRange(ctx, "indexes/idx1/manifest/0001.manifest", ByteRange{Offset: 10, Length: 10}, buf, GetOptions{
		IfMatchETag: m2.ETag,
	})
	if err != nil || n != 10 || string(buf) != "ABCDEFGHIJ" {
		t.Fatalf("GetRange valid: n=%d err=%v got=%q", n, err, string(buf))
	}

	// Out-of-bounds read returns ErrShortRead.
	_, err = ms.GetRange(ctx, "indexes/idx1/manifest/0001.manifest", ByteRange{Offset: 30, Length: 10}, buf, GetOptions{})
	if !errors.Is(err, ErrShortRead) {
		t.Fatalf("GetRange past EOF: got %v, want ErrShortRead", err)
	}

	// Head, List, Delete, Close.
	head, err := ms.Head(ctx, "indexes/idx1/manifest/0001.manifest")
	if err != nil || head.ETag != m2.ETag {
		t.Fatalf("Head: meta=%+v err=%v", head, err)
	}
	_, err = ms.Put(ctx, "indexes/idx1/parts/a.part", strings.NewReader("part-a"), PutOptions{})
	if err != nil {
		t.Fatalf("Put part-a: %v", err)
	}

	var keys []string
	if err := ms.List(ctx, "indexes/idx1/", func(om ObjectMeta) error {
		keys = append(keys, om.Key)

		return nil
	}); err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 2 || keys[0] != "indexes/idx1/manifest/0001.manifest" || keys[1] != "indexes/idx1/parts/a.part" {
		t.Fatalf("unexpected listed keys: %v", keys)
	}

	if err := ms.Delete(ctx, "indexes/idx1/parts/a.part"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := ms.Head(ctx, "indexes/idx1/parts/a.part"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Head after Delete: got %v, want ErrNotFound", err)
	}

	snap := st.Snapshot()
	if st.Empty() || snap.S3GetsTotal != 1 || snap.S3BytesFetched != 10 {
		t.Fatalf("unexpected IOStats snapshot: %+v", snap)
	}

	if err := ms.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := ms.Head(ctx, "indexes/idx1/manifest/0001.manifest"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Head after Close: got %v, want ErrClosed", err)
	}
}

func TestCoalescedRangesAndFaultStore(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := &IOStats{}
	ctx = WithIOStats(ctx, st)

	ms := NewMemStore()
	fs := NewFaultStore(ms)

	blob := make([]byte, 1<<20) // 1 MiB
	for i := range blob {
		blob[i] = byte(i * 31)
	}
	if _, err := fs.Put(ctx, "parts/01.part", bytes.NewReader(blob), PutOptions{}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Three ranges: first two separated by 64 KiB (within ClassIndex 128 KiB gap,
	// hole ratio 64K / 192K = 0.33 <= 0.50 -> merged into 1 GET), third separated by 300 KiB -> separate GET.
	ranges := []ByteRange{
		{Offset: 512 << 10, Length: 64 << 10}, // out of order input to verify sorting
		{Offset: 0, Length: 64 << 10},
		{Offset: 128 << 10, Length: 64 << 10},
	}
	got := make([][]byte, len(ranges))
	err := fs.GetRangesCoalesced(ctx, "parts/01.part", ranges, GetOptions{Class: ClassIndex}, func(idx int, data []byte) error {
		got[idx] = bytes.Clone(data)

		return nil
	})
	if err != nil {
		t.Fatalf("GetRangesCoalesced: %v", err)
	}

	gets, _, _, _, _ := fs.Counts()
	if gets != 2 {
		t.Fatalf("expected 2 coalesced GETs, got %d", gets)
	}
	if st.CoalescedHoleBytes.Load() != 64<<10 {
		t.Fatalf("expected 64 KiB hole bytes, got %d", st.CoalescedHoleBytes.Load())
	}
	for i, r := range ranges {
		if !bytes.Equal(got[i], blob[r.Offset:r.Offset+r.Length]) {
			t.Fatalf("range %d payload mismatch", i)
		}
	}

	// Inject corruption and throttling via FaultHook.
	fs.SetHook(func(op Op, _ string, seq int64) FaultAction {
		if op == OpGetRange && seq == 2 {
			return FaultAction{CorruptByte: true}
		}
		if op == OpGetRange && seq == 3 {
			return FaultAction{Err: ErrThrottled}
		}

		return FaultAction{}
	})

	dst := make([]byte, 16)
	if _, err := fs.GetRange(ctx, "parts/01.part", ByteRange{Offset: 0, Length: 16}, dst, GetOptions{}); err != nil {
		t.Fatalf("corrupted GetRange returned error: %v", err)
	}
	if dst[0] == blob[0] {
		t.Fatal("expected byte 0 corruption from FaultStore")
	}
	if _, err := fs.GetRange(ctx, "parts/01.part", ByteRange{Offset: 0, Length: 16}, dst, GetOptions{}); !errors.Is(err, ErrThrottled) {
		t.Fatalf("throttled GetRange: got %v, want ErrThrottled", err)
	}
}

func TestQueryLimiterConcurrencyCap(t *testing.T) {
	t.Parallel()
	ql := NewQueryLimiter(4)
	ctx := WithQueryLimiter(context.Background(), ql)

	var (
		active atomicMax
		wg     sync.WaitGroup
	)
	ms := NewMemStore()
	if _, err := ms.Put(ctx, "k", bytes.NewReader(make([]byte, 64)), PutOptions{}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	fs := NewFaultStore(ms)
	fs.SetHook(func(op Op, _ string, _ int64) FaultAction {
		if op == OpGetRange {
			active.record(ql.InFlight())

			return FaultAction{Delay: 5 * time.Millisecond}
		}

		return FaultAction{}
	})

	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 64)
			if _, err := fs.GetRange(ctx, "k", ByteRange{Offset: 0, Length: 64}, buf, GetOptions{}); err != nil {
				t.Errorf("GetRange: %v", err)
			}
		}()
	}
	wg.Wait()
	if ql.InFlight() != 0 {
		t.Fatalf("leaked query limiter slots: %d", ql.InFlight())
	}
	if active.max() > 4 {
		t.Fatalf("QueryLimiter exceeded cap 4: observed %d", active.max())
	}
}

type atomicMax struct {
	mu sync.Mutex
	hi int
}

func (a *atomicMax) record(v int) {
	a.mu.Lock()
	if v > a.hi {
		a.hi = v
	}
	a.mu.Unlock()
}

func (a *atomicMax) max() int {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.hi
}

func TestGetObjectListAfterDeleteBatchAndFaultAfterErr(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := NewMemStore()
	for _, k := range []string{"m/0001.manifest", "m/0002.manifest", "m/0002.ckpt", "m/0003.manifest"} {
		if _, err := ms.Put(ctx, k, bytes.NewReader([]byte("val-"+k)), PutOptions{}); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	got, meta, err := GetObject(ctx, ms, "m/0002.manifest", GetOptions{Class: ClassMetadata})
	if err != nil || string(got) != "val-m/0002.manifest" || meta.ETag == "" {
		t.Fatalf("GetObject = (%q, %+v, %v)", got, meta, err)
	}

	var listed []string
	if err := ListAfter(ctx, ms, "m/", "m/0002.ckpt", func(om ObjectMeta) error {
		listed = append(listed, om.Key)
		return nil
	}); err != nil {
		t.Fatalf("ListAfter: %v", err)
	}
	wantListed := []string{"m/0002.manifest", "m/0003.manifest"}
	if len(listed) != len(wantListed) || listed[0] != wantListed[0] || listed[1] != wantListed[1] {
		t.Fatalf("ListAfter = %v, want %v", listed, wantListed)
	}

	fs := NewFaultStore(ms)
	fs.SetHook(func(op Op, key string, _ int64) FaultAction {
		if op == OpPut && key == "m/0004.manifest" {
			return FaultAction{AfterErr: context.DeadlineExceeded}
		}
		return FaultAction{}
	})
	if _, err := fs.PutIfNoneMatch(ctx, "m/0004.manifest", bytes.NewReader([]byte("lost-success")), PutOptions{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AfterErr PutIfNoneMatch = %v, want DeadlineExceeded", err)
	}
	fs.SetHook(nil)
	got4, _, err := GetObject(ctx, fs, "m/0004.manifest", GetOptions{Class: ClassMetadata})
	if err != nil || string(got4) != "lost-success" {
		t.Fatalf("object after AfterErr = (%q, %v), want lost-success", got4, err)
	}

	if err := DeleteBatch(ctx, fs, []string{"m/0001.manifest", "m/0002.manifest", "m/missing"}); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	for _, k := range []string{"m/0001.manifest", "m/0002.manifest"} {
		if _, err := ms.Head(ctx, k); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Head %s after DeleteBatch = %v, want ErrNotFound", k, err)
		}
	}
}
