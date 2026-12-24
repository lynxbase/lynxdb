package objstore

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestSnapToBlocksAlignmentClampingAndDedup(t *testing.T) {
	t.Parallel()

	// 1. Metadata/Index snap to 64 KiB, clamp tail to objectSize, and deduplicate overlaps.
	const metaObjSize = 160 << 10 // 160 KiB = 64K + 64K + 32K tail
	rawMeta := []ByteRange{
		{Offset: 70 << 10, Length: 10 << 10},  // inside block 1 [64K, 128K)
		{Offset: 1024, Length: 48 << 10},      // 48 KiB filter stripe inside block 0 [0, 64K)
		{Offset: 20 << 10, Length: 16 << 10},  // duplicate hit inside block 0 [0, 64K)
		{Offset: 120 << 10, Length: 50 << 10}, // straddles block 1 [64K, 128K) and tail block 2 [128K, 160K), clamped past EOF
	}

	var scratch [16]ByteRange
	gotMeta := SnapToBlocks(rawMeta, metaObjSize, ClassMetadata, scratch[:0])
	wantMeta := []ByteRange{
		{Offset: 0, Length: 64 << 10},
		{Offset: 64 << 10, Length: 64 << 10},
		{Offset: 128 << 10, Length: 32 << 10},
	}
	if len(gotMeta) != len(wantMeta) {
		t.Fatalf("SnapToBlocks metadata len=%d (%+v), want %+v", len(gotMeta), gotMeta, wantMeta)
	}
	for i := range wantMeta {
		if gotMeta[i] != wantMeta[i] {
			t.Fatalf("SnapToBlocks metadata[%d] = %+v, want %+v", i, gotMeta[i], wantMeta[i])
		}
	}

	// 2. Columnar/TextBlob snap to 256 KiB and split a 1 MiB page into 4 x 256 KiB sub-blocks.
	const dataObjSize = (1 << 20) + (100 << 10) // 1 MiB + 100 KiB tail
	rawData := []ByteRange{
		{Offset: 0, Length: 1 << 20},
		{Offset: 300 << 10, Length: 4 << 10},   // overlaps sub-block 1 [256K, 512K)
		{Offset: 1050 << 10, Length: 90 << 10}, // tail sub-block [1024K, 1124K)
	}
	gotData := SnapToBlocks(rawData, dataObjSize, ClassTextBlob, nil)
	wantData := []ByteRange{
		{Offset: 0, Length: 256 << 10},
		{Offset: 256 << 10, Length: 256 << 10},
		{Offset: 512 << 10, Length: 256 << 10},
		{Offset: 768 << 10, Length: 256 << 10},
		{Offset: 1024 << 10, Length: 100 << 10},
	}
	if len(gotData) != len(wantData) {
		t.Fatalf("SnapToBlocks data len=%d (%+v), want %+v", len(gotData), gotData, wantData)
	}
	for i := range wantData {
		if gotData[i] != wantData[i] {
			t.Fatalf("SnapToBlocks data[%d] = %+v, want %+v", i, gotData[i], wantData[i])
		}
	}
}

func TestSnapToBlocksZeroAllocs(t *testing.T) {
	const metaObjSize = 160 << 10
	rawMeta := []ByteRange{
		{Offset: 70 << 10, Length: 10 << 10},
		{Offset: 1024, Length: 48 << 10},
		{Offset: 20 << 10, Length: 16 << 10},
		{Offset: 120 << 10, Length: 50 << 10},
	}
	var scratch [16]ByteRange
	allocs := testing.AllocsPerRun(1000, func() {
		res := SnapToBlocks(rawMeta, metaObjSize, ClassIndex, scratch[:0])
		if len(res) != 3 {
			t.Fatal("unexpected block count")
		}
	})
	if allocs != 0 {
		t.Fatalf("SnapToBlocks allocs = %v, want 0", allocs)
	}
}

func TestCoalesceRangesGapMaxAndHoleRatio(t *testing.T) {
	t.Parallel()

	// Matches architecture diagram: B0 [0,64K) MISS, B1 [64K,128K) L2 HIT (excluded),
	// B2 [128K,192K) MISS, B3..B5 gap (192K > 128K MaxGapBytes), B6 [384K,448K) MISS.
	missing := []ByteRange{
		{Offset: 384 << 10, Length: 64 << 10},
		{Offset: 0, Length: 64 << 10},
		{Offset: 128 << 10, Length: 64 << 10},
	}
	policy := DefaultCoalescePolicy(ClassIndex) // MaxGap=128K, MaxRange=8M, MaxHoleRatio=0.50
	spans := CoalesceRanges(missing, policy)
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans, got %d: %+v", len(spans), spans)
	}
	if spans[0].Range != (ByteRange{Offset: 0, Length: 192 << 10}) || spans[0].HoleBytes != 64<<10 || len(spans[0].Items) != 2 {
		t.Fatalf("span[0] = %+v, want [0, 192K) hole=64K items=2", spans[0])
	}
	if spans[1].Range != (ByteRange{Offset: 384 << 10, Length: 64 << 10}) || spans[1].HoleBytes != 0 || len(spans[1].Items) != 1 {
		t.Fatalf("span[1] = %+v, want [384K, 448K) hole=0 items=1", spans[1])
	}

	// Refuse merge when holeRatio exceeds 0.50 even though gap <= MaxGapBytes:
	// [0, 48K) and [176K, 224K): gap = 128K <= 128K, mergedLen = 224K, holeRatio = 128/224 = 0.571 > 0.50.
	highHole := []ByteRange{
		{Offset: 0, Length: 48 << 10},
		{Offset: 176 << 10, Length: 48 << 10},
	}
	hhSpans := CoalesceRanges(highHole, policy)
	if len(hhSpans) != 2 {
		t.Fatalf("expected hole-ratio split into 2 spans, got %+v", hhSpans)
	}

	// Enforce 8 MiB MaxRangeBytes cap across 33 contiguous 256 KiB blocks.
	dense := make([]ByteRange, 33)
	for i := range dense {
		dense[i] = ByteRange{Offset: int64(i) * (256 << 10), Length: 256 << 10}
	}
	denseSpans := CoalesceRanges(dense, DefaultCoalescePolicy(ClassColumnar))
	if len(denseSpans) != 2 {
		t.Fatalf("expected 2 spans capped at 8 MiB, got %d", len(denseSpans))
	}
	if denseSpans[0].Range.Length != 8<<20 || len(denseSpans[0].Items) != 32 {
		t.Fatalf("denseSpans[0] = %+v, want 8 MiB / 32 items", denseSpans[0])
	}
	if denseSpans[1].Range.Length != 256<<10 || len(denseSpans[1].Items) != 1 {
		t.Fatalf("denseSpans[1] = %+v, want 256 KiB / 1 item", denseSpans[1])
	}
}

func TestCoalesceRangesSparseFilterStripesGate(t *testing.T) {
	t.Parallel()

	// Simulate 128 sparse 48 KiB LXPT v1 filter stripes separated by deterministic
	// gaps in {16 KiB, 32 KiB, 48 KiB, 256 KiB} (clusters of 6 nearby stripes separated
	// by 256 KiB jumps > 128 KiB MaxGapBytes).
	const numStripes = 128
	const stripeLen = 48 << 10
	gaps := []int64{16 << 10, 32 << 10, 16 << 10, 24 << 10, 16 << 10, 256 << 10}

	stripes := make([]ByteRange, numStripes)
	var off int64
	for i := range numStripes {
		stripes[i] = ByteRange{Offset: off, Length: stripeLen}
		off += stripeLen + gaps[i%len(gaps)]
	}

	spans := CoalesceRanges(stripes, DefaultCoalescePolicy(ClassIndex))
	if len(spans) == 0 {
		t.Fatal("expected non-empty spans")
	}

	reduction := float64(numStripes) / float64(len(spans))
	var fetchedBytes, holeBytes int64
	for _, sp := range spans {
		fetchedBytes += sp.Range.Length
		holeBytes += sp.HoleBytes
	}
	holeRatio := float64(holeBytes) / float64(fetchedBytes)

	if reduction < 4.0 {
		t.Fatalf("S3 GET reduction = %.2fx (%d -> %d GETs), want >= 4.0x", reduction, numStripes, len(spans))
	}
	if holeRatio > 0.35 {
		t.Fatalf("hole ratio = %.4f (%d / %d), want <= 0.35", holeRatio, holeBytes, fetchedBytes)
	}
}

func TestCoalesceRangesIntoZeroAllocsUpTo64(t *testing.T) {
	policy := DefaultCoalescePolicy(ClassIndex)
	rng := rand.New(rand.NewPCG(0x1234, 0x5678))

	for _, k := range []int{1, 8, 16, 32, 64} {
		unsorted := make([]ByteRange, k)
		for i := range k {
			off := int64(rng.IntN(256)) * (16 << 10)
			unsorted[i] = ByteRange{Offset: off, Length: 48 << 10}
		}

		sorted := make([]ByteRange, k)
		for i := range k {
			sorted[i] = ByteRange{Offset: int64(i) * (96 << 10), Length: 64 << 10}
		}

		var (
			spanScratch [stackCoalesceCap]CoalescedSpan
			itemScratch [stackCoalesceCap]CoalescedItem
		)

		allocsUnsorted := testing.AllocsPerRun(1000, func() {
			spans := CoalesceRangesInto(unsorted, policy, spanScratch[:0], itemScratch[:0])
			if len(spans) == 0 {
				t.Fatal("empty spans")
			}
		})
		if allocsUnsorted != 0 {
			t.Fatalf("k=%d unsorted allocs = %v, want 0", k, allocsUnsorted)
		}

		allocsSorted := testing.AllocsPerRun(1000, func() {
			spans := CoalesceRangesInto(sorted, policy, spanScratch[:0], itemScratch[:0])
			if len(spans) == 0 {
				t.Fatal("empty spans")
			}
		})
		if allocsSorted != 0 {
			t.Fatalf("k=%d sorted allocs = %v, want 0", k, allocsSorted)
		}
	}
}

func verifyCoalesceInvariants(tb testing.TB, object []byte, ranges []ByteRange, policy CoalescePolicy, spans []CoalescedSpan) {
	tb.Helper()

	maxRange := policy.MaxRangeBytes
	if maxRange <= 0 {
		maxRange = DefaultMaxRangeBytes
	}
	maxHoleRatio := max(0.0, policy.MaxHoleRatio)

	seen := make([]int, len(ranges))
	for sIdx, sp := range spans {
		if sp.Range.Offset < 0 || sp.Range.Length <= 0 {
			tb.Fatalf("span[%d] invalid range %+v", sIdx, sp.Range)
		}
		allItemsUnderMax := true
		for _, it := range sp.Items {
			if it.Length > maxRange {
				allItemsUnderMax = false
			}
		}
		if allItemsUnderMax && sp.Range.Length > maxRange {
			tb.Fatalf("span[%d] length %d > MaxRangeBytes %d", sIdx, sp.Range.Length, maxRange)
		}
		if ratio := float64(sp.HoleBytes) / float64(sp.Range.Length); ratio > maxHoleRatio {
			tb.Fatalf("span[%d] holeRatio %.6f (%d/%d) > MaxHoleRatio %.6f",
				sIdx, ratio, sp.HoleBytes, sp.Range.Length, maxHoleRatio)
		}

		type relInterval struct {
			start int64
			end   int64
		}
		intervals := make([]relInterval, 0, len(sp.Items))
		spanSlice := object[sp.Range.Offset : sp.Range.Offset+sp.Range.Length]
		for _, it := range sp.Items {
			if it.CallerIdx < 0 || it.CallerIdx >= len(ranges) {
				tb.Fatalf("invalid CallerIdx %d", it.CallerIdx)
			}
			seen[it.CallerIdx]++
			orig := ranges[it.CallerIdx]
			if it.Length != orig.Length {
				tb.Fatalf("item length %d != orig %d", it.Length, orig.Length)
			}
			if it.RelOffset < 0 || it.RelOffset+it.Length > sp.Range.Length {
				tb.Fatalf("item [%d, %d) out of span bounds %d", it.RelOffset, it.RelOffset+it.Length, sp.Range.Length)
			}
			gotBytes := spanSlice[it.RelOffset : it.RelOffset+it.Length]
			wantBytes := object[orig.Offset : orig.Offset+orig.Length]
			if !bytes.Equal(gotBytes, wantBytes) {
				tb.Fatalf("CallerIdx %d byte mismatch", it.CallerIdx)
			}
			intervals = append(intervals, relInterval{start: it.RelOffset, end: it.RelOffset + it.Length})
		}

		slices.SortFunc(intervals, func(a, b relInterval) int {
			return cmp.Compare(a.start, b.start)
		})
		var coveredBytes, curStart, curEnd int64
		for i, iv := range intervals {
			if i == 0 {
				curStart, curEnd = iv.start, iv.end

				continue
			}
			if iv.start <= curEnd {
				if iv.end > curEnd {
					curEnd = iv.end
				}
			} else {
				coveredBytes += curEnd - curStart
				curStart, curEnd = iv.start, iv.end
			}
		}
		if len(intervals) > 0 {
			coveredBytes += curEnd - curStart
		}
		exactHoles := sp.Range.Length - coveredBytes
		if exactHoles != sp.HoleBytes {
			tb.Fatalf("span[%d] HoleBytes=%d != exact uncovered bytes %d", sIdx, sp.HoleBytes, exactHoles)
		}
	}

	for idx, r := range ranges {
		if r.Offset < 0 || r.Length <= 0 {
			if seen[idx] != 0 {
				tb.Fatalf("invalid range %d unexpectedly emitted", idx)
			}

			continue
		}
		if seen[idx] != 1 {
			tb.Fatalf("CallerIdx %d seen %d times, want 1", idx, seen[idx])
		}
	}
}

func TestCoalesceRangesProperty(t *testing.T) {
	t.Parallel()
	const objSize = 512 << 10 // 512 KiB reference object
	object := make([]byte, objSize)
	for i := range object {
		object[i] = byte(i*131 + (i >> 8))
	}

	rng := rand.New(rand.NewPCG(0x99887766, 0x55443322))
	for trial := range 1000 {
		k := 1 + rng.IntN(96)
		maxRange := int64(16<<10) + int64(rng.IntN(256<<10))
		policy := CoalescePolicy{
			MaxGapBytes:   int64(rng.IntN(64 << 10)),
			MaxRangeBytes: maxRange,
			MaxHoleRatio:  float64(rng.IntN(76)) / 100.0, // [0.00, 0.75]
		}

		ranges := make([]ByteRange, k)
		for i := range k {
			// Include occasional duplicates and overlapping ranges.
			if i > 0 && rng.IntN(5) == 0 {
				ranges[i] = ranges[rng.IntN(i)]

				continue
			}
			off := int64(rng.IntN(objSize - 1))
			maxLen := min(int64(objSize)-off, maxRange)
			length := 1 + int64(rng.IntN(int(maxLen)))
			ranges[i] = ByteRange{Offset: off, Length: length}
		}

		spans := CoalesceRanges(ranges, policy)
		verifyCoalesceInvariants(t, object, ranges, policy, spans)
		_ = trial
	}
}

func FuzzCoalesceRanges(f *testing.F) {
	f.Add([]byte{0, 10, 15, 10, 40, 8, 10, 12}, uint16(16), uint16(64), uint8(50))
	f.Add([]byte{100, 20, 5, 30, 5, 30, 200, 15}, uint16(32), uint16(128), uint8(35))

	const objSize = 4096
	object := make([]byte, objSize)
	for i := range object {
		object[i] = byte(i*73 + 19)
	}

	f.Fuzz(func(t *testing.T, raw []byte, gapBytes uint16, maxRangeBytes uint16, holePct uint8) {
		maxRange := max(int64(16), int64(maxRangeBytes)%2048+16)
		policy := CoalescePolicy{
			MaxGapBytes:   int64(gapBytes) % 1024,
			MaxRangeBytes: maxRange,
			MaxHoleRatio:  float64(holePct%101) / 100.0,
		}

		var ranges []ByteRange
		for i := 0; i+1 < len(raw) && len(ranges) < 80; i += 2 {
			off := int64(raw[i]) * (objSize / 256)
			if off >= objSize {
				off = objSize - 1
			}
			rem := min(int64(objSize)-off, maxRange)
			length := 1 + int64(raw[i+1])%rem
			ranges = append(ranges, ByteRange{Offset: off, Length: length})
		}

		spans := CoalesceRanges(ranges, policy)
		verifyCoalesceInvariants(t, object, ranges, policy, spans)
	})
}

func TestGetRangesCoalescedFaultReleasesBudgetAndAlignedBuffers(t *testing.T) {
	t.Parallel()
	ms := NewMemStore()
	fs := NewFaultStore(ms)

	blob := make([]byte, 4<<20)
	for i := range blob {
		blob[i] = byte(i * 17)
	}
	if _, err := fs.Put(context.Background(), "parts/fault.part", bytes.NewReader(blob), PutOptions{}); err != nil {
		t.Fatal(err)
	}

	// Build 12 disjoint 64 KiB ranges separated by 256 KiB gaps (> 128 KiB ClassIndex gap)
	// so every span is a separate GET.
	ranges := make([]ByteRange, 12)
	for i := range ranges {
		ranges[i] = ByteRange{
			Offset: int64(i) * (320 << 10),
			Length: 64 << 10,
		}
	}

	// 1. Mid-batch Store error releases 100% of Budget bytes and checks 4 KiB base alignment.
	budget1 := mem.NewBudget(64<<20, nil)
	ctx1 := mem.WithBudget(context.Background(), budget1)
	fs.SetHook(func(op Op, _ string, seq int64) FaultAction {
		if op == OpGetRange && seq == 5 {
			return FaultAction{Err: ErrThrottled}
		}

		return FaultAction{}
	})

	err := fs.GetRangesCoalesced(ctx1, "parts/fault.part", ranges, GetOptions{Class: ClassIndex}, func(_ int, data []byte) error {
		// Single-item aligned spans sit at offset 0 of their 4 KiB-aligned buffer.
		if uintptr(unsafe.Pointer(unsafe.SliceData(data)))%mem.AlignedPageSize != 0 {
			return fmt.Errorf("callback slice %p not 4 KiB aligned", unsafe.SliceData(data))
		}

		return nil
	})
	if !errors.Is(err, ErrThrottled) {
		t.Fatalf("expected ErrThrottled, got %v", err)
	}
	if used := budget1.Used(); used != 0 {
		t.Fatalf("leaked %d Budget bytes after mid-span Store fault", used)
	}

	// 2. Mid-batch onRange callback error releases 100% of Budget bytes.
	fs.SetHook(nil)
	budget2 := mem.NewBudget(64<<20, nil)
	ctx2 := mem.WithBudget(context.Background(), budget2)
	cbSentinel := errors.New("stop scan early")

	err = fs.GetRangesCoalesced(ctx2, "parts/fault.part", ranges, GetOptions{Class: ClassIndex}, func(idx int, _ []byte) error {
		if idx == 3 {
			return cbSentinel
		}

		return nil
	})
	if !errors.Is(err, cbSentinel) {
		t.Fatalf("expected cbSentinel, got %v", err)
	}
	if used := budget2.Used(); used != 0 {
		t.Fatalf("leaked %d Budget bytes after mid-span callback fault", used)
	}

	// 3. Budget exhaustion surfaces *mem.LimitError and leaves Used() == 0.
	tinyBudget := mem.NewBudget(32<<10, nil) // 32 KiB < 64 KiB block
	ctx3 := mem.WithBudget(context.Background(), tinyBudget)
	err = fs.GetRangesCoalesced(ctx3, "parts/fault.part", ranges[:2], GetOptions{Class: ClassIndex}, func(_ int, _ []byte) error {
		return nil
	})
	var le *mem.LimitError
	if !errors.As(err, &le) {
		t.Fatalf("expected *mem.LimitError, got %T (%v)", err, err)
	}
	if used := tinyBudget.Used(); used != 0 {
		t.Fatalf("leaked %d Budget bytes after LimitError", used)
	}
}

func BenchmarkCoalesceRanges(b *testing.B) {
	// 1. Sparse 48 KiB filter stripes (64 and 128 ranges, 16-256 KiB gaps).
	for _, count := range []int{64, 128} {
		gaps := []int64{16 << 10, 32 << 10, 16 << 10, 24 << 10, 16 << 10, 256 << 10}
		stripes := make([]ByteRange, count)
		var off int64
		for i := range count {
			stripes[i] = ByteRange{Offset: off, Length: 48 << 10}
			off += (48 << 10) + gaps[i%len(gaps)]
		}
		// Deterministic permutation to exercise sorting as well as merging.
		unsorted := make([]ByteRange, count)
		copy(unsorted, stripes)
		rng := rand.New(rand.NewPCG(42, uint64(count)))
		rng.Shuffle(len(unsorted), func(i, j int) {
			unsorted[i], unsorted[j] = unsorted[j], unsorted[i]
		})

		policy := DefaultCoalescePolicy(ClassIndex)

		b.Run(fmt.Sprintf("sparse_48K/n=%d/sorted", count), func(b *testing.B) {
			spanBuf := make([]CoalescedSpan, 0, count)
			itemBuf := make([]CoalescedItem, 0, count)
			var lastSpans []CoalescedSpan
			b.ReportAllocs()
			for b.Loop() {
				lastSpans = CoalesceRangesInto(stripes, policy, spanBuf, itemBuf)
			}
			reportCoalesceMetrics(b, count, lastSpans)
		})

		b.Run(fmt.Sprintf("sparse_48K/n=%d/unsorted", count), func(b *testing.B) {
			spanBuf := make([]CoalescedSpan, 0, count)
			itemBuf := make([]CoalescedItem, 0, count)
			var lastSpans []CoalescedSpan
			b.ReportAllocs()
			for b.Loop() {
				lastSpans = CoalesceRangesInto(unsorted, policy, spanBuf, itemBuf)
			}
			reportCoalesceMetrics(b, count, lastSpans)
		})
	}

	// 2. Dense 256 KiB column scan (64 blocks = 16 MiB -> 2 x 8 MiB GETs).
	b.Run("dense_256K/n=64", func(b *testing.B) {
		const count = 64
		blocks := make([]ByteRange, count)
		for i := range count {
			blocks[i] = ByteRange{Offset: int64(i) * (256 << 10), Length: 256 << 10}
		}
		policy := DefaultCoalescePolicy(ClassColumnar)
		var (
			spanBuf   [stackCoalesceCap]CoalescedSpan
			itemBuf   [stackCoalesceCap]CoalescedItem
			lastSpans []CoalescedSpan
		)
		b.ReportAllocs()
		for b.Loop() {
			lastSpans = CoalesceRangesInto(blocks, policy, spanBuf[:0], itemBuf[:0])
		}
		reportCoalesceMetrics(b, count, lastSpans)
	})
}

func reportCoalesceMetrics(b *testing.B, inputRanges int, spans []CoalescedSpan) {
	if len(spans) == 0 {
		return
	}
	var fetched, holes int64
	for _, sp := range spans {
		fetched += sp.Range.Length
		holes += sp.HoleBytes
	}
	b.ReportMetric(float64(inputRanges)/float64(len(spans)), "get_reduction_x")
	if fetched > 0 {
		b.ReportMetric(float64(holes)/float64(fetched), "hole_ratio")
	}
}
