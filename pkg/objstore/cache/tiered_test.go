package cache

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildTestLXPTPart(t testing.TB, numBlocks, rowsPerBlock int) []byte {
	t.Helper()
	rng := rand.New(rand.NewPCG(17, 42))
	words := []string{"alpha", "beta", "gamma", "delta", "error", "timeout", "payment", "nvme"}

	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{
		Ordered:    true,
		SortKey:    []string{"svc"},
		Dictionary: true,
	})
	batch := shred.NewBatch(shred.Options{})
	baseTS := int64(1_700_000_000e9)

	for blk := range numBlocks {
		batch.Reset()
		for r := range rowsPerBlock {
			seq := blk*rowsPerBlock + r
			ts := baseTS + int64(seq)*1_000_000
			var sb strings.Builder
			fmt.Fprintf(&sb,
				`{"svc":"svc-%d","level":"%s","seq":%d,"lat":%.2f,"ok":%t,"msg":"%s %s event-%05d %s"}`,
				r%8, words[r%4], seq, float64(seq)*0.25, r%2 == 0,
				words[rng.IntN(len(words))], words[rng.IntN(len(words))], seq,
				strings.Repeat(words[r%len(words)]+" ", 20),
			)
			if err := batch.AddJSON([]byte(sb.String()), ts); err != nil {
				t.Fatal(err)
			}
		}
		batch.SortBy([]string{"svc"})
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return bytes.Clone(buf.Bytes())
}

func verifyPartMatchesLocal(t *testing.T, ctx context.Context, localPart, remotePart *part.Part) {
	t.Helper()
	if localPart.NumBlocks() != remotePart.NumBlocks() || localPart.Rows != remotePart.Rows {
		t.Fatalf("part shape mismatch: local=(%d blocks, %d rows) remote=(%d, %d)",
			localPart.NumBlocks(), localPart.Rows, remotePart.NumBlocks(), remotePart.Rows)
	}

	hash := tokenfilter.AppendHashes(nil, []byte("timeout"))[0]
	fc := remotePart.NewFilterCursor(ctx)
	for bi := range remotePart.NumBlocks() {
		want, err := localPart.MayContainToken(bi, hash)
		if err != nil {
			t.Fatal(err)
		}
		got, err := fc.MayContainToken(bi, hash)
		if err != nil || got != want {
			t.Fatalf("FilterCursor block %d = (%v, %v), want %v", bi, got, err, want)
		}
	}
	fc.Close()

	var lb, rb part.Block
	rb.SetContext(ctx)
	defer lb.Release()
	defer rb.Release()

	for bi := range localPart.NumBlocks() {
		if err := localPart.OpenBlock(bi, &lb); err != nil {
			t.Fatal(err)
		}
		if err := remotePart.OpenBlock(bi, &rb); err != nil {
			t.Fatalf("remote OpenBlock(%d): %v", bi, err)
		}
		lrefs, rrefs := lb.Columns(), rb.Columns()
		if len(lrefs) != len(rrefs) {
			t.Fatalf("block %d cols = %d, want %d", bi, len(rrefs), len(lrefs))
		}
		var wants []part.Want
		for j := range rrefs {
			wants = append(wants, part.Want{ID: rrefs[j].PathID, Use: part.UseValues})
		}
		rb.Ahead(wants)

		for j := range lrefs {
			var lc, rc vec.Column
			if err := lb.Decode(&lrefs[j], &lc); err != nil {
				t.Fatal(err)
			}
			if err := rb.Decode(&rrefs[j], &rc); err != nil {
				t.Fatalf("remote Decode block %d col %d: %v", bi, j, err)
			}
			if lc.Kind != rc.Kind || lc.Rows != rc.Rows || !slices.Equal(lc.Valid, rc.Valid) ||
				!slices.Equal(lc.Ints, rc.Ints) || !slices.Equal(lc.Floats, rc.Floats) ||
				!slices.Equal(lc.Bools, rc.Bools) || !bytes.Equal(lc.Data, rc.Data) ||
				!slices.Equal(lc.Offsets, rc.Offsets) {
				t.Fatalf("column mismatch at block %d col %d (%s)", bi, j, localPart.Paths()[lrefs[j].PathID])
			}
		}
		rb.Release()
	}
}

func TestTieredReaderLXPTColdS3WarmL2AndHotL1(t *testing.T) {
	raw := buildTestLXPTPart(t, 6, 512)
	localPart, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}

	memStore := objstore.NewMemStore()
	faultStore := objstore.NewFaultStore(memStore)
	meta, err := faultStore.Put(context.Background(), "idx/parts/0001.part", bytes.NewReader(raw), objstore.PutOptions{
		ContentLength: int64(len(raw)),
	})
	if err != nil {
		t.Fatal(err)
	}

	l1, err := NewL1(L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1.Close()

	l2, err := OpenNVMe(NVMeConfig{
		Dir:                t.TempDir(),
		DiskBytes:          16 << 20,
		SegmentBytes:       2 << 20,
		StagingBufferBytes: 512 << 10,
		DirectIO:           true,
		HeadroomBytes:      -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()

	// 1. Cold pass: misses L1 and L2 -> fetches from S3, warms L1 and L2.
	var coldStats objstore.IOStats
	coldCtx := objstore.WithIOStats(context.Background(), &coldStats)
	trCold := NewTieredReader(faultStore, l1, l2, meta)
	rpCold, err := part.OpenSource(coldCtx, trCold, part.TailHint{SpeculativeBytes: 64 << 10})
	if err != nil {
		t.Fatalf("cold OpenSource: %v", err)
	}
	verifyPartMatchesLocal(t, coldCtx, localPart, rpCold)
	if coldStats.S3GetsTotal.Load() == 0 {
		t.Fatal("expected cold S3GetsTotal > 0")
	}
	if err := l2.Flush(); err != nil {
		t.Fatal(err)
	}

	// Verify automatic LXPT v1 section extraction populated Stream A (Metadata+Index) and Stream B (Data) in L2.
	l2St := l2.Stats()
	if l2St.StreamBytes[StreamHotControl] == 0 || l2St.StreamBytes[StreamData] == 0 {
		t.Fatalf("expected both Stream A and Stream B populated in L2, got StreamBytes=%v", l2St.StreamBytes)
	}

	// 2. Warm L2 NVMe pass with a brand-new empty L1: 0 S3 GETs, 100% served from L2 NVMe!
	l1Empty, err := NewL1(L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1Empty.Close()

	getsBeforeWarm, _, _, _, _ := faultStore.Counts()
	var warmStats objstore.IOStats
	warmCtx := objstore.WithIOStats(context.Background(), &warmStats)
	trWarm := NewTieredReader(faultStore, l1Empty, l2, meta)
	rpWarm, err := part.OpenSource(warmCtx, trWarm, localPart.TailHint())
	if err != nil {
		t.Fatalf("warm L2 OpenSource: %v", err)
	}
	verifyPartMatchesLocal(t, warmCtx, localPart, rpWarm)

	getsAfterWarm, _, _, _, _ := faultStore.Counts()
	if getsAfterWarm != getsBeforeWarm || warmStats.S3GetsTotal.Load() != 0 {
		t.Fatalf("warm L2 query issued S3 GETs: storeDelta=%d ioStats=%d, want 0",
			getsAfterWarm-getsBeforeWarm, warmStats.S3GetsTotal.Load())
	}
	if warmStats.NVMeCacheHitBlocks.Load() == 0 || warmStats.NVMeWaitNS.Load() <= 0 {
		t.Fatalf("expected warm L2 hits and wait ns > 0, got %+v", warmStats.Snapshot())
	}

	// 3. Hot L1 RAM pass: 0 S3 GETs, 0 L2 NVMe reads, 0 allocs/op on PinRange + Release!
	var hotStats objstore.IOStats
	hotCtx := objstore.WithIOStats(context.Background(), &hotStats)
	rpHot, err := part.OpenSource(hotCtx, trWarm, localPart.TailHint())
	if err != nil {
		t.Fatalf("hot L1 OpenSource: %v", err)
	}
	verifyPartMatchesLocal(t, hotCtx, localPart, rpHot)
	if hotStats.S3GetsTotal.Load() != 0 || hotStats.NVMeCacheHitBlocks.Load() != 0 || hotStats.L1HitBlocks.Load() == 0 {
		t.Fatalf("hot L1 pass stats = %+v, want 0 S3, 0 NVMe, >0 L1 hits", hotStats.Snapshot())
	}

	pinAllocs := testing.AllocsPerRun(100, func() {
		v, perr := trWarm.PinRange(context.Background(), 0, 64)
		if perr != nil || len(v.Data) != 64 {
			t.Fatalf("PinRange: (%d, %v)", len(v.Data), perr)
		}
		v.Release()
	})
	if pinAllocs != 0 {
		t.Fatalf("hot L1 TieredReader.PinRange + Release allocated %.1f objects, want 0", pinAllocs)
	}
}

func TestTieredReaderL2BitflipAndTransientS3CorruptionRecovery(t *testing.T) {
	t.Parallel()
	raw := buildTestLXPTPart(t, 4, 256)
	localPart, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}

	memStore := objstore.NewMemStore()
	faultStore := objstore.NewFaultStore(memStore)
	meta, err := faultStore.Put(context.Background(), "idx/parts/corrupt.part", bytes.NewReader(raw), objstore.PutOptions{
		ContentLength: int64(len(raw)),
	})
	if err != nil {
		t.Fatal(err)
	}

	l2Dir := t.TempDir()
	l2, err := OpenNVMe(NVMeConfig{
		Dir:                l2Dir,
		DiskBytes:          16 << 20,
		SegmentBytes:       2 << 20,
		StagingBufferBytes: 512 << 10,
		DirectIO:           true,
		HeadroomBytes:      -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()

	// Warm L2 without L1 so every read goes through L2 NVMe pread + CRC32C.
	tr := NewTieredReader(faultStore, nil, l2, meta)
	rp1, err := part.OpenSource(context.Background(), tr, localPart.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	verifyPartMatchesLocal(t, context.Background(), localPart, rp1)
	if err := l2.Flush(); err != nil {
		t.Fatal(err)
	}

	// Corrupt every allocated segment file on disk at slot 0 payload!
	entries, err := os.ReadDir(l2Dir)
	if err != nil {
		t.Fatal(err)
	}
	corruptedFiles := 0
	for _, ent := range entries {
		if _, ok := parseSegFileName(ent.Name()); ok {
			p := filepath.Join(l2Dir, ent.Name())
			f, err := os.OpenFile(p, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			var b [1]byte
			_, _ = f.ReadAt(b[:], slotHeaderSize+128)
			b[0] ^= 0xFF
			_, _ = f.WriteAt(b[:], slotHeaderSize+128)
			_ = f.Close()
			corruptedFiles++
		}
	}
	if corruptedFiles == 0 {
		t.Fatal("expected allocated segment files to corrupt")
	}

	// Query again with budget verification: L2 detects CRC32C mismatch, increments
	// CorruptTotal, deletes stale index entry, and TieredReader transparently fetches exact bytes from S3.
	budget := mem.NewBudget(32<<20, nil)
	bctx := mem.WithBudget(context.Background(), budget)
	getsBefore, _, _, _, _ := faultStore.Counts()
	rp2, err := part.OpenSource(bctx, tr, localPart.TailHint())
	if err != nil {
		t.Fatalf("OpenSource after L2 bitflip: %v", err)
	}
	verifyPartMatchesLocal(t, bctx, localPart, rp2)
	getsAfter, _, _, _, _ := faultStore.Counts()

	if l2.Stats().CorruptTotal == 0 {
		t.Fatal("expected CorruptTotal > 0 after L2 segment bitflips")
	}
	if getsAfter <= getsBefore {
		t.Fatal("expected S3 fallback GETs after L2 bitflips")
	}

	// Also verify RangeInvalidator recovery when S3 injects a one-time corrupt byte.
	l1, err := NewL1(L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1.Close()
	faultStore.SetHook(func(op objstore.Op, _ string, seq int64) objstore.FaultAction {
		if op == objstore.OpGetRange && seq%3 == 0 {
			// Corrupt only once per sequence number (seq increments monotonically).
			return objstore.FaultAction{CorruptByte: true}
		}
		return objstore.FaultAction{}
	})
	defer faultStore.SetHook(nil)

	meta2, err := memStore.Put(context.Background(), "idx/parts/s3transient.part", bytes.NewReader(raw), objstore.PutOptions{
		ContentLength: int64(len(raw)),
	})
	if err != nil {
		t.Fatal(err)
	}
	trTransient := NewTieredReader(faultStore, l1, l2, meta2)
	rp3, err := part.OpenSource(context.Background(), trTransient, localPart.TailHint())
	if err != nil {
		t.Fatalf("OpenSource with transient S3 CorruptByte: %v", err)
	}
	verifyPartMatchesLocal(t, context.Background(), localPart, rp3)
}

func TestTieredReaderSingleflightAndPerQueryIOStatsIsolation(t *testing.T) {
	t.Parallel()
	payload := make([]byte, 512<<10)
	for i := range payload {
		payload[i] = byte(i * 31)
	}

	memStore := objstore.NewMemStore()
	faultStore := objstore.NewFaultStore(memStore)
	meta, err := memStore.Put(context.Background(), "idx/parts/sf.part", bytes.NewReader(payload), objstore.PutOptions{
		ContentLength: int64(len(payload)),
	})
	if err != nil {
		t.Fatal(err)
	}

	faultStore.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
		if op == objstore.OpGetRange {
			return objstore.FaultAction{Delay: 20 * time.Millisecond}
		}
		return objstore.FaultAction{}
	})

	l1, err := NewL1(L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1.Close()

	tr := NewTieredReader(faultStore, l1, nil, meta)
	defer tr.Close()

	const callers = 24
	stats := make([]objstore.IOStats, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := range callers {
		go func(idx int) {
			defer wg.Done()
			ctx := objstore.WithIOStats(context.Background(), &stats[idx])
			h, err := tr.PinRangeClass(ctx, 1024, 32768, objstore.ClassColumnar)
			if err != nil {
				t.Errorf("caller %d PinRangeClass: %v", idx, err)
				return
			}
			if !bytes.Equal(h.Data, payload[1024:1024+32768]) {
				t.Errorf("caller %d data mismatch", idx)
			}
			h.Release()
		}(i)
	}
	wg.Wait()

	gets, _, _, _, _ := faultStore.Counts()
	if gets != 1 {
		t.Fatalf("FaultStore gets = %d, want 1", gets)
	}

	var totalS3Gets, totalDeduped int64
	for i := range callers {
		totalS3Gets += stats[i].S3GetsTotal.Load()
		totalDeduped += stats[i].SingleflightDedupedBlocks.Load()
	}
	if totalS3Gets != 1 || totalDeduped != callers-1 {
		t.Fatalf("aggregated IOStats: S3Gets=%d Deduped=%d, want (1, %d)",
			totalS3Gets, totalDeduped, callers-1)
	}
}

func TestWriteThroughLocalFileReaderAndNonBlockingBackpressure(t *testing.T) {
	t.Parallel()
	raw := buildTestLXPTPart(t, 8, 512)
	localPart, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}

	partPath := filepath.Join(t.TempDir(), "fresh.part")
	if err := os.WriteFile(partPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	memStore := objstore.NewMemStore()
	faultStore := objstore.NewFaultStore(memStore)
	meta, err := memStore.Put(context.Background(), "idx/parts/wt-file.part", bytes.NewReader(raw), objstore.PutOptions{
		ContentLength: int64(len(raw)),
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Normal AdmitLocalFile -> immediate query performs 0 S3 GETs!
	{
		l1, err := NewL1(L1Config{MaxBytes: 16 << 20})
		if err != nil {
			t.Fatal(err)
		}
		defer l1.Close()

		l2, err := OpenNVMe(NVMeConfig{
			Dir:                t.TempDir(),
			DiskBytes:          16 << 20,
			SegmentBytes:       2 << 20,
			StagingBufferBytes: 1 << 20,
			DirectIO:           true,
			HeadroomBytes:      -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer l2.Close()

		AdmitLocalFile(context.Background(), l1, l2, meta, partPath, nil)
		if l2.Stats().WriteThroughDropped != 0 || l2.Stats().WriteThroughAdmitted == 0 {
			t.Fatalf("unexpected write-through counters: admitted=%d dropped=%d",
				l2.Stats().WriteThroughAdmitted, l2.Stats().WriteThroughDropped)
		}

		// Query immediately (before explicit l2.Flush!) -> 0 S3 GETs!
		var qStats objstore.IOStats
		qCtx := objstore.WithIOStats(context.Background(), &qStats)
		tr := NewTieredReader(faultStore, l1, l2, meta)
		rp, err := part.OpenSource(qCtx, tr, localPart.TailHint())
		if err != nil {
			t.Fatalf("OpenSource after AdmitLocalFile: %v", err)
		}
		verifyPartMatchesLocal(t, qCtx, localPart, rp)
		if qStats.S3GetsTotal.Load() != 0 {
			t.Fatalf("post-write-through query issued %d S3 GETs, want 0", qStats.S3GetsTotal.Load())
		}
	}

	// 2. Streaming AdmitFromReader -> immediate query performs 0 S3 GETs!
	{
		l1, err := NewL1(L1Config{MaxBytes: 16 << 20})
		if err != nil {
			t.Fatal(err)
		}
		defer l1.Close()

		l2, err := OpenNVMe(NVMeConfig{
			Dir:                t.TempDir(),
			DiskBytes:          16 << 20,
			SegmentBytes:       2 << 20,
			StagingBufferBytes: 1 << 20,
			DirectIO:           true,
			HeadroomBytes:      -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer l2.Close()

		secs, ok := ExtractLXPTSections(raw, 0, int64(len(raw)))
		if !ok {
			t.Fatal("ExtractLXPTSections failed on valid LXPT v1 part")
		}
		AdmitFromReader(context.Background(), l1, l2, meta, bytes.NewReader(raw), secs)

		var qStats objstore.IOStats
		qCtx := objstore.WithIOStats(context.Background(), &qStats)
		tr := NewTieredReader(faultStore, l1, l2, meta)
		rp, err := part.OpenSource(qCtx, tr, localPart.TailHint())
		if err != nil {
			t.Fatalf("OpenSource after AdmitFromReader: %v", err)
		}
		verifyPartMatchesLocal(t, qCtx, localPart, rp)
		if qStats.S3GetsTotal.Load() != 0 {
			t.Fatalf("post-AdmitFromReader query issued %d S3 GETs, want 0", qStats.S3GetsTotal.Load())
		}
	}

	// 3. Saturated staging queue: AdmitLocalFile drops excess L2 blocks non-blockingly
	// without delaying flush/merge commit!
	{
		unblockCh := make(chan struct{})
		l2Slow, err := OpenNVMe(NVMeConfig{
			Dir:                t.TempDir(),
			DiskBytes:          16 << 20,
			SegmentBytes:       1 << 20,
			StagingBufferBytes: 64 << 10, // small 64 KiB staging buffer + 1 pending slot
			MaxPendingBatches:  1,
			DirectIO:           true,
			HeadroomBytes:      -1,
			PwriteHook: func(_ uint16, _ int64, _ int) error {
				<-unblockCh
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		// Write a large 4 MiB synthetic file so it saturates the 64 KiB + 1 pending queue immediately.
		bigRaw := bytes.Repeat([]byte{0x42}, 4<<20)
		bigPath := filepath.Join(t.TempDir(), "big.part")
		if err := os.WriteFile(bigPath, bigRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		bigMeta := objstore.ObjectMeta{Key: "idx/parts/big.part", ETag: "etag-big", Size: int64(len(bigRaw))}

		start := time.Now()
		AdmitLocalFile(context.Background(), nil, l2Slow, bigMeta, bigPath, []SectionClass{
			{Offset: 0, Length: int64(len(bigRaw)), Class: objstore.ClassColumnar},
		})
		elapsed := time.Since(start)
		close(unblockCh)
		defer l2Slow.Close()

		if elapsed > 250*time.Millisecond {
			t.Fatalf("AdmitLocalFile blocked for %v under stalled pwrite, want non-blocking drop", elapsed)
		}
		if l2Slow.Stats().WriteThroughDropped == 0 {
			t.Fatalf("expected WriteThroughDropped > 0 under saturated staging queue, got %+v", l2Slow.Stats())
		}
	}
}

func TestTieredMixedColdBlobScanConcurrentWithHotInteractiveQueries(t *testing.T) {
	t.Parallel()
	// Populate hot interactive Metadata + Index blocks in L1 + L2, then run
	// continuous interactive queries concurrently with a 10x cold ClassTextBlob
	// _raw scan and verify ClassMetadata + ClassIndex hit rate drop <= 2%.
	l1, err := NewL1(L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1.Close()

	l2, err := OpenNVMe(NVMeConfig{
		Dir:                t.TempDir(),
		DiskBytes:          16 << 20,
		SegmentBytes:       1 << 20,
		StagingBufferBytes: 512 << 10,
		DirectIO:           true,
		HeadroomBytes:      -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()

	store := objstore.NewMemStore()
	const hotObjSize = 4 << 20 // 64 x 64 KiB hot Metadata/Index blocks
	hotRaw := bytes.Repeat([]byte{0x33}, hotObjSize)
	hotMeta, err := store.Put(context.Background(), "idx/hot.part", bytes.NewReader(hotRaw), objstore.PutOptions{
		ContentLength: hotObjSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	trHot := NewTieredReader(store, l1, l2, hotMeta)
	defer trHot.Close()

	ctx := context.Background()
	const hotBlocks = hotObjSize / MetaSlotBytes
	for i := range hotBlocks {
		cls := objstore.ClassIndex
		if i%4 == 0 {
			cls = objstore.ClassMetadata
		}
		v, err := trHot.PinSectionClass(ctx, int64(i)*MetaSlotBytes, MetaSlotBytes, cls)
		if err != nil {
			t.Fatal(err)
		}
		v.Release()
	}

	// Build 10 cold objects (16 MiB each = 160 MiB = 10x L1 & 10x L2 capacity) of ClassTextBlob.
	const numColdObjs = 10
	const coldObjSize = 16 << 20
	coldPayload := bytes.Repeat([]byte{0x7F}, coldObjSize)
	coldReaders := make([]*TieredReader, numColdObjs)
	for i := range numColdObjs {
		m, err := store.Put(ctx, fmt.Sprintf("idx/cold-%02d.part", i), bytes.NewReader(coldPayload), objstore.PutOptions{
			ContentLength: coldObjSize,
		})
		if err != nil {
			t.Fatal(err)
		}
		coldReaders[i] = NewTieredReader(store, l1, l2, m)
		defer coldReaders[i].Close()
	}

	var stopInteractive sync.WaitGroup
	doneCh := make(chan struct{})
	var interactiveStats objstore.IOStats

	for range 8 {
		stopInteractive.Add(1)
		go func() {
			defer stopInteractive.Done()
			qCtx := objstore.WithIOStats(ctx, &interactiveStats)
			i := 0
			for {
				select {
				case <-doneCh:
					return
				default:
				}
				b := i % hotBlocks
				cls := objstore.ClassIndex
				if b%4 == 0 {
					cls = objstore.ClassMetadata
				}
				v, err := trHot.PinSectionClass(qCtx, int64(b)*MetaSlotBytes, MetaSlotBytes, cls)
				if err != nil {
					t.Errorf("interactive PinSectionClass: %v", err)
					return
				}
				v.Release()
				i++
			}
		}()
	}

	// Stream all 160 MiB (10x cache capacity) of cold _raw ClassTextBlob blocks concurrently.
	for _, cr := range coldReaders {
		for off := int64(0); off < coldObjSize; off += DataSlotBytes {
			v, err := cr.PinSectionClass(ctx, off, DataSlotBytes, objstore.ClassTextBlob)
			if err != nil {
				t.Fatal(err)
			}
			v.Release()
		}
	}

	close(doneCh)
	stopInteractive.Wait()

	snap := interactiveStats.Snapshot()
	totalInteractive := snap.L1HitBlocks + snap.NVMeCacheHitBlocks + snap.S3GetsTotal
	if totalInteractive == 0 {
		t.Fatal("expected interactive reads > 0")
	}
	hitRate := float64(snap.L1HitBlocks+snap.NVMeCacheHitBlocks) / float64(totalInteractive)
	if hitRate < 0.98 {
		t.Fatalf("interactive ClassMetadata+ClassIndex hit rate during 10x cold _raw scan = %.4f (snap=%+v), want >= 0.98",
			hitRate, snap)
	}
}

// A reader with neither cache cannot retain prefetched bytes for PinRange.
func TestPrefetchWithoutCache(t *testing.T) {
	r, store := uncachedReader(t)
	defer r.Close()
	r.PrefetchRanges(t.Context(), []part.ByteRange{{Off: 0, Len: 64 << 10}})
	if gets, _, _, _, _ := store.Counts(); gets != 0 {
		t.Fatalf("discarded %d prefetched ranges", gets)
	}
	v, err := r.PinRange(t.Context(), 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	v.Release()
	if gets, _, _, _, _ := store.Counts(); gets != 1 {
		t.Fatalf("expected one demand GET, got %d", gets)
	}
}

func uncachedReader(t testing.TB) (*TieredReader, *objstore.FaultStore) {
	t.Helper()
	store := objstore.NewFaultStore(objstore.NewMemStore())
	meta, err := store.Put(t.Context(), "test.part", bytes.NewReader(make([]byte, 64<<10)), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return NewTieredReader(store, nil, nil, meta), store
}

func BenchmarkPrefetchWithoutCache(b *testing.B) {
	r, store := uncachedReader(b)
	defer r.Close()
	ctx := b.Context()
	ranges := []part.ByteRange{{Off: 0, Len: 64 << 10}}
	for b.Loop() {
		r.PrefetchRanges(ctx, ranges)
	}
	gets, _, _, _, _ := store.Counts()
	b.ReportMetric(float64(gets)/float64(b.N), "GET/op")
}
