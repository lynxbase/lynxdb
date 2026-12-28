package colstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestPartPoolBoundsMappedPartsAndPrunesColdParts(t *testing.T) {
	t.Parallel()
	pool := NewPartPool(8, 16)
	dir := filepath.Join(t.TempDir(), "table")
	d, err := OpenDirWithOptions(dir, DirOptions{PartPool: pool})
	if err != nil {
		t.Fatal(err)
	}

	const numParts = 120
	const rowsPerPart = 10
	files := make([]*PartFile, numParts)
	for i := range numParts {
		files[i] = writePartFile(t, d, i*rowsPerPart, rowsPerPart, fmt.Sprintf("p%03d", i))
		if err := files[i].park(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Commit(files, nil); err != nil {
		t.Fatal(err)
	}

	if got := pool.MappedParts(); got > 16 {
		t.Fatalf("after commit mapped parts = %d, want <= 16", got)
	}
	if got := pool.Stats().Evictions; got == 0 {
		t.Fatal("expected LRU evictions after committing 120 parts under max_mapped_parts=16")
	}

	// Time-range PrepareTimeRange touching only the first 5 parts must not map
	// the other 115 cold parts.
	snap := d.Table().Snapshot()
	evictBefore := pool.Stats().Evictions
	prepared, owned, err := snap.PrepareTimeRange(context.Background(), 0, 49)
	if err != nil {
		snap.Release()
		t.Fatal(err)
	}
	if !owned {
		t.Fatal("expected owned prepared snapshot under bounded pool")
	}
	if len(prepared.Parts()) != 5 {
		prepared.Release()
		snap.Release()
		t.Fatalf("prepared parts = %d, want 5", len(prepared.Parts()))
	}
	if got := pool.MappedParts(); got > 16 {
		prepared.Release()
		snap.Release()
		t.Fatalf("mapped parts during narrow query = %d, want <= 16", got)
	}
	// Verify all 5 surviving parts are readable while pinned.
	var narrowRows atomic.Int64
	if _, err := prepared.Scan(context.Background(), ScanOptions{MinTime: 0, MaxTime: 49}, func(_ int, _ *part.Part, b *part.Block) error {
		narrowRows.Add(int64(b.Rows))
		return nil
	}); err != nil {
		prepared.Release()
		snap.Release()
		t.Fatal(err)
	}
	prepared.Release()
	snap.Release()
	if narrowRows.Load() != 50 {
		t.Fatalf("narrow scan rows = %d, want 50", narrowRows.Load())
	}
	if deltaEvict := pool.Stats().Evictions - evictBefore; deltaEvict > 5 {
		t.Fatalf("narrow 5-part query caused %d evictions, want <= 5", deltaEvict)
	}

	// Full unordered scan across all 120 parts must stay bounded and return exact counts.
	rows, sum := rowsAndSum(t, d)
	wantRows := int64(numParts * rowsPerPart)
	wantSum := wantRows * (wantRows - 1) / 2
	if rows != wantRows || sum != wantSum {
		t.Fatalf("full scan = (%d, %d), want (%d, %d)", rows, sum, wantRows, wantSum)
	}
	if got := pool.MappedParts(); got > 16 {
		t.Fatalf("after full scan mapped parts = %d, want <= 16", got)
	}

	// Dynamic shrink via SetLimits evicts excess unpinned entries immediately.
	pool.SetLimits(4, 6)
	if got := pool.MappedParts(); got > 6 {
		t.Fatalf("after shrink mapped parts = %d, want <= 6", got)
	}

	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if got := pool.MappedParts(); got != 0 {
		t.Fatalf("after close mapped parts = %d, want 0", got)
	}
	if got := pool.OpenFDs(); got != 0 {
		t.Fatalf("after close open FDs = %d, want 0", got)
	}
}

func TestPartPoolBlobSidecarAccountingAndEviction(t *testing.T) {
	t.Parallel()
	pool := NewPartPool(4, 6)
	dir := filepath.Join(t.TempDir(), "blobtable")
	d, err := OpenDirWithOptions(dir, DirOptions{PartPool: pool})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if got := pool.MappedParts(); got != 0 || pool.OpenFDs() != 0 {
			t.Fatalf("leaked resources after close: mapped=%d fds=%d", got, pool.OpenFDs())
		}
	}()

	const numParts = 16
	largePayload := bytes.Repeat([]byte("cold-blob-payload-data-0123456789abcdef"), 256)
	files := make([]*PartFile, 0, numParts)
	for i := range numParts {
		pf, err := d.Create()
		if err != nil {
			t.Fatal(err)
		}
		sidecarName := part.BlobSidecarFileName(pf.name)
		sink := &part.LocalBlobSidecarSink{Dir: dir, Name: sidecarName}
		opts := part.Options{
			Ordered:          true,
			BlobTier:         true,
			BlobSidecarBytes: 1,
			BlobSidecar:      sink,
		}
		w := part.NewWriter(pf, opts)
		b := shred.NewBatch(shred.Options{})
		var ndjson bytes.Buffer
		for r := range 8 {
			msg := fmt.Sprintf("part-%02d-row-%02d:%s", i, r, largePayload)
			fmt.Fprintf(&ndjson, `{"_time":%d,"body":%q}`+"\n", int64((i+1)*1000+r), msg)
		}
		if errs, _ := b.AddNDJSON(ndjson.Bytes(), int64((i+1)*1000), shred.Intake{}, nil); len(errs) > 0 {
			t.Fatalf("AddNDJSON errors: %v", errs)
		}
		b.SortBy(nil)
		if err := w.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := pf.park(); err != nil {
			t.Fatal(err)
		}
		files = append(files, pf)
	}
	if _, err := d.Commit(files, nil); err != nil {
		t.Fatal(err)
	}

	// Read every cold blob column across all 16 parts under max_mapped_parts=6,
	// forcing repeated .part + .lxblob eviction and remapping.
	snap := d.Table().Snapshot()
	defer snap.Release()
	var readCount int
	var col vec.Column
	var blk part.Block
	defer blk.Release()
	for _, h := range snap.Parts() {
		p, lease, err := h.Pin(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !p.HasBlobSidecar() {
			lease.Release()
			t.Fatalf("part %s missing blob sidecar", h.Entry.Key)
		}
		bodyID, ok := p.PathID("body")
		if !ok {
			lease.Release()
			t.Fatal("missing body path")
		}
		if err := p.OpenBlock(0, &blk); err != nil {
			lease.Release()
			t.Fatal(err)
		}
		ref, ok := blk.Column(bodyID, vec.KindString)
		if !ok {
			blk.Release()
			lease.Release()
			t.Fatal("missing body string column")
		}
		if err := blk.Decode(ref, &col); err != nil {
			blk.Release()
			lease.Release()
			t.Fatal(err)
		}
		got := string(col.Bytes(0))
		if !bytes.Contains([]byte(got), largePayload) {
			blk.Release()
			lease.Release()
			t.Fatalf("decoded blob mismatch in %s", h.Entry.Key)
		}
		blk.Release()
		lease.Release()
		readCount++
	}
	if readCount != numParts {
		t.Fatalf("readCount = %d, want %d", readCount, numParts)
	}
	if got := pool.MappedParts(); got > 6 {
		t.Fatalf("after sidecar scan mapped parts = %d, want <= 6", got)
	}
}

func TestPartPoolConcurrentStressAndHotReload(t *testing.T) {
	t.Parallel()
	// Start unbounded (0, 0) to verify live 0 -> bounded -> 0 -> bounded transitions under load.
	pool := NewPartPool(0, 0)
	dir := filepath.Join(t.TempDir(), "stress")
	s, err := OpenStore(dir, StoreOptions{
		PartPool:      pool,
		FlushBytes:    4 << 10,
		BufferBytes:   8 << 10,
		FlushInterval: 20 * time.Millisecond,
		MergeFanIn:    4,
		Partition:     time.Hour,
		Part:          part.Options{NoTokenFilter: false},
	})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = s.Close()
		}
	}()

	// Pre-populate 100 small committed parts across partitions.
	baseTime := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	const initialParts = 80
	const rowsPerBatch = 16
	var totalExpected atomic.Int64
	for i := range initialParts {
		var buf bytes.Buffer
		partBase := baseTime + int64(i%10)*int64(time.Hour) + int64(i)*1000
		for j := range rowsPerBatch {
			fmt.Fprintf(&buf, `{"_time":%d,"k":%d,"msg":"batch-%d-row-%d"}`+"\n", partBase+int64(j), i*rowsPerBatch+j, i, j)
		}
		res, err := s.AppendRows(buf.Bytes(), partBase, Intake{})
		if err != nil {
			t.Fatal(err)
		}
		totalExpected.Add(res.Rows)
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	// Transition live from unbounded (0,0) -> tight cap (8, 12).
	pool.SetLimits(8, 12)
	if got := pool.MappedParts(); got > 12 {
		t.Fatalf("mapped parts after 0->12 reload = %d, want <= 12", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	reportErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	// Concurrent query readers (full scan + narrow time-range PrepareTimeRange + IndexSnapshot + PartsDiag).
	for r := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for ctx.Err() == nil {
				snap, err := s.ReadSnapshot(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					reportErr(err)
					return
				}
				switch id % 3 {
				case 0:
					_, err = snap.Scan(ctx, ScanOptions{}, func(_ int, _ *part.Part, b *part.Block) error {
						return nil
					})
				case 1:
					t0 := baseTime + int64(id%5)*int64(time.Hour)
					prep, owned, perr := snap.PrepareTimeRange(ctx, t0, t0+int64(time.Hour))
					if perr == nil {
						_, err = prep.Scan(ctx, ScanOptions{MinTime: t0, MaxTime: t0 + int64(time.Hour)}, func(_ int, _ *part.Part, b *part.Block) error {
							return nil
						})
						if owned {
							prep.Release()
						}
					} else {
						err = perr
					}
				case 2:
					isnap, _, _ := s.IndexSnapshot()
					isnap.Release()
					_ = s.PartsDiag(true, true, true, false)
				}
				snap.Release()
				if err != nil && ctx.Err() == nil {
					reportErr(err)
					return
				}
			}
		}(r)
	}

	// Concurrent writers appending + flushing while merges compact parts.
	wg.Add(1)
	go func() {
		defer wg.Done()
		seq := initialParts
		for ctx.Err() == nil {
			var buf bytes.Buffer
			ts := baseTime + int64(seq%10)*int64(time.Hour) + int64(seq)*1000
			for j := range 8 {
				fmt.Fprintf(&buf, `{"_time":%d,"k":%d,"msg":"live-%d-%d"}`+"\n", ts+int64(j), seq*8+j, seq, j)
			}
			res, err := s.AppendRows(buf.Bytes(), ts, Intake{})
			if err != nil {
				reportErr(err)
				return
			}
			totalExpected.Add(res.Rows)
			seq++
			if seq%4 == 0 {
				if err := s.Sync(); err != nil {
					reportErr(err)
					return
				}
			}
		}
	}()

	// Concurrent hot-reload toggling caps dynamically (12 -> 6 -> 0 -> 10 -> 16 -> 8).
	wg.Add(1)
	go func() {
		defer wg.Done()
		caps := [][2]int{{8, 12}, {4, 6}, {0, 0}, {8, 10}, {16, 16}, {4, 8}}
		for i := 0; ctx.Err() == nil; i++ {
			c := caps[i%len(caps)]
			pool.SetLimits(c[0], c[1])
			time.Sleep(35 * time.Millisecond)
		}
	}()

	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatalf("concurrent stress error: %v", err)
	default:
	}

	pool.SetLimits(8, 12)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}

	// Final exact row-count verification across all surviving parts.
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var gotRows atomic.Int64
	if _, err := snap.Scan(context.Background(), ScanOptions{}, func(_ int, _ *part.Part, b *part.Block) error {
		gotRows.Add(int64(b.Rows))
		return nil
	}); err != nil {
		snap.Release()
		t.Fatal(err)
	}
	snap.Release()
	if got := gotRows.Load(); got != totalExpected.Load() {
		t.Fatalf("final rows = %d, want %d", got, totalExpected.Load())
	}
	if got := pool.MappedParts(); got > 12 {
		t.Fatalf("final mapped parts = %d, want <= 12", got)
	}
	closed = true
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := pool.MappedParts(); got != 0 || pool.OpenFDs() != 0 {
		t.Fatalf("leaked resources after Store.Close: mapped=%d fds=%d", got, pool.OpenFDs())
	}
}

func TestPartPoolMultipleDirsShareServerWideCap(t *testing.T) {
	t.Parallel()
	pool := NewPartPool(6, 10)
	var dirs []*Dir
	for idx := range 4 {
		d, err := OpenDirWithOptions(filepath.Join(t.TempDir(), fmt.Sprintf("idx-%d", idx)), DirOptions{PartPool: pool})
		if err != nil {
			t.Fatal(err)
		}
		files := make([]*PartFile, 15)
		for i := range files {
			files[i] = writePartFile(t, d, i*5, 5, fmt.Sprintf("i%d-p%d", idx, i))
			if err := files[i].park(); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := d.Commit(files, nil); err != nil {
			t.Fatal(err)
		}
		dirs = append(dirs, d)
	}
	if got := pool.MappedParts(); got > 10 {
		t.Fatalf("shared mapped parts across 4 dirs = %d, want <= 10", got)
	}
	for _, d := range dirs {
		if rows, _ := rowsAndSum(t, d); rows != 75 {
			t.Fatalf("rows = %d, want 75", rows)
		}
	}
	for _, d := range dirs {
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if got := pool.MappedParts(); got != 0 || pool.OpenFDs() != 0 {
		t.Fatalf("leaked resources after closing all dirs: mapped=%d fds=%d", got, pool.OpenFDs())
	}
}

func TestPartPoolActivePeakDuringBroadScanAndTimeOrder(t *testing.T) {
	t.Parallel()
	const (
		capMapped   = 8
		numParts    = 64
		rowsPerPart = 16
	)
	pool := NewPartPool(capMapped, capMapped)
	d, err := OpenDirWithOptions(filepath.Join(t.TempDir(), "active-peak"), DirOptions{PartPool: pool})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("d.Close: %v", err)
		}
		st := pool.Stats()
		if st.MappedParts != 0 || st.PinnedParts != 0 || st.OpenFDs != 0 {
			t.Errorf("leaked resources after close: %+v", st)
		}
	}()

	files := make([]*PartFile, numParts)
	for i := range numParts {
		files[i] = writePartFile(t, d, i*rowsPerPart, rowsPerPart, fmt.Sprintf("p%03d", i))
		if err := files[i].park(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Commit(files, nil); err != nil {
		t.Fatal(err)
	}
	if got := pool.MappedParts(); got > capMapped {
		t.Fatalf("idle mapped parts = %d, want <= %d", got, capMapped)
	}

	snap := d.Table().Snapshot()
	defer snap.Release()

	// Broad PrepareTimeRange(0, 0) must not pin any local pooled parts.
	evictBefore := pool.Stats().Evictions
	prep, owned, err := snap.PrepareTimeRange(context.Background(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if owned {
		defer prep.Release()
	}
	if st := pool.Stats(); st.PinnedParts != 0 || st.MappedParts > capMapped || st.Evictions != evictBefore {
		t.Fatalf("broad PrepareTimeRange pinned or remapped parts: %+v (evictBefore=%d)", st, evictBefore)
	}

	wantRows := int64(numParts * rowsPerPart)
	wantSum := wantRows * (wantRows - 1) / 2

	runAndCheckPeak := func(name string, opts ScanOptions, cancelAfter int64) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var peakMapped atomic.Int64
			var peakPinned atomic.Int64
			recordPeak := func() {
				if m := pool.MappedParts(); m > peakMapped.Load() {
					peakMapped.Store(m)
				}
				if p := pool.PinnedParts(); p > peakPinned.Load() {
					peakPinned.Store(p)
				}
			}

			sampleStop := make(chan struct{})
			var sampleWG sync.WaitGroup
			sampleWG.Add(1)
			go func() {
				defer sampleWG.Done()
				for {
					recordPeak()
					select {
					case <-sampleStop:
						return
					case <-time.After(200 * time.Microsecond):
					}
				}
			}()

			var rows, sum atomic.Int64
			_, err := prep.Scan(ctx, opts, func(_ int, p *part.Part, b *part.Block) error {
				recordPeak()
				id, ok := p.PathID("_time")
				if !ok {
					return errors.New("missing _time")
				}
				ref, ok := b.Column(id, vec.KindInt)
				if !ok {
					return errors.New("missing _time col")
				}
				var col vec.Column
				if err := b.Decode(ref, &col); err != nil {
					return err
				}
				var localSum int64
				for _, v := range col.Ints {
					localSum += v
				}
				sum.Add(localSum)
				got := rows.Add(int64(len(col.Ints)))
				// Brief delay so multiple workers overlap while active.
				time.Sleep(100 * time.Microsecond)
				if cancelAfter > 0 && got >= cancelAfter {
					cancel()
					return context.Canceled
				}
				return nil
			})
			close(sampleStop)
			sampleWG.Wait()

			if cancelAfter > 0 {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected context.Canceled, got %v", err)
				}
			} else {
				if err != nil {
					t.Fatalf("Scan failed: %v", err)
				}
				if rows.Load() != wantRows || sum.Load() != wantSum {
					t.Fatalf("got (rows=%d, sum=%d), want (%d, %d)", rows.Load(), sum.Load(), wantRows, wantSum)
				}
			}
			if pm := peakMapped.Load(); pm > capMapped {
				t.Fatalf("active peak MappedParts = %d, want <= %d", pm, capMapped)
			}
			if pp := peakPinned.Load(); pp > capMapped {
				t.Fatalf("active peak PinnedParts = %d, want <= %d", pp, capMapped)
			}
			st := pool.Stats()
			if st.PinnedParts != 0 {
				t.Fatalf("leaked pinned parts after scan = %d, want 0", st.PinnedParts)
			}
			if st.MappedParts > capMapped {
				t.Fatalf("post-scan MappedParts = %d, want <= %d", st.MappedParts, capMapped)
			}
		})
	}

	runAndCheckPeak("unordered_full", ScanOptions{Workers: 8}, 0)
	runAndCheckPeak("newest_first", ScanOptions{Workers: 8, NewestFirst: true}, 0)
	var descBound atomic.Int64
	descBound.Store(math.MinInt64)
	runAndCheckPeak("by_time_desc", ScanOptions{Workers: 8, ByTime: -1, Bound: &descBound}, 0)
	var ascBound atomic.Int64
	ascBound.Store(math.MaxInt64)
	runAndCheckPeak("by_time_asc", ScanOptions{Workers: 8, ByTime: 1, Bound: &ascBound}, 0)
	runAndCheckPeak("slow_stream_cancel", ScanOptions{Workers: 8, MaxPinnedParts: 4}, 128)
}

func TestPartPoolConcurrentBroadScansAndMergeSoftLimit(t *testing.T) {
	t.Parallel()
	const (
		capMapped   = 8
		numParts    = 64
		rowsPerPart = 10
	)
	pool := NewPartPool(capMapped, capMapped)
	d, err := OpenDirWithOptions(filepath.Join(t.TempDir(), "concurrent-soft"), DirOptions{PartPool: pool})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("d.Close: %v", err)
		}
		st := pool.Stats()
		if st.MappedParts != 0 || st.PinnedParts != 0 || st.OpenFDs != 0 {
			t.Errorf("leaked resources after close: %+v", st)
		}
	}()

	files := make([]*PartFile, numParts)
	for i := range numParts {
		files[i] = writePartFile(t, d, i*rowsPerPart, rowsPerPart, fmt.Sprintf("p%03d", i))
		if err := files[i].park(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Commit(files, nil); err != nil {
		t.Fatal(err)
	}

	// 1. Four concurrent broad scans sharing capMapped=8 must never exceed capMapped.
	var peakMapped atomic.Int64
	var peakPinned atomic.Int64
	sampleStop := make(chan struct{})
	var sampleWG sync.WaitGroup
	sampleWG.Add(1)
	go func() {
		defer sampleWG.Done()
		for {
			if m := pool.MappedParts(); m > peakMapped.Load() {
				peakMapped.Store(m)
			}
			if p := pool.PinnedParts(); p > peakPinned.Load() {
				peakPinned.Store(p)
			}
			select {
			case <-sampleStop:
				return
			case <-time.After(100 * time.Microsecond):
			}
		}
	}()

	wantRows := int64(numParts * rowsPerPart)
	wantSum := wantRows * (wantRows - 1) / 2
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			snap := d.Table().Snapshot()
			defer snap.Release()
			var rows, sum atomic.Int64
			_, err := snap.Scan(context.Background(), ScanOptions{Workers: 4, MaxPinnedParts: 4}, func(_ int, p *part.Part, b *part.Block) error {
				id, _ := p.PathID("_time")
				ref, _ := b.Column(id, vec.KindInt)
				var col vec.Column
				if err := b.Decode(ref, &col); err != nil {
					return err
				}
				var ls int64
				for _, v := range col.Ints {
					ls += v
				}
				sum.Add(ls)
				rows.Add(int64(len(col.Ints)))
				return nil
			})
			if err != nil {
				errCh <- err
				return
			}
			if rows.Load() != wantRows || sum.Load() != wantSum {
				errCh <- fmt.Errorf("concurrent scan got (%d, %d), want (%d, %d)", rows.Load(), sum.Load(), wantRows, wantSum)
			}
		}()
	}
	wg.Wait()
	close(sampleStop)
	sampleWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if pm := peakMapped.Load(); pm > capMapped {
		t.Fatalf("concurrent broad scans peak MappedParts = %d, want <= %d", pm, capMapped)
	}
	if pp := peakPinned.Load(); pp > capMapped {
		t.Fatalf("concurrent broad scans peak PinnedParts = %d, want <= %d", pp, capMapped)
	}

	// 2. Multi-part merge (12 simultaneous inputs > capMapped=8) exercises the
	// observable soft-limit contract without deadlocking, then evicts back to <= capMapped.
	snap := d.Table().Snapshot()
	defer snap.Release()
	overshootBefore := pool.Stats().SoftLimitOvershoots
	srcs, leases, err := openHandlesForMerge(context.Background(), snap.Parts()[:12])
	if err != nil {
		t.Fatalf("openHandlesForMerge: %v", err)
	}
	if len(srcs) != 12 {
		releaseLeases(leases)
		t.Fatalf("merge srcs = %d, want 12", len(srcs))
	}
	activeSt := pool.Stats()
	if activeSt.PinnedParts != 12 {
		releaseLeases(leases)
		t.Fatalf("active merge PinnedParts = %d, want 12", activeSt.PinnedParts)
	}
	if activeSt.SoftLimitOvershoots <= overshootBefore {
		releaseLeases(leases)
		t.Fatalf("expected SoftLimitOvershoots to increment for 12-input merge under cap=8, got %+v", activeSt)
	}
	// A concurrent bounded scan started while merge holds 12 > 8 slots waits cleanly
	// and completes as soon as the merge releases its leases.
	scanDone := make(chan error, 1)
	go func() {
		s2 := d.Table().Snapshot()
		defer s2.Release()
		var rows atomic.Int64
		_, serr := s2.Scan(context.Background(), ScanOptions{Workers: 2}, func(_ int, _ *part.Part, b *part.Block) error {
			rows.Add(int64(b.Rows))
			return nil
		})
		if serr == nil && rows.Load() != wantRows {
			serr = fmt.Errorf("rows = %d, want %d", rows.Load(), wantRows)
		}
		scanDone <- serr
	}()
	time.Sleep(15 * time.Millisecond)
	releaseLeases(leases)
	if serr := <-scanDone; serr != nil {
		t.Fatalf("post-merge scan failed: %v", serr)
	}
	postSt := pool.Stats()
	if postSt.PinnedParts != 0 || postSt.MappedParts > capMapped {
		t.Fatalf("post-merge pool state not bounded: %+v", postSt)
	}
}

func TestPartPoolUnboundedBoundedReloadDuringActiveScans(t *testing.T) {
	t.Parallel()
	const (
		numParts    = 48
		rowsPerPart = 10
	)
	pool := NewPartPool(8, 8)
	d, err := OpenDirWithOptions(filepath.Join(t.TempDir(), "reload"), DirOptions{PartPool: pool})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("d.Close: %v", err)
		}
		if st := pool.Stats(); st.MappedParts != 0 || st.PinnedParts != 0 || st.OpenFDs != 0 {
			t.Errorf("leaked resources after close: %+v", st)
		}
	}()

	files := make([]*PartFile, numParts)
	for i := range numParts {
		files[i] = writePartFile(t, d, i*rowsPerPart, rowsPerPart, fmt.Sprintf("r%03d", i))
		if err := files[i].park(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Commit(files, nil); err != nil {
		t.Fatal(err)
	}
	wantRows := int64(numParts * rowsPerPart)
	wantSum := wantRows * (wantRows - 1) / 2

	// Bounded (40 parts evicted) -> Unbounded: an unbounded snapshot must
	// transparently remap evicted parts on demand with zero nil dereferences.
	pool.SetLimits(0, 0)
	if rows, sum := rowsAndSum(t, d); rows != wantRows || sum != wantSum {
		t.Fatalf("bounded->unbounded scan got (%d, %d), want (%d, %d)", rows, sum, wantRows, wantSum)
	}

	// Single-goroutine unbounded snapshot open -> reload to bounded -> bounded
	// snapshot scan -> release unbounded must not deadlock and must evict after release.
	unboundedSnap := d.Table().Snapshot()
	pool.SetLimits(6, 6)
	if rows, sum := rowsAndSum(t, d); rows != wantRows || sum != wantSum {
		unboundedSnap.Release()
		t.Fatalf("bounded scan while unbounded active got (%d, %d), want (%d, %d)", rows, sum, wantRows, wantSum)
	}
	unboundedSnap.Release()
	if got := pool.MappedParts(); got > 6 {
		t.Fatalf("mapped parts after unbounded release = %d, want <= 6", got)
	}
}

var _ = manifest.LocationLocal
