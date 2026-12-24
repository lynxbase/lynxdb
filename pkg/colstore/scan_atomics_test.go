package colstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func TestScanRunCacheLineIsolation(t *testing.T) {
	t.Parallel()
	var r scanRun
	roEnd := unsafe.Offsetof(r.skippedPart) + unsafe.Sizeof(r.skippedPart)
	nextOff := unsafe.Offsetof(r.next)
	stopOff := unsafe.Offsetof(r.stop)
	readOff := unsafe.Offsetof(r.read)

	if nextOff-roEnd < 128 {
		t.Fatalf("read-only end (%d) to next (%d) gap = %d, want >= 128", roEnd, nextOff, nextOff-roEnd)
	}
	if stopOff-nextOff < 128 {
		t.Fatalf("next (%d) to stop (%d) gap = %d, want >= 128", nextOff, stopOff, stopOff-nextOff)
	}
	if readOff-stopOff < 128 {
		t.Fatalf("stop (%d) to read (%d) gap = %d, want >= 128", stopOff, readOff, readOff-stopOff)
	}
}

func TestScanBatchedClaimVisitsEveryBlockOnce(t *testing.T) {
	t.Parallel()
	// Exercise counts around bulk/tail boundaries (8*workers = 32 for w=4, 64 for w=8).
	for _, totalBlocks := range []int{1, 7, 8, 31, 32, 33, 63, 64, 65, 135, 257} {
		t.Run(fmt.Sprintf("blocks=%d", totalBlocks), func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
			batch := shred.NewBatch(shred.Options{})
			for blk := range totalBlocks {
				doc := fmt.Sprintf(`{"blk":%d,"body":"%s"}`, blk, func() string {
					if blk%3 == 0 {
						return "needle match"
					}
					return "plain text"
				}())
				if err := batch.AddJSON([]byte(doc), int64(blk+1)*60_000_000_000); err != nil {
					t.Fatal(err)
				}
				if err := w.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
				batch.Reset()
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			p, err := part.Open(buf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			tbl := NewTable()
			defer tbl.Close()
			if err := tbl.Apply([]*Handle{NewHandle(p, nil)}, nil); err != nil {
				t.Fatal(err)
			}
			snap := tbl.Snapshot()
			defer snap.Release()

			// Unbounded filterless scan: every block visited exactly once.
			for _, workers := range []int{1, 4, 8} {
				seen := make([]atomic.Int32, totalBlocks)
				st, err := snap.Scan(context.Background(), ScanOptions{Workers: workers}, func(_ int, _ *part.Part, b *part.Block) error {
					seen[b.Index()].Add(1)
					return nil
				})
				if err != nil {
					t.Fatalf("w=%d: %v", workers, err)
				}
				if st.Blocks != int64(totalBlocks) {
					t.Fatalf("w=%d: stats.Blocks = %d, want %d", workers, st.Blocks, totalBlocks)
				}
				for i := range seen {
					if got := seen[i].Load(); got != 1 {
						t.Fatalf("w=%d: block %d visited %d times, want 1", workers, i, got)
					}
				}
			}

			// Token-filtered scan: worker-local read + skipped counts must match w=1.
			hashes := tokenfilter.AppendHashesLongestFirst(nil, []byte("needle"))
			baseOpts := ScanOptions{
				Workers:      1,
				ColumnTokens: []ColumnTokens{{Path: "body", Hashes: hashes}},
			}
			wantStats, err := snap.Scan(context.Background(), baseOpts, func(_ int, _ *part.Part, _ *part.Block) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			for _, workers := range []int{4, 8} {
				opts := baseOpts
				opts.Workers = workers
				gotStats, err := snap.Scan(context.Background(), opts, func(_ int, _ *part.Part, _ *part.Block) error { return nil })
				if err != nil {
					t.Fatalf("w=%d: %v", workers, err)
				}
				if gotStats != wantStats {
					t.Fatalf("w=%d: stats = %+v, want %+v", workers, gotStats, wantStats)
				}
			}
		})
	}
}

func TestScanRampWaveCountsFlushBeforeGrowth(t *testing.T) {
	t.Parallel()
	const totalBlocks = 128
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
	batch := shred.NewBatch(shred.Options{})
	for blk := range totalBlocks {
		if err := batch.AddJSON([]byte(fmt.Sprintf(`{"blk":%d}`, blk)), int64(blk+1)); err != nil {
			t.Fatal(err)
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		batch.Reset()
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*Handle{NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	var kept atomic.Int64
	stopErr := errors.New("stop early")
	st, err := snap.Scan(context.Background(), ScanOptions{
		Workers: 8,
		Ramp:    true,
		Kept:    func() (int, int) { return int(kept.Load()), 10 },
	}, func(_ int, _ *part.Part, _ *part.Block) error {
		if kept.Add(1) >= 10 {
			return stopErr
		}
		return nil
	})
	if !errors.Is(err, stopErr) {
		t.Fatalf("err = %v, want %v", err, stopErr)
	}
	if st.Blocks < 10 || st.Blocks >= totalBlocks {
		t.Fatalf("ramped early-stop opened %d blocks (want 10 <= blocks < %d)", st.Blocks, totalBlocks)
	}
}
