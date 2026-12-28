package colstore

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func commitBenchParts(b *testing.B, d *Dir, n, rowsPerPart int) {
	b.Helper()
	const batchSize = 200
	var batch []*PartFile
	for i := range n {
		pf, err := d.Create()
		if err != nil {
			b.Fatal(err)
		}
		w := part.NewWriter(pf, part.Options{Ordered: true, Codec: part.CodecNone, Level: part.LevelFastest, NoTokenFilter: true})
		sb := shred.NewBatch(shred.Options{})
		var ndjson bytes.Buffer
		base := int64(i*rowsPerPart + 1)
		for r := range rowsPerPart {
			fmt.Fprintf(&ndjson, `{"_time":%d,"k":%d,"msg":"row-%d-%d"}`+"\n", base+int64(r), base+int64(r), i, r)
		}
		if errs, _ := sb.AddNDJSON(ndjson.Bytes(), base, shred.Intake{}, nil); len(errs) > 0 {
			b.Fatalf("AddNDJSON: %v", errs)
		}
		sb.SortBy(nil)
		if err := w.WriteBatch(sb); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		if err := pf.park(); err != nil {
			b.Fatal(err)
		}
		batch = append(batch, pf)
		if len(batch) == batchSize || i == n-1 {
			if _, err := d.Commit(batch, nil); err != nil {
				b.Fatal(err)
			}
			batch = batch[:0]
		}
	}
}

func BenchmarkHandlePinUnpinResident(b *testing.B) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		pool *PartPool
	}{
		{"unpooled", nil},
		{"pooled_unbounded", NewPartPool(0, 0)},
		{"pooled_bounded_resident", NewPartPool(16, 64)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			d, err := OpenDirWithOptions(filepath.Join(b.TempDir(), "t"), DirOptions{PartPool: tc.pool})
			if err != nil {
				b.Fatal(err)
			}
			defer d.Close()
			commitBenchParts(b, d, 1, 64)
			snap := d.Table().Snapshot()
			defer snap.Release()
			h := snap.Parts()[0]

			b.ReportAllocs()
			for b.Loop() {
				p, lease, err := h.Pin(ctx)
				if err != nil || p == nil {
					b.Fatal(err)
				}
				lease.Release()
			}
		})
		b.Run(tc.name+"_parallel", func(b *testing.B) {
			d, err := OpenDirWithOptions(filepath.Join(b.TempDir(), "t"), DirOptions{PartPool: tc.pool})
			if err != nil {
				b.Fatal(err)
			}
			defer d.Close()
			commitBenchParts(b, d, 1, 64)
			snap := d.Table().Snapshot()
			defer snap.Release()
			h := snap.Parts()[0]

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					p, lease, err := h.Pin(ctx)
					if err != nil || p == nil {
						b.Fatal(err)
					}
					lease.Release()
				}
			})
		})
	}
}

func BenchmarkHotBlockReadDirectVsPooled(b *testing.B) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		pool *PartPool
	}{
		{"direct_unpooled", nil},
		{"pooled_unbounded", NewPartPool(0, 0)},
		{"pooled_bounded_resident", NewPartPool(16, 64)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			d, err := OpenDirWithOptions(filepath.Join(b.TempDir(), "t"), DirOptions{PartPool: tc.pool})
			if err != nil {
				b.Fatal(err)
			}
			defer d.Close()
			commitBenchParts(b, d, 8, 512)
			snap := d.Table().Snapshot()
			defer snap.Release()

			// Warm all 8 parts once.
			if _, err := snap.Scan(ctx, ScanOptions{Workers: 1}, func(_ int, _ *part.Part, blk *part.Block) error {
				return nil
			}); err != nil {
				b.Fatal(err)
			}

			var col vec.Column
			b.ReportAllocs()
			for b.Loop() {
				var sum int64
				for _, h := range snap.Parts() {
					p, lease, err := h.Pin(ctx)
					if err != nil {
						b.Fatal(err)
					}
					var blk part.Block
					kID, _ := p.PathID("k")
					for bi := 0; bi < p.NumBlocks(); bi++ {
						if err := p.OpenBlock(bi, &blk); err != nil {
							b.Fatal(err)
						}
						if ref, ok := blk.Column(kID, vec.KindInt); ok {
							if err := blk.Decode(ref, &col); err != nil {
								b.Fatal(err)
							}
							for _, v := range col.Ints {
								sum += v
							}
						}
					}
					blk.Release()
					lease.Release()
				}
				if sum == 0 {
					b.Fatal("unexpected zero sum")
				}
			}
		})
	}
}

func BenchmarkPartPoolBoundedEvictRemap(b *testing.B) {
	ctx := context.Background()
	pool := NewPartPool(16, 32)
	d, err := OpenDirWithOptions(filepath.Join(b.TempDir(), "t"), DirOptions{PartPool: pool})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	commitBenchParts(b, d, 256, 16)
	snap := d.Table().Snapshot()
	defer snap.Release()

	b.ReportAllocs()
	for b.Loop() {
		var rows atomic.Int64
		if _, err := snap.Scan(ctx, ScanOptions{}, func(_ int, _ *part.Part, blk *part.Block) error {
			rows.Add(int64(blk.Rows))
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		if rows.Load() != 256*16 {
			b.Fatalf("rows = %d, want %d", rows.Load(), 256*16)
		}
	}
}

func BenchmarkStoreMetricsSnapshot(b *testing.B) {
	for _, nParts := range []int{100, 2000, 10000} {
		b.Run(fmt.Sprintf("parts=%d", nParts), func(b *testing.B) {
			dir := filepath.Join(b.TempDir(), "s")
			d, err := OpenDir(dir)
			if err != nil {
				b.Fatal(err)
			}
			commitBenchParts(b, d, nParts, 4)
			if err := d.Close(); err != nil {
				b.Fatal(err)
			}
			s, err := OpenStore(dir, StoreOptions{
				FlushInterval: -1,
				MergeFanIn:    -1,
				Partition:     time.Hour,
			})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			if _, err := s.AppendRows([]byte(`{"_time":999999999,"k":1,"msg":"active"}`+"\n"), 999999999, Intake{}); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			for b.Loop() {
				m := s.MetricsSnapshot()
				if m.Parts != nParts {
					b.Fatalf("parts = %d, want %d", m.Parts, nParts)
				}
			}
		})
	}
}
