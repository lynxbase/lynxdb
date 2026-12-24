package colstore

import (
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func BenchmarkSelectOverlappingColdParts(b *testing.B) {
	for _, nParts := range []int{32, 1024} {
		b.Run(fmt.Sprintf("time_ordered/parts=%d", nParts), func(b *testing.B) {
			base := make([]*Handle, nParts)
			for i := range base {
				lo := int64(i * 1000)
				base[i] = makeMetaHandle(fmt.Sprintf("p%04d", i), "", "", lo, lo+500, 1, 1, 1000, 1<<20)
			}
			delta := []*Handle{makeMetaHandle("d0", "", "", int64((nParts/2)*1000+100), int64((nParts/2)*1000+300), 2, 0, 100, 1<<16)}
			b.ReportAllocs()
			var sink []*Handle
			for b.Loop() {
				sink = selectOverlappingColdParts(base, delta)
			}
			if len(sink) != 1 {
				b.Fatalf("got %d overlapping parts, want 1", len(sink))
			}
		})

		b.Run(fmt.Sprintf("sort_key/parts=%d", nParts), func(b *testing.B) {
			base := make([]*Handle, nParts)
			for i := range base {
				k := fmt.Sprintf("\x04svc-%04d\x00\x00", i)
				base[i] = makeMetaHandle(fmt.Sprintf("p%04d", i), k, k, 1000, 2000, 1, 1, 1000, 1<<20)
			}
			midKey := fmt.Sprintf("\x04svc-%04d\x00\x00", nParts/2)
			delta := []*Handle{makeMetaHandle("d0", midKey, midKey, 1200, 1400, 2, 0, 100, 1<<16)}
			b.ReportAllocs()
			var sink []*Handle
			for b.Loop() {
				sink = selectOverlappingColdParts(base, delta)
			}
			if len(sink) != 1 {
				b.Fatalf("got %d overlapping parts, want 1", len(sink))
			}
		})
	}
}

func buildColdBenchStore(b *testing.B, sortKey []string, nParts, rowsPerPart int) (*Store, *trackingObjStore, []byte) {
	b.Helper()
	day := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	partID := partitionID(day.UnixNano(), 24*time.Hour)

	mem := objstore.NewMemStore()
	tracker := newTrackingObjStore(mem)
	s3m := manifest.NewS3Store(manifest.S3Options{
		Store:  tracker,
		Prefix: "indexes/bench",
	})
	s, err := OpenStore(b.TempDir(), StoreOptions{
		Mode:          StorageModeHybrid,
		StoreID:       "bench",
		TimeField:     "_time",
		SortKey:       sortKey,
		Partition:     24 * time.Hour,
		BlockRows:     4096,
		FlushInterval: -1,
		MergeFanIn:    16,
		ObjStore:      tracker,
		ObjPrefix:     "indexes/bench",
		S3Manifest:    s3m,
		OpenRemoteSource: func(entry manifest.PartEntry) part.PartSource {
			return &testObjPartSource{store: tracker, entry: entry}
		},
	})
	if err != nil {
		b.Fatal(err)
	}

	files := make([]*PartFile, nParts)
	var id int64 = 1
	for p := range nParts {
		var ndjson []byte
		svc := fmt.Sprintf("service-%02d", p)
		for j := range rowsPerPart {
			var ts time.Time
			if len(sortKey) == 0 {
				ts = day.Add(time.Duration(p*2700+j) * time.Second)
			} else {
				ts = day.Add(time.Duration(j*10) * time.Second)
			}
			ndjson = fmt.Appendf(ndjson,
				`{"_time":%q,"id":%d,"service":%q,"severity":"INFO","msg":"payload-event-%06d-%s-abcdefghijklmnopqrstuvwxyz"}`+"\n",
				ts.UTC().Format(time.RFC3339Nano), id, svc, id, svc)
			id++
		}
		batch := shred.NewBatch(shred.Options{TimeField: "_time"})
		batch.AddNDJSON(ndjson, 0, shred.Intake{}, nil)
		batch.SortBy(sortKey)

		pf, err := s.dir.CreateAt(manifest.LocationS3)
		if err != nil {
			b.Fatal(err)
		}
		pf.Meta = PartMeta{Run: 1, Tier: 1, Partition: partID}
		pw := part.NewWriter(pf, s.opts.Part)
		for from := 0; from < batch.Rows; from += s.opts.BlockRows {
			to := min(batch.Rows, from+s.opts.BlockRows)
			blk := shred.NewBatch(shred.Options{TimeField: "_time"})
			batch.CopyRows(blk, from, to)
			if err := pw.WriteBatch(blk); err != nil {
				b.Fatal(err)
			}
		}
		if err := pw.Close(); err != nil {
			b.Fatal(err)
		}
		files[p] = pf
	}
	if _, err := s.dir.Commit(files, nil); err != nil {
		b.Fatal(err)
	}

	// Build 1% late-event payload targeting part 14.
	lateRows := max(1, (nParts*rowsPerPart)/100)
	var lateBuf []byte
	for j := range lateRows {
		var ts time.Time
		if len(sortKey) == 0 {
			ts = day.Add(time.Duration(14*2700+j%rowsPerPart) * time.Second)
		} else {
			ts = day.Add(time.Duration(5000+j*10) * time.Second)
		}
		lateBuf = fmt.Appendf(lateBuf,
			`{"_time":%q,"id":%d,"service":"service-14","severity":"WARN","msg":"late-event-%06d-service-14-abcdefghijklmnopqrstuvwxyz"}`+"\n",
			ts.UTC().Format(time.RFC3339Nano), id, id)
		id++
	}
	return s, tracker, lateBuf
}

// BenchmarkColdLateCompaction compares full-partition rewrite vs range-scoped
// lazy compaction on a 32-part cold S3 partition receiving 1% single-key or
// single-window late events.
func BenchmarkColdLateCompaction(b *testing.B) {
	const (
		nParts      = 32
		rowsPerPart = 2000
	)
	for _, tc := range []struct {
		name    string
		sortKey []string
	}{
		{name: "sort_key", sortKey: []string{"service"}},
		{name: "time_ordered", sortKey: nil},
	} {
		for _, mode := range []string{"full_rewrite", "range_scoped"} {
			b.Run(tc.name+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				var totalCPU time.Duration
				var totalGets, totalBytesR, totalPuts, totalBytesW int64

				for i := 0; i < b.N; i++ {
					b.StopTimer()
					s, tracker, lateBuf := buildColdBenchStore(b, tc.sortKey, nParts, rowsPerPart)
					if _, err := s.Append(lateBuf); err != nil {
						b.Fatal(err)
					}
					if err := s.Sync(); err != nil {
						b.Fatal(err)
					}
					tracker.reset()
					cpuBefore := cpuTime()
					b.StartTimer()

					if mode == "full_rewrite" {
						snap := s.Table().Snapshot()
						sets := pickMerges(snap.Parts(), s.opts.MergeFanIn, true)
						if err := s.mergeRuns(sets[0], false, false); err != nil {
							snap.Release()
							b.Fatal(err)
						}
						snap.Release()
					} else {
						if err := s.Compact(); err != nil {
							b.Fatal(err)
						}
					}

					b.StopTimer()
					totalCPU += cpuTime() - cpuBefore
					gets, bytesR, puts, bytesW := tracker.totals()
					totalGets += gets
					totalBytesR += bytesR
					totalPuts += puts
					totalBytesW += bytesW
					if err := s.Close(); err != nil {
						b.Fatal(err)
					}
				}

				n := float64(b.N)
				b.ReportMetric(totalCPU.Seconds()/n, "cpu-s/op")
				b.ReportMetric(float64(totalGets)/n, "s3-gets/op")
				b.ReportMetric(float64(totalBytesR)/n/(1<<20), "s3-read-MiB/op")
				b.ReportMetric(float64(totalPuts)/n, "s3-puts/op")
				b.ReportMetric(float64(totalBytesW)/n/(1<<20), "s3-write-MiB/op")
			})
		}
	}
}
