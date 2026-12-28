package colstore

import (
	"context"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func BenchmarkStoreRoomAndFlushDue(b *testing.B) {
	for _, withBudget := range []bool{false, true} {
		name := "no_budget"
		if withBudget {
			name = "with_budget"
		}
		b.Run(name, func(b *testing.B) {
			var budget *IngestBudget
			if withBudget {
				budget = NewIngestBudget(IngestBudgetConfig{
					Pool: mem.NewBytePool("ingest", 16<<30),
				})
			}
			s, err := OpenStore(b.TempDir(), StoreOptions{
				FlushInterval: -1,
				MergeFanIn:    -1,
				FlushBytes:    512 << 20,
				BufferBytes:   2 << 30,
				IngestBudget:  budget,
			})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			s.buffered.Store(128 << 20)
			s.inflight.Store(256 << 20)

			var sink int64
			b.ReportAllocs()
			for b.Loop() {
				sink += s.room()
				if s.flushDue() {
					sink++
				}
			}
			if sink == 0 {
				b.Fatalf("unexpected zero sink")
			}
		})
	}
}

func BenchmarkCutRunAndWriteRuns(b *testing.B) {
	defer func(old func(*os.File) error) { syncFile = old }(syncFile)
	syncFile = func(*os.File) error { return nil }

	// Build 8 pre-shredded shard batches totaling 262,144 realistic JSON log rows
	// (~50 MiB raw NDJSON) so each iteration measures sort + cutRun + writeRunPart.
	const (
		shards       = 8
		rowsPerShard = 32768
		totalRows    = shards * rowsPerShard
	)
	raw := benchdata.AppendJSONLogs(nil, rowsPerShard)
	templateBatches := make([]*shred.Batch, shards)
	for i := range shards {
		bt := shred.NewBatch(shred.Options{TimeField: "_time"})
		bt.AddNDJSON(raw, 0, shred.Intake{}, nil)
		templateBatches[i] = bt
	}

	configs := []struct {
		name     string
		minRows  int
		maxParts int
		partDict bool
	}{
		{"default_65k_unbounded", 0, 0, true},
		{"min262k_max16", 262144, 16, true},
		{"min65k_max8", 65536, 8, true},
		{"min65k_max4", 65536, 4, true},
		{"single_part_max1", 0, 1, true},
	}

	for _, tc := range configs {
		b.Run(tc.name, func(b *testing.B) {
			s, err := OpenStore(b.TempDir(), StoreOptions{
				TimeField:        "_time",
				SortKey:          []string{"source", "level"},
				BlockRows:        16384,
				FlushInterval:    -1,
				MergeFanIn:       -1,
				FlushLevel:       part.LevelFastest,
				FlushPartMinRows: tc.minRows,
				FlushMaxParts:    tc.maxParts,
				Part:             part.Options{Dictionary: tc.partDict},
			})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()

			var totalParts int64
			var totalBytes int64
			var iters int64
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				batches := make([]*shred.Batch, shards)
				for i := range shards {
					cp := shred.NewBatch(shred.Options{TimeField: "_time"})
					templateBatches[i].CopyRows(cp, 0, templateBatches[i].Rows)
					batches[i] = cp
				}
				sorted := make(chan struct{})
				b.StartTimer()

				files, err := s.writeRuns(batches, sorted, nil, false)
				if err != nil {
					b.Fatal(err)
				}

				b.StopTimer()
				iters++
				totalParts += int64(len(files))
				for _, pf := range files {
					if pf != nil {
						totalBytes += pf.size
					}
				}
				abortFiles(files)
				b.StartTimer()
			}
			if iters > 0 {
				b.ReportMetric(float64(totalParts)/float64(iters), "parts/op")
				b.ReportMetric(float64(totalBytes)/float64(iters*totalRows), "disk-B/row")
			}
		})
	}
}

type benchWaitObserver struct {
	waitNS  atomic.Int64
	waits   atomic.Int64
	rejects atomic.Int64
}

func (o *benchWaitObserver) ObserveIngestBufferWait(d time.Duration) {
	o.waitNS.Add(int64(d))
	o.waits.Add(1)
}

func (o *benchWaitObserver) ObserveIngestRejected(string) {
	o.rejects.Add(1)
}

// TestFlushSizingEndToEndComparison runs a local multi-worker end-to-end ingest
// and concurrent background compaction comparison (default small flushes vs
// tuned larger flushes and coarser cutRun) when LYNXDB_FLUSH_BENCH=1 is set.
func TestFlushSizingEndToEndComparison(t *testing.T) {
	if os.Getenv("LYNXDB_FLUSH_BENCH") == "" {
		t.Skip("set LYNXDB_FLUSH_BENCH=1 to run local multi-million-row flush sizing comparison")
	}
	defer func(old func(*os.File) error) { syncFile = old }(syncFile)
	syncFile = func(*os.File) error { return nil }

	const (
		chunkRows   = 20000
		totalRows   = 5_000_000
		totalChunks = totalRows / chunkRows
		poolLimit   = 8 << 30 // 8 GiB shared ingest pool
	)
	workers := min(8, max(2, runtime.GOMAXPROCS(0)/2))

	// Generate realistic Bluesky-like semi-structured JSON payloads (matches JSONBench schema).
	gen := benchdata.New(42, 1<<20)
	chunks := make([][]byte, 16)
	for i := range chunks {
		chunks[i] = gen.Append(nil, chunkRows)
	}
	rawPerChunk := len(chunks[0])
	totalRawMB := float64(rawPerChunk*totalChunks) / 1e6

	type scenario struct {
		name          string
		flushInterval time.Duration
		flushBytes    int
		bufferBytes   int
		minRows       int
		maxParts      int
	}
	scenarios := []scenario{
		{
			name:          "default_small_65k_parts",
			flushInterval: 200 * time.Millisecond,
			flushBytes:    64 << 20,
			bufferBytes:   128 << 20,
			minRows:       0, // 4 * 16384 = 65,536
			maxParts:      0, // 4 * GOMAXPROCS
		},
		{
			name:          "tuned_large_262k_parts",
			flushInterval: 10 * time.Second,
			flushBytes:    256 << 20,
			bufferBytes:   1 << 30,
			minRows:       262144,
			maxParts:      16,
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			obs := &benchWaitObserver{}
			pool := mem.NewBytePool("ingest", poolLimit)
			var s *Store
			budget := NewIngestBudget(IngestBudgetConfig{
				Pool:        pool,
				WaitTimeout: 10 * time.Second,
				Observer:    obs,
				OnPressure: func(int64) {
					if s != nil {
						s.AskFlush()
					}
				},
			})
			var err error
			s, err = OpenStore(t.TempDir(), StoreOptions{
				TimeField:        "time_us",
				SortKey:          []string{"kind", "commit.operation", "commit.collection", "did"},
				Partition:        24 * time.Hour,
				BlockRows:        16384,
				FlushInterval:    sc.flushInterval,
				FlushBytes:       sc.flushBytes,
				BufferBytes:      sc.bufferBytes,
				FlushPartMinRows: sc.minRows,
				FlushMaxParts:    sc.maxParts,
				MergeFanIn:       16,
				FlushLevel:       part.LevelFastest,
				Part:             part.Options{Level: part.LevelFast, Dictionary: true},
				IngestBudget:     budget,
				StoreID:          sc.name,
			})
			if err != nil {
				t.Fatalf("OpenStore: %v", err)
			}
			defer s.Close()

			var peakParts atomic.Int64
			var peakRuns atomic.Int64
			stopMonitor := make(chan struct{})
			var monWG sync.WaitGroup
			monWG.Add(1)
			go func() {
				defer monWG.Done()
				tick := time.NewTicker(10 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-stopMonitor:
						return
					case <-tick.C:
						m := s.MetricsSnapshot()
						for {
							cur := peakParts.Load()
							if int64(m.Parts) <= cur || peakParts.CompareAndSwap(cur, int64(m.Parts)) {
								break
							}
						}
						for {
							cur := peakRuns.Load()
							if int64(m.RunsToMerge) <= cur || peakRuns.CompareAndSwap(cur, int64(m.RunsToMerge)) {
								break
							}
						}
					}
				}
			}()

			var nextChunk atomic.Int64
			var ackedRows atomic.Int64
			var midQueryChecked atomic.Bool
			var midQueryParityOK atomic.Bool
			var midQueryLatencyNS atomic.Int64

			cpuStart := cpuTime()
			start := time.Now()
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						idx := int(nextChunk.Add(1) - 1)
						if idx >= totalChunks {
							return
						}
						done, aerr := s.AppendRows(chunks[idx%len(chunks)], 0, Intake{})
						if aerr != nil {
							t.Errorf("AppendRows: %v", aerr)
							return
						}
						nowAcked := ackedRows.Add(done.Rows)
						if nowAcked >= totalRows/4 && midQueryChecked.CompareAndSwap(false, true) {
							qStart := time.Now()
							snap, rerr := s.ReadSnapshot(context.Background())
							qDur := time.Since(qStart)
							midQueryLatencyNS.Store(int64(qDur))
							if rerr == nil {
								var seen uint64
								for _, h := range snap.Parts() {
									seen += h.Rows
								}
								snap.Release()
								if int64(seen) >= nowAcked {
									midQueryParityOK.Store(true)
								}
							}
						}
					}
				}()
			}
			wg.Wait()
			ingestElapsed := time.Since(start)
			if err := s.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			durableElapsed := time.Since(start)
			tier0Flushed, _ := s.Written()
			tier0Snap := s.Table().Snapshot()
			tier0Parts := len(tier0Snap.Parts())
			tier0RunsMap := map[uint64]struct{}{}
			for _, h := range tier0Snap.Parts() {
				tier0RunsMap[h.Run] = struct{}{}
			}
			tier0Snap.Release()

			if err := s.Compact(); err != nil {
				t.Fatalf("Compact: %v", err)
			}
			totalElapsed := time.Since(start)
			totalCPU := cpuTime() - cpuStart
			close(stopMonitor)
			monWG.Wait()

			flushedBytes, mergedBytes := s.Written()
			finalSnap, err := s.ReadSnapshot(context.Background())
			if err != nil {
				t.Fatalf("final ReadSnapshot: %v", err)
			}
			var finalRows uint64
			var finalDiskBytes int64
			for _, h := range finalSnap.Parts() {
				finalRows += h.Rows
				finalDiskBytes += int64(h.MetaSize())
			}
			finalParts := len(finalSnap.Parts())
			finalSnap.Release()

			if finalRows != totalRows {
				t.Fatalf("post-compaction row parity failed: got %d, want %d", finalRows, totalRows)
			}
			if !midQueryParityOK.Load() {
				t.Fatalf("mid-ingest zero-lag visibility parity check failed")
			}

			var tier0TotalParts int64
			for _, w := range s.Writes() {
				if w.Tier == 0 {
					tier0TotalParts += w.Parts
				}
			}
			wa := float64(flushedBytes+mergedBytes) / float64(max(int64(1), flushedBytes))

			t.Logf(
				"%s | raw=%.1fMB rows=%d | ingest=%.2fs (%.0f ev/s) durable=%.2fs total_to_compacted=%.2fs cpu=%.2fs | "+
					"makeRoom_wait=%.3fs (%d waits) | tier0_parts_written=%d post_sync_parts=%d peak_parts=%d peak_runs=%d final_parts=%d | "+
					"tier0_bytes=%.1fMB (%.2f B/row) merge_written=%.1fMB total_written=%.1fMB WA=%.2fx final_disk=%.1fMB | "+
					"pool_peak=%.1fMB mid_read_snapshot=%v",
				sc.name, totalRawMB, finalRows,
				ingestElapsed.Seconds(), float64(totalRows)/ingestElapsed.Seconds(),
				durableElapsed.Seconds(), totalElapsed.Seconds(), totalCPU.Seconds(),
				time.Duration(obs.waitNS.Load()).Seconds(), obs.waits.Load(),
				tier0TotalParts, tier0Parts, peakParts.Load(), peakRuns.Load(), finalParts,
				float64(tier0Flushed)/1e6, float64(tier0Flushed)/float64(totalRows),
				float64(mergedBytes)/1e6, float64(flushedBytes+mergedBytes)/1e6, wa, float64(finalDiskBytes)/1e6,
				float64(budget.Peak())/1e6, time.Duration(midQueryLatencyNS.Load()),
			)
		})
	}
}
