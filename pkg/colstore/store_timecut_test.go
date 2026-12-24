package colstore

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestCompactSplitsSkewedSingleAndKeylessRunsEvenly(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("writes enough rows for multi-part range merges")
	}
	skipSyncs(t)
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(6))

	const totalRows = 6 * (mergedPartRows + mergedPartRows/8)
	const numRuns = 4

	for _, tc := range []struct {
		name    string
		sortKey []string
		single  bool
	}{
		{name: "skewed", sortKey: []string{"svc"}},
		{name: "single", sortKey: []string{"svc"}, single: true},
		{name: "compound", sortKey: []string{"svc", "env"}},
		{name: "nokey", sortKey: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := StoreOptions{
				SortKey:       tc.sortKey,
				TimeField:     "ts",
				Partition:     366 * 24 * time.Hour,
				FlushLevel:    part.LevelFastest,
				MergeFanIn:    1 << 10,
				FlushInterval: -1,
			}
			s, err := OpenStore(t.TempDir(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			rng := rand.New(rand.NewSource(204))
			baseTS := int64(1_730_000_000_000_000_000)
			var wantFrontendWindow int64
			winLo := baseTS + int64(totalRows/3)*1_000_000
			winHi := baseTS + int64(totalRows/2)*1_000_000

			var buf bytes.Buffer
			perRun := totalRows / numRuns
			for run := range numRuns {
				buf.Reset()
				for i := range perRun {
					seq := run*perRun + i
					ts := baseTS + int64(seq)*1_000_000 + int64(rng.Intn(10_000))
					svc := "frontend"
					if !tc.single {
						switch p := rng.Intn(100); {
						case p < 45:
							svc = "frontend"
						case p < 80:
							svc = "catalog"
						default:
							svc = fmt.Sprintf("svc-%02d", rng.Intn(15))
						}
					}
					if svc == "frontend" && ts >= winLo && ts <= winHi {
						wantFrontendWindow++
					}
					fmt.Fprintf(&buf, `{"ts":%d,"svc":%q,"env":"prod","n":%d}`+"\n", ts, svc, seq)
					if buf.Len() >= 2<<20 {
						if _, err := s.Append(buf.Bytes()); err != nil {
							t.Fatal(err)
						}
						buf.Reset()
					}
				}
				if buf.Len() > 0 {
					if _, err := s.Append(buf.Bytes()); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.Sync(); err != nil {
					t.Fatal(err)
				}
			}

			if err := s.Compact(); err != nil {
				t.Fatal(err)
			}

			wantSum := int64(totalRows-1) * int64(totalRows) / 2
			if gotRows, gotSum := rowsAndSumOf(t, s.Table()); gotRows != totalRows || gotSum != wantSum {
				t.Fatalf("got %d rows (sum %d), want %d (sum %d)", gotRows, gotSum, totalRows, wantSum)
			}

			snap := s.Table().Snapshot()
			defer snap.Release()
			hs := snap.Parts()
			if len(hs) < 4 {
				t.Fatalf("expected multiple compacted parts, got %d", len(hs))
			}
			minRows, maxRows := hs[0].Rows, hs[0].Rows
			for i, h := range hs {
				minRows = min(minRows, h.Rows)
				maxRows = max(maxRows, h.Rows)
				if i > 0 {
					_, prevLast := hs[i-1].KeyRange()
					curFirst, _ := h.KeyRange()
					d := bytes.Compare(prevLast, curFirst)
					if d > 0 || (d == 0 && partEdgeTime(t, hs[i-1].Part, true) >= partEdgeTime(t, h.Part, false)) {
						t.Fatalf("snapshot parts %d and %d are not in strict (key, time) order", i-1, i)
					}
				}
			}
			if maxRows > 4*minRows {
				t.Fatalf("part row counts differ by more than 4x: min=%d max=%d", minRows, maxRows)
			}

			if len(tc.sortKey) > 0 {
				checkRuns(t, snap, tc.sortKey)
				plan, ok := snap.PlanKeyRanges(KeyFilter{}, tc.sortKey[:1])
				if !ok || plan.Streams() != 1 {
					t.Fatalf("PlanKeyRanges ok=%v streams=%d, want 1 stream", ok, plan.Streams())
				}

				// A key+time query on the heavy key must prune whole time-disjoint
				// parts of that key and match exact row count.
				var matched atomic.Int64
				stats, err := snap.Scan(context.Background(), ScanOptions{
					Key:     KeyFilter{Paths: []string{"svc"}, Values: [][]byte{[]byte("frontend")}},
					MinTime: winLo,
					MaxTime: winHi,
				}, func(_ int, p *part.Part, b *part.Block) error {
					var svcs, times vec.Column
					svcID, ok := p.PathID("svc")
					if !ok {
						return nil
					}
					svcRef, ok := b.Column(svcID, vec.KindString)
					if !ok {
						return nil
					}
					timeRef, _ := b.Column(0, vec.KindInt)
					if err := b.Decode(svcRef, &svcs); err != nil {
						return err
					}
					if err := b.Decode(timeRef, &times); err != nil {
						return err
					}
					var n int64
					for r := 0; r < b.Rows; r++ {
						if svcs.IsValid(r) && string(svcs.Bytes(r)) == "frontend" {
							ts := times.Int(r)
							if ts >= winLo && ts <= winHi {
								n++
							}
						}
					}
					matched.Add(n)

					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if got := matched.Load(); got != wantFrontendWindow {
					t.Fatalf("key+time scan matched %d rows, want %d", got, wantFrontendWindow)
				}
				if stats.SkippedByTime == 0 {
					t.Fatalf("expected SkippedByTime > 0 across time-cut parts, got %+v", stats)
				}
			} else {
				checkTimeOrder(t, snap)
			}
		})
	}
}

func TestRangeMergeStealsInsideSingleKeyValue(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("writes enough rows for intra-key work stealing")
	}
	skipSyncs(t)
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))

	// Use enough rows for 2 initial ranges on 4 cores so 2 idle cores steal
	// inside the single sort-key value once the first ranges start.
	const totalRows = 3 * mergedPartRows
	s, err := OpenStore(t.TempDir(), StoreOptions{
		SortKey:       []string{"svc"},
		TimeField:     "ts",
		MergeFanIn:    1 << 10,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var buf bytes.Buffer
	for run := range 2 {
		buf.Reset()
		for i := run; i < totalRows; i += 2 {
			fmt.Fprintf(&buf, `{"ts":%d,"svc":"only","n":%d}`+"\n", 1_700_000_000_000_000_000+int64(i)*1000, i)
			if buf.Len() >= 1<<20 {
				if _, err := s.Append(buf.Bytes()); err != nil {
					t.Fatal(err)
				}
				buf.Reset()
			}
		}
		if buf.Len() > 0 {
			if _, err := s.Append(buf.Bytes()); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	wantSum := int64(totalRows-1) * int64(totalRows) / 2
	if gotRows, gotSum := rowsAndSumOf(t, s.Table()); gotRows != totalRows || gotSum != wantSum {
		t.Fatalf("got %d rows (sum %d), want %d (sum %d)", gotRows, gotSum, totalRows, wantSum)
	}
	snap := s.Table().Snapshot()
	defer snap.Release()
	checkRuns(t, snap, []string{"svc"})
	hs := snap.Parts()
	if len(hs) < 3 {
		t.Fatalf("expected idle cores to steal inside the single key, got %d parts", len(hs))
	}
	minRows, maxRows := hs[0].Rows, hs[0].Rows
	for _, h := range hs[1:] {
		minRows = min(minRows, h.Rows)
		maxRows = max(maxRows, h.Rows)
	}
	if maxRows > 4*minRows {
		t.Fatalf("stolen parts violate 4x uniformity: min=%d max=%d", minRows, maxRows)
	}
}

func TestPlanKeyRangesSeparatesOverlappingRunZeroParts(t *testing.T) {
	t.Parallel()
	writePart := func(ts0, ts1 int64) *part.Part {
		b := shred.NewBatch(shred.Options{})
		for _, ts := range []int64{ts0, ts1} {
			if err := b.AddJSON(fmt.Appendf(nil, `{"ts":%d,"svc":"api"}`, ts), ts); err != nil {
				t.Fatal(err)
			}
		}
		b.SortBy([]string{"svc"})
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Ordered: true, SortKey: []string{"svc"}})
		if err := w.WriteBatch(b); err != nil || w.Close() != nil {
			t.Fatal("write part failed")
		}
		p, err := part.Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}

		return p
	}
	p1 := writePart(100, 300)
	p2 := writePart(200, 400)
	tab := NewTable()
	defer tab.Close()
	if err := tab.Apply([]*Handle{NewHandle(p1, nil), NewHandle(p2, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tab.Snapshot()
	defer snap.Release()
	plan, ok := snap.PlanKeyRanges(KeyFilter{}, []string{"svc"})
	if !ok || plan.Streams() != 2 {
		t.Fatalf("PlanKeyRanges ok=%v streams=%d, want 2 streams for overlapping Run==0 parts", ok, plan.Streams())
	}
}
