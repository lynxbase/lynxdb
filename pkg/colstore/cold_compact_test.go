package colstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type testObjPartSource struct {
	store objstore.Store
	entry manifest.PartEntry
}

func (s *testObjPartSource) ID() part.PartID {
	return part.PartID{Key: s.entry.Key, ETag: s.entry.ETag, Size: int64(s.entry.Size)}
}

func (s *testObjPartSource) Size() int64 { return int64(s.entry.Size) }
func (s *testObjPartSource) IOPolicy() part.IOPolicy {
	p := part.LocalIOPolicy()
	p.SkipHeaderCheck = true
	return p
}
func (s *testObjPartSource) PrefetchRanges(context.Context, []part.ByteRange) {}
func (s *testObjPartSource) Close() error                                     { return nil }

func (s *testObjPartSource) PinRange(ctx context.Context, off, length int64) (part.SectionView, error) {
	buf := make([]byte, length)
	n, err := s.store.GetRange(ctx, s.entry.Key, objstore.ByteRange{Offset: off, Length: length}, buf, objstore.GetOptions{
		Class: objstore.ClassColumnar,
	})
	if err != nil {
		return part.SectionView{}, err
	}
	return part.SectionView{Data: buf[:n]}, nil
}

func (s *testObjPartSource) PinTail(ctx context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	total := int64(s.entry.Size)
	off := hint.HotTailOff
	if off < 0 || off >= total {
		off = max(0, total-(256<<10))
	}
	view, err := s.PinRange(ctx, off, total-off)
	if err != nil {
		return part.SectionView{}, 0, 0, err
	}
	return view, off, total, nil
}

type testColdObserver struct {
	mu            sync.Mutex
	flushes       int
	merges        int
	compactions   int
	partsSkipped  int
	coldBytesRead int64
}

func (o *testColdObserver) ObserveFlush(time.Duration) {
	o.mu.Lock()
	o.flushes++
	o.mu.Unlock()
}

func (o *testColdObserver) ObserveMerge(time.Duration, int64, int64) {
	o.mu.Lock()
	o.merges++
	o.mu.Unlock()
}

func (o *testColdObserver) ObserveColdCompaction(partsSkipped int, coldBytesRead int64) {
	o.mu.Lock()
	o.compactions++
	o.partsSkipped += partsSkipped
	o.coldBytesRead += coldBytesRead
	o.mu.Unlock()
}

// trackingObjStore wraps an objstore.Store and records per-key Get / GetRange
// calls and byte reads so tests assert 0 S3 GETs on untouched cold parts.
type trackingObjStore struct {
	objstore.Store

	mu          sync.Mutex
	getsByKey   map[string]int64
	bytesByKey  map[string]int64
	putsByKey   map[string]int64
	totalGets   int64
	totalBytesR int64
	totalPuts   int64
	totalBytesW int64
}

func newTrackingObjStore(inner objstore.Store) *trackingObjStore {
	return &trackingObjStore{
		Store:      inner,
		getsByKey:  make(map[string]int64),
		bytesByKey: make(map[string]int64),
		putsByKey:  make(map[string]int64),
	}
}

func (t *trackingObjStore) reset() {
	t.mu.Lock()
	clear(t.getsByKey)
	clear(t.bytesByKey)
	clear(t.putsByKey)
	t.totalGets = 0
	t.totalBytesR = 0
	t.totalPuts = 0
	t.totalBytesW = 0
	t.mu.Unlock()
}

func (t *trackingObjStore) GetRange(ctx context.Context, key string, rng objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	n, err := t.Store.GetRange(ctx, key, rng, dst, opts)
	if err == nil {
		t.mu.Lock()
		t.getsByKey[key]++
		t.bytesByKey[key] += int64(n)
		if strings.HasSuffix(key, ".part") {
			t.totalGets++
			t.totalBytesR += int64(n)
		}
		t.mu.Unlock()
	}
	return n, err
}

func (t *trackingObjStore) GetRangesCoalesced(ctx context.Context, key string, ranges []objstore.ByteRange, opts objstore.GetOptions, onRange func(idx int, data []byte) error) error {
	var total int64
	err := t.Store.GetRangesCoalesced(ctx, key, ranges, opts, func(idx int, data []byte) error {
		total += int64(len(data))
		return onRange(idx, data)
	})
	if err == nil {
		t.mu.Lock()
		t.getsByKey[key]++
		t.bytesByKey[key] += total
		if strings.HasSuffix(key, ".part") {
			t.totalGets++
			t.totalBytesR += total
		}
		t.mu.Unlock()
	}
	return err
}

func (t *trackingObjStore) Put(ctx context.Context, key string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	meta, err := t.Store.Put(ctx, key, body, opts)
	if err == nil {
		t.mu.Lock()
		t.putsByKey[key]++
		if strings.HasSuffix(key, ".part") {
			t.totalPuts++
			t.totalBytesW += meta.Size
		}
		t.mu.Unlock()
	}
	return meta, err
}

func (t *trackingObjStore) partGets(key string) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.getsByKey[key]
}

func (t *trackingObjStore) totals() (gets, bytesRead, puts, bytesWritten int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.totalGets, t.totalBytesR, t.totalPuts, t.totalBytesW
}

func makeMetaHandle(key, firstKey, lastKey string, minT, maxT int64, run uint64, tier int, rows, size uint64) *Handle {
	var kb *manifest.PartKeyBounds
	if firstKey != "" || lastKey != "" {
		kb = &manifest.PartKeyBounds{FirstKey: firstKey, LastKey: lastKey}
	}
	return NewLazyHandle(manifest.PartEntry{
		Key:       key,
		Location:  manifest.LocationS3,
		Run:       run,
		Tier:      tier,
		Rows:      rows,
		Size:      size,
		MinTime:   minT,
		MaxTime:   maxT,
		KeyBounds: kb,
	}, nil, nil)
}

func TestSelectOverlappingColdParts(t *testing.T) {
	t.Parallel()

	t.Run("time_ordered", func(t *testing.T) {
		t.Parallel()
		base := make([]*Handle, 32)
		for i := range base {
			lo := int64(i * 1000)
			hi := lo + 500
			base[i] = makeMetaHandle(fmt.Sprintf("p%02d", i), "", "", lo, hi, 1, 1, 100, 1024)
		}

		// Single part overlap (part 14: [14000, 14500]).
		got := selectOverlappingColdParts(base, []*Handle{makeMetaHandle("d", "", "", 14100, 14200, 2, 0, 10, 100)})
		if len(got) != 1 || got[0] != base[14] {
			t.Fatalf("single overlap = %d parts, want [p14]", len(got))
		}

		// Multi-part overlap (parts 10..12).
		got = selectOverlappingColdParts(base, []*Handle{makeMetaHandle("d", "", "", 10200, 12100, 2, 0, 10, 100)})
		if len(got) != 3 || got[0] != base[10] || got[2] != base[12] {
			t.Fatalf("multi overlap = %d parts, want [p10..p12]", len(got))
		}

		// Inter-part gap between p14 ([14000, 14500]) and p15 ([15000, 15500]).
		loIdx, hiIdx, _, _, _, _, _ := findOverlappingColdRange(base, []*Handle{makeMetaHandle("d", "", "", 14600, 14900, 2, 0, 10, 100)})
		if loIdx != 15 || hiIdx != 15 {
			t.Fatalf("gap range = [%d, %d), want [15, 15)", loIdx, hiIdx)
		}
		if got := selectOverlappingColdParts(base, []*Handle{makeMetaHandle("d", "", "", 14600, 14900, 2, 0, 10, 100)}); len(got) != 0 {
			t.Fatalf("gap overlap = %d, want 0", len(got))
		}

		// Before first.
		loIdx, hiIdx, _, _, _, _, _ = findOverlappingColdRange(base, []*Handle{makeMetaHandle("d", "", "", -500, -100, 2, 0, 10, 100)})
		if loIdx != 0 || hiIdx != 0 {
			t.Fatalf("before-first range = [%d, %d), want [0, 0)", loIdx, hiIdx)
		}

		// After last.
		loIdx, hiIdx, _, _, _, _, _ = findOverlappingColdRange(base, []*Handle{makeMetaHandle("d", "", "", 40000, 41000, 2, 0, 10, 100)})
		if loIdx != 32 || hiIdx != 32 {
			t.Fatalf("after-last range = [%d, %d), want [32, 32)", loIdx, hiIdx)
		}
	})

	t.Run("key_ordered_and_homogeneous_split", func(t *testing.T) {
		t.Parallel()
		// Heterogeneous boundary part p0 ("auth".."pay", maxT=5000 from "auth"),
		// followed by homogeneous p1 ("pay" [1000..1200]), p2 ("pay" [1300..1500]),
		// followed by heterogeneous p3 ("pay".."web", minT=10 from "web").
		base := []*Handle{
			makeMetaHandle("p0", "auth", "pay", 100, 5000, 1, 1, 100, 1024),
			makeMetaHandle("p1", "pay", "pay", 1000, 1200, 1, 1, 100, 1024),
			makeMetaHandle("p2", "pay", "pay", 1300, 1500, 1, 1, 100, 1024),
			makeMetaHandle("p3", "pay", "web", 10, 3000, 1, 1, 100, 1024),
		}

		// Delta on "pay" at t=1400 must skip p0 (tightened by p1.MinTime=1000) and p1,
		// and select ONLY p2 (p3.MinTime tightened by p2.MaxTime=1500 > 1400!).
		got := selectOverlappingColdParts(base, []*Handle{makeMetaHandle("d", "pay", "pay", 1400, 1450, 2, 0, 5, 100)})
		if len(got) != 1 || got[0] != base[2] {
			keys := make([]string, len(got))
			for i, h := range got {
				keys[i] = h.Entry.Key
			}
			t.Fatalf("homogeneous split overlap = %v, want [p2]", keys)
		}

		// Delta strictly in time gap between p1 ([1000..1200]) and p2 ([1300..1500]).
		loIdx, hiIdx, _, _, _, _, _ := findOverlappingColdRange(base, []*Handle{makeMetaHandle("d", "pay", "pay", 1220, 1280, 2, 0, 5, 100)})
		if loIdx != 2 || hiIdx != 2 {
			t.Fatalf("same-key time gap = [%d, %d), want [2, 2)", loIdx, hiIdx)
		}

		// Delta on "billing" strictly inside p0 ("auth".."pay").
		got = selectOverlappingColdParts(base, []*Handle{makeMetaHandle("d", "billing", "billing", 9000, 9100, 2, 0, 5, 100)})
		if len(got) != 1 || got[0] != base[0] {
			t.Fatalf("key inside p0 = %d parts, want [p0]", len(got))
		}
	})
}

type coldTestRow struct {
	id       int64
	ts       int64
	service  string
	severity string
}

func (r coldTestRow) jsonLine() []byte {
	return fmt.Appendf(nil, `{"_time":%q,"id":%d,"service":%q,"severity":%q,"msg":"row-%d-%s"}`+"\n",
		time.Unix(0, r.ts).UTC().Format(time.RFC3339Nano), r.id, r.service, r.severity, r.id, r.service)
}

func writeDisjointColdS3Run(
	t *testing.T,
	s *Store,
	partID int64,
	run uint64,
	tier int,
	partRows [][]coldTestRow,
	loc manifest.Location,
) []*Handle {
	t.Helper()
	files := make([]*PartFile, 0, len(partRows))
	for _, rows := range partRows {
		if len(rows) == 0 {
			continue
		}
		var ndjson []byte
		for _, r := range rows {
			ndjson = append(ndjson, r.jsonLine()...)
		}
		b := shred.NewBatch(shred.Options{TimeField: "_time"})
		b.AddNDJSON(ndjson, 0, shred.Intake{}, nil)
		b.SortBy(s.opts.SortKey)

		pf, err := s.dir.CreateAt(loc)
		if err != nil {
			t.Fatalf("CreateAt: %v", err)
		}
		pf.Meta = PartMeta{Run: run, Tier: tier, Partition: partID}
		pw := part.NewWriter(pf, s.opts.Part)
		for from := 0; from < b.Rows; from += s.opts.BlockRows {
			to := min(b.Rows, from+s.opts.BlockRows)
			blk := shred.NewBatch(shred.Options{TimeField: "_time"})
			b.CopyRows(blk, from, to)
			if err := pw.WriteBatch(blk); err != nil {
				t.Fatalf("WriteBatch: %v", err)
			}
		}
		if err := pw.Close(); err != nil {
			t.Fatalf("pw.Close: %v", err)
		}
		files = append(files, pf)
	}
	handles, err := s.dir.Commit(files, nil)
	if err != nil {
		t.Fatalf("dir.Commit cold base run: %v", err)
	}
	return handles
}

func scanAllTestRows(t *testing.T, ctx context.Context, s *Store) []coldTestRow {
	t.Helper()
	snap := s.Table().Snapshot()
	defer snap.Release()
	var mu sync.Mutex
	var out []coldTestRow
	_, err := snap.Scan(ctx, ScanOptions{}, func(_ int, p *part.Part, b *part.Block) error {
		var tsCol, idCol, svcCol, sevCol vec.Column
		tsRef, ok := b.Column(0, vec.KindInt)
		if !ok {
			return fmt.Errorf("missing time column")
		}
		if err := b.Decode(tsRef, &tsCol); err != nil {
			return err
		}
		idRef, err := column(p, b, "id", vec.KindInt, &idCol)
		if err != nil {
			return err
		}
		svcRef, err := column(p, b, "service", vec.KindString, &svcCol)
		if err != nil {
			return err
		}
		sevRef, err := column(p, b, "severity", vec.KindString, &sevCol)
		if err != nil {
			return err
		}
		local := make([]coldTestRow, 0, b.Rows)
		for row := range b.Rows {
			var r coldTestRow
			r.ts = tsCol.Int(row)
			if idRef != nil {
				r.id = idCol.Int(row)
			}
			if svcRef != nil {
				r.service = string(svcCol.Bytes(row))
			}
			if sevRef != nil {
				r.severity = string(sevCol.Bytes(row))
			}
			local = append(local, r)
		}
		mu.Lock()
		out = append(out, local...)
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	slices.SortFunc(out, func(a, b coldTestRow) int {
		if a.id != b.id {
			if a.id < b.id {
				return -1
			}
			return 1
		}
		if a.ts != b.ts {
			if a.ts < b.ts {
				return -1
			}
			return 1
		}
		return strings.Compare(a.service, b.service)
	})
	return out
}

func verifyBaseRunDisjoint(t *testing.T, s *Store, partition int64, wantRun uint64, hasSortKey bool) []*Handle {
	t.Helper()
	snap := s.Table().Snapshot()
	defer snap.Release()
	var parts []*Handle
	for _, h := range snap.Parts() {
		if h.Partition != partition {
			continue
		}
		if wantRun != 0 && h.Run != wantRun {
			t.Fatalf("expected all parts in partition %d to belong to run %d, found run %d (tier=%d, key=%s)",
				partition, wantRun, h.Run, h.Tier, h.Entry.Key)
		}
		parts = append(parts, h)
	}
	if len(parts) == 0 {
		t.Fatalf("no parts found in partition %d", partition)
	}
	slices.SortFunc(parts, comparePartBounds)
	for i := 0; i < len(parts)-1; i++ {
		a, b := parts[i], parts[i+1]
		if !hasSortKey {
			_, aMax := a.MetaTimeBounds()
			bMin, _ := b.MetaTimeBounds()
			if aMax > bMin {
				t.Fatalf("overlapping time-ordered parts %d and %d: [%d] maxT=%d > [%d] minT=%d",
					i, i+1, i, aMax, i+1, bMin)
			}
			continue
		}
		_, aLast := a.MetaKeyBounds()
		bFirst, bLast := b.MetaKeyBounds()
		if aLast > bFirst {
			t.Fatalf("overlapping key-ordered parts %d and %d: lastKey=%q > next firstKey=%q", i, i+1, aLast, bFirst)
		}
		if aLast == bFirst {
			// Homogeneous split on same key: verify timestamps are ordered.
			aFirst, _ := a.MetaKeyBounds()
			if aFirst == aLast && bFirst == bLast {
				_, aMax := a.MetaTimeBounds()
				bMin, _ := b.MetaTimeBounds()
				if aMax > bMin {
					t.Fatalf("overlapping same-key parts %d and %d: maxT=%d > minT=%d", i, i+1, aMax, bMin)
				}
			}
		}
	}
	return parts
}

func openColdTestStore(
	t *testing.T,
	mode StorageMode,
	dir string,
	store objstore.Store,
	sortKey []string,
	optsMut func(*StoreOptions),
) (*Store, *testColdObserver) {
	t.Helper()
	obs := &testColdObserver{}
	s3m := manifest.NewS3Store(manifest.S3Options{
		Store:  store,
		Prefix: "indexes/coldtest",
	})
	opts := StoreOptions{
		Mode:          mode,
		StoreID:       "coldtest",
		TimeField:     "_time",
		SortKey:       sortKey,
		Partition:     24 * time.Hour,
		BlockRows:     128,
		FlushInterval: -1,
		MergeFanIn:    16,
		WriteObserver: obs,
		ObjStore:      store,
		ObjPrefix:     "indexes/coldtest",
		S3Manifest:    s3m,
		OpenRemoteSource: func(entry manifest.PartEntry) part.PartSource {
			return &testObjPartSource{store: store, entry: entry}
		},
	}
	if optsMut != nil {
		optsMut(&opts)
	}
	s, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	return s, obs
}

func TestColdCompactProperty32Parts(t *testing.T) {
	t.Parallel()

	day := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	partID := partitionID(day.UnixNano(), 24*time.Hour)

	shapes := []struct {
		name    string
		sortKey []string
	}{
		{name: "time_ordered", sortKey: nil},
		{name: "single_sort_key", sortKey: []string{"service"}},
		{name: "multi_sort_key", sortKey: []string{"service", "severity"}},
	}

	scenarios := []string{
		"single_part_overlap",
		"multi_part_overlap",
		"before_first",
		"after_last",
		"inter_part_gap",
	}

	for _, shape := range shapes {
		for _, scenario := range scenarios {
			t.Run(shape.name+"/"+scenario, func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				rng := rand.New(rand.NewPCG(42, uint64(len(shape.name)*31+len(scenario))))

				mem := objstore.NewMemStore()
				tracker := newTrackingObjStore(mem)
				s, obs := openColdTestStore(t, StorageModeHybrid, t.TempDir(), tracker, shape.sortKey, nil)
				defer s.Close()

				// Build 32 strictly disjoint cold parts with explicit inter-part gaps.
				var expected []coldTestRow
				partRows := make([][]coldTestRow, 32)
				var nextID int64 = 1
				for p := range 32 {
					rows := make([]coldTestRow, 40)
					for j := range rows {
						var ts int64
						var svc, sev string
						if len(shape.sortKey) == 0 {
							// 32 disjoint time windows with 10-minute gaps between adjacent parts.
							baseSec := int64(p*2400 + 600)
							ts = day.Add(time.Duration(baseSec+int64(j*10)) * time.Second).UnixNano()
							svc = fmt.Sprintf("svc-%02d", rng.IntN(8))
							sev = "INFO"
						} else {
							// Even-numbered service keys (svc-00, svc-02, ..., svc-62) leave odd keys as inter-part gaps.
							svc = fmt.Sprintf("svc-%02d", p*2+2)
							if len(shape.sortKey) > 1 {
								sev = fmt.Sprintf("sev-%02d", j%4)
							} else {
								sev = "INFO"
							}
							ts = day.Add(time.Duration(1000+j*60+rng.IntN(30)) * time.Second).UnixNano()
						}
						r := coldTestRow{id: nextID, ts: ts, service: svc, severity: sev}
						nextID++
						rows[j] = r
						expected = append(expected, r)
					}
					partRows[p] = rows
				}

				baseHandles := writeDisjointColdS3Run(t, s, partID, 1, 1, partRows, manifest.LocationS3)
				if len(baseHandles) != 32 {
					t.Fatalf("baseHandles = %d, want 32", len(baseHandles))
				}

				// Construct late-event batch according to scenario.
				var late []coldTestRow
				var wantTouched []int
				switch scenario {
				case "single_part_overlap":
					target := 14
					wantTouched = []int{target}
					for j := range 25 {
						var r coldTestRow
						if len(shape.sortKey) == 0 {
							r = coldTestRow{
								id:       nextID,
								ts:       day.Add(time.Duration(target*2400+605+j*5) * time.Second).UnixNano(),
								service:  "late",
								severity: "WARN",
							}
						} else {
							r = coldTestRow{
								id:       nextID,
								ts:       day.Add(time.Duration(1500+j*10) * time.Second).UnixNano(),
								service:  fmt.Sprintf("svc-%02d", target*2+2),
								severity: "sev-01",
							}
						}
						nextID++
						late = append(late, r)
					}
				case "multi_part_overlap":
					wantTouched = []int{8, 9, 10}
					for _, p := range []int{8, 10} {
						for j := range 15 {
							var r coldTestRow
							if len(shape.sortKey) == 0 {
								r = coldTestRow{
									id:       nextID,
									ts:       day.Add(time.Duration(p*2400+620+j*5) * time.Second).UnixNano(),
									service:  "late",
									severity: "WARN",
								}
							} else {
								r = coldTestRow{
									id:       nextID,
									ts:       day.Add(time.Duration(1600+j*10) * time.Second).UnixNano(),
									service:  fmt.Sprintf("svc-%02d", p*2+2),
									severity: "sev-02",
								}
							}
							nextID++
							late = append(late, r)
						}
					}
				case "before_first":
					wantTouched = []int{0}
					for j := range 15 {
						var r coldTestRow
						if len(shape.sortKey) == 0 {
							r = coldTestRow{
								id:       nextID,
								ts:       day.Add(time.Duration(10+j*5) * time.Second).UnixNano(),
								service:  "early",
								severity: "INFO",
							}
						} else {
							r = coldTestRow{
								id:       nextID,
								ts:       day.Add(time.Duration(100+j*10) * time.Second).UnixNano(),
								service:  "svc-00",
								severity: "sev-00",
							}
						}
						nextID++
						late = append(late, r)
					}
				case "after_last":
					wantTouched = []int{31}
					for j := range 15 {
						var r coldTestRow
						if len(shape.sortKey) == 0 {
							r = coldTestRow{
								id:       nextID,
								ts:       day.Add(time.Duration(32*2400+100+j*5) * time.Second).UnixNano(),
								service:  "late-tail",
								severity: "INFO",
							}
						} else {
							r = coldTestRow{
								id:       nextID,
								ts:       day.Add(time.Duration(100+j*10) * time.Second).UnixNano(),
								service:  "svc-99",
								severity: "sev-03",
							}
						}
						nextID++
						late = append(late, r)
					}
				case "inter_part_gap":
					// Gap between part 14 and part 15 -> nearest neighbor is either 14 or 15 (1 part only!).
					wantTouched = []int{14, 15}
					for j := range 15 {
						var r coldTestRow
						if len(shape.sortKey) == 0 {
							r = coldTestRow{
								id:       nextID,
								ts:       day.Add(time.Duration(14*2400+1500+j*5) * time.Second).UnixNano(),
								service:  "gap",
								severity: "INFO",
							}
						} else {
							r = coldTestRow{
								id:       nextID,
								ts:       day.Add(time.Duration(100+j*10) * time.Second).UnixNano(),
								service:  fmt.Sprintf("svc-%02d", 14*2+3), // svc-31 strictly between svc-30 (p14) and svc-32 (p15)
								severity: "sev-01",
							}
						}
						nextID++
						late = append(late, r)
					}
				}

				expected = append(expected, late...)
				var lateBuf []byte
				for _, r := range late {
					lateBuf = append(lateBuf, r.jsonLine()...)
				}
				if _, err := s.Append(lateBuf); err != nil {
					t.Fatalf("Append late: %v", err)
				}
				if err := s.Sync(); err != nil {
					t.Fatalf("Sync late: %v", err)
				}

				// Reset S3 counters right before range-scoped compaction.
				tracker.reset()

				if err := s.Compact(); err != nil {
					t.Fatalf("Compact: %v", err)
				}

				// 1. Assert untouched cold parts recorded 0 S3 GET/GetRange calls!
				allowed := make(map[int]bool, len(wantTouched))
				for _, idx := range wantTouched {
					allowed[idx] = true
				}
				touchedCount := 0
				for idx, h := range baseHandles {
					gets := tracker.partGets(h.Entry.Key)
					if gets > 0 {
						touchedCount++
						if !allowed[idx] {
							t.Fatalf("untouched cold part %d (%s) recorded %d S3 GETs, want 0", idx, h.Entry.Key, gets)
						}
					}
				}
				if scenario == "inter_part_gap" && touchedCount != 1 {
					t.Fatalf("inter_part_gap touched %d cold parts, want exactly 1 nearest neighbor", touchedCount)
				}
				if scenario != "inter_part_gap" && touchedCount != len(wantTouched) {
					t.Fatalf("touched %d cold parts, want %d", touchedCount, len(wantTouched))
				}

				// 2. Verify ColdCompactionStats and ColdCompactionObserver.
				st := s.ColdCompactionStats()
				wantSkipped := int64(32 - touchedCount)
				if st.Compactions != 1 || st.PartsSkipped != wantSkipped || st.ColdBytesRead <= 0 {
					t.Fatalf("ColdCompactionStats = %+v, want Compactions=1 PartsSkipped=%d ColdBytesRead>0", st, wantSkipped)
				}
				obs.mu.Lock()
				obsComp, obsSkip, obsBytes := obs.compactions, obs.partsSkipped, obs.coldBytesRead
				obs.mu.Unlock()
				if obsComp != 1 || int64(obsSkip) != wantSkipped || obsBytes != st.ColdBytesRead {
					t.Fatalf("observer = (%d, %d, %d), want (1, %d, %d)", obsComp, obsSkip, obsBytes, wantSkipped, st.ColdBytesRead)
				}

				// 3. Verify baseRun parts remain strictly disjoint, sorted, and retain Run=1.
				verifyBaseRunDisjoint(t, s, partID, 1, len(shape.sortKey) > 0)

				// 4. Verify exact row-for-row equivalence against uncompacted reference.
				slices.SortFunc(expected, func(a, b coldTestRow) int {
					if a.id != b.id {
						if a.id < b.id {
							return -1
						}
						return 1
					}
					if a.ts != b.ts {
						if a.ts < b.ts {
							return -1
						}
						return 1
					}
					return strings.Compare(a.service, b.service)
				})
				gotRows := scanAllTestRows(t, ctx, s)
				if !slices.Equal(gotRows, expected) {
					t.Fatalf("row mismatch: got %d rows, want %d rows", len(gotRows), len(expected))
				}
			})
		}
	}
}

func TestColdCompactDeltaConsolidationAndTriggers(t *testing.T) {
	// Uses package-level timeNow; do not run t.Parallel().
	origNow := timeNow
	var fakeNow atomic.Int64
	day := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	// Start 48 hours after day so day is a closed partition.
	fakeNow.Store(day.Add(48 * time.Hour).UnixNano())
	timeNow = func() time.Time { return time.Unix(0, fakeNow.Load()) }
	t.Cleanup(func() { timeNow = origNow })

	partID := partitionID(day.UnixNano(), 24*time.Hour)

	buildCold := func(t *testing.T, optsMut func(*StoreOptions)) (*Store, *trackingObjStore, []*Handle) {
		t.Helper()
		mem := objstore.NewMemStore()
		tracker := newTrackingObjStore(mem)
		s, _ := openColdTestStore(t, StorageModeHybrid, t.TempDir(), tracker, []string{"service"}, optsMut)
		t.Cleanup(func() { s.Close() })

		partRows := make([][]coldTestRow, 16)
		var id int64 = 1
		for p := range 16 {
			rows := make([]coldTestRow, 100)
			for j := range rows {
				rows[j] = coldTestRow{
					id:       id,
					ts:       day.Add(time.Duration(1000+j*10) * time.Second).UnixNano(),
					service:  fmt.Sprintf("svc-%02d", p),
					severity: "INFO",
				}
				id++
			}
			partRows[p] = rows
		}
		baseHandles := writeDisjointColdS3Run(t, s, partID, 1, 1, partRows, manifest.LocationS3)
		return s, tracker, baseHandles
	}

	t.Run("delta_consolidation_before_cold_recompact", func(t *testing.T) {
		s, tracker, _ := buildCold(t, func(o *StoreOptions) {
			o.ColdRecompactRatio = 0.125
			o.ColdRecompactMaxDeltas = 8
			o.ColdRecompactAfter = 24 * time.Hour
		})
		tracker.reset()

		// Flush 10 small late batches (10 rows total = 0.6% of 1600 cold rows) into svc-05.
		for i := range 10 {
			r := coldTestRow{
				id:       int64(10000 + i),
				ts:       day.Add(time.Duration(2000+i) * time.Second).UnixNano(),
				service:  "svc-05",
				severity: "WARN",
			}
			if _, err := s.Append(r.jsonLine()); err != nil {
				t.Fatal(err)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
		}

		// Advance clock past closedQuiet (10s) -> 10 Tier-0 deltas must consolidate
		// locally into 1 Tier-1 delta with 0 S3 GETs and 0 S3 PUTs!
		fakeNow.Add(int64(closedQuiet + time.Second))
		s.kick()
		if err := s.Settle(); err != nil {
			t.Fatalf("Settle after delta consolidation: %v", err)
		}

		gets, bytesR, puts, bytesW := tracker.totals()
		if gets != 0 || bytesR != 0 || puts != 0 || bytesW != 0 {
			t.Fatalf("delta consolidation touched S3: gets=%d bytesR=%d puts=%d bytesW=%d, want all 0", gets, bytesR, puts, bytesW)
		}
		if s.ColdCompactionStats().Compactions != 0 {
			t.Fatalf("unexpected cold compaction during delta consolidation: %+v", s.ColdCompactionStats())
		}

		// Verify table now has 1 cold base run (16 parts) + 1 consolidated local Tier-1 delta run.
		snap := s.Table().Snapshot()
		runs := map[uint64]int{}
		for _, h := range snap.Parts() {
			runs[h.Run]++
		}
		snap.Release()
		if len(runs) != 2 {
			t.Fatalf("expected 2 runs (baseCold + 1 consolidated Tier-1 delta), got %d: %v", len(runs), runs)
		}

		// Now advance clock past cold_recompact_after (24h) -> triggers range-scoped cold re-compaction!
		fakeNow.Add(int64(24*time.Hour + time.Second))
		s.kick()
		if err := s.Settle(); err != nil {
			t.Fatalf("Settle after cold_recompact_after: %v", err)
		}
		st := s.ColdCompactionStats()
		if st.Compactions != 1 || st.PartsSkipped != 15 {
			t.Fatalf("after quiet trigger ColdCompactionStats = %+v, want Compactions=1 PartsSkipped=15", st)
		}
		verifyBaseRunDisjoint(t, s, partID, 1, true)
	})

	t.Run("ratio_trigger", func(t *testing.T) {
		s, tracker, _ := buildCold(t, func(o *StoreOptions) {
			o.ColdRecompactRatio = 0.05 // 5% of 1600 = 80 rows
			o.ColdRecompactMaxDeltas = 8
			o.ColdRecompactAfter = -1 // disable quiet-time trigger
		})
		tracker.reset()

		// Inject 100 rows (> 80) targeting svc-07 in 1 flush.
		var buf []byte
		for i := range 100 {
			r := coldTestRow{
				id:       int64(20000 + i),
				ts:       day.Add(time.Duration(3000+i) * time.Second).UnixNano(),
				service:  "svc-07",
				severity: "ERROR",
			}
			buf = append(buf, r.jsonLine()...)
		}
		if _, err := s.Append(buf); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		fakeNow.Add(int64(closedQuiet + time.Second))
		s.kick()
		if err := s.Settle(); err != nil {
			t.Fatalf("Settle ratio trigger: %v", err)
		}
		st := s.ColdCompactionStats()
		if st.Compactions != 1 || st.PartsSkipped != 15 {
			t.Fatalf("ratio trigger stats = %+v, want Compactions=1 PartsSkipped=15", st)
		}
		verifyBaseRunDisjoint(t, s, partID, 1, true)
	})

	t.Run("max_deltas_trigger", func(t *testing.T) {
		s, tracker, _ := buildCold(t, func(o *StoreOptions) {
			o.ColdRecompactRatio = 0.5 // high ratio so ratio never fires
			o.ColdRecompactMaxDeltas = 2
			o.ColdRecompactAfter = -1 // disable quiet-time trigger
		})
		tracker.reset()

		// Create 3 separate waves of Tier-1 deltas (each wave settles after closedQuiet).
		for wave := range 3 {
			r := coldTestRow{
				id:       int64(30000 + wave),
				ts:       day.Add(time.Duration(4000+wave) * time.Second).UnixNano(),
				service:  "svc-03",
				severity: "INFO",
			}
			if _, err := s.Append(r.jsonLine()); err != nil {
				t.Fatal(err)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			fakeNow.Add(int64(closedQuiet + time.Second))
			s.kick()
			if err := s.Settle(); err != nil {
				t.Fatalf("Settle wave %d: %v", wave, err)
			}
			if wave < 2 && s.ColdCompactionStats().Compactions != 0 {
				t.Fatalf("wave %d triggered cold compaction prematurely", wave)
			}
		}
		st := s.ColdCompactionStats()
		if st.Compactions != 1 || st.PartsSkipped != 15 {
			t.Fatalf("max_deltas trigger stats = %+v, want Compactions=1 PartsSkipped=15", st)
		}
		verifyBaseRunDisjoint(t, s, partID, 1, true)
	})
}

func TestColdCompactFallbackOver75Percent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	day := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	partID := partitionID(day.UnixNano(), 24*time.Hour)

	mem := objstore.NewMemStore()
	tracker := newTrackingObjStore(mem)
	s, _ := openColdTestStore(t, StorageModeHybrid, t.TempDir(), tracker, []string{"service"}, nil)
	defer s.Close()

	var expected []coldTestRow
	partRows := make([][]coldTestRow, 16)
	var id int64 = 1
	for p := range 16 {
		rows := make([]coldTestRow, 40)
		for j := range rows {
			r := coldTestRow{
				id:       id,
				ts:       day.Add(time.Duration(1000+j*10) * time.Second).UnixNano(),
				service:  fmt.Sprintf("svc-%02d", p),
				severity: "INFO",
			}
			id++
			rows[j] = r
			expected = append(expected, r)
		}
		partRows[p] = rows
	}
	writeDisjointColdS3Run(t, s, partID, 1, 1, partRows, manifest.LocationS3)

	// Late batch spanning svc-00 through svc-15 (16/16 = 100% > 75%!) -> must fall back to full mergeRuns.
	var lateBuf []byte
	for _, svc := range []string{"svc-00", "svc-15"} {
		r := coldTestRow{id: id, ts: day.Add(2000 * time.Second).UnixNano(), service: svc, severity: "WARN"}
		id++
		expected = append(expected, r)
		lateBuf = append(lateBuf, r.jsonLine()...)
	}
	if _, err := s.Append(lateBuf); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		t.Fatalf("Compact fallback: %v", err)
	}

	if s.ColdCompactionStats().Compactions != 0 {
		t.Fatalf("expected full-run fallback (0 range-scoped compactions), got %+v", s.ColdCompactionStats())
	}
	// Standard full-run mergeRuns assigns a new Run ID (> 1) and Tier = 2.
	snap := s.Table().Snapshot()
	for _, h := range snap.Parts() {
		if h.Run == 1 || h.Tier != 2 {
			t.Fatalf("expected fallback full merge to advance run/tier, got run=%d tier=%d", h.Run, h.Tier)
		}
	}
	snap.Release()

	gotRows := scanAllTestRows(t, ctx, s)
	if !slices.Equal(gotRows, expected) {
		t.Fatalf("row mismatch after >75%% fallback: got %d, want %d", len(gotRows), len(expected))
	}
}

func TestColdCompactFaultInjection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	day := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	partID := partitionID(day.UnixNano(), 24*time.Hour)

	for _, faultKind := range []string{"s3_part_upload", "s3_manifest_cas"} {
		t.Run(faultKind, func(t *testing.T) {
			t.Parallel()
			mem := objstore.NewMemStore()
			fault := objstore.NewFaultStore(mem)
			s, _ := openColdTestStore(t, StorageModeHybrid, t.TempDir(), fault, []string{"service"}, nil)
			defer s.Close()

			var expected []coldTestRow
			partRows := make([][]coldTestRow, 16)
			var id int64 = 1
			for p := range 16 {
				rows := make([]coldTestRow, 30)
				for j := range rows {
					r := coldTestRow{
						id:       id,
						ts:       day.Add(time.Duration(1000+j*10) * time.Second).UnixNano(),
						service:  fmt.Sprintf("svc-%02d", p),
						severity: "INFO",
					}
					id++
					rows[j] = r
					expected = append(expected, r)
				}
				partRows[p] = rows
			}
			writeDisjointColdS3Run(t, s, partID, 1, 1, partRows, manifest.LocationS3)

			var lateBuf []byte
			for j := range 20 {
				r := coldTestRow{
					id:       id,
					ts:       day.Add(time.Duration(2000+j) * time.Second).UnixNano(),
					service:  "svc-06",
					severity: "ERROR",
				}
				id++
				expected = append(expected, r)
				lateBuf = append(lateBuf, r.jsonLine()...)
			}
			if _, err := s.Append(lateBuf); err != nil {
				t.Fatal(err)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}

			// Inject failure during range-scoped compaction.
			injected := fmt.Errorf("%w: injected %s failure", objstore.ErrUnavailable, faultKind)
			fault.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
				if faultKind == "s3_part_upload" && op == objstore.OpPut && strings.HasSuffix(key, ".part") {
					return objstore.FaultAction{Err: injected}
				}
				if faultKind == "s3_manifest_cas" && op == objstore.OpPut && strings.HasSuffix(key, ".manifest") {
					return objstore.FaultAction{Err: injected}
				}
				return objstore.FaultAction{}
			})

			if err := s.Compact(); err == nil {
				t.Fatalf("expected Compact to fail under %s fault", faultKind)
			}

			// Cold partition must remain completely intact with exact row parity!
			fault.SetHook(nil)
			gotBeforeRetry := scanAllTestRows(t, ctx, s)
			if !slices.Equal(gotBeforeRetry, expected) {
				t.Fatalf("rows damaged after failed compaction: got %d, want %d", len(gotBeforeRetry), len(expected))
			}

			// Clear transient error and retry -> must converge cleanly!
			s.ResumeMerges()
			if err := s.Compact(); err != nil {
				t.Fatalf("Compact retry after recovery: %v", err)
			}
			if s.ColdCompactionStats().Compactions != 1 || s.ColdCompactionStats().PartsSkipped != 15 {
				t.Fatalf("after retry ColdCompactionStats = %+v, want Compactions=1 PartsSkipped=15", s.ColdCompactionStats())
			}
			verifyBaseRunDisjoint(t, s, partID, 1, true)
			gotAfterRetry := scanAllTestRows(t, ctx, s)
			if !slices.Equal(gotAfterRetry, expected) {
				t.Fatalf("row mismatch after retry: got %d, want %d", len(gotAfterRetry), len(expected))
			}
		})
	}
}

func TestColdCompactBoundaryGapPromotion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	day := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	partID := partitionID(day.UnixNano(), 24*time.Hour)

	mem := objstore.NewMemStore()
	tracker := newTrackingObjStore(mem)
	s, _ := openColdTestStore(t, StorageModeS3Primary, t.TempDir(), tracker, []string{"service"}, nil)
	defer s.Close()

	// Build 8 cold S3 base parts with svc-00..svc-03 and svc-06..svc-09 (leaving gap for svc-04).
	// Each base part holds 20,000 rows (160,000 total > mergedPartRows) so Run 1 is the base run.
	baseServices := []string{"svc-00", "svc-01", "svc-02", "svc-03", "svc-06", "svc-07", "svc-08", "svc-09"}
	const basePerPart = 20000
	partRows := make([][]coldTestRow, len(baseServices))
	var id int64 = 1
	for i, svc := range baseServices {
		rows := make([]coldTestRow, basePerPart)
		for j := range rows {
			rows[j] = coldTestRow{
				id:       id,
				ts:       day.Add(time.Duration(1000+j%3600) * time.Second).UnixNano(),
				service:  svc,
				severity: "INFO",
			}
			id++
		}
		partRows[i] = rows
	}
	writeDisjointColdS3Run(t, s, partID, 1, 1, partRows, manifest.LocationS3)

	// Write a Tier-1 S3 delta part strictly in the gap ("svc-04") with >= mergedPartRows (131072) rows
	// by writing one compact homogeneous part directly so promotion takes the zero-I/O in-place path.
	deltaRows := make([]coldTestRow, mergedPartRows)
	for j := range deltaRows {
		deltaRows[j] = coldTestRow{
			id:       id,
			ts:       day.Add(time.Duration(1000+j%3600) * time.Second).UnixNano(),
			service:  "svc-04",
			severity: "INFO",
		}
		id++
	}
	writeDisjointColdS3Run(t, s, partID, 2, 1, [][]coldTestRow{deltaRows}, manifest.LocationS3)

	tracker.reset()
	if err := s.Compact(); err != nil {
		t.Fatalf("Compact boundary promotion: %v", err)
	}

	// Zero-I/O promotion must incur 0 S3 .part GETs and 0 S3 .part PUTs!
	gets, bytesR, puts, bytesW := tracker.totals()
	if gets != 0 || bytesR != 0 || puts != 0 || bytesW != 0 {
		t.Fatalf("zero-I/O gap promotion did part I/O: gets=%d bytesR=%d puts=%d bytesW=%d", gets, bytesR, puts, bytesW)
	}
	st := s.ColdCompactionStats()
	if st.Compactions != 1 || st.PartsSkipped != 8 || st.ColdBytesRead != 0 {
		t.Fatalf("ColdCompactionStats = %+v, want Compactions=1 PartsSkipped=8 ColdBytesRead=0", st)
	}
	parts := verifyBaseRunDisjoint(t, s, partID, 1, true)
	if len(parts) != 9 {
		t.Fatalf("parts after promotion = %d, want 9", len(parts))
	}

	// Confirm total row count matches 8*20 + mergedPartRows.
	var total atomic.Int64
	snap := s.Table().Snapshot()
	defer snap.Release()
	if _, err := snap.Scan(ctx, ScanOptions{}, func(_ int, _ *part.Part, b *part.Block) error {
		total.Add(int64(b.Rows))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wantTotal := int64(len(baseServices)*basePerPart + mergedPartRows)
	if total.Load() != wantTotal {
		t.Fatalf("total rows = %d, want %d", total.Load(), wantTotal)
	}
}

func TestColdCompactConcurrentQueriesAndDrop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	day := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	partID := partitionID(day.UnixNano(), 24*time.Hour)

	mem := objstore.NewMemStore()
	s, _ := openColdTestStore(t, StorageModeHybrid, t.TempDir(), mem, []string{"service"}, nil)
	defer s.Close()

	partRows := make([][]coldTestRow, 16)
	var id int64 = 1
	for p := range 16 {
		rows := make([]coldTestRow, 50)
		for j := range rows {
			rows[j] = coldTestRow{
				id:       id,
				ts:       day.Add(time.Duration(1000+j*10) * time.Second).UnixNano(),
				service:  fmt.Sprintf("svc-%02d", p),
				severity: "INFO",
			}
			id++
		}
		partRows[p] = rows
	}
	writeDisjointColdS3Run(t, s, partID, 1, 1, partRows, manifest.LocationS3)

	var lateBuf []byte
	for j := range 50 {
		r := coldTestRow{id: id, ts: day.Add(time.Duration(2000+j) * time.Second).UnixNano(), service: "svc-09", severity: "WARN"}
		id++
		lateBuf = append(lateBuf, r.jsonLine()...)
	}
	if _, err := s.Append(lateBuf); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	var readerErr atomic.Pointer[error]
	for range 4 {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				snap := s.Table().Snapshot()
				var rows atomic.Int64
				_, err := snap.Scan(ctx, ScanOptions{}, func(_ int, _ *part.Part, b *part.Block) error {
					rows.Add(int64(b.Rows))
					return nil
				})
				snap.Release()
				if err != nil {
					readerErr.CompareAndSwap(nil, &err)
					return
				}
				if got := rows.Load(); got != 850 {
					e := fmt.Errorf("concurrent scan saw %d rows, want 850", got)
					readerErr.CompareAndSwap(nil, &e)
					return
				}
			}
		}()
	}

	if err := s.Compact(); err != nil {
		close(stopReaders)
		readerWG.Wait()
		t.Fatalf("Compact during concurrent queries: %v", err)
	}
	close(stopReaders)
	readerWG.Wait()
	if errPtr := readerErr.Load(); errPtr != nil {
		t.Fatalf("concurrent reader error: %v", *errPtr)
	}
	if s.ColdCompactionStats().Compactions != 1 || s.ColdCompactionStats().PartsSkipped != 15 {
		t.Fatalf("ColdCompactionStats = %+v, want Compactions=1 PartsSkipped=15", s.ColdCompactionStats())
	}

	// Verify DropPartition cleanly removes the range-compacted cold partition.
	dropped, err := s.DropPartition(ctx, day)
	if err != nil {
		t.Fatalf("DropPartition: %v", err)
	}
	if dropped.Events != 850 {
		t.Fatalf("dropped events = %d, want 850", dropped.Events)
	}
}

func TestColdCompactLocalColdVolume(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	day := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	partID := partitionID(day.UnixNano(), 24*time.Hour)

	hotDir := t.TempDir()
	coldDir := t.TempDir()
	s, err := OpenStore(hotDir, StoreOptions{
		ColdDir:       coldDir,
		TimeField:     "_time",
		SortKey:       []string{"service"},
		Partition:     24 * time.Hour,
		BlockRows:     128,
		FlushInterval: -1,
		MergeFanIn:    16,
	})
	if err != nil {
		t.Fatalf("OpenStore local cold: %v", err)
	}
	defer s.Close()

	var expected []coldTestRow
	partRows := make([][]coldTestRow, 16)
	var id int64 = 1
	for p := range 16 {
		rows := make([]coldTestRow, 30)
		for j := range rows {
			r := coldTestRow{
				id:       id,
				ts:       day.Add(time.Duration(1000+j*10) * time.Second).UnixNano(),
				service:  fmt.Sprintf("svc-%02d", p),
				severity: "INFO",
			}
			id++
			rows[j] = r
			expected = append(expected, r)
		}
		partRows[p] = rows
	}
	writeDisjointColdS3Run(t, s, partID, 1, 1, partRows, manifest.LocationLocalCold)

	var lateBuf []byte
	for j := range 25 {
		r := coldTestRow{id: id, ts: day.Add(time.Duration(2500+j) * time.Second).UnixNano(), service: "svc-11", severity: "WARN"}
		id++
		expected = append(expected, r)
		lateBuf = append(lateBuf, r.jsonLine()...)
	}
	if _, err := s.Append(lateBuf); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		t.Fatalf("Compact local cold: %v", err)
	}

	st := s.ColdCompactionStats()
	if st.Compactions != 1 || st.PartsSkipped != 15 {
		t.Fatalf("local cold ColdCompactionStats = %+v, want Compactions=1 PartsSkipped=15", st)
	}
	parts := verifyBaseRunDisjoint(t, s, partID, 1, true)
	for _, h := range parts {
		if h.Entry.Location != manifest.LocationLocalCold {
			t.Fatalf("expected all parts on LocationLocalCold, got %v", h.Entry.Location)
		}
	}
	gotRows := scanAllTestRows(t, ctx, s)
	if !slices.Equal(gotRows, expected) {
		t.Fatalf("local cold row mismatch: got %d, want %d", len(gotRows), len(expected))
	}
}

func TestPartFirstLastBound(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Ordered: true, SortKey: []string{"service"}})
	b := shred.NewBatch(shred.Options{TimeField: "_time"})
	b.AddNDJSON([]byte(
		`{"_time":"2026-05-01T00:00:10Z","service":"alpha"}`+"\n"+
			`{"_time":"2026-05-01T00:00:20Z","service":"omega"}`+"\n",
	), 0, shred.Intake{}, nil)
	b.SortBy([]string{"service"})
	if err := w.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	lo, hi := p.FirstBound(), p.LastBound()
	if lo.Empty() || hi.Empty() || lo.Compare(hi) >= 0 {
		t.Fatalf("invalid bounds: lo=%+v hi=%+v", lo, hi)
	}
	fk, lk := p.KeyRange()
	if !bytes.Equal(lo.Key, fk) || !bytes.Equal(hi.Key, lk) {
		t.Fatalf("bound keys mismatch KeyRange")
	}
}
