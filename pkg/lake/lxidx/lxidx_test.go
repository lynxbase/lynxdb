package lxidx

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// directMemSource implements part.DirectPartSource over an immutable byte slice.
type directMemSource struct {
	id  part.PartID
	raw []byte
}

var _ part.DirectPartSource = (*directMemSource)(nil)

func newDirectMemSource(raw []byte) *directMemSource {
	return &directMemSource{
		id:  part.PartID{Key: "mem/test.lxidx", Size: int64(len(raw))},
		raw: raw,
	}
}

func (s *directMemSource) ID() part.PartID         { return s.id }
func (s *directMemSource) Size() int64             { return int64(len(s.raw)) }
func (s *directMemSource) IOPolicy() part.IOPolicy { return part.LocalIOPolicy() }
func (s *directMemSource) Close() error            { return nil }
func (s *directMemSource) DirectData() []byte      { return s.raw }
func (s *directMemSource) DirectBlocks() []byte    { return s.raw }
func (s *directMemSource) Advise(_, _ int)         {}
func (s *directMemSource) PrefetchRanges(context.Context, []part.ByteRange) {
}
func (s *directMemSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > int64(len(s.raw)) {
		return part.SectionView{}, part.ErrCorrupt
	}

	return part.SectionView{Data: s.raw[off : off+length]}, nil
}
func (s *directMemSource) PinTail(_ context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	spec := hint.SpeculativeBytes
	if spec <= 0 || spec > int64(len(s.raw)) {
		spec = int64(len(s.raw))
	}
	off := int64(len(s.raw)) - spec

	return part.SectionView{Data: s.raw[off:]}, off, int64(len(s.raw)), nil
}

// countingRemoteSource implements part.PartSource, part.RangeInvalidator, and
// part.RangeReleaser with exact GET accounting and fault injection.
type countingRemoteSource struct {
	id  part.PartID
	raw []byte

	mu            sync.Mutex
	nextToken     uint64
	active        map[uint64]part.ByteRange
	tailGets      int
	rangeGets     []part.ByteRange
	prefetches    []part.ByteRange
	invalidations []part.ByteRange
	bytesRead     int64
	maxTailCap    int64 // optional cap to force 2-GET tail split in tests

	corruptOnce func(off, length int64) bool
	corruptIdx  func(bufLen int) int
	corrupted   map[[2]int64]bool
	invalidated map[[2]int64]bool
}

var (
	_ part.PartSource       = (*countingRemoteSource)(nil)
	_ part.RangeInvalidator = (*countingRemoteSource)(nil)
	_ part.RangeReleaser    = (*countingRemoteSource)(nil)
)

func newCountingRemoteSource(raw []byte) *countingRemoteSource {
	return &countingRemoteSource{
		id:          part.PartID{Key: "s3://bucket/test.lxidx", ETag: "etag-1", Size: int64(len(raw))},
		raw:         bytes.Clone(raw),
		active:      make(map[uint64]part.ByteRange),
		corrupted:   make(map[[2]int64]bool),
		invalidated: make(map[[2]int64]bool),
	}
}

func (s *countingRemoteSource) ID() part.PartID         { return s.id }
func (s *countingRemoteSource) Size() int64             { return int64(len(s.raw)) }
func (s *countingRemoteSource) IOPolicy() part.IOPolicy { return part.LocalIOPolicy() }
func (s *countingRemoteSource) Close() error            { return nil }

func (s *countingRemoteSource) ReleaseRange(token uint64) {
	s.mu.Lock()
	delete(s.active, token)
	s.mu.Unlock()
}

func (s *countingRemoteSource) InvalidateRange(off, length int64) {
	s.mu.Lock()
	s.invalidations = append(s.invalidations, part.ByteRange{Off: off, Len: length})
	s.invalidated[[2]int64{off, length}] = true
	s.mu.Unlock()
}

func (s *countingRemoteSource) PrefetchRanges(_ context.Context, ranges []part.ByteRange) {
	s.mu.Lock()
	s.prefetches = append(s.prefetches, ranges...)
	s.mu.Unlock()
}

func (s *countingRemoteSource) pin(off, length int64, isTail bool) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > int64(len(s.raw)) {
		return part.SectionView{}, part.ErrCorrupt
	}
	buf := make([]byte, length)
	copy(buf, s.raw[off:off+length])

	s.mu.Lock()
	s.nextToken++
	tok := s.nextToken
	s.active[tok] = part.ByteRange{Off: off, Len: length}
	s.bytesRead += length
	if isTail {
		s.tailGets++
	} else {
		s.rangeGets = append(s.rangeGets, part.ByteRange{Off: off, Len: length})
	}
	key := [2]int64{off, length}
	if s.corruptOnce != nil && s.corruptOnce(off, length) && !s.invalidated[key] && !s.corrupted[key] {
		s.corrupted[key] = true
		if len(buf) > 0 {
			idx := len(buf) / 2
			if s.corruptIdx != nil {
				idx = s.corruptIdx(len(buf))
			}
			buf[idx] ^= 0xff
		}
	}
	s.mu.Unlock()

	return part.SectionView{Data: buf, Releaser: s, Token: tok}, nil
}

func (s *countingRemoteSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	return s.pin(off, length, false)
}

func (s *countingRemoteSource) PinTail(_ context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	spec := hint.SpeculativeBytes
	if spec <= 0 {
		spec = DefaultSpeculativeTailBytes
	}
	if s.maxTailCap > 0 && spec > s.maxTailCap {
		spec = s.maxTailCap
	}
	total := int64(len(s.raw))
	if spec > total {
		spec = total
	}
	off := total - spec
	v, err := s.pin(off, spec, true)

	return v, off, total, err
}

func (s *countingRemoteSource) totalGets() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.tailGets + len(s.rangeGets)
}

func (s *countingRemoteSource) activePins() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.active)
}

func (s *countingRemoteSource) resetCounters() {
	s.mu.Lock()
	s.tailGets = 0
	s.rangeGets = s.rangeGets[:0]
	s.prefetches = s.prefetches[:0]
	s.bytesRead = 0
	s.mu.Unlock()
}

func buildOTelSidecarFixture(t testing.TB, numRGs, vblocksPerRG, rowsPerVB int, sourceSize int64, optsMod func(*WriterOptions)) ([]byte, SourceBinding, WriteStats) {
	t.Helper()
	cols := []ColumnDesc{
		{Path: part.TimePath, Kind: vec.KindInt, LeafColIdx: 0, IcebergFieldID: 1},
		{Path: "service", Kind: vec.KindString, LeafColIdx: 1, IcebergFieldID: 2},
		{Path: "severity", Kind: vec.KindString, LeafColIdx: 2, IcebergFieldID: 3},
		{Path: "body", Kind: vec.KindString, LeafColIdx: 3, IcebergFieldID: 4},
		{Path: "status", Kind: vec.KindInt, LeafColIdx: 4, IcebergFieldID: 5},
		{Path: "latency_ms", Kind: vec.KindFloat, LeafColIdx: 5, IcebergFieldID: 6},
		{Path: "trace_id", Kind: vec.KindString, LeafColIdx: 6, IcebergFieldID: 7, NoWords: true},
	}
	src := SourceBinding{
		URI:        "s3://lynxdb-lake/otel/dt=2026-12-24/part-0001.parquet",
		Size:       sourceSize,
		ETag:       "\"e3b0c44298fc1c149afbf4c8996fb924\"",
		SchemaHash: 0xfeedfacecafebeef,
	}
	opts := WriterOptions{
		Source:             src,
		ParquetFooterOff:   uint64(max(sourceSize-4096, 0)),
		ParquetFooterLen:   4096,
		IcebergSchemaID:    7,
		HasIcebergSchemaID: true,
	}
	if optsMod != nil {
		optsMod(&opts)
	}

	var buf bytes.Buffer
	w, err := NewWriter(&buf, cols, opts)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	services := []string{"checkout", "payments", "auth", "inventory", "shipping", "gateway"}
	severities := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	rng := rand.New(rand.NewSource(42))
	baseTime := int64(1_700_000_000) * 1e9 // aligned UTC seconds

	fileRow := uint64(0)
	for rg := range numRGs {
		rgRow := uint32(0)
		// Register synthesized PageDir for every leaf col in this RG (4 pages per vblock).
		rgTotalRows := uint32(vblocksPerRG * rowsPerVB)
		for leaf := range uint32(len(cols)) {
			pages := make([]PageLocation, 0, vblocksPerRG*2)
			pageOff := uint64(1024 + rg*10_000_000 + int(leaf)*1_000_000)
			step := max(rgTotalRows/uint32(max(vblocksPerRG*2, 1)), 1)
			for r := uint32(0); r < rgTotalRows; r += step {
				nr := min(step, rgTotalRows-r)
				pages = append(pages, PageLocation{
					ByteOffset:     pageOff,
					FirstRowInRG:   r,
					TotalPageBytes: 8192,
					NumRows:        nr,
				})
				pageOff += 8192
			}
			if err := w.AddPageDir(PageDirEntry{
				RowGroupIdx:      uint32(rg),
				LeafColIdx:       leaf,
				DictPageOff:      pageOff - uint64(len(pages)*8192) - 512,
				DictPageLen:      512,
				CompressionCodec: 6, // ZSTD
				PageVersion:      1,
				Pages:            pages,
			}); err != nil {
				t.Fatalf("AddPageDir: %v", err)
			}
		}

		for vbi := range vblocksPerRG {
			globalVB := rg*vblocksPerRG + vbi
			times := make([]int64, rowsPerVB)
			svcVals := make([][]byte, rowsPerVB)
			sevVals := make([][]byte, rowsPerVB)
			bodyVals := make([][]byte, rowsPerVB)
			statusVals := make([]int64, rowsPerVB)
			latVals := make([]float64, rowsPerVB)
			traceVals := make([][]byte, rowsPerVB)

			// Separate vblocks by 2-hour windows so TimeCounts & time pruning are testable.
			vbStartTime := baseTime + int64(globalVB)*2*3600e9
			for r := range rowsPerVB {
				times[r] = vbStartTime + int64(r)*1e6 // 1ms apart
				svcVals[r] = []byte(services[(globalVB+r)%len(services)])
				sevVals[r] = []byte(severities[r%len(severities)])
				if globalVB == 1 && r%17 == 0 {
					bodyVals[r] = fmt.Appendf(nil, "timeout upstreamdbpoolexhausted shard_%02d req=%06d host=node-%02d", r%8, r, globalVB)
				} else {
					bodyVals[r] = fmt.Appendf(nil, "handled http request path=/api/v1/orders/%02d region=eu-north-1 host=node-%02d ok", r%16, globalVB)
				}
				if globalVB == 2 && r == 10 {
					statusVals[r] = 503
				} else {
					statusVals[r] = 200 + int64(r%5)
				}
				latVals[r] = 1.5 + float64(r%50)*0.25
				traceVals[r] = fmt.Appendf(nil, "%016x%016x", rng.Uint64(), rng.Uint64())
			}

			if err := w.AddVBlock(VBlockInput{
				RowGroupIdx:   uint32(rg),
				RGRowOffset:   rgRow,
				FileRowOffset: fileRow,
				Rows:          uint32(rowsPerVB),
				Times:         times,
				Columns: []VBlockColumn{
					{ColID: 0, Ints: times},
					{ColID: 1, Strings: svcVals},
					{ColID: 2, Strings: sevVals},
					{ColID: 3, Strings: bodyVals},
					{ColID: 4, Ints: statusVals},
					{ColID: 5, Floats: latVals},
					{ColID: 6, Strings: traceVals},
				},
			}); err != nil {
				t.Fatalf("AddVBlock(rg=%d vb=%d): %v", rg, vbi, err)
			}
			rgRow += uint32(rowsPerVB)
			fileRow += uint64(rowsPerVB)
		}
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Writer.Close: %v", err)
	}

	return buf.Bytes(), src, w.Stats()
}

func TestLxIdxRoundtripDirectAndRemote(t *testing.T) {
	t.Parallel()

	raw, src, st := buildOTelSidecarFixture(t, 2, 2, 1024, 4<<20, nil)
	if st.VBlocks != 4 || st.TotalBytes != int64(len(raw)) {
		t.Fatalf("unexpected stats: %+v", st)
	}
	// Verify every FilterGroup in Region 1 is 4 KiB page-aligned.
	dirSrc := newDirectMemSource(raw)
	ixDirect, err := Open(context.Background(), dirSrc, src, 0, nil)
	if err != nil {
		t.Fatalf("Open(direct): %v", err)
	}
	defer ixDirect.Close()

	for gi, g := range ixDirect.Hotcache().FilterGroups {
		if g.Off%FilterPageSize != 0 {
			t.Fatalf("filter group %d offset %d is not 4 KiB aligned", gi, g.Off)
		}
	}

	remSrc := newCountingRemoteSource(raw)
	ixRemote, err := Open(context.Background(), remSrc, src, 0, nil)
	if err != nil {
		t.Fatalf("Open(remote): %v", err)
	}
	defer ixRemote.Close()

	// Single-GET open invariant: hotcache_len + 32 <= 512 KiB => exactly 1 GET!
	if got := remSrc.totalGets(); got != 1 {
		t.Fatalf("cold Open GETs = %d, want 1", got)
	}
	if remSrc.activePins() != 0 {
		t.Fatalf("leaked active pins after Open: %d", remSrc.activePins())
	}

	for _, tc := range []struct {
		name string
		ix   *Index
		rem  *countingRemoteSource
	}{
		{"direct", ixDirect, nil},
		{"remote", ixRemote, remSrc},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ix := tc.ix
			if ix.NumVBlocks() != 4 || ix.NumColumns() != 7 {
				t.Fatalf("NumVBlocks=%d NumColumns=%d", ix.NumVBlocks(), ix.NumColumns())
			}
			if ix.Hotcache().IcebergSchemaID != 7 || ix.Hotcache().ParquetFooterLen != 4096 {
				t.Fatalf("metadata mismatch: schema=%d footerLen=%d", ix.Hotcache().IcebergSchemaID, ix.Hotcache().ParquetFooterLen)
			}
			bodyID, ok := ix.ColumnID("body")
			if !ok || bodyID != 3 {
				t.Fatalf("ColumnID(body) = (%d, %v)", bodyID, ok)
			}

			// File-level Counts on low-cardinality "severity".
			sevID, _ := ix.ColumnID("severity")
			cnts, ok := ix.Counts(sevID)
			if !ok || len(cnts.Values) != 4 || cnts.Held != 4096 {
				t.Fatalf("Counts(severity) = (%+v, %v)", cnts, ok)
			}

			// TimeCounts + NoneWithin.
			vb0 := ix.VBlock(0)
			tcs, width := ix.TimeCounts(0, 3600e9, nil)
			if width != 3600e9 || len(tcs) != 1 || tcs[0].Rows != 1024 {
				t.Fatalf("TimeCounts(0) = (%+v, width=%d)", tcs, width)
			}
			if !ix.NoneWithin(0, vb0.MaxTime+120e9, vb0.MaxTime+300e9) {
				t.Fatal("expected NoneWithin true outside vb0 time span")
			}

			// Token pruning: "upstreamdbpoolexhausted" only appears in vblock 1.
			if tc.rem != nil {
				tc.rem.resetCounters()
			}
			tokHashes := tokenfilter.AppendHashes(nil, []byte("upstreamdbpoolexhausted"))
			matched, err := ix.PruneBlocks(context.Background(), part.FilterProbe{Hashes: tokHashes}, 1, 0, nil)
			if err != nil {
				t.Fatalf("PruneBlocks(token): %v", err)
			}
			if !slices.Equal(matched, []int{1}) {
				t.Fatalf("PruneBlocks(upstreamdbpoolexhausted) = %v, want [1]", matched)
			}
			if tc.rem != nil && tc.rem.totalGets() > 1 {
				t.Fatalf("single-token PruneBlocks across 4 vblocks took %d GETs, want <= 1", tc.rem.totalGets())
			}

			// 4-byte prefix pruning: "upst" only in vblock 1.
			prefHashes := []uint64{tokenfilter.PrefixHash([]byte("upst"))}
			matched, err = ix.PruneBlocksInColumn(context.Background(), bodyID, vec.KindString, part.FilterProbe{Prefixes: prefHashes}, 1, 0, matched[:0])
			if err != nil {
				t.Fatalf("PruneBlocksInColumn(prefix): %v", err)
			}
			if !slices.Equal(matched, []int{1}) {
				t.Fatalf("PruneBlocksInColumn(prefix upst) = %v, want [1]", matched)
			}

			// 4-gram substring pruning: "pool_exh" -> n-grams only in vblock 1.
			var ngC tokenfilter.NgramCollector
			ngC.Reset(part.MaxColumnNgrams)
			ngC.AddText([]byte("exhausted"))
			matched, err = ix.PruneBlocksInColumn(context.Background(), bodyID, vec.KindString, part.FilterProbe{Ngrams: ngC.Keys()}, 1, 0, matched[:0])
			if err != nil {
				t.Fatalf("PruneBlocksInColumn(ngram): %v", err)
			}
			if !slices.Equal(matched, []int{1}) {
				t.Fatalf("PruneBlocksInColumn(ngram exhausted) = %v, want [1]", matched)
			}

			// Numeric pruning: status == 503 only in vblock 2.
			matched, err = ix.PruneBlocksNumber(context.Background(), 503, 1, 0, matched[:0])
			if err != nil {
				t.Fatalf("PruneBlocksNumber(503): %v", err)
			}
			if !slices.Equal(matched, []int{2}) {
				t.Fatalf("PruneBlocksNumber(503) = %v, want [2]", matched)
			}

			// Time pruning alone (0 filter GETs).
			if tc.rem != nil {
				tc.rem.resetCounters()
			}
			vb2 := ix.VBlock(2)
			matched, err = ix.PruneBlocks(context.Background(), part.FilterProbe{}, vb2.MinTime, vb2.MaxTime, matched[:0])
			if err != nil {
				t.Fatalf("PruneBlocks(time only): %v", err)
			}
			if !slices.Equal(matched, []int{2}) {
				t.Fatalf("PruneBlocks(time vb2) = %v, want [2]", matched)
			}
			if tc.rem != nil && tc.rem.totalGets() != 0 {
				t.Fatalf("time-only PruneBlocks executed %d GETs, want 0", tc.rem.totalGets())
			}

			// Decoupled WordDir query (0 WORD_LISTS reads!).
			if tc.rem != nil {
				tc.rem.resetCounters()
			}
			var wi part.WordIndex
			hasWI, err := ix.WordDir(context.Background(), 1, bodyID, &wi)
			if err != nil || !hasWI {
				t.Fatalf("WordDir(vb=1, body) = (%v, %v)", hasWI, err)
			}
			wIdx, ok := wi.Find([]byte("upstreamdbpoolexhausted"))
			if !ok {
				t.Fatal("word upstreamdbpoolexhausted not found in WordDir")
			}
			expectedCount := 0
			for r := range 1024 {
				if r%17 == 0 {
					expectedCount++
				}
			}
			if wi.Rows(wIdx) != expectedCount {
				t.Fatalf("WordDir Rows = %d, want %d", wi.Rows(wIdx), expectedCount)
			}
			if tc.rem != nil {
				// Every range read during WordDir must lie strictly inside Region 2 [Region2Off, Region3Off).
				tc.rem.mu.Lock()
				for _, rg := range tc.rem.rangeGets {
					if uint64(rg.Off) >= ix.Hotcache().Region3Off {
						t.Fatalf("WordDir read from Region 3 WORD_LISTS! range=%+v region3Off=%d", rg, ix.Hotcache().Region3Off)
					}
				}
				tc.rem.mu.Unlock()
			}

			// WordLists fetch from Region 3 + ResolvePages!
			rows, err := ix.WordLists(context.Background(), 1, bodyID, &wi, wIdx, nil)
			if err != nil {
				t.Fatalf("WordLists: %v", err)
			}
			if len(rows) != expectedCount {
				t.Fatalf("WordLists len = %d, want %d", len(rows), expectedCount)
			}
			for k, r := range rows {
				if int(r) != k*17 {
					t.Fatalf("row[%d] = %d, want %d", k, r, k*17)
				}
			}
			spans, err := ix.ResolvePages(1, rows, []uint32{1, 3, 4})
			if err != nil {
				t.Fatalf("ResolvePages: %v", err)
			}
			if len(spans) != 3 {
				t.Fatalf("ResolvePages len = %d, want 3", len(spans))
			}
			for _, sp := range spans {
				if sp.RowGroupIdx != 0 || sp.DictLen != 512 || len(sp.Pages) == 0 {
					t.Fatalf("unexpected PageSpan: %+v", sp)
				}
			}
			if tc.rem != nil && tc.rem.activePins() != 0 {
				t.Fatalf("leaked active pins: %d", tc.rem.activePins())
			}
		})
	}
}

func TestLxIdxOverheadCapEnforcement(t *testing.T) {
	t.Parallel()

	t.Run("high_cardinality_uuid_logs", func(t *testing.T) {
		t.Parallel()
		const rowsPerVB = 4096
		const numVB = 4
		const sourceSize = int64(2 << 20) // 2 MiB Parquet -> 5.5% cap = ~115 KiB
		cols := []ColumnDesc{
			{Path: "msg", Kind: vec.KindString, LeafColIdx: 0},
			{Path: "req_id", Kind: vec.KindString, LeafColIdx: 1},
		}
		rng := rand.New(rand.NewSource(99))
		var buf bytes.Buffer
		w, err := NewWriter(&buf, cols, WriterOptions{
			Source: SourceBinding{URI: "s3://b/uuids.parquet", Size: sourceSize, ETag: "e1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		for vb := range numVB {
			msgs := make([][]byte, rowsPerVB)
			reqs := make([][]byte, rowsPerVB)
			for r := range rowsPerVB {
				msgs[r] = fmt.Appendf(nil, "evt %08x-%04x-%04x-%04x-%012x %08x-%04x-%04x-%04x-%012x",
					rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint64()&0xffffffffffff,
					rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint64()&0xffffffffffff)
				reqs[r] = fmt.Appendf(nil, "%08x%08x", rng.Uint32(), rng.Uint32())
			}
			if err := w.AddVBlock(VBlockInput{
				RowGroupIdx:   0,
				RGRowOffset:   uint32(vb * rowsPerVB),
				FileRowOffset: uint64(vb * rowsPerVB),
				Rows:          rowsPerVB,
				Columns: []VBlockColumn{
					{ColID: 0, Strings: msgs},
					{ColID: 1, Strings: reqs},
				},
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		maxAllowed := int64(math.Floor(float64(sourceSize) * DefaultMaxOverheadRatio))
		if int64(buf.Len()) > maxAllowed {
			t.Fatalf("UUID sidecar %d bytes exceeded 5.5%% cap (%d bytes, ratio=%.4f)", buf.Len(), maxAllowed, w.Stats().OverheadRatio)
		}
		ix, err := Open(context.Background(), newDirectMemSource(buf.Bytes()), SourceBinding{Size: sourceSize, ETag: "e1"}, 0, nil)
		if err != nil {
			t.Fatalf("Open degraded UUID sidecar: %v", err)
		}
		_ = ix.Close()
	})

	t.Run("otel_structured_logs", func(t *testing.T) {
		t.Parallel()
		// 16,384 OTel rows (~1.5 MiB Zstd Parquet source).
		const sourceSize = int64(1536 << 10)
		raw, src, st := buildOTelSidecarFixture(t, 1, 2, 8192, sourceSize, nil)
		maxAllowed := int64(math.Floor(float64(sourceSize) * DefaultMaxOverheadRatio))
		if int64(len(raw)) > maxAllowed {
			t.Fatalf("OTel sidecar %d bytes > cap %d bytes (ratio=%.4f)", len(raw), maxAllowed, st.OverheadRatio)
		}
		ix, err := Open(context.Background(), newDirectMemSource(raw), src, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = ix.Close()
	})

	t.Run("jsonbench_payloads", func(t *testing.T) {
		t.Parallel()
		const rowsPerVB = 4096
		const numVB = 2
		const sourceSize = int64(2 << 20)
		cols := []ColumnDesc{
			{Path: "repo", Kind: vec.KindString, LeafColIdx: 0},
			{Path: "actor", Kind: vec.KindString, LeafColIdx: 1},
			{Path: "payload.commit.message", Kind: vec.KindString, LeafColIdx: 2, ParentPath: "payload", SubKey: "commit.message"},
			{Path: "event_id", Kind: vec.KindInt, LeafColIdx: 3},
		}
		var buf bytes.Buffer
		w, err := NewWriter(&buf, cols, WriterOptions{
			Source: SourceBinding{URI: "s3://b/jsonbench.parquet", Size: sourceSize, ETag: "jb-1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		for vb := range numVB {
			repos := make([][]byte, rowsPerVB)
			actors := make([][]byte, rowsPerVB)
			commits := make([][]byte, rowsPerVB)
			ids := make([]int64, rowsPerVB)
			for r := range rowsPerVB {
				repos[r] = fmt.Appendf(nil, "org%02d/repo-%03d", r%10, r%120)
				actors[r] = fmt.Appendf(nil, "dev_%04d", r%400)
				commits[r] = fmt.Appendf(nil, "fix storage compaction bug #%d in module_%02d merge path", 1000+r%500, r%16)
				ids[r] = int64(vb*rowsPerVB + r + 1_000_000)
			}
			if err := w.AddVBlock(VBlockInput{
				RowGroupIdx:   0,
				RGRowOffset:   uint32(vb * rowsPerVB),
				FileRowOffset: uint64(vb * rowsPerVB),
				Rows:          rowsPerVB,
				Columns: []VBlockColumn{
					{ColID: 0, Strings: repos},
					{ColID: 1, Strings: actors},
					{ColID: 2, Strings: commits},
					{ColID: 3, Ints: ids},
				},
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		maxAllowed := int64(math.Floor(float64(sourceSize) * DefaultMaxOverheadRatio))
		if int64(buf.Len()) > maxAllowed {
			t.Fatalf("JSONBench sidecar %d bytes > cap %d bytes (ratio=%.4f)", buf.Len(), maxAllowed, w.Stats().OverheadRatio)
		}
		ix, err := Open(context.Background(), newDirectMemSource(buf.Bytes()), SourceBinding{Size: sourceSize, ETag: "jb-1"}, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer ix.Close()
		c2 := ix.Column(2)
		if c2.ParentPath != "payload" || c2.SubKey != "commit.message" {
			t.Fatalf("shredded sub-path binding mismatch: %+v", c2)
		}
	})
}

func TestLxIdxCorruptionAndBindingMatrix(t *testing.T) {
	t.Parallel()

	raw, src, st := buildOTelSidecarFixture(t, 1, 2, 1024, 4<<20, nil)
	ixRef, err := Open(context.Background(), newDirectMemSource(raw), src, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	hot := ixRef.Hotcache()
	_ = ixRef.Close()

	// 1. SourceBinding mismatch checks.
	for _, tc := range []struct {
		name string
		mod  func(SourceBinding) SourceBinding
	}{
		{"size", func(s SourceBinding) SourceBinding { s.Size++; return s }},
		{"etag", func(s SourceBinding) SourceBinding { s.ETag = "wrong-etag"; return s }},
		{"schema_hash", func(s SourceBinding) SourceBinding { s.SchemaHash ^= 1; return s }},
		{"uri", func(s SourceBinding) SourceBinding { s.URI += ".bak"; return s }},
	} {
		t.Run("binding_"+tc.name, func(t *testing.T) {
			_, err := Open(context.Background(), newDirectMemSource(raw), tc.mod(src), 0, nil)
			if !errors.Is(err, ErrSourceMismatch) {
				t.Fatalf("expected ErrSourceMismatch for %s, got %v", tc.name, err)
			}
		})
	}

	// 2. Bit-flip every byte of Header (64B) -> Open(direct) fails with ErrSidecarInvalid / ErrUnsupportedVersion.
	t.Run("corrupt_header", func(t *testing.T) {
		for _, off := range []int{0, 4, 8, 12, 16, 24, 32, 40, 48, 52, 56, 63} {
			bad := bytes.Clone(raw)
			bad[off] ^= 0x01
			_, err := Open(context.Background(), newDirectMemSource(bad), src, 0, nil)
			if !errors.Is(err, ErrSidecarInvalid) && !errors.Is(err, ErrUnsupportedVersion) {
				t.Fatalf("header flip at byte %d: got err=%v, want ErrSidecarInvalid/ErrUnsupportedVersion", off, err)
			}
		}
	})

	// 3. Bit-flip Trailer (all 32 bytes).
	t.Run("corrupt_trailer", func(t *testing.T) {
		trStart := len(raw) - TrailerSize
		for _, rel := range []int{0, 7, 8, 15, 16, 19, 20, 27, 28, 31} {
			bad := bytes.Clone(raw)
			bad[trStart+rel] ^= 0x80
			_, err := Open(context.Background(), newDirectMemSource(bad), src, 0, nil)
			if !errors.Is(err, ErrSidecarInvalid) {
				t.Fatalf("trailer flip at rel %d: got err=%v, want ErrSidecarInvalid", rel, err)
			}
		}
	})

	// 4. Bit-flip HOTCACHE.
	t.Run("corrupt_hotcache", func(t *testing.T) {
		bad := bytes.Clone(raw)
		bad[int(st.HotcacheOff)+int(st.HotcacheBytes)/2] ^= 0x40
		_, err := Open(context.Background(), newDirectMemSource(bad), src, 0, nil)
		if !errors.Is(err, ErrSidecarInvalid) {
			t.Fatalf("hotcache flip: got err=%v, want ErrSidecarInvalid", err)
		}
	})

	// 5. Bit-flip Region 1 (4 KiB Filter page).
	t.Run("corrupt_filter_page", func(t *testing.T) {
		g0 := hot.FilterGroups[0]
		tokHash := tokenfilter.AppendHashes(nil, []byte("upstreamdbpoolexhausted"))[0]
		meta := part.FilterGroupMeta{
			Stripes:      g0.Stripes,
			StripeBlocks: g0.StripeBlocks,
			Entries:      hot.FilterBytes[int(g0.FirstFilterIdx)*part.FilterEntrySize : int(g0.EndFilterIdx)*part.FilterEntrySize],
		}
		spOff, _, ok := part.FilterStripeSpan(meta, g0.Size, uint64(tokenfilter.Block(tokHash, int(g0.Stripes))))
		if !ok {
			t.Fatal("FilterStripeSpan failed")
		}
		bad := bytes.Clone(raw)
		bad[int(g0.Off+spOff)+16] ^= 0xff
		ix, err := Open(context.Background(), newDirectMemSource(bad), src, 0, nil)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer ix.Close()
		_, err = ix.PruneBlocks(context.Background(), part.FilterProbe{Hashes: []uint64{tokHash}}, 1, 0, nil)
		if !errors.Is(err, ErrSidecarInvalid) {
			t.Fatalf("filter page flip: got err=%v, want ErrSidecarInvalid", err)
		}
	})

	// 6. Bit-flip Region 2 (WORD_DIRS group).
	t.Run("corrupt_word_dirs", func(t *testing.T) {
		wg0 := hot.WordDirGroups[0]
		bad := bytes.Clone(raw)
		bad[int(wg0.Off)+int(wg0.StoredLen)/2] ^= 0x55
		ix, err := Open(context.Background(), newDirectMemSource(bad), src, 0, nil)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer ix.Close()
		var wi part.WordIndex
		_, err = ix.WordDir(context.Background(), 1, 3, &wi)
		if !errors.Is(err, ErrSidecarInvalid) {
			t.Fatalf("WORD_DIRS flip: got err=%v, want ErrSidecarInvalid", err)
		}
	})

	// 7. Bit-flip Region 3 (WORD_LISTS blob).
	t.Run("corrupt_word_lists", func(t *testing.T) {
		stCol, ok := ixRef.ColStats(1, 3)
		if !ok || stCol.WordListsLen == 0 {
			t.Fatal("missing word lists on vb=1 col=3")
		}
		bad := bytes.Clone(raw)
		bad[int(hot.Region3Off+stCol.WordListsOff)+int(stCol.WordListsLen)/2] ^= 0xaa
		ix, err := Open(context.Background(), newDirectMemSource(bad), src, 0, nil)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer ix.Close()
		var wi part.WordIndex
		has, err := ix.WordDir(context.Background(), 1, 3, &wi)
		if err != nil || !has {
			t.Fatalf("WordDir should succeed despite corrupt WORD_LISTS: has=%v err=%v", has, err)
		}
		wIdx, ok := wi.Find([]byte("upstreamdbpoolexhausted"))
		if !ok {
			t.Fatal("word not found")
		}
		_, err = ix.WordLists(context.Background(), 1, 3, &wi, wIdx, nil)
		if !errors.Is(err, ErrSidecarInvalid) {
			t.Fatalf("WORD_LISTS flip: got err=%v, want ErrSidecarInvalid", err)
		}
	})

	// 8. Transient remote cache corruption recovers automatically via RangeInvalidator.
	t.Run("remote_range_invalidator_recovery", func(t *testing.T) {
		rem := newCountingRemoteSource(raw)
		rem.corruptOnce = func(_, _ int64) bool { return true }
		rem.corruptIdx = func(n int) int { return max(n-TrailerSize-1, 0) }
		ix, err := Open(context.Background(), rem, src, 0, nil)
		if err != nil {
			t.Fatalf("expected RangeInvalidator retry to recover Open, got %v", err)
		}
		defer ix.Close()
		if len(rem.invalidations) == 0 {
			t.Fatal("expected at least 1 InvalidateRange call")
		}
	})
}

func TestLxIdxPageDirRowSpanPrevAndZeroAlloc(t *testing.T) {
	// Not parallel: uses testing.AllocsPerRun.

	// Convention A: Page 1 has FirstRowInRG == 9 (same as last row of Page 0) + FlagRowSpanPrev.
	// Giant row 20 spans Pages 3, 4 (NumRows=0), 5.
	entryA := PageDirEntry{
		RowGroupIdx:      0,
		LeafColIdx:       0,
		DictPageOff:      100,
		DictPageLen:      64,
		CompressionCodec: 6,
		PageVersion:      1,
		Pages: []PageLocation{
			{ByteOffset: 200, FirstRowInRG: 0, TotalPageBytes: 1000, NumRows: 10, Flags: 0},
			{ByteOffset: 1200, FirstRowInRG: 9, TotalPageBytes: 1000, NumRows: 10, Flags: FlagRowSpanPrev},
			{ByteOffset: 2200, FirstRowInRG: 19, TotalPageBytes: 1000, NumRows: 1, Flags: 0},
			{ByteOffset: 3200, FirstRowInRG: 20, TotalPageBytes: 1000, NumRows: 1, Flags: 0},
			{ByteOffset: 4200, FirstRowInRG: 20, TotalPageBytes: 1000, NumRows: 0, Flags: FlagRowSpanPrev},
			{ByteOffset: 5200, FirstRowInRG: 20, TotalPageBytes: 1000, NumRows: 5, Flags: FlagRowSpanPrev},
			{ByteOffset: 6200, FirstRowInRG: 26, TotalPageBytes: 1000, NumRows: 10, Flags: 0},
		},
	}
	// Convention B: Page 1 has FirstRowInRG == 10 (next new row) + FlagRowSpanPrev (continues row 9).
	entryB := PageDirEntry{
		RowGroupIdx:      0,
		LeafColIdx:       2, // sparse leaf index to exercise binary search
		CompressionCodec: 1,
		PageVersion:      2,
		Pages: []PageLocation{
			{ByteOffset: 10000, FirstRowInRG: 0, TotalPageBytes: 500, NumRows: 10, Flags: 0},
			{ByteOffset: 10500, FirstRowInRG: 10, TotalPageBytes: 500, NumRows: 10, Flags: FlagRowSpanPrev},
			{ByteOffset: 11000, FirstRowInRG: 20, TotalPageBytes: 500, NumRows: 10, Flags: 0},
		},
	}

	rawPD, err := EncodePageDir(nil, []PageDirEntry{entryB, entryA})
	if err != nil {
		t.Fatalf("EncodePageDir: %v", err)
	}
	pd, err := DecodePageDir(rawPD, 1, nil)
	if err != nil {
		t.Fatalf("DecodePageDir: %v", err)
	}

	assertOffsets := func(name string, leaf uint32, rows []uint16, wantOffs []uint64) {
		t.Helper()
		spans, _, err := pd.ResolveRowsInto(0, 0, rows, []uint32{leaf}, nil, nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(spans) != 1 {
			t.Fatalf("%s: got %d spans, want 1", name, len(spans))
		}
		got := make([]uint64, len(spans[0].Pages))
		for i, p := range spans[0].Pages {
			got[i] = p.ByteOffset
		}
		if !slices.Equal(got, wantOffs) {
			t.Fatalf("%s: got page offsets %v, want %v", name, got, wantOffs)
		}
	}

	assertOffsets("convA_before_span", 0, []uint16{8}, []uint64{200})
	assertOffsets("convA_spanning_row9", 0, []uint16{9}, []uint64{200, 1200})
	assertOffsets("convA_after_span_row10", 0, []uint16{10}, []uint64{1200})
	assertOffsets("convA_giant_row20_3pages", 0, []uint16{20}, []uint64{3200, 4200, 5200})
	assertOffsets("convA_unsorted_dedup", 0, []uint16{26, 9, 20, 9}, []uint64{200, 1200, 3200, 4200, 5200, 6200})
	assertOffsets("convB_before_span", 2, []uint16{8}, []uint64{10000})
	assertOffsets("convB_spanning_row9", 2, []uint16{9}, []uint64{10000, 10500})
	assertOffsets("convB_after_span_row10", 2, []uint16{10}, []uint64{10500})

	// Zero-alloc verification with caller-supplied scratch slices.
	dstSpans := make([]PageSpan, 0, 4)
	dstPages := make([]PageLocation, 0, 16)
	leafCols := []uint32{0, 2}
	localRows := []uint16{8, 9, 20, 26}
	allocs := testing.AllocsPerRun(100, func() {
		var rerr error
		dstSpans, dstPages, rerr = pd.ResolveRowsInto(0, 0, localRows, leafCols, dstSpans, dstPages)
		if rerr != nil || len(dstSpans) != 2 {
			t.Fatalf("ResolveRowsInto failed: %v %d", rerr, len(dstSpans))
		}
	})
	if allocs != 0 {
		t.Fatalf("ResolveRowsInto allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestLxIdxPuffinInterop(t *testing.T) {
	t.Parallel()

	raw, src, st := buildOTelSidecarFixture(t, 1, 2, 1024, 4<<20, nil)

	for _, compress := range []bool{false, true} {
		name := "uncompressed_footer"
		if compress {
			name = "lz4_footer"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var puffinBuf bytes.Buffer
			meta, err := WritePuffin(&puffinBuf, raw, src, PuffinOptions{
				SnapshotID:     987654321,
				SequenceNumber: 42,
				Fields:         []int32{1, 2, 3, 4},
				CompressFooter: compress,
				FileProperties: map[string]string{"created-by": "lynxdb-test"},
			})
			if err != nil {
				t.Fatalf("WritePuffin: %v", err)
			}
			pBytes := puffinBuf.Bytes()

			// Verify binary Iceberg PFA1 schema framing directly.
			if string(pBytes[:4]) != PuffinMagic || string(pBytes[len(pBytes)-4:]) != PuffinMagic {
				t.Fatal("missing leading or trailing PFA1 magic")
			}
			flags := binary.LittleEndian.Uint32(pBytes[len(pBytes)-8 : len(pBytes)-4])
			if compress && flags != PuffinFlagCompressed {
				t.Fatalf("flags = %#x, want %#x", flags, PuffinFlagCompressed)
			}
			if !compress && flags != 0 {
				t.Fatalf("flags = %#x, want 0", flags)
			}
			// Raw LXIX blob must sit verbatim at [4, 4+len(raw)).
			if !bytes.Equal(pBytes[4:4+len(raw)], raw) {
				t.Fatal("Puffin blob payload does not match raw LXIX bytes verbatim")
			}
			if !compress {
				footerPayloadSize := int(binary.LittleEndian.Uint32(pBytes[len(pBytes)-12 : len(pBytes)-8]))
				footerJSON := pBytes[len(pBytes)-12-footerPayloadSize : len(pBytes)-12]
				var decoded map[string]any
				if err := json.Unmarshal(footerJSON, &decoded); err != nil {
					t.Fatalf("invalid Puffin JSON footer: %v", err)
				}
			}

			parsedMeta, err := ParsePuffinFooter(pBytes)
			if err != nil {
				t.Fatalf("ParsePuffinFooter: %v", err)
			}
			if len(parsedMeta.Blobs) != 1 || parsedMeta.Blobs[0].Type != PuffinBlobType ||
				parsedMeta.Blobs[0].SnapshotID != 987654321 || parsedMeta.Blobs[0].SequenceNumber != 42 ||
				parsedMeta.Blobs[0].Offset != 4 || parsedMeta.Blobs[0].Length != int64(len(raw)) ||
				parsedMeta.Blobs[0].CompressionCodec != "none" ||
				parsedMeta.Blobs[0].Properties["lxidx-version"] != "1" ||
				parsedMeta.Blobs[0].Properties["hotcache-len"] != fmt.Sprintf("%d", st.HotcacheBytes) ||
				parsedMeta.Blobs[0].Properties["source-etag"] != src.ETag {
				t.Fatalf("unexpected Puffin blob metadata: %+v (orig %+v)", parsedMeta, meta)
			}

			// OpenPuffin via DirectPartSource (zero-copy).
			ixDir, err := OpenPuffin(context.Background(), newDirectMemSource(pBytes), src, nil)
			if err != nil {
				t.Fatalf("OpenPuffin(direct): %v", err)
			}
			defer ixDir.Close()
			if ixDir.NumVBlocks() != 2 {
				t.Fatalf("direct NumVBlocks = %d, want 2", ixDir.NumVBlocks())
			}

			// OpenPuffin via remote PartSource: must open in exactly 1 suffix GET!
			rem := newCountingRemoteSource(pBytes)
			ixRem, err := OpenPuffin(context.Background(), rem, src, nil)
			if err != nil {
				t.Fatalf("OpenPuffin(remote): %v", err)
			}
			defer ixRem.Close()
			if rem.totalGets() != 1 {
				t.Fatalf("OpenPuffin(remote) GETs = %d, want 1", rem.totalGets())
			}
			tokHashes := tokenfilter.AppendHashes(nil, []byte("upstreamdbpoolexhausted"))
			matched, err := ixRem.PruneBlocks(context.Background(), part.FilterProbe{Hashes: tokHashes}, 1, 0, nil)
			if err != nil || !slices.Equal(matched, []int{1}) {
				t.Fatalf("OpenPuffin PruneBlocks = (%v, %v), want ([1], nil)", matched, err)
			}
			if rem.activePins() != 0 {
				t.Fatalf("leaked active pins: %d", rem.activePins())
			}
		})
	}
}

func TestLxIdxSingleAndTwoGetAccountingAndBudget(t *testing.T) {
	t.Parallel()

	// Build a 128-vblock single-filter-group sidecar to verify 1-GET open + <= 2-GET cold probe!
	raw, src, st := buildOTelSidecarFixture(t, 1, 16, 512, 8<<20, nil)

	// 1. Cold open + single-token probe across all 16 vblocks <= 2 GETs total.
	rem := newCountingRemoteSource(raw)
	ix, err := Open(context.Background(), rem, src, 0, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer ix.Close()
	if rem.totalGets() != 1 {
		t.Fatalf("cold Open GETs = %d, want 1", rem.totalGets())
	}
	tokHashes := tokenfilter.AppendHashes(nil, []byte("upstreamdbpoolexhausted"))
	matched, err := ix.PruneBlocks(context.Background(), part.FilterProbe{Hashes: tokHashes}, 1, 0, nil)
	if err != nil || !slices.Equal(matched, []int{1}) {
		t.Fatalf("PruneBlocks = (%v, %v), want ([1], nil)", matched, err)
	}
	if rem.totalGets() > 2 {
		t.Fatalf("cold Open + PruneBlocks took %d GETs, want <= 2", rem.totalGets())
	}

	// 2. When speculative tail is smaller than hotcache_len + 32, Open issues
	// exactly 1 follow-up PinRange for the missing leading bytes (2 GETs total).
	remSplit := newCountingRemoteSource(raw)
	remSplit.maxTailCap = max(st.HotcacheBytes/2, TrailerSize+16)
	ixSplit, err := Open(context.Background(), remSplit, src, 0, nil)
	if err != nil {
		t.Fatalf("Open(2-GET split): %v", err)
	}
	defer ixSplit.Close()
	if remSplit.totalGets() != 2 {
		t.Fatalf("2-GET split Open GETs = %d, want 2", remSplit.totalGets())
	}
	if remSplit.activePins() != 0 {
		t.Fatalf("leaked pins: %d", remSplit.activePins())
	}

	// 3. Memory budget enforcement: tiny budget cancels context and returns *mem.LimitError.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tinyBudget := mem.NewBudget(64, cancel)
	_, err = Open(ctx, newDirectMemSource(raw), src, 0, tinyBudget)
	var limErr *mem.LimitError
	if !errors.As(err, &limErr) {
		t.Fatalf("expected *mem.LimitError on tiny budget Open, got %v", err)
	}
	if tinyBudget.Used() != 0 {
		t.Fatalf("memory budget leaked %d bytes after failed Open", tinyBudget.Used())
	}

	// 4. Budget releases cleanly on Close.
	openBudget := mem.NewBudget(16<<20, nil)
	ixB, err := Open(context.Background(), newDirectMemSource(raw), src, 0, openBudget)
	if err != nil {
		t.Fatalf("Open(budget): %v", err)
	}
	if openBudget.Used() == 0 {
		t.Fatal("expected non-zero memory budget usage while Index is open")
	}
	_ = ixB.Close()
	if openBudget.Used() != 0 {
		t.Fatalf("expected 0 memory budget usage after Close, got %d", openBudget.Used())
	}
}

func TestLxIdxConcurrentSafety(t *testing.T) {
	t.Parallel()

	raw, src, _ := buildOTelSidecarFixture(t, 2, 2, 1024, 4<<20, nil)
	rem := newCountingRemoteSource(raw)
	ix, err := Open(context.Background(), rem, src, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()

	tokHashes := tokenfilter.AppendHashes(nil, []byte("upstreamdbpoolexhausted"))
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var dst []int
			var wi part.WordIndex
			var dirBuf []byte
			var rows []uint16
			var spans []PageSpan
			var pages []PageLocation
			for range 25 {
				var err error
				dst, err = ix.PruneBlocks(context.Background(), part.FilterProbe{Hashes: tokHashes}, 1, 0, dst[:0])
				if err != nil || !slices.Equal(dst, []int{1}) {
					errs <- fmt.Errorf("worker %d PruneBlocks: %v %v", worker, dst, err)

					return
				}
				has, nb, err := ix.WordDirInto(context.Background(), 1, 3, &wi, dirBuf)
				if err != nil || !has {
					errs <- fmt.Errorf("worker %d WordDir: %v %v", worker, has, err)

					return
				}
				dirBuf = nb
				wIdx, ok := wi.Find([]byte("upstreamdbpoolexhausted"))
				if !ok {
					errs <- fmt.Errorf("worker %d word missing", worker)

					return
				}
				rows, err = ix.WordLists(context.Background(), 1, 3, &wi, wIdx, rows[:0])
				if err != nil || len(rows) == 0 {
					errs <- fmt.Errorf("worker %d WordLists: %v %d", worker, err, len(rows))

					return
				}
				spans, pages, err = ix.ResolvePagesInto(1, rows, []uint32{1, 3}, spans, pages)
				if err != nil || len(spans) != 2 {
					errs <- fmt.Errorf("worker %d ResolvePagesInto: %v %d", worker, err, len(spans))

					return
				}
				_, _ = ix.TimeCounts(1, 3600e9, nil)
				_, _ = ix.Counts(2)
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if rem.activePins() != 0 {
		t.Fatalf("leaked pins after concurrent reads: %d", rem.activePins())
	}
}

func TestLxIdxGeometryValidation(t *testing.T) {
	t.Parallel()

	cols := []ColumnDesc{{Path: "a", Kind: vec.KindInt, LeafColIdx: 0}}
	newW := func() *Writer {
		w, err := NewWriter(&bytes.Buffer{}, cols, WriterOptions{Source: SourceBinding{Size: 1 << 20}})
		if err != nil {
			t.Fatal(err)
		}

		return w
	}

	// Rows == 0 or > 65536 rejected.
	if err := newW().AddVBlock(VBlockInput{Rows: 0}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Rows=0 err=%v", err)
	}
	if err := newW().AddVBlock(VBlockInput{Rows: MaxVBlockRows + 1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Rows>MaxVBlockRows err=%v", err)
	}
	// Non-zero first offsets rejected.
	if err := newW().AddVBlock(VBlockInput{Rows: 10, FileRowOffset: 5}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("non-zero FileRowOffset err=%v", err)
	}
	// Non-contiguous RGRowOffset rejected.
	w := newW()
	if err := w.AddVBlock(VBlockInput{RowGroupIdx: 0, RGRowOffset: 0, FileRowOffset: 0, Rows: 10}); err != nil {
		t.Fatal(err)
	}
	if err := w.AddVBlock(VBlockInput{RowGroupIdx: 0, RGRowOffset: 12, FileRowOffset: 10, Rows: 10}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("non-contiguous RGRowOffset err=%v", err)
	}
	// New RowGroup with non-zero RGRowOffset rejected.
	if err := w.AddVBlock(VBlockInput{RowGroupIdx: 1, RGRowOffset: 10, FileRowOffset: 10, Rows: 10}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("new RG non-zero RGRowOffset err=%v", err)
	}
	// Float NaN handling (StatNoNaN cleared when NaN present).
	fCols := []ColumnDesc{{Path: "f", Kind: vec.KindFloat, LeafColIdx: 0}}
	var fBuf bytes.Buffer
	fw, err := NewWriter(&fBuf, fCols, WriterOptions{Source: SourceBinding{Size: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	if err := fw.AddVBlock(VBlockInput{
		Rows:    3,
		Columns: []VBlockColumn{{ColID: 0, Floats: []float64{1.0, math.NaN(), 5.0}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := fw.Close(); err != nil {
		t.Fatal(err)
	}
	fix, err := Open(context.Background(), newDirectMemSource(fBuf.Bytes()), SourceBinding{}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fix.Close()
	fst, ok := fix.ColStats(0, 0)
	if !ok || fst.Flags&StatNoNaN != 0 || fst.MinFloat != 1.0 || fst.MaxFloat != 5.0 {
		t.Fatalf("unexpected float stats with NaN: %+v", fst)
	}
}

func FuzzOpenLxIdx(f *testing.F) {
	// Seed with valid raw LXIX and valid Puffin-wrapped LXIX plus malformed edge cases.
	cols := []ColumnDesc{
		{Path: "body", Kind: vec.KindString, LeafColIdx: 0},
		{Path: "status", Kind: vec.KindInt, LeafColIdx: 1},
	}
	src := SourceBinding{URI: "s3://b/seed.parquet", Size: 1 << 20, ETag: "seed"}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, cols, WriterOptions{Source: src})
	if err != nil {
		f.Fatal(err)
	}
	_ = w.AddPageDir(PageDirEntry{
		RowGroupIdx: 0, LeafColIdx: 0, PageVersion: 1,
		Pages: []PageLocation{{ByteOffset: 100, FirstRowInRG: 0, TotalPageBytes: 512, NumRows: 32}},
	})
	msgs := make([][]byte, 32)
	ints := make([]int64, 32)
	for i := range msgs {
		msgs[i] = fmt.Appendf(nil, "seed_token_%02d %s", i%4, strings.Repeat("abc ", 20))
		ints[i] = int64(200 + i%3)
	}
	_ = w.AddVBlock(VBlockInput{
		Rows: 32,
		Columns: []VBlockColumn{
			{ColID: 0, Strings: msgs},
			{ColID: 1, Ints: ints},
		},
	})
	_ = w.Close()
	raw := buf.Bytes()

	var puf bytes.Buffer
	_, _ = WritePuffin(&puf, raw, src, PuffinOptions{CompressFooter: true})

	f.Add(raw)
	f.Add(puf.Bytes())
	f.Add([]byte{})
	f.Add([]byte("LXIX"))
	f.Add([]byte("PFA1"))

	f.Fuzz(func(t *testing.T, data []byte) {
		ds := newDirectMemSource(data)
		ix, err := Open(context.Background(), ds, SourceBinding{}, 0, mem.NewBudget(8<<20, nil))
		if err == nil {
			_, _ = ix.PruneBlocks(context.Background(), part.FilterProbe{Hashes: []uint64{12345}}, 1, 0, nil)
			if ix.NumVBlocks() > 0 {
				var wi part.WordIndex
				_, _ = ix.WordDir(context.Background(), 0, 0, &wi)
				_, _ = ix.ResolvePages(0, []uint16{0}, []uint32{0})
			}
			_ = ix.Close()
		} else if !errors.Is(err, ErrSidecarInvalid) && !errors.Is(err, ErrUnsupportedVersion) && !errors.Is(err, ErrSourceMismatch) {
			var limErr *mem.LimitError
			if !errors.As(err, &limErr) {
				t.Fatalf("unexpected untyped Open error: %v", err)
			}
		}

		pix, perr := OpenPuffin(context.Background(), ds, SourceBinding{}, mem.NewBudget(8<<20, nil))
		if perr == nil {
			_ = pix.Close()
		}
	})
}
