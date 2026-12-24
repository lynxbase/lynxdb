package parquetpage_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/compress/snappy"
	"github.com/lynxbase/parquet-go/encoding/plain"
	"github.com/lynxbase/parquet-go/encoding/rle"
	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	ingestpq "github.com/lynxbase/lynxdb/pkg/ingest/parquet"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func tNull[T any](v T) thrift.Null[T] { return thrift.Null[T]{V: v, Valid: true} }

// directBytesSource implements part.DirectPartSource over an immutable slice.
type directBytesSource struct {
	data       []byte
	pinCalls   int
	prefetches int
}

var _ part.DirectPartSource = (*directBytesSource)(nil)

func (s *directBytesSource) ID() part.PartID {
	return part.PartID{Key: "mem/direct.parquet", Size: int64(len(s.data))}
}
func (s *directBytesSource) Size() int64             { return int64(len(s.data)) }
func (s *directBytesSource) IOPolicy() part.IOPolicy { return part.LocalIOPolicy() }
func (s *directBytesSource) Close() error            { return nil }
func (s *directBytesSource) DirectData() []byte      { return s.data }
func (s *directBytesSource) DirectBlocks() []byte    { return s.data }
func (s *directBytesSource) Advise(_, _ int)         {}
func (s *directBytesSource) PrefetchRanges(_ context.Context, _ []part.ByteRange) {
	s.prefetches++
}
func (s *directBytesSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	s.pinCalls++
	if off < 0 || length < 0 || off+length > int64(len(s.data)) {
		return part.SectionView{}, part.ErrCorrupt
	}

	return part.SectionView{Data: s.data[off : off+length]}, nil
}
func (s *directBytesSource) PinTail(_ context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	spec := hint.SpeculativeBytes
	if spec <= 0 || spec > int64(len(s.data)) {
		spec = int64(len(s.data))
	}
	off := int64(len(s.data)) - spec

	return part.SectionView{Data: s.data[off:]}, off, int64(len(s.data)), nil
}

// instrumentedRemoteSource implements part.PartSource, part.RangeInvalidator,
// and part.RangeReleaser with exact GET accounting, pin leak detection, and fault injection.
type instrumentedRemoteSource struct {
	raw []byte

	mu            sync.Mutex
	nextToken     uint64
	activePins    map[uint64]part.ByteRange
	prefetches    [][]part.ByteRange
	pinRanges     []part.ByteRange
	invalidations []part.ByteRange
	bytesPinned   int64

	corruptOnce func(off, length int64) bool
	corruptByte func(buf []byte)
	corrupted   map[[2]int64]bool
	invalidated map[[2]int64]bool
}

var (
	_ part.PartSource       = (*instrumentedRemoteSource)(nil)
	_ part.RangeInvalidator = (*instrumentedRemoteSource)(nil)
	_ part.RangeReleaser    = (*instrumentedRemoteSource)(nil)
)

func newInstrumentedRemoteSource(raw []byte) *instrumentedRemoteSource {
	return &instrumentedRemoteSource{
		raw:         bytes.Clone(raw),
		activePins:  make(map[uint64]part.ByteRange),
		corrupted:   make(map[[2]int64]bool),
		invalidated: make(map[[2]int64]bool),
	}
}

func (s *instrumentedRemoteSource) ID() part.PartID {
	return part.PartID{Key: "s3://bench/data.parquet", ETag: "etag-1", Size: int64(len(s.raw))}
}
func (s *instrumentedRemoteSource) Size() int64             { return int64(len(s.raw)) }
func (s *instrumentedRemoteSource) IOPolicy() part.IOPolicy { return part.LocalIOPolicy() }
func (s *instrumentedRemoteSource) Close() error            { return nil }

func (s *instrumentedRemoteSource) ReleaseRange(token uint64) {
	s.mu.Lock()
	delete(s.activePins, token)
	s.mu.Unlock()
}

func (s *instrumentedRemoteSource) InvalidateRange(off, length int64) {
	s.mu.Lock()
	s.invalidations = append(s.invalidations, part.ByteRange{Off: off, Len: length})
	s.invalidated[[2]int64{off, length}] = true
	s.mu.Unlock()
}

func (s *instrumentedRemoteSource) PrefetchRanges(_ context.Context, ranges []part.ByteRange) {
	s.mu.Lock()
	s.prefetches = append(s.prefetches, slices.Clone(ranges))
	s.mu.Unlock()
}

func (s *instrumentedRemoteSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > int64(len(s.raw)) {
		return part.SectionView{}, part.ErrCorrupt
	}
	buf := make([]byte, length)
	copy(buf, s.raw[off:off+length])

	s.mu.Lock()
	s.nextToken++
	tok := s.nextToken
	s.activePins[tok] = part.ByteRange{Off: off, Len: length}
	s.pinRanges = append(s.pinRanges, part.ByteRange{Off: off, Len: length})
	s.bytesPinned += length
	key := [2]int64{off, length}
	if s.corruptOnce != nil && s.corruptOnce(off, length) && !s.invalidated[key] && !s.corrupted[key] {
		s.corrupted[key] = true
		if s.corruptByte != nil {
			s.corruptByte(buf)
		} else if len(buf) > 0 {
			buf[len(buf)-1] ^= 0xff
		}
	}
	s.mu.Unlock()

	return part.SectionView{Data: buf, Releaser: s, Token: tok}, nil
}

func (s *instrumentedRemoteSource) PinTail(_ context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	spec := hint.SpeculativeBytes
	if spec <= 0 || spec > int64(len(s.raw)) {
		spec = int64(len(s.raw))
	}
	off := int64(len(s.raw)) - spec
	view, err := s.PinRange(context.Background(), off, spec)

	return view, off, int64(len(s.raw)), err
}

func (s *instrumentedRemoteSource) assertNoLeakedPins(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	n := len(s.activePins)
	s.mu.Unlock()
	if n != 0 {
		t.Fatalf("leaked %d active SectionView pins", n)
	}
}

// collectSink implements ingestpq.Sink for differential oracle comparison against pkg/ingest/parquet.
type collectSink struct {
	mu      sync.Mutex
	batches []*shred.Batch
}

func (c *collectSink) Batch() *shred.Batch { return shred.NewBatch(shred.Options{}) }
func (c *collectSink) Put(b *shred.Batch) error {
	c.mu.Lock()
	if b.Rows > 0 {
		c.batches = append(c.batches, b)
	}
	c.mu.Unlock()

	return nil
}

type bigIntVal string

func decodeVariantValue(t testing.TB, v []byte) any {
	t.Helper()
	text, err := variant.AppendJSON(nil, v)
	if err != nil {
		t.Fatalf("variant.AppendJSON: %v", err)
	}
	dec := json.NewDecoder(bytes.NewReader(text))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		t.Fatalf("json decode variant %q: %v", text, err)
	}

	return normalizeJSONNumbers(out)
}

func normalizeJSONNumbers(x any) any {
	switch v := x.(type) {
	case json.Number:
		s := v.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i
			}

			return bigIntVal(s)
		}
		f, _ := strconv.ParseFloat(s, 64)

		return f
	case []any:
		for i := range v {
			v[i] = normalizeJSONNumbers(v[i])
		}
	case map[string]any:
		for k := range v {
			v[k] = normalizeJSONNumbers(v[k])
		}
	}

	return x
}

func readOracleEvents(t testing.TB, raw []byte, binaryAsString bool) []map[string]any {
	t.Helper()
	sink := &collectSink{}
	_, err := ingestpq.Read(context.Background(), bytes.NewReader(raw), int64(len(raw)), ingestpq.Options{
		TimeFields:     []string{"_time", "timestamp", "@timestamp", "time", "ts"},
		Since:          math.MinInt64,
		At:             7,
		BinaryAsString: binaryAsString,
		Workers:        1,
	}, sink)
	if err != nil {
		t.Fatalf("ingestpq.Read: %v", err)
	}

	var out []map[string]any
	for _, b := range sink.batches {
		rows := make([]map[string]any, b.Rows)
		for i := range rows {
			rows[i] = map[string]any{"_time": b.Times[i]}
		}
		for _, col := range b.Columns() {
			for i := 0; i < col.Count; i++ {
				var v any
				switch col.Kind {
				case vec.KindBool:
					v = col.Bools[i] == 1
				case vec.KindInt:
					v = col.Ints[i]
				case vec.KindFloat:
					v = col.Floats[i]
				case vec.KindString:
					v = string(col.Bytes(i))
				case vec.KindVariant:
					v = decodeVariantValue(t, col.Bytes(i))
				}
				rows[col.Row(i)][col.Path] = v
			}
		}
		out = append(out, rows...)
	}

	return out
}

func extractColumnValue(t testing.TB, c *vec.Column, row int) (any, bool) {
	t.Helper()
	if !c.IsValid(row) {
		return nil, false
	}
	switch c.Kind {
	case vec.KindBool:
		return c.Bool(row), true
	case vec.KindInt:
		return c.Int(row), true
	case vec.KindFloat:
		return c.Float(row), true
	case vec.KindString:
		return string(c.Bytes(row)), true
	case vec.KindVariant:
		return decodeVariantValue(t, c.Bytes(row)), true
	default:
		return nil, false
	}
}

func equalValues(a, b any) bool {
	if fa, ok := a.(float64); ok {
		if fb, ok := b.(float64); ok {
			if math.IsNaN(fa) && math.IsNaN(fb) {
				return true
			}

			return math.Float64bits(fa) == math.Float64bits(fb)
		}
	}

	return reflect.DeepEqual(a, b)
}

func openParquetMeta(t testing.TB, raw []byte) *format.FileMetaData {
	t.Helper()
	pf, err := parquet.OpenFile(bytes.NewReader(raw), int64(len(raw)), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		t.Fatalf("parquet.OpenFile: %v", err)
	}

	return pf.Metadata()
}

// TestDifferentialOracleRealFixtures verifies bit-exact parity between
// parquetpage.Reader and pkg/ingest/parquet.Read across every real-world
// Parquet writer fixture in pkg/ingest/parquet/testdata (DuckDB Zstd, PyArrow
// v1/v2 Gzip/Brotli, ClickHouse, Polars, Spark INT96, Hadoop/Raw LZ4, nested
// LIST/MAP, Impala nullable, and BinaryAsString).
func TestDifferentialOracleRealFixtures(t *testing.T) {
	t.Parallel()

	base := filepath.Join("..", "..", "ingest", "parquet", "testdata")
	fixtures := []struct {
		rel            string
		binaryAsString bool
	}{
		{rel: "duckdb.parquet"},
		{rel: "pyarrow.parquet"},
		{rel: "pyarrow-v1-gzip.parquet"},
		{rel: "pyarrow-brotli.parquet"},
		{rel: "clickhouse.parquet"},
		{rel: "polars.parquet"},
		{rel: filepath.Join("parquet-testing", "alltypes_plain.parquet"), binaryAsString: false},
		{rel: filepath.Join("parquet-testing", "alltypes_plain.parquet"), binaryAsString: true},
		{rel: filepath.Join("parquet-testing", "int96_from_spark.parquet")},
		{rel: filepath.Join("parquet-testing", "hadoop_lz4_compressed.parquet")},
		{rel: filepath.Join("parquet-testing", "non_hadoop_lz4_compressed.parquet")},
		{rel: filepath.Join("parquet-testing", "nested_lists.snappy.parquet")},
		{rel: filepath.Join("parquet-testing", "old_list_structure.parquet")},
		{rel: filepath.Join("parquet-testing", "repeated_no_annotation.parquet")},
		{rel: filepath.Join("parquet-testing", "nullable.impala.parquet")},
	}

	for _, tc := range fixtures {
		name := tc.rel
		if tc.binaryAsString {
			name += "_binAsStr"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw, err := os.ReadFile(filepath.Join(base, tc.rel))
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			oracle := readOracleEvents(t, raw, tc.binaryAsString)
			meta := openParquetMeta(t, raw)
			schema, err := parquetpage.SchemaFromFileMetaData(meta, tc.binaryAsString)
			if err != nil {
				t.Fatalf("SchemaFromFileMetaData: %v", err)
			}

			chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), int64(len(raw)), meta, schema)
			if err != nil {
				t.Fatalf("SynthesizeFile: %v", err)
			}

			// Verify every synthesized ChunkMeta round-trips through lxidx.EncodePageDir / DecodePageDir.
			var pdEntries []lxidx.PageDirEntry
			for rgIdx := range chunks {
				for colIdx := range chunks[rgIdx] {
					pdEntries = append(pdEntries, chunks[rgIdx][colIdx].PageDirEntry())
				}
			}
			encPD, err := lxidx.EncodePageDir(nil, pdEntries)
			if err != nil {
				t.Fatalf("EncodePageDir: %v", err)
			}
			pd, err := lxidx.DecodePageDir(encPD, uint32(len(meta.RowGroups)), nil)
			if err != nil {
				t.Fatalf("DecodePageDir: %v", err)
			}

			// Identify non-overlapping logical sources (skipping gathered duplicates like host.name in duckdb.parquet).
			pathCount := map[string]int{}
			for _, src := range schema.Sources() {
				pathCount[src.Path]++
			}

			remote := newInstrumentedRemoteSource(raw)
			rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{
				BinaryAsString: tc.binaryAsString,
			})
			defer rdr.Close()

			rowOffset := 0
			for rgIdx, rg := range meta.RowGroups {
				rgNumRows := int(rg.NumRows)
				if rgNumRows == 0 {
					continue
				}
				// Test multiple row subsets: all rows, boundary rows [0, R-1], single middle row.
				subsets := [][]uint32{
					makeSeqRows(rgNumRows),
					{0},
					{uint32(rgNumRows - 1)},
				}
				if rgNumRows > 2 {
					subsets = append(subsets, []uint32{0, uint32(rgNumRows / 2), uint32(rgNumRows - 1)})
				}

				for _, targetRows := range subsets {
					// Decode all unique logical columns in one batched DecodeColumns call.
					var (
						reqNodes []*parquetpage.Node
						spans    []lxidx.PageSpan
						outCols  []*vec.Column
					)
					for _, src := range schema.Sources() {
						if pathCount[src.Path] > 1 {
							continue
						}
						reqNodes = append(reqNodes, src)
						for _, lf := range src.Leaves {
							// Also exercise PageDir.ResolveRowsInto when rows fit uint16.
							if rgNumRows <= math.MaxUint16 {
								u16 := make([]uint16, len(targetRows))
								for i, r := range targetRows {
									u16[i] = uint16(r)
								}
								sp, _, rerr := pd.ResolveRowsInto(uint32(rgIdx), 0, u16, []uint32{lf.ColIdx}, nil, nil)
								if rerr != nil {
									t.Fatalf("ResolveRowsInto: %v", rerr)
								}
								if len(sp) != 1 {
									t.Fatalf("ResolveRowsInto leaf %d: got %d spans, want 1", lf.ColIdx, len(sp))
								}
								spans = append(spans, sp[0])
							} else {
								spans = append(spans, chunks[rgIdx][lf.ColIdx].PageSpan())
							}
						}
						outCols = append(outCols, &vec.Column{})
					}

					_, err := rdr.DecodeColumns(context.Background(), spans, targetRows, outCols)
					if err != nil {
						t.Fatalf("DecodeColumns rg=%d rows=%v: %v", rgIdx, targetRows, err)
					}
					remote.assertNoLeakedPins(t)

					for ci, node := range reqNodes {
						col := outCols[ci]
						if col.Rows != len(targetRows) {
							t.Fatalf("col %s: got %d rows, want %d", node.Path, col.Rows, len(targetRows))
						}
						for ri, rgRow := range targetRows {
							ev := oracle[rowOffset+int(rgRow)]
							got, ok := extractColumnValue(t, col, ri)
							if node.Shape == parquetpage.ShapeMap {
								// Oracle shreds top-level MAP entries into dotted "path.<key>" fields.
								wantMap := extractMapFromOracle(ev, node.Path)
								if !ok {
									if len(wantMap) != 0 {
										t.Fatalf("col %s row %d: got null, want map %v", node.Path, rgRow, wantMap)
									}

									continue
								}
								gotMap, isMap := got.(map[string]any)
								if !isMap {
									t.Fatalf("col %s row %d: got %T (%v), want map", node.Path, rgRow, got, got)
								}
								flatGot := map[string]any{}
								flattenDotted(gotMap, "", flatGot)
								if len(wantMap) == 0 && len(flatGot) == 0 {
									continue
								}
								if !reflect.DeepEqual(flatGot, wantMap) {
									t.Fatalf("col %s row %d map mismatch:\n got  %#v\n want %#v", node.Path, rgRow, flatGot, wantMap)
								}

								continue
							}

							want, hasWant := ev[node.Path]
							if ok != hasWant {
								t.Fatalf("col %s row %d presence mismatch: got (%v,%v) want (%v,%v)", node.Path, rgRow, got, ok, want, hasWant)
							}
							if ok && !equalValues(got, want) {
								t.Fatalf("col %s row %d value mismatch: got %#v (%T), want %#v (%T)", node.Path, rgRow, got, got, want, want)
							}
						}
					}
				}
				rowOffset += rgNumRows
			}
		})
	}
}

func extractMapFromOracle(ev map[string]any, mapPath string) map[string]any {
	prefix := mapPath + "."
	out := map[string]any{}
	for k, v := range ev {
		if strings.HasPrefix(k, prefix) {
			rest := k[len(prefix):]
			// Handle nested maps (e.g. a.a.1 -> {"a":{"1":true}}) or flat map keys (m.host.name -> {"host.name":"web-1"}).
			out[rest] = v
		}
	}
	// Flatten nested map representations recursively for comparison with dotted oracle keys.
	return out
}

// flattenMapForOracle flattens nested maps (e.g. nested_maps.snappy.parquet) to dotted keys if needed.
func flattenDotted(m map[string]any, prefix string, dst map[string]any) {
	for k, v := range m {
		full := k
		if prefix != "" {
			full = prefix + "." + k
		}
		if sub, ok := v.(map[string]any); ok {
			flattenDotted(sub, full, dst)
		} else {
			dst[full] = v
		}
	}
}

func makeSeqRows(n int) []uint32 {
	out := make([]uint32, n)
	for i := range n {
		out[i] = uint32(i)
	}

	return out
}

// TestNestedMapNestedOracle specifically verifies nested MAP<STRING, MAP<STRING, BOOL>>
// matches pkg/ingest/parquet.Read when flattened to dotted paths.
func TestNestedMapMultiLevel(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("..", "..", "ingest", "parquet", "testdata", "parquet-testing", "nested_maps.snappy.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	meta := openParquetMeta(t, raw)
	schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), int64(len(raw)), meta, schema)
	if err != nil {
		t.Fatal(err)
	}
	nodeA, ok := schema.ByPath("a")
	if !ok {
		t.Fatal("missing node a")
	}
	var spans []lxidx.PageSpan
	for _, lf := range nodeA.Leaves {
		spans = append(spans, chunks[0][lf.ColIdx].PageSpan())
	}
	rdr := parquetpage.NewReader(newInstrumentedRemoteSource(raw), schema, parquetpage.DecodeOptions{})
	defer rdr.Close()

	wantRows := []map[string]any{
		{"a": map[string]any{"1": true, "2": false}},
		{"b": map[string]any{"1": true}},
		{},
		{"d": map[string]any{}},
		{"e": map[string]any{"1": true}},
		{"f": map[string]any{"3": true, "4": false, "5": true}},
	}
	rows := makeSeqRows(len(wantRows))
	out := []*vec.Column{{}}
	if _, err := rdr.DecodeColumns(context.Background(), spans, rows, out); err != nil {
		t.Fatal(err)
	}
	for i, want := range wantRows {
		got, valid := extractColumnValue(t, out[0], i)
		if !valid {
			t.Fatalf("row %d: got null, want %v", i, want)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("row %d: got %#v, want %#v", i, got, want)
		}
	}
}

// TestV1SplitRowsFlagRowSpanPrev constructs a real Parquet v1 file (no OffsetIndex)
// containing nested OTel MAP<STRING, STRING> and LIST<STRING> columns whose
// values are intentionally split across 2 and 3 consecutive DATA_PAGE (v1) pages,
// triggering FlagRowSpanPrev on both 2-page and 3-page spans.
//
// It verifies:
//  1. Single-pass Synthesizer detects FlagRowSpanPrev accurately across 2-page and 3-page splits.
//  2. Differential parity against pkg/ingest/parquet.Read on 1-row, 10-row, boundary [0, R-1],
//     every-17th-row, and dense subsets.
//  3. Parity across both full ChunkMeta.PageSpan() and lxidx.PageDir.ResolveRowsInto().
func TestV1SplitRowsFlagRowSpanPrev(t *testing.T) {
	t.Parallel()

	raw, wantRows := buildV1SplitRowParquetFixture(t)
	oracle := readOracleEvents(t, raw, false)
	if len(oracle) != len(wantRows) {
		t.Fatalf("oracle rows %d != %d", len(oracle), len(wantRows))
	}

	meta := openParquetMeta(t, raw)
	// Confirm this is a legacy v1 file with zero native OffsetIndexes.
	for rgIdx := range meta.RowGroups {
		for colIdx := range meta.RowGroups[rgIdx].Columns {
			if meta.RowGroups[rgIdx].Columns[colIdx].OffsetIndexOffset > 0 {
				t.Fatalf("expected legacy v1 fixture without OffsetIndex")
			}
		}
	}

	schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		t.Fatalf("SchemaFromFileMetaData: %v", err)
	}
	chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), int64(len(raw)), meta, schema)
	if err != nil {
		t.Fatalf("SynthesizeFile: %v", err)
	}

	// Verify FlagRowSpanPrev was set on both the MAP leaves and LIST leaf, including
	// a 3-page span (two consecutive FlagRowSpanPrev pages where the middle page has NumRows==0).
	attrsNode, ok := schema.ByPath("attrs")
	if !ok || attrsNode.Shape != parquetpage.ShapeMap {
		t.Fatalf("missing attrs MAP node")
	}
	tagsNode, ok := schema.ByPath("tags")
	if !ok || tagsNode.Shape != parquetpage.ShapeList {
		t.Fatalf("missing tags LIST node")
	}

	assertHasMultiPageSpan := func(name string, cm parquetpage.ChunkMeta) {
		t.Helper()
		spanPages := 0
		zeroRowSpanPages := 0
		for _, p := range cm.Pages {
			if p.Flags&lxidx.FlagRowSpanPrev != 0 {
				spanPages++
				if p.NumRows == 0 {
					zeroRowSpanPages++
				}
			}
		}
		if spanPages < 2 || zeroRowSpanPages < 1 {
			t.Fatalf("%s: expected multi-page FlagRowSpanPrev including 3-page span (NumRows==0), got spanPages=%d zeroRowSpanPages=%d pages=%+v",
				name, spanPages, zeroRowSpanPages, cm.Pages)
		}
	}
	assertHasMultiPageSpan("attrs.key", chunks[0][attrsNode.Leaves[0].ColIdx])
	assertHasMultiPageSpan("attrs.val", chunks[0][attrsNode.Leaves[1].ColIdx])
	assertHasMultiPageSpan("tags.elem", chunks[0][tagsNode.Leaves[0].ColIdx])

	// Encode into lxidx.PageDir and decode back to verify full .lxidx integration.
	entries := make([]lxidx.PageDirEntry, len(chunks[0]))
	for i := range chunks[0] {
		entries[i] = chunks[0][i].PageDirEntry()
	}
	rawPD, err := lxidx.EncodePageDir(nil, entries)
	if err != nil {
		t.Fatalf("EncodePageDir: %v", err)
	}
	pd, err := lxidx.DecodePageDir(rawPD, 1, nil)
	if err != nil {
		t.Fatalf("DecodePageDir: %v", err)
	}

	numRows := len(wantRows)
	// Row 5 is our 2-page split row, Row 12 is our 3-page split row!
	every17 := make([]uint32, 0, numRows/17+1)
	for r := 0; r < numRows; r += 17 {
		every17 = append(every17, uint32(r))
	}
	rng := rand.New(rand.NewSource(42))
	rand10Map := map[uint32]bool{}
	var rand10 []uint32
	for len(rand10) < 10 {
		v := uint32(rng.Intn(numRows))
		if !rand10Map[v] {
			rand10Map[v] = true
			rand10 = append(rand10, v)
		}
	}
	slices.Sort(rand10)

	subsets := []struct {
		name string
		rows []uint32
	}{
		{name: "single_row_0", rows: []uint32{0}},
		{name: "single_row_last", rows: []uint32{uint32(numRows - 1)}},
		{name: "single_2page_split_row5", rows: []uint32{5}},
		{name: "single_after_2page_split_row6", rows: []uint32{6}},
		{name: "single_3page_split_row12", rows: []uint32{12}},
		{name: "single_after_3page_split_row13", rows: []uint32{13}},
		{name: "boundaries_0_and_last", rows: []uint32{0, uint32(numRows - 1)}},
		{name: "random_10", rows: rand10},
		{name: "every_17th", rows: every17},
		{name: "dense_all", rows: makeSeqRows(numRows)},
		{name: "duplicate_rows", rows: []uint32{5, 5, 12, 12, 13}},
	}

	for _, usePageDir := range []bool{false, true} {
		mode := "full_chunk_span"
		if usePageDir {
			mode = "lxidx_pagedir_resolved"
		}
		t.Run(mode, func(t *testing.T) {
			remote := newInstrumentedRemoteSource(raw)
			rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{})
			defer rdr.Close()

			idNode, _ := schema.ByPath("id")
			leafCols := []uint32{
				idNode.Leaves[0].ColIdx,
				attrsNode.Leaves[0].ColIdx,
				attrsNode.Leaves[1].ColIdx,
				tagsNode.Leaves[0].ColIdx,
			}

			for _, sub := range subsets {
				var spans []lxidx.PageSpan
				if usePageDir {
					u16 := make([]uint16, len(sub.rows))
					for i, r := range sub.rows {
						u16[i] = uint16(r)
					}
					var err error
					spans, _, err = pd.ResolveRowsInto(0, 0, u16, leafCols, nil, nil)
					if err != nil {
						t.Fatalf("%s ResolveRowsInto: %v", sub.name, err)
					}
				} else {
					for _, lc := range leafCols {
						spans = append(spans, chunks[0][lc].PageSpan())
					}
				}

				outCols := []*vec.Column{{}, {}, {}} // id, attrs (MAP), tags (LIST)
				if _, err := rdr.DecodeColumns(context.Background(), spans, sub.rows, outCols); err != nil {
					t.Fatalf("%s DecodeColumns: %v", sub.name, err)
				}
				remote.assertNoLeakedPins(t)

				for ri, rgRow := range sub.rows {
					ev := oracle[int(rgRow)]
					// Check id
					gotID, ok := extractColumnValue(t, outCols[0], ri)
					if !ok || gotID != int64(rgRow) {
						t.Fatalf("%s row %d id: got (%v,%v), want %d", sub.name, rgRow, gotID, ok, rgRow)
					}
					// Check attrs MAP
					gotAttrs, ok := extractColumnValue(t, outCols[1], ri)
					wantAttrs := extractMapFromOracle(ev, "attrs")
					if !ok {
						if len(wantAttrs) != 0 {
							t.Fatalf("%s row %d attrs: got null, want %v", sub.name, rgRow, wantAttrs)
						}
					} else if !reflect.DeepEqual(gotAttrs, wantAttrs) {
						t.Fatalf("%s row %d attrs mismatch:\n got  %#v\n want %#v", sub.name, rgRow, gotAttrs, wantAttrs)
					}
					// Check tags LIST
					gotTags, ok := extractColumnValue(t, outCols[2], ri)
					wantTags, hasTags := ev["tags"]
					if ok != hasTags {
						t.Fatalf("%s row %d tags presence: got (%v,%v) want (%v,%v)", sub.name, rgRow, gotTags, ok, wantTags, hasTags)
					}
					if ok && !reflect.DeepEqual(gotTags, wantTags) {
						t.Fatalf("%s row %d tags mismatch:\n got  %#v\n want %#v", sub.name, rgRow, gotTags, wantTags)
					}
				}
			}
		})
	}
}

type splitRowRecord struct {
	id    int64
	attrs map[string]string
	tags  []string
}

// buildV1SplitRowParquetFixture crafts a valid legacy Parquet v1 file (Zstd compressed,
// NO native OffsetIndex) with explicit multi-page DATA_PAGE (v1) splits:
//   - Row 5 spans 2 consecutive pages in attrs.key, attrs.val, and tags.elem.
//   - Row 12 spans 3 consecutive pages (middle page has NumRows == 0, FlagRowSpanPrev) in all three.
func buildV1SplitRowParquetFixture(t testing.TB) ([]byte, []splitRowRecord) {
	t.Helper()
	const numRows = 40
	rows := make([]splitRowRecord, numRows)
	for r := range numRows {
		rec := splitRowRecord{id: int64(r)}
		switch r {
		case 5:
			// 2-page split row (12 entries -> split 6 + 6 across pages).
			rec.attrs = make(map[string]string, 12)
			rec.tags = make([]string, 12)
			for j := range 12 {
				k := fmt.Sprintf("k2_%02d", j)
				rec.attrs[k] = fmt.Sprintf("val_2page_row5_%02d", j)
				rec.tags[j] = fmt.Sprintf("tag_2page_%02d", j)
			}
		case 12:
			// 3-page split row (24 entries -> split 8 + 8 + 8 across 3 pages; middle page has 0 new rows).
			rec.attrs = make(map[string]string, 24)
			rec.tags = make([]string, 24)
			for j := range 24 {
				k := fmt.Sprintf("k3_%02d", j)
				rec.attrs[k] = fmt.Sprintf("val_3page_row12_%02d", j)
				rec.tags[j] = fmt.Sprintf("tag_3page_%02d", j)
			}
		case 18:
			// Empty map and empty list.
			rec.attrs = map[string]string{}
			rec.tags = []string{}
		case 25:
			// Null map and null list.
			rec.attrs = nil
			rec.tags = nil
		default:
			rec.attrs = map[string]string{
				"svc": fmt.Sprintf("svc-%d", r%4),
				"env": "prod",
			}
			rec.tags = []string{fmt.Sprintf("t%d", r), "common"}
		}
		rows[r] = rec
	}

	// Build Parquet schema:
	//   root (3 children):
	//     0: id (REQUIRED INT64)
	//     1: attrs (OPTIONAL MAP<STRING, STRING>):
	//          key_value (REPEATED, 2 children):
	//            key (REQUIRED BYTE_ARRAY STRING) -> maxDef=2, maxRep=1
	//            value (OPTIONAL BYTE_ARRAY STRING) -> maxDef=3, maxRep=1
	//     2: tags (OPTIONAL LIST<STRING>):
	//          list (REPEATED, 1 child):
	//            element (OPTIONAL BYTE_ARRAY STRING) -> maxDef=3, maxRep=1
	var proto thrift.CompactProtocol
	strType := format.LogicalType{Value: &format.StringType{}}
	mapType := format.LogicalType{Value: &format.MapType{}}
	listType := format.LogicalType{Value: &format.ListType{}}
	schemaElems := []format.SchemaElement{
		{Name: "schema", NumChildren: tNull(int32(3))},
		{Name: "id", Type: tNull(format.Int64), RepetitionType: tNull(format.Required)},
		{Name: "attrs", RepetitionType: tNull(format.Optional), NumChildren: tNull(int32(1)), LogicalType: mapType},
		{Name: "key_value", RepetitionType: tNull(format.Repeated), NumChildren: tNull(int32(2))},
		{Name: "key", Type: tNull(format.ByteArray), RepetitionType: tNull(format.Required), LogicalType: strType},
		{Name: "value", Type: tNull(format.ByteArray), RepetitionType: tNull(format.Optional), LogicalType: strType},
		{Name: "tags", RepetitionType: tNull(format.Optional), NumChildren: tNull(int32(1)), LogicalType: listType},
		{Name: "list", RepetitionType: tNull(format.Repeated), NumChildren: tNull(int32(1))},
		{Name: "element", Type: tNull(format.ByteArray), RepetitionType: tNull(format.Optional), LogicalType: strType},
	}

	zenc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer zenc.Close()

	encodeV1Page := func(codec format.CompressionCodec, maxRep, maxDef int, reps, defs []uint8, enc format.Encoding, valPayload []byte, numVals int) []byte {
		var body []byte
		if maxRep > 0 {
			re := &rle.Encoding{BitWidth: 1}
			if maxRep >= 2 {
				re.BitWidth = 2
			}
			eb, err := re.EncodeLevels(nil, reps)
			if err != nil {
				t.Fatal(err)
			}
			body = binary.LittleEndian.AppendUint32(body, uint32(len(eb)))
			body = append(body, eb...)
		}
		if maxDef > 0 {
			bw := 1
			if maxDef >= 2 {
				bw = 2
			}
			de := &rle.Encoding{BitWidth: bw}
			eb, err := de.EncodeLevels(nil, defs)
			if err != nil {
				t.Fatal(err)
			}
			body = binary.LittleEndian.AppendUint32(body, uint32(len(eb)))
			body = append(body, eb...)
		}
		body = append(body, valPayload...)
		uncompSize := len(body)
		comp := body
		if codec == format.Zstd {
			comp = zenc.EncodeAll(body, nil)
		}
		hdr := format.PageHeader{
			Type:                 format.DataPage,
			UncompressedPageSize: int32(uncompSize),
			CompressedPageSize:   int32(len(comp)),
			CRC:                  int32(crc32.ChecksumIEEE(comp)),
			DataPageHeader: tNull(format.DataPageHeader{
				NumValues:               int32(numVals),
				Encoding:                enc,
				DefinitionLevelEncoding: format.RLE,
				RepetitionLevelEncoding: format.RLE,
			}),
		}
		hdrBytes, err := thrift.Marshal(&proto, &hdr)
		if err != nil {
			t.Fatal(err)
		}

		return append(hdrBytes, comp...)
	}

	var fileBuf bytes.Buffer
	fileBuf.WriteString("PAR1")

	// 1. Write id column (2 pages of 20 INT64 values each, Zstd).
	idStart := int64(fileBuf.Len())
	var idUncomp int64
	for p := range 2 {
		var vp []byte
		for r := p * 20; r < (p+1)*20; r++ {
			vp = binary.LittleEndian.AppendUint64(vp, uint64(rows[r].id))
		}
		pageBytes := encodeV1Page(format.Zstd, 0, 0, nil, nil, format.Plain, vp, 20)
		idUncomp += int64(len(vp)) + 32
		fileBuf.Write(pageBytes)
	}
	idComp := int64(fileBuf.Len()) - idStart

	// Collect full streams for attrs.key, attrs.value, and tags.element.
	type lvStream struct {
		reps []uint8
		defs []uint8
		vals [][]byte
	}
	var keySt, valSt, tagSt lvStream
	// Track entry indices where row 5 and row 12 begin so we can cut pages right in the middle!
	var row5KeyAt, row12KeyAt, row5TagAt, row12TagAt int
	for r, rec := range rows {
		if r == 5 {
			row5KeyAt = len(keySt.reps)
			row5TagAt = len(tagSt.reps)
		}
		if r == 12 {
			row12KeyAt = len(keySt.reps)
			row12TagAt = len(tagSt.reps)
		}
		switch {
		case rec.attrs == nil:
			keySt.reps = append(keySt.reps, 0)
			keySt.defs = append(keySt.defs, 0)
			valSt.reps = append(valSt.reps, 0)
			valSt.defs = append(valSt.defs, 0)
		case len(rec.attrs) == 0:
			keySt.reps = append(keySt.reps, 0)
			keySt.defs = append(keySt.defs, 1)
			valSt.reps = append(valSt.reps, 0)
			valSt.defs = append(valSt.defs, 1)
		default:
			keys := make([]string, 0, len(rec.attrs))
			for k := range rec.attrs {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			for i, k := range keys {
				rep := uint8(1)
				if i == 0 {
					rep = 0
				}
				keySt.reps = append(keySt.reps, rep)
				keySt.defs = append(keySt.defs, 2)
				keySt.vals = append(keySt.vals, []byte(k))

				valSt.reps = append(valSt.reps, rep)
				valSt.defs = append(valSt.defs, 3)
				valSt.vals = append(valSt.vals, []byte(rec.attrs[k]))
			}
		}

		switch {
		case rec.tags == nil:
			tagSt.reps = append(tagSt.reps, 0)
			tagSt.defs = append(tagSt.defs, 0)
		case len(rec.tags) == 0:
			tagSt.reps = append(tagSt.reps, 0)
			tagSt.defs = append(tagSt.defs, 1)
		default:
			for i, tg := range rec.tags {
				rep := uint8(1)
				if i == 0 {
					rep = 0
				}
				tagSt.reps = append(tagSt.reps, rep)
				tagSt.defs = append(tagSt.defs, 3)
				tagSt.vals = append(tagSt.vals, []byte(tg))
			}
		}
	}

	writeSplitStringChunk := func(st lvStream, maxDef int, cuts []int) (startOff, compSize int64) {
		startOff = int64(fileBuf.Len())
		valIdx := 0
		prev := 0
		allCuts := append(slices.Clone(cuts), len(st.reps))
		for _, end := range allCuts {
			if end <= prev {
				continue
			}
			var vp []byte
			for i := prev; i < end; i++ {
				if int(st.defs[i]) == maxDef {
					b := st.vals[valIdx]
					valIdx++
					vp = plain.AppendByteArray(vp, b)
				}
			}
			pageBytes := encodeV1Page(format.Zstd, 1, maxDef, st.reps[prev:end], st.defs[prev:end], format.Plain, vp, end-prev)
			fileBuf.Write(pageBytes)
			prev = end
		}
		compSize = int64(fileBuf.Len()) - startOff

		return startOff, compSize
	}

	// Cut attrs.key at middle of row 5 (row5+6), and 3-way inside row 12 (row12+8, row12+16).
	keyCuts := []int{row5KeyAt + 6, row12KeyAt + 8, row12KeyAt + 16, row12KeyAt + 28}
	// Cut attrs.val at DIFFERENT offsets inside row 5 (row5+4) and row 12 (row12+5, row12+14)
	// to verify independent page boundaries between MAP key and value chunks!
	valCuts := []int{row5KeyAt + 4, row12KeyAt + 5, row12KeyAt + 14, row12KeyAt + 30}
	tagCuts := []int{row5TagAt + 5, row12TagAt + 7, row12TagAt + 15, row12TagAt + 27}

	keyOff, keyComp := writeSplitStringChunk(keySt, 2, keyCuts)
	valOff, valComp := writeSplitStringChunk(valSt, 3, valCuts)
	tagOff, tagComp := writeSplitStringChunk(tagSt, 3, tagCuts)

	meta := format.FileMetaData{
		Version: 1,
		Schema:  schemaElems,
		NumRows: numRows,
		RowGroups: []format.RowGroup{{
			NumRows: numRows,
			Columns: []format.ColumnChunk{
				{
					MetaData: format.ColumnMetaData{
						Type:                  format.Int64,
						Encoding:              []format.Encoding{format.Plain},
						PathInSchema:          []string{"id"},
						Codec:                 format.Zstd,
						NumValues:             numRows,
						TotalUncompressedSize: idUncomp,
						TotalCompressedSize:   idComp,
						DataPageOffset:        idStart,
					},
				},
				{
					MetaData: format.ColumnMetaData{
						Type:                  format.ByteArray,
						Encoding:              []format.Encoding{format.Plain, format.RLE},
						PathInSchema:          []string{"attrs", "key_value", "key"},
						Codec:                 format.Zstd,
						NumValues:             int64(len(keySt.reps)),
						TotalUncompressedSize: keyComp * 2,
						TotalCompressedSize:   keyComp,
						DataPageOffset:        keyOff,
					},
				},
				{
					MetaData: format.ColumnMetaData{
						Type:                  format.ByteArray,
						Encoding:              []format.Encoding{format.Plain, format.RLE},
						PathInSchema:          []string{"attrs", "key_value", "value"},
						Codec:                 format.Zstd,
						NumValues:             int64(len(valSt.reps)),
						TotalUncompressedSize: valComp * 2,
						TotalCompressedSize:   valComp,
						DataPageOffset:        valOff,
					},
				},
				{
					MetaData: format.ColumnMetaData{
						Type:                  format.ByteArray,
						Encoding:              []format.Encoding{format.Plain, format.RLE},
						PathInSchema:          []string{"tags", "list", "element"},
						Codec:                 format.Zstd,
						NumValues:             int64(len(tagSt.reps)),
						TotalUncompressedSize: tagComp * 2,
						TotalCompressedSize:   tagComp,
						DataPageOffset:        tagOff,
					},
				},
			},
		}},
	}
	footerBytes, err := thrift.Marshal(&proto, &meta)
	if err != nil {
		t.Fatal(err)
	}
	fileBuf.Write(footerBytes)
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(footerBytes)))
	fileBuf.Write(lenBuf[:])
	fileBuf.WriteString("PAR1")

	return fileBuf.Bytes(), rows
}

// TestDictFallbackAndSingleEntryDict tests dictionary-encoded chunks that fall
// back mid-chunk to PLAIN pages, as well as a single-entry dictionary (bitWidth=0),
// and verifies native OffsetIndex cross-checking on v2 files.
func TestDictFallbackAndNativeOffsetIndex(t *testing.T) {
	t.Parallel()

	type row struct {
		ID       int64  `parquet:"id"`
		Service  string `parquet:"service,dict"`
		Single   string `parquet:"single,dict"`
		Body     string `parquet:"body,dict"` // high cardinality -> triggers dict -> PLAIN fallback
		Nullable *int64 `parquet:"nullable,optional"`
	}

	const numRows = 6000
	data := make([]row, numRows)
	for i := range numRows {
		var nul *int64
		if i%3 != 0 && !(i >= 1500 && i < 2500) { // middle all-null page region
			v := int64(i * 10)
			nul = &v
		}
		body := fmt.Sprintf("svc=%d unique-payload-%06d-padding-to-exceed-dict-page-limit", i%5, i)
		if i < 500 {
			body = fmt.Sprintf("repeated-dict-val-%d", i%10)
		}
		data[i] = row{
			ID:       int64(i),
			Service:  fmt.Sprintf("service-%d", i%6),
			Single:   "constant-only-dict-entry",
			Body:     body,
			Nullable: nul,
		}
	}

	for _, tc := range []struct {
		name string
		opts []parquet.WriterOption
	}{
		{
			name: "v1_zstd_dict_fallback",
			opts: []parquet.WriterOption{
				parquet.Compression(&parquet.Zstd),
				parquet.DataPageVersion(1),
				parquet.PageBufferSize(4096),
			},
		},
		{
			name: "v2_snappy_with_offset_index",
			opts: []parquet.WriterOption{
				parquet.Compression(&parquet.Snappy),
				parquet.DataPageVersion(2),
				parquet.PageBufferSize(4096),
			},
		},
		{
			name: "v2_lz4raw",
			opts: []parquet.WriterOption{
				parquet.Compression(&parquet.Lz4Raw),
				parquet.DataPageVersion(2),
				parquet.PageBufferSize(4096),
			},
		},
		{
			name: "v1_uncompressed",
			opts: []parquet.WriterOption{
				parquet.Compression(&parquet.Uncompressed),
				parquet.DataPageVersion(1),
				parquet.PageBufferSize(4096),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			w := parquet.NewGenericWriter[row](&buf, tc.opts...)
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			raw := buf.Bytes()
			oracle := readOracleEvents(t, raw, false)
			meta := openParquetMeta(t, raw)
			schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
			if err != nil {
				t.Fatal(err)
			}
			chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), int64(len(raw)), meta, schema)
			if err != nil {
				t.Fatalf("SynthesizeFile: %v", err)
			}

			remote := newInstrumentedRemoteSource(raw)
			rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{})
			defer rdr.Close()

			// Decode rows spanning both early dict pages and late PLAIN fallback pages.
			targetRows := []uint32{0, 17, 250, 499, 1800, 3200, 4999, numRows - 1}
			spans := make([]lxidx.PageSpan, len(chunks[0]))
			outCols := make([]*vec.Column, len(chunks[0]))
			for i := range chunks[0] {
				spans[i] = chunks[0][i].PageSpan()
				outCols[i] = &vec.Column{}
			}
			st1, err := rdr.DecodeColumns(context.Background(), spans, targetRows, outCols)
			if err != nil {
				t.Fatalf("DecodeColumns: %v", err)
			}
			remote.assertNoLeakedPins(t)
			if st1.RowsDecoded != len(targetRows) {
				t.Fatalf("RowsDecoded=%d want %d", st1.RowsDecoded, len(targetRows))
			}

			leaves := schema.Leaves()
			for ci, lf := range leaves {
				for ri, rgRow := range targetRows {
					got, ok := extractColumnValue(t, outCols[ci], ri)
					want, hasWant := oracle[int(rgRow)][lf.Path]
					if ok != hasWant || (ok && !equalValues(got, want)) {
						t.Fatalf("col %s row %d: got (%v,%v) want (%v,%v)", lf.Path, rgRow, got, ok, want, hasWant)
					}
				}
			}

			// Second DecodeColumns call on a different page in the same RowGroup must
			// hit the dictionary cache (0 DictPagesDecoded, >0 DictCacheHits).
			st2, err := rdr.DecodeColumns(context.Background(), spans, []uint32{100, 5500}, outCols)
			if err != nil {
				t.Fatalf("second DecodeColumns: %v", err)
			}
			if st2.DictPagesDecoded != 0 {
				t.Fatalf("expected 0 DictPagesDecoded on second call, got %d", st2.DictPagesDecoded)
			}
			if st1.DictPagesDecoded > 0 && st2.DictCacheHits == 0 {
				t.Fatalf("expected DictCacheHits > 0 on second call")
			}
			remote.assertNoLeakedPins(t)
		})
	}
}

// TestCoalesceSpansInvariants verifies gap merging, MaxRangeBytes cap, oversized
// single-page preservation, deduplication, and zero-alloc steady-state behavior.
func TestCoalesceSpansInvariants(t *testing.T) {
	// Not parallel: uses testing.AllocsPerRun.
	spans := []lxidx.PageSpan{
		{
			RowGroupIdx: 0,
			LeafColIdx:  0,
			DictOff:     1000,
			DictLen:     4096,
			Pages: []lxidx.PageLocation{
				{ByteOffset: 6000, TotalPageBytes: 8192},  // gap from dict = 904B <= 64KiB -> merge
				{ByteOffset: 30000, TotalPageBytes: 8192}, // gap = 15808B <= 64KiB -> merge
				{ByteOffset: 200000, TotalPageBytes: 4096},
			},
		},
		{
			RowGroupIdx: 0,
			LeafColIdx:  1,
			DictOff:     1000, // duplicate dict range -> must deduplicate
			DictLen:     4096,
			Pages: []lxidx.PageLocation{
				{ByteOffset: 210000, TotalPageBytes: 8192},       // gap from 204096 = 5904B <= 64KiB -> merge
				{ByteOffset: 500000, TotalPageBytes: 3 << 20},    // single page > 2 MiB -> kept intact
				{ByteOffset: 4_000_000, TotalPageBytes: 1 << 20}, // 1 MiB
				{ByteOffset: 5_100_000, TotalPageBytes: 1 << 20}, // 1 MiB + 100KB gap -> 2.1MB > 2 MiB -> do NOT merge
			},
		},
	}

	got := parquetpage.CoalesceSpans(spans, parquetpage.DefaultCoalesceGap, parquetpage.DefaultMaxRangeBytes, nil)
	want := []parquetpage.RangeRequest{
		{Offset: 1000, Length: 30000 + 8192 - 1000},
		{Offset: 200000, Length: 210000 + 8192 - 200000},
		{Offset: 500000, Length: 3 << 20},
		{Offset: 4_000_000, Length: 1 << 20},
		{Offset: 5_100_000, Length: 1 << 20},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("CoalesceSpans:\n got  %+v\n want %+v", got, want)
	}

	// Verify 0 heap allocations with caller-supplied dst slice.
	dst := make([]parquetpage.RangeRequest, 0, 16)
	allocs := testing.AllocsPerRun(100, func() {
		dst = parquetpage.CoalesceSpans(spans, parquetpage.DefaultCoalesceGap, parquetpage.DefaultMaxRangeBytes, dst)
	})
	if allocs != 0 {
		t.Fatalf("CoalesceSpans allocated %.2f allocs/op, want 0", allocs)
	}
}

// TestRangeCoalescingAccounting verifies end-to-end S3/NVMe range coalescing
// invariants using an instrumented PartSource:
//   - Zero scattered < 16 KiB reads when adjacent pages are within 64 KiB.
//   - No coalesced request exceeds MaxRangeBytes unless one page itself exceeds it.
//   - DictPage is fetched at most once per (rg_idx, leaf_col).
//   - DirectPartSource executes zero PinRange / PrefetchRanges calls.
func TestRangeCoalescingAccounting(t *testing.T) {
	t.Parallel()

	type rec struct {
		ID  int64  `parquet:"id"`
		Msg string `parquet:"msg,dict"`
	}
	const numRows = 50_000
	rows := make([]rec, numRows)
	for i := range numRows {
		rows[i] = rec{
			ID:  int64(i),
			Msg: fmt.Sprintf("service=%02d status=%d payload=abcdefghijklmnopqrstuvwxyz-%03d", i%16, 200+i%5, i%64),
		}
	}
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[rec](&buf,
		parquet.Compression(&parquet.Zstd),
		parquet.PageBufferSize(8<<10),
	)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	meta := openParquetMeta(t, raw)
	schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), int64(len(raw)), meta, schema)
	if err != nil {
		t.Fatal(err)
	}
	msgChunk := chunks[0][1]
	if len(msgChunk.Pages) < 10 {
		t.Fatalf("expected >= 10 pages, got %d", len(msgChunk.Pages))
	}

	// Select rows landing in several adjacent small pages (within 64 KiB of each other).
	targetRows := []uint32{
		msgChunk.Pages[0].FirstRowInRG,
		msgChunk.Pages[1].FirstRowInRG,
		msgChunk.Pages[2].FirstRowInRG,
		msgChunk.Pages[3].FirstRowInRG,
		msgChunk.Pages[4].FirstRowInRG,
	}

	remote := newInstrumentedRemoteSource(raw)
	rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{
		CoalesceGap:   parquetpage.DefaultCoalesceGap,
		MaxRangeBytes: parquetpage.DefaultMaxRangeBytes,
	})
	defer rdr.Close()

	out := []*vec.Column{{}}
	st, err := rdr.DecodeColumns(context.Background(), []lxidx.PageSpan{msgChunk.PageSpan()}, targetRows, out)
	if err != nil {
		t.Fatal(err)
	}
	remote.assertNoLeakedPins(t)

	if len(remote.prefetches) != 1 {
		t.Fatalf("expected 1 batched PrefetchRanges call, got %d", len(remote.prefetches))
	}
	if st.DictPagesDecoded > 1 {
		t.Fatalf("expected DictPage decoded at most once, got %d", st.DictPagesDecoded)
	}
	for _, pr := range remote.pinRanges {
		if pr.Len > parquetpage.DefaultMaxRangeBytes {
			t.Fatalf("coalesced range %+v exceeded MaxRangeBytes", pr)
		}
		if len(remote.pinRanges) > 1 && pr.Len < 16<<10 {
			t.Fatalf("scattered small range read < 16 KiB: %+v (all=%+v)", pr, remote.pinRanges)
		}
	}

	// Verify DirectPartSource performs 0 PinRange and 0 PrefetchRanges calls.
	direct := &directBytesSource{data: raw}
	directRdr := parquetpage.NewReader(direct, schema, parquetpage.DecodeOptions{})
	defer directRdr.Close()
	outDirect := []*vec.Column{{}}
	if _, err := directRdr.DecodeColumns(context.Background(), []lxidx.PageSpan{msgChunk.PageSpan()}, targetRows, outDirect); err != nil {
		t.Fatal(err)
	}
	if direct.pinCalls != 0 || direct.prefetches != 0 {
		t.Fatalf("DirectPartSource should bypass PinRange/PrefetchRanges: pins=%d prefetches=%d", direct.pinCalls, direct.prefetches)
	}
	for i := range targetRows {
		if string(out[0].Bytes(i)) != string(outDirect[0].Bytes(i)) {
			t.Fatalf("row %d mismatch between remote and direct", i)
		}
	}
}

// TestIcebergFieldIDAndTimestampNanos verifies Iceberg FieldID lookup on Schema
// and optional direct Unix-nanosecond decoding into vec.KindInt.
func TestIcebergFieldIDAndTimestampNanos(t *testing.T) {
	t.Parallel()

	elems := []format.SchemaElement{
		{Name: "root", NumChildren: tNull(int32(2))},
		{
			Name:           "event_time",
			Type:           tNull(format.Int64),
			RepetitionType: tNull(format.Required),
			FieldID:        101,
			LogicalType:    format.LogicalType{Value: &format.TimestampType{IsAdjustedToUTC: true, Unit: format.TimeUnit{Value: &format.MicroSeconds{}}}},
		},
		{
			Name:           "service",
			Type:           tNull(format.ByteArray),
			RepetitionType: tNull(format.Optional),
			FieldID:        202,
			LogicalType:    format.LogicalType{Value: &format.StringType{}},
		},
	}
	schema, err := parquetpage.ParseSchema(elems, false)
	if err != nil {
		t.Fatal(err)
	}
	lf, ok := schema.LeafByFieldID(101)
	if !ok || lf.Path != "event_time" || lf.ColIdx != 0 {
		t.Fatalf("LeafByFieldID(101): got %+v ok=%v", lf, ok)
	}
	nd, ok := schema.ByFieldID(202)
	if !ok || nd.Path != "service" || nd.Kind() != vec.KindString {
		t.Fatalf("ByFieldID(202): got %+v ok=%v", nd, ok)
	}
	if _, ok := schema.ByFieldID(999); ok {
		t.Fatal("unexpected match for unknown field ID 999")
	}

	// Test timestamp -> vec.KindInt epoch nanoseconds on duckdb.parquet.
	raw, err := os.ReadFile(filepath.Join("..", "..", "ingest", "parquet", "testdata", "duckdb.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	meta := openParquetMeta(t, raw)
	pqSchema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), int64(len(raw)), meta, pqSchema)
	if err != nil {
		t.Fatal(err)
	}
	tsNode, ok := pqSchema.ByPath("ts")
	if !ok {
		t.Fatal("missing ts column")
	}
	rdr := parquetpage.NewReader(&directBytesSource{data: raw}, pqSchema, parquetpage.DecodeOptions{})
	defer rdr.Close()

	// Pre-set KindInt to request direct epoch nanoseconds decoding.
	out := []*vec.Column{{Kind: vec.KindInt}}
	if _, err := rdr.DecodeColumns(context.Background(), []lxidx.PageSpan{chunks[0][tsNode.Leaves[0].ColIdx].PageSpan()}, []uint32{0, 1, 2}, out); err != nil {
		t.Fatal(err)
	}
	wantNanos := []int64{1714566896789000000, -1000000000, 946684800000000000}
	for i, w := range wantNanos {
		if out[0].Kind != vec.KindInt || !out[0].IsValid(i) || out[0].Int(i) != w {
			t.Fatalf("row %d: got kind=%v valid=%v val=%d, want %d", i, out[0].Kind, out[0].IsValid(i), out[0].Int(i), w)
		}
	}
}

// TestFaultInjectionAndBudgetLimits injects truncated pages, corrupt Zstd frames,
// bad repetition levels, native OffsetIndex divergence, CRC retry/recovery, and
// tight mem.Budget caps, verifying typed errors, zero leaked pins, and zero panics.
func TestFaultInjectionAndBudgetLimits(t *testing.T) {
	t.Parallel()

	type rec struct {
		ID   int64  `parquet:"id"`
		Body string `parquet:"body"`
	}
	rows := make([]rec, 2000)
	for i := range rows {
		rows[i] = rec{ID: int64(i), Body: fmt.Sprintf("log-line-%05d-payload-xxxxxxxxxxxxxxxx", i)}
	}
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[rec](&buf,
		parquet.Compression(&parquet.Zstd),
		parquet.PageBufferSize(4096),
	)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	meta := openParquetMeta(t, raw)
	schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), int64(len(raw)), meta, schema)
	if err != nil {
		t.Fatal(err)
	}
	bodySpan := chunks[0][1].PageSpan()

	t.Run("truncated_page", func(t *testing.T) {
		badSpan := bodySpan
		badSpan.Pages = slices.Clone(bodySpan.Pages[:1])
		badSpan.Pages[0].TotalPageBytes = 4 // truncated Thrift header
		remote := newInstrumentedRemoteSource(raw)
		rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{})
		defer rdr.Close()
		_, err := rdr.DecodeColumns(context.Background(), []lxidx.PageSpan{badSpan}, []uint32{0}, []*vec.Column{{}})
		if !errors.Is(err, parquetpage.ErrCorruptPage) {
			t.Fatalf("got err=%v, want ErrCorruptPage", err)
		}
		remote.assertNoLeakedPins(t)
	})

	t.Run("corrupt_zstd_frame", func(t *testing.T) {
		corruptRaw := bytes.Clone(raw)
		p0 := bodySpan.Pages[0]
		// Flip bytes inside the compressed Zstd payload (after Thrift header).
		for i := p0.ByteOffset + uint64(p0.TotalPageBytes) - 16; i < p0.ByteOffset+uint64(p0.TotalPageBytes); i++ {
			corruptRaw[i] ^= 0xAA
		}
		remote := newInstrumentedRemoteSource(corruptRaw)
		rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{})
		defer rdr.Close()
		_, err := rdr.DecodeColumns(context.Background(), []lxidx.PageSpan{bodySpan}, []uint32{0}, []*vec.Column{{}})
		if !errors.Is(err, parquetpage.ErrCorruptPage) {
			t.Fatalf("got err=%v, want ErrCorruptPage", err)
		}
		remote.assertNoLeakedPins(t)
	})

	t.Run("bad_repetition_levels_synthesizer", func(t *testing.T) {
		colMeta := &format.ColumnMetaData{Codec: format.Uncompressed}
		synth := parquetpage.NewSynthesizer(colMeta, 1, nil)
		v1Hdr := &format.PageHeader{
			Type:                 format.DataPage,
			UncompressedPageSize: 10,
			CompressedPageSize:   10,
			DataPageHeader:       tNull(format.DataPageHeader{NumValues: 5}),
		}
		// First page cannot start with rep_level > 0.
		if err := synth.RecordPage(4, 30, v1Hdr, 1, 0); !errors.Is(err, parquetpage.ErrCorruptPage) {
			t.Fatalf("first page rep>0: got %v, want ErrCorruptPage", err)
		}
		// DataPageV2 cannot start with rep_level > 0.
		v2Hdr := &format.PageHeader{
			Type:                 format.DataPageV2,
			UncompressedPageSize: 10,
			CompressedPageSize:   10,
			DataPageHeaderV2:     tNull(format.DataPageHeaderV2{NumValues: 5, NumRows: 5}),
		}
		if err := synth.RecordPage(4, 30, v1Hdr, 0, 5); err != nil {
			t.Fatal(err)
		}
		if err := synth.RecordPage(34, 30, v2Hdr, 1, 5); !errors.Is(err, parquetpage.ErrCorruptPage) {
			t.Fatalf("v2 page rep>0: got %v, want ErrCorruptPage", err)
		}
	})

	t.Run("native_offset_index_mismatch", func(t *testing.T) {
		badNative := &format.OffsetIndex{
			PageLocations: []format.PageLocation{
				{Offset: 999999, CompressedPageSize: 123, FirstRowIndex: 0},
			},
		}
		colMeta := &format.ColumnMetaData{Codec: format.Uncompressed}
		synth := parquetpage.NewSynthesizer(colMeta, 0, badNative)
		v1Hdr := &format.PageHeader{
			Type:                 format.DataPage,
			UncompressedPageSize: 10,
			CompressedPageSize:   10,
			DataPageHeader:       tNull(format.DataPageHeader{NumValues: 5}),
		}
		if err := synth.RecordPage(4, 30, v1Hdr, 0, 5); err != nil {
			t.Fatal(err)
		}
		if _, err := synth.Finish(); !errors.Is(err, parquetpage.ErrOffsetIndexMismatch) {
			t.Fatalf("got %v, want ErrOffsetIndexMismatch", err)
		}
	})

	t.Run("crc_mismatch_invalidates_and_retries", func(t *testing.T) {
		// Use the v1 split-row fixture which sets page CRCs.
		crcRaw, _ := buildV1SplitRowParquetFixture(t)
		crcMeta := openParquetMeta(t, crcRaw)
		crcSchema, err := parquetpage.SchemaFromFileMetaData(crcMeta, false)
		if err != nil {
			t.Fatal(err)
		}
		crcChunks, err := parquetpage.SynthesizeFile(bytes.NewReader(crcRaw), int64(len(crcRaw)), crcMeta, crcSchema)
		if err != nil {
			t.Fatal(err)
		}
		remote := newInstrumentedRemoteSource(crcRaw)
		remote.corruptOnce = func(_, _ int64) bool { return true }
		rdr := parquetpage.NewReader(remote, crcSchema, parquetpage.DecodeOptions{})
		defer rdr.Close()
		out := []*vec.Column{{}}
		if _, err := rdr.DecodeColumns(context.Background(), []lxidx.PageSpan{crcChunks[0][0].PageSpan()}, []uint32{0}, out); err != nil {
			t.Fatalf("expected recovery after single transient CRC error, got %v", err)
		}
		if len(remote.invalidations) == 0 {
			t.Fatal("expected RangeInvalidator.InvalidateRange to be called")
		}
		if out[0].Int(0) != 0 {
			t.Fatalf("got %d want 0", out[0].Int(0))
		}
		remote.assertNoLeakedPins(t)
	})

	t.Run("tight_mem_budget", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		budget := mem.NewBudget(512, cancel) // far smaller than a single uncompressed page
		remote := newInstrumentedRemoteSource(raw)
		rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{Budget: budget})
		defer rdr.Close()
		_, err := rdr.DecodeColumns(ctx, []lxidx.PageSpan{bodySpan}, []uint32{0, 100}, []*vec.Column{{}})
		var limitErr *mem.LimitError
		if !errors.As(err, &limitErr) {
			t.Fatalf("got err=%v, want *mem.LimitError", err)
		}
		remote.assertNoLeakedPins(t)
		if budget.Used() != 0 {
			t.Fatalf("budget leaked %d bytes after failed decode", budget.Used())
		}
	})

	t.Run("unsorted_rgrows_rejected", func(t *testing.T) {
		rdr := parquetpage.NewReader(&directBytesSource{data: raw}, schema, parquetpage.DecodeOptions{})
		defer rdr.Close()
		_, err := rdr.DecodeColumns(context.Background(), []lxidx.PageSpan{bodySpan}, []uint32{10, 5}, []*vec.Column{{}})
		if !errors.Is(err, parquetpage.ErrInvalidArgs) {
			t.Fatalf("got %v, want ErrInvalidArgs", err)
		}
	})

	t.Run("snappy_bad_uncompressed_size", func(t *testing.T) {
		var proto thrift.CompactProtocol
		var sc snappy.Codec
		comp, err := sc.Encode(nil, []byte{1, 2, 3, 4, 5, 6, 7, 8})
		if err != nil {
			t.Fatal(err)
		}
		hdr := format.PageHeader{
			Type:                 format.DataPage,
			UncompressedPageSize: 100, // lies: real uncompressed size is 8
			CompressedPageSize:   int32(len(comp)),
			DataPageHeader:       tNull(format.DataPageHeader{NumValues: 1, Encoding: format.Plain}),
		}
		hb, err := thrift.Marshal(&proto, &hdr)
		if err != nil {
			t.Fatal(err)
		}
		pageBytes := append(hb, comp...)
		cm := &format.ColumnMetaData{Codec: format.Snappy}
		scSchema, err := parquetpage.ParseSchema([]format.SchemaElement{
			{Name: "r", NumChildren: tNull(int32(1))},
			{Name: "x", Type: tNull(format.Int64), RepetitionType: tNull(format.Required)},
		}, false)
		if err != nil {
			t.Fatal(err)
		}
		remote := newInstrumentedRemoteSource(pageBytes)
		rdr := parquetpage.NewReader(remote, scSchema, parquetpage.DecodeOptions{})
		defer rdr.Close()
		span := lxidx.PageSpan{
			Codec:       uint8(cm.Codec),
			PageVersion: 1,
			Pages:       []lxidx.PageLocation{{ByteOffset: 0, FirstRowInRG: 0, TotalPageBytes: uint32(len(pageBytes)), NumRows: 1}},
		}
		_, err = rdr.DecodeColumns(context.Background(), []lxidx.PageSpan{span}, []uint32{0}, []*vec.Column{{}})
		if !errors.Is(err, parquetpage.ErrCorruptPage) {
			t.Fatalf("got %v, want ErrCorruptPage", err)
		}
		remote.assertNoLeakedPins(t)
	})
}

// TestConcurrentDecodeColumnsRace exercises concurrent RowGroup decodes across
// multiple goroutines sharing one Reader with per-worker DecodeScratch under -race.
func TestConcurrentDecodeColumnsRace(t *testing.T) {
	t.Parallel()

	type rec struct {
		ID  int64  `parquet:"id"`
		Svc string `parquet:"svc,dict"`
	}
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[rec](&buf,
		parquet.Compression(&parquet.Zstd),
		parquet.MaxRowsPerRowGroup(1000),
		parquet.PageBufferSize(2048),
	)
	const totalRows = 4000
	rows := make([]rec, totalRows)
	for i := range totalRows {
		rows[i] = rec{ID: int64(i), Svc: fmt.Sprintf("svc-%d", i%12)}
	}
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	meta := openParquetMeta(t, raw)
	schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), int64(len(raw)), meta, schema)
	if err != nil {
		t.Fatal(err)
	}

	budget := mem.NewBudget(64<<20, nil)
	remote := newInstrumentedRemoteSource(raw)
	rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{Budget: budget})
	defer rdr.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			sc := parquetpage.NewDecodeScratch(budget)
			defer sc.Close()
			outCols := []*vec.Column{{}, {}}
			for iter := range 10 {
				rgIdx := (worker + iter) % len(chunks)
				target := []uint32{0, 17, 500, 999}
				spans := []lxidx.PageSpan{chunks[rgIdx][0].PageSpan(), chunks[rgIdx][1].PageSpan()}
				if _, err := rdr.DecodeColumnsWithScratch(context.Background(), sc, spans, target, outCols); err != nil {
					errCh <- err

					return
				}
				base := rgIdx * 1000
				for i, r := range target {
					wantID := int64(base + int(r))
					if outCols[0].Int(i) != wantID {
						errCh <- fmt.Errorf("rg %d row %d: got id %d want %d", rgIdx, r, outCols[0].Int(i), wantID)

						return
					}
					wantSvc := fmt.Sprintf("svc-%d", wantID%12)
					if string(outCols[1].Bytes(i)) != wantSvc {
						errCh <- fmt.Errorf("rg %d row %d: got svc %q want %q", rgIdx, r, outCols[1].Bytes(i), wantSvc)

						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	remote.assertNoLeakedPins(t)
}

// Compile-time check that ScanChunk works with streaming io.Reader.
func TestScanChunkStreamingParity(t *testing.T) {
	t.Parallel()

	raw, _ := buildV1SplitRowParquetFixture(t)
	meta := openParquetMeta(t, raw)
	schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		t.Fatal(err)
	}
	var sc parquetpage.ScanScratch
	defer sc.Close()

	for colIdx, cc := range meta.RowGroups[0].Columns {
		off, length, err := parquetpage.ChunkByteRange(&cc.MetaData)
		if err != nil {
			t.Fatal(err)
		}
		chunkBytes := raw[off : off+length]
		fromBytes, err := parquetpage.SynthesizeChunkFromBytes(chunkBytes, uint64(off), &cc.MetaData, schema.Leaves()[colIdx].MaxRepLevel, nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
		fromStream, err := parquetpage.ScanChunk(bytes.NewReader(chunkBytes), uint64(off), &cc.MetaData, schema.Leaves()[colIdx].MaxRepLevel, nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(fromBytes, fromStream) {
			t.Fatalf("col %d: stream vs bytes mismatch:\n bytes  %+v\n stream %+v", colIdx, fromBytes, fromStream)
		}
	}
}
