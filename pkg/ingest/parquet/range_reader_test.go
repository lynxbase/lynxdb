package parquet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pq "github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

type memRangeSource struct {
	uri   string
	data  []byte
	etag  string
	mu    sync.Mutex
	gets  int
	sizes []int64
	fail  func(off, length int64) error
}

func (s *memRangeSource) Size() int64  { return int64(len(s.data)) }
func (s *memRangeSource) ETag() string { return s.etag }
func (s *memRangeSource) URI() string  { return s.uri }

func (s *memRangeSource) FetchTail(ctx context.Context, maxBytes int64) ([]byte, int64, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, "", err
	}
	n := min(int64(len(s.data)), maxBytes)
	off := int64(len(s.data)) - n
	s.mu.Lock()
	s.gets++
	s.sizes = append(s.sizes, n)
	fail := s.fail
	s.mu.Unlock()
	if fail != nil {
		if err := fail(off, n); err != nil {
			return nil, 0, "", err
		}
	}
	return bytes.Clone(s.data[off:]), int64(len(s.data)), s.etag, nil
}

func (s *memRangeSource) FetchRange(ctx context.Context, off int64, dst []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.gets++
	s.sizes = append(s.sizes, int64(len(dst)))
	fail := s.fail
	s.mu.Unlock()
	if fail != nil {
		if err := fail(off, int64(len(dst))); err != nil {
			return 0, err
		}
	}
	if off < 0 || off+int64(len(dst)) > int64(len(s.data)) {
		return 0, fmt.Errorf("out of range [%d,+%d) for size %d", off, len(dst), len(s.data))
	}
	return copy(dst, s.data[off:off+int64(len(dst))]), nil
}

type statusErr struct {
	code int
	msg  string
}

func (e statusErr) Error() string       { return e.msg }
func (e statusErr) HTTPStatusCode() int { return e.code }

type synthRow struct {
	TS   int64  `parquet:"_time"`
	ID   int64  `parquet:"id"`
	Host string `parquet:"host"`
	Body string `parquet:"body"`
}

func writeSynthParquet(t *testing.T, rowGroups, rowsPerRG int, bodyRepeat int) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := pq.NewGenericWriter[synthRow](&buf, pq.Compression(&pq.Zstd))
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	bodyBase := strings.Repeat("otel-log-payload-0123456789abcdef-", max(1, bodyRepeat))
	var id int64
	for rg := range rowGroups {
		batch := make([]synthRow, rowsPerRG)
		for i := range rowsPerRG {
			batch[i] = synthRow{
				TS:   baseTS + id*int64(time.Millisecond),
				ID:   id,
				Host: fmt.Sprintf("node-%02d", (rg+i)%8),
				Body: fmt.Sprintf("rg=%d row=%d %s", rg, i, bodyBase),
			}
			id++
		}
		if _, err := w.Write(batch); err != nil {
			t.Fatalf("write rg %d: %v", rg, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("flush rg %d: %v", rg, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet writer: %v", err)
	}
	return buf.Bytes()
}

func TestOpenRemoteAndReadRemoteSingleFooterGETAndCoalescing(t *testing.T) {
	data := writeSynthParquet(t, 12, 200, 4)

	// 1. Default 128 KiB tail hint opens footer in 1 GET.
	src := &memRangeSource{uri: "s3://bucket/synth.parquet", data: data, etag: "etag-1"}
	opts := Options{TimeFields: timeFields, Since: math.MinInt64, Workers: 4}
	rf, err := OpenRemote(t.Context(), src, DefaultTailHintBytes, opts)
	if err != nil {
		t.Fatalf("OpenRemote: %v", err)
	}
	if src.gets != 1 {
		t.Fatalf("OpenRemote GETs = %d, want 1", src.gets)
	}
	if rf.NumRowGroups() != 12 {
		t.Fatalf("NumRowGroups = %d, want 12", rf.NumRowGroups())
	}

	// 2. Tiny tail hint (64 B) falls back cleanly to 2 GETs total.
	src2 := &memRangeSource{uri: "s3://bucket/synth.parquet", data: data, etag: "etag-1"}
	rf2, err := OpenRemote(t.Context(), src2, 64, opts)
	if err != nil {
		t.Fatalf("OpenRemote small tail: %v", err)
	}
	if src2.gets != 2 {
		t.Fatalf("OpenRemote small tail GETs = %d, want 2", src2.gets)
	}
	if rf2.NumRowGroups() != 12 {
		t.Fatalf("rf2.NumRowGroups = %d, want 12", rf2.NumRowGroups())
	}

	// 3. Full ReadRemote: 1 GET per row group (12 GETs) + 1 footer GET = 13 GETs total.
	var rgDone atomic.Int64
	budget := mem.NewBudget(0, nil)
	remoteOpts := opts
	remoteOpts.Prefetch = &PrefetchConfig{
		MaxPrefetchBytes:  1 << 20,
		MaxGapBytes:       DefaultRemoteMaxGapBytes,
		MaxCoalescedBytes: DefaultMaxCoalescedBytes,
		IOConcurrency:     6,
		Budget:            budget,
	}
	remoteOpts.OnRowGroupDone = func(rgIndex int, compressedBytes, rows, expired int64) {
		rgDone.Add(1)
	}

	remoteSink := &collect{}
	sum, err := ReadRemote(t.Context(), rf, remoteOpts, remoteSink)
	if err != nil {
		t.Fatalf("ReadRemote: %v", err)
	}
	if sum.Rows != 2400 || sum.Expired != 0 {
		t.Fatalf("summary = %+v, want Rows=2400 Expired=0", sum)
	}
	if rgDone.Load() != 12 {
		t.Fatalf("OnRowGroupDone calls = %d, want 12", rgDone.Load())
	}
	if src.gets != 1+12 {
		t.Fatalf("total GETs = %d, want 13 (1 footer + 12 coalesced RGs)", src.gets)
	}
	if budget.Used() != 0 {
		t.Fatalf("leaked prefetch budget: used=%d", budget.Used())
	}
	if budget.Peak() <= 0 {
		t.Fatalf("expected non-zero prefetch budget peak")
	}

	// 4. Verify exact row-by-row parity with local Read.
	localSink := &collect{}
	if _, err := Read(t.Context(), bytes.NewReader(data), int64(len(data)), opts, localSink); err != nil {
		t.Fatalf("local Read: %v", err)
	}
	gotRemote := eventsOf(t, remoteSink.batches)
	gotLocal := eventsOf(t, localSink.batches)
	if !reflect.DeepEqual(gotRemote, gotLocal) {
		t.Fatalf("remote rows (%d) != local rows (%d)", len(gotRemote), len(gotLocal))
	}
}

func TestReadRemoteRowGroupSlicingMatchesFullRead(t *testing.T) {
	data := writeSynthParquet(t, 10, 150, 2)
	src := &memRangeSource{uri: "s3://bucket/sliced.parquet", data: data, etag: "etag-s"}
	opts := Options{TimeFields: timeFields, Since: math.MinInt64, Workers: 2}
	rf, err := OpenRemote(t.Context(), src, DefaultTailHintBytes, opts)
	if err != nil {
		t.Fatalf("OpenRemote: %v", err)
	}

	combined := &collect{}
	var totalRows int64
	for start := 0; start < rf.NumRowGroups(); start += 3 {
		end := min(start+3, rf.NumRowGroups())
		sliceOpts := opts
		sliceOpts.RGStart = start
		sliceOpts.RGEnd = end
		sum, err := ReadRemote(t.Context(), rf, sliceOpts, combined)
		if err != nil {
			t.Fatalf("ReadRemote [%d,%d): %v", start, end, err)
		}
		totalRows += sum.Rows
	}
	if totalRows != 1500 {
		t.Fatalf("sliced totalRows = %d, want 1500", totalRows)
	}
	// Footer was fetched once + 10 row groups = 11 GETs total across 4 slices!
	if src.gets != 11 {
		t.Fatalf("GETs across 4 slices = %d, want 11", src.gets)
	}

	localSink := &collect{}
	if _, err := Read(t.Context(), bytes.NewReader(data), int64(len(data)), opts, localSink); err != nil {
		t.Fatalf("local Read: %v", err)
	}
	if !reflect.DeepEqual(eventsOf(t, combined.batches), eventsOf(t, localSink.batches)) {
		t.Fatalf("sliced remote rows differ from local full read")
	}
}

func TestWindowedReaderAtOversizedColumnChunk(t *testing.T) {
	// Generate a Parquet file with a large body column chunk and force
	// MaxCoalescedBytes below its size so windowedReaderAt streams it in windows.
	data := writeSynthParquet(t, 2, 1000, 16)
	src := &memRangeSource{uri: "s3://bucket/wide.parquet", data: data, etag: "etag-w"}
	opts := Options{TimeFields: timeFields, Since: math.MinInt64, Workers: 2}
	rf, err := OpenRemote(t.Context(), src, DefaultTailHintBytes, opts)
	if err != nil {
		t.Fatalf("OpenRemote: %v", err)
	}

	// Set MaxCoalescedBytes=4096 and WindowBytes=2048 to exercise the 2-slot
	// ring buffer thoroughly on real compressed Parquet pages.
	budget := mem.NewBudget(0, nil)
	remoteOpts := opts
	remoteOpts.Prefetch = &PrefetchConfig{
		MaxPrefetchBytes:  16 << 10,
		MaxGapBytes:       512,
		MaxCoalescedBytes: 4096,
		WindowBytes:       2048,
		IOConcurrency:     2,
		Budget:            budget,
	}
	remoteSink := &collect{}
	sum, err := ReadRemote(t.Context(), rf, remoteOpts, remoteSink)
	if err != nil {
		t.Fatalf("ReadRemote windowed: %v", err)
	}
	if sum.Rows != 2000 {
		t.Fatalf("Rows = %d, want 2000", sum.Rows)
	}
	if budget.Used() != 0 {
		t.Fatalf("windowedReaderAt leaked budget: used=%d", budget.Used())
	}

	localSink := &collect{}
	if _, err := Read(t.Context(), bytes.NewReader(data), int64(len(data)), opts, localSink); err != nil {
		t.Fatalf("local Read: %v", err)
	}
	if !reflect.DeepEqual(eventsOf(t, remoteSink.batches), eventsOf(t, localSink.batches)) {
		t.Fatalf("windowed rows differ from local rows")
	}
}

func TestPlanRowGroupColumnsWide275MiBCoalesceBudget(t *testing.T) {
	// Simulate a 275 MiB row group with 40 columns spaced closely (~6.875 MiB each).
	rg := &format.RowGroup{Columns: make([]format.ColumnChunk, 40)}
	wanted := make([]int, 40)
	off := int64(4)
	colSize := int64(275<<20) / 40
	for i := range 40 {
		rg.Columns[i] = format.ColumnChunk{
			MetaData: format.ColumnMetaData{
				DataPageOffset:      off,
				TotalCompressedSize: colSize,
			},
		}
		wanted[i] = i
		off += colSize + 4096 // 4 KiB inter-chunk gap
	}
	plan := PlanRowGroupColumns(rg, wanted, DefaultRemoteMaxGapBytes, DefaultMaxCoalescedBytes)
	if len(plan.Oversized) != 0 {
		t.Fatalf("unexpected oversized chunks: %d", len(plan.Oversized))
	}
	if len(plan.Coalesced) > 10 {
		t.Fatalf("275 MiB row group coalesced into %d GETs, want <= 10", len(plan.Coalesced))
	}
	for i, c := range plan.Coalesced {
		if c.Length() > DefaultMaxCoalescedBytes {
			t.Fatalf("coalesced[%d] length %d exceeds 32 MiB cap", i, c.Length())
		}
	}
}

func TestReadRemoteRangeErrorDiagnostics(t *testing.T) {
	data := writeSynthParquet(t, 4, 100, 1)
	src := &memRangeSource{uri: "s3://bucket/changed.parquet", data: data, etag: "etag-1"}
	opts := Options{TimeFields: timeFields, Since: math.MinInt64, Workers: 2}
	rf, err := OpenRemote(t.Context(), src, DefaultTailHintBytes, opts)
	if err != nil {
		t.Fatalf("OpenRemote: %v", err)
	}
	// Inject 412 Precondition Failed on data range reads.
	src.fail = func(off, length int64) error {
		return statusErr{code: 412, msg: "precondition failed"}
	}
	_, err = ReadRemote(t.Context(), rf, opts, &collect{})
	if err == nil {
		t.Fatal("expected RangeError on 412")
	}
	var re *RangeError
	if !errors.As(err, &re) {
		t.Fatalf("expected *RangeError, got %T: %v", err, err)
	}
	if re.URI != src.uri || re.Status != 412 || re.Length <= 0 {
		t.Fatalf("RangeError fields incomplete: %+v", re)
	}
	msg := err.Error()
	for _, want := range []string{src.uri, "row group", "range", "status 412"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("error %q missing %q", msg, want)
		}
	}
}

func TestRemoteDuckDBFixtureParity(t *testing.T) {
	path := filepath.Join("testdata", "duckdb.parquet")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	src := &memRangeSource{uri: "s3://bucket/duckdb.parquet", data: data, etag: "etag-duck"}
	opts := Options{TimeFields: timeFields, Since: math.MinInt64}
	rf, err := OpenRemote(t.Context(), src, DefaultTailHintBytes, opts)
	if err != nil {
		t.Fatalf("OpenRemote: %v", err)
	}
	sink := &collect{}
	sum, err := ReadRemote(t.Context(), rf, opts, sink)
	if err != nil {
		t.Fatalf("ReadRemote: %v", err)
	}
	want := expected(t, nil, nil)
	got := eventsOf(t, sink.batches)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("duckdb remote parity mismatch:\ngot  %v\nwant %v", got, want)
	}
	if sum.Rows != 3 || !reflect.DeepEqual(sum.Gathered, []string{"host.name"}) {
		t.Fatalf("summary = %+v", sum)
	}
}

func TestFooterHintTrackerEWMA(t *testing.T) {
	tr := NewFooterHintTracker()
	if got := tr.Hint("s3://b/p/"); got != DefaultTailHintBytes {
		t.Fatalf("initial hint = %d, want %d", got, DefaultTailHintBytes)
	}
	tr.Observe("s3://b/p/", 512<<10)
	if got := tr.Hint("s3://b/p/"); got != 640<<10 {
		t.Fatalf("observed 512 KiB hint = %d, want 640 KiB", got)
	}
	tr.Observe("s3://b/p/", 10<<20)
	if got := tr.Hint("s3://b/p/"); got != MaxTailHintBytes {
		t.Fatalf("capped hint = %d, want %d", got, MaxTailHintBytes)
	}
}
