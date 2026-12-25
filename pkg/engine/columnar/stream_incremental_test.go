package columnar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// encodeStreamNDJSON runs Stream and returns one JSON object per emitted row.
func encodeStreamNDJSON(t *testing.T, ctx context.Context, plan *ir.Plan, tables Tables, opts Options) ([]string, StreamMeta, error) {
	t.Helper()
	var buf bytes.Buffer
	var fixed []string
	if schema := plan.Root.Schema(); !schema.Open {
		fixed = schema.Names()
	}
	enc := encode.NewStreamEncoder(encode.StreamEncoderConfig{
		Writer:        &buf,
		FixedColumns:  fixed,
		FlushBytes:    64 << 10,
		FlushInterval: -1,
	})
	defer enc.Release()

	meta, err := Stream(ctx, plan, tables, opts, func(batch *exec.Result, schema ir.Schema) error {
		return enc.WriteBatch(ctx, batch, schema)
	})
	if err != nil {
		return nil, meta, err
	}
	if err := enc.Flush(); err != nil {
		return nil, meta, err
	}
	raw := strings.TrimSpace(buf.String())
	if raw == "" {
		return nil, meta, nil
	}
	return strings.Split(raw, "\n"), meta, nil
}

func canonicalRowStrings(t *testing.T, lines []string) []string {
	t.Helper()
	out := make([]string, len(lines))
	for i, line := range lines {
		var m map[string]any
		dec := json.NewDecoder(strings.NewReader(line))
		dec.UseNumber()
		if err := dec.Decode(&m); err != nil {
			t.Fatalf("decode row %d (%q): %v", i, line, err)
		}
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("marshal row %d: %v", i, err)
		}
		out[i] = string(b)
	}
	return out
}

func TestStream_ParityWithRun(t *testing.T) {
	t.Parallel()
	tables := testData(t)

	cases := []struct {
		name      string
		query     string
		dialect   query.Dialect
		unordered bool
		ordered   bool // assert exact row order (e.g. explicit sort or head)
	}{
		{
			name:      "direct scan all fields",
			query:     `source=logs`,
			unordered: true,
		},
		{
			name:      "direct filter and fields",
			query:     `source=logs | where status >= 400 | fields _time, host, level, status`,
			unordered: true,
		},
		{
			name:      "direct eval rename hide",
			query:     `source=logs | where level = "error" | eval sev = upper(level) | rename host as node | fields node, sev, status`,
			unordered: true,
		},
		{
			name:    "blocking explicit sort",
			query:   `source=logs | fields host, status, dur | sort - status, host`,
			ordered: true,
		},
		{
			name:    "blocking stats aggregate",
			query:   `source=logs | stats count() as n, sum(status) as s by host | sort host`,
			ordered: true,
		},
		{
			name:      "row pipeline rex streaming",
			query:     `source=logs | rex field=msg "(?<word>[A-Za-z]+)" | fields host, word`,
			unordered: true,
		},
		{
			name:      "ppl head newest first",
			query:     `source=logs | fields host, status | head 3`,
			unordered: true,
			ordered:   true,
		},
		{
			name:    "sql direct limit",
			query:   `SELECT host, status FROM logs LIMIT 3`,
			dialect: query.DialectSQL,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, err := query.CompileWith(tc.query, query.Options{Dialect: tc.dialect, Unordered: tc.unordered})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			runRes, err := Run(t.Context(), c.Plan, tables, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			wantLines := make([]string, runRes.Len())
			for i := 0; i < runRes.Len(); i++ {
				wantLines[i] = string(runRes.AppendJSON(nil, i))
			}

			gotLines, meta, err := encodeStreamNDJSON(t, t.Context(), c.Plan, tables, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("Stream: %v", err)
			}
			if meta.Rows != int64(len(gotLines)) {
				t.Fatalf("meta.Rows = %d, got %d lines", meta.Rows, len(gotLines))
			}

			if tc.name == "sql direct limit" {
				if len(gotLines) != 3 {
					t.Fatalf("limit 3: got %d rows", len(gotLines))
				}
				return
			}

			want := canonicalRowStrings(t, wantLines)
			got := canonicalRowStrings(t, gotLines)
			if !tc.ordered {
				sort.Strings(want)
				sort.Strings(got)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("mismatch:\ngot:  %v\nwant: %v", got, want)
			}
		})
	}
}

// syntheticWideSource implements exec.ExternalSource for high-row-count
// bounded-memory, barrier/TTFB, cancellation, and error-injection tests.
type syntheticWideSource struct {
	blocks      int
	rowsPerBlk  int
	payloadSize int
	onBlock     func(ctx context.Context, blockIdx int) error
	blocksRead  atomic.Int64
	scanExited  chan struct{}
}

func (s *syntheticWideSource) SchemaPaths() []string {
	return []string{"_time", "host", "level", "payload"}
}

func (s *syntheticWideSource) Scan(ctx context.Context, req exec.ExternalScanReq, fn func(workerID int, batch *exec.ExternalBatch) error) error {
	defer func() {
		if s.scanExited != nil {
			select {
			case <-s.scanExited:
			default:
				close(s.scanExited)
			}
		}
	}()

	payloadTemplate := bytes.Repeat([]byte("a"), s.payloadSize)
	hostStr := []byte("host-01")
	levelStr := []byte("INFO")

	// Prebuild reusable per-block buffers once so generating 5M rows takes < 500ms.
	n := s.rowsPerBlk
	times := make([]int64, n)
	baseT := testNow.UnixNano()
	for i := range times {
		times[i] = baseT + int64(i)*1000
	}
	hostCol := vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    n,
		Offsets: []uint32{0, uint32(len(hostStr))},
		Data:    hostStr,
	}
	levelCol := vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    n,
		Offsets: []uint32{0, uint32(len(levelStr))},
		Data:    levelStr,
	}
	payloadCol := vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    n,
		Offsets: []uint32{0, uint32(len(payloadTemplate))},
		Data:    payloadTemplate,
	}

	cols := make([]vec.Column, len(req.Paths))
	for i, path := range req.Paths {
		switch path {
		case "_time":
			cols[i] = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Ints: times}
		case "host":
			cols[i] = hostCol
		case "level":
			cols[i] = levelCol
		case "payload":
			cols[i] = payloadCol
		}
	}

	batch := &exec.ExternalBatch{
		Rows:  n,
		Times: times,
		Cols:  cols,
	}

	for blk := 0; blk < s.blocks; blk++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.onBlock != nil {
			if err := s.onBlock(ctx, blk); err != nil {
				return err
			}
		}
		s.blocksRead.Add(1)
		if err := fn(0, batch); err != nil {
			return err
		}
	}
	return nil
}

type externalOnlyTables struct {
	src exec.ExternalSource
}

func (externalOnlyTables) Snapshot(string) (*colstore.Snapshot, bool) { return nil, false }
func (externalOnlyTables) Names() []string                            { return []string{"events"} }
func (t externalOnlyTables) External(_ context.Context, name string, _ *ir.Scan, _ time.Time) (exec.ExternalSource, bool, error) {
	if name == "events" {
		return t.src, true, nil
	}
	return nil, false, nil
}

// TestStream_TTFB_BeforeScanCompletion verifies that batch 1 is delivered to
// consume before block 2 finishes scanning (barrier opens only after batch 1
// arrives at the consumer).
func TestStream_TTFB_BeforeScanCompletion(t *testing.T) {
	t.Parallel()

	firstBatchReceived := make(chan struct{})
	var closeOnce sync.Once
	src := &syntheticWideSource{
		blocks:      3,
		rowsPerBlk:  128,
		payloadSize: 64,
		onBlock: func(ctx context.Context, blk int) error {
			if blk == 1 {
				select {
				case <-firstBatchReceived:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		},
	}
	c, err := query.CompileWith(`source=events | fields _time, host, level, payload`, query.Options{Unordered: true})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var batches int
	meta, err := Stream(ctx, c.Plan, externalOnlyTables{src: src}, Options{Now: testNow, Workers: 1}, func(batch *exec.Result, _ ir.Schema) error {
		batches++
		if batches == 1 {
			closeOnce.Do(func() { close(firstBatchReceived) })
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Stream failed (likely buffered before first batch): %v", err)
	}
	if batches != 3 || meta.Rows != 3*128 {
		t.Fatalf("got %d batches / %d rows, want 3 / %d", batches, meta.Rows, 3*128)
	}
}

// TestStream_BoundedMemory_5MWideRows streams 5,000,000 wide rows under a
// strict 32 MiB mem.Budget and asserts completion with 0 OOM errors,
// budget.Peak() <= 32 MiB, and budget.Used() == 0.
func TestStream_BoundedMemory_5MWideRows(t *testing.T) {
	t.Parallel()

	const (
		memLimit   = 32 << 20
		rowsPerBlk = 10_000
		numBlocks  = 500 // 5,000,000 rows (~2.5 GiB uncompressed payload)
	)
	src := &syntheticWideSource{
		blocks:      numBlocks,
		rowsPerBlk:  rowsPerBlk,
		payloadSize: 512,
	}
	c, err := query.CompileWith(`source=events | fields _time, host, level, payload`, query.Options{Unordered: true})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	budget := mem.NewBudget(memLimit, cancel)
	ctx = mem.WithBudget(ctx, budget)

	var seenRows int64
	meta, err := Stream(ctx, c.Plan, externalOnlyTables{src: src}, Options{Now: testNow, Workers: 2}, func(batch *exec.Result, _ ir.Schema) error {
		seenRows += int64(batch.Rows)
		return nil
	})
	if err != nil {
		t.Fatalf("Stream 5M wide rows under 32 MiB budget failed: %v (peak=%d)", err, budget.Peak())
	}
	if seenRows != 5_000_000 || meta.Rows != 5_000_000 {
		t.Fatalf("rows = %d (meta=%d), want 5000000", seenRows, meta.Rows)
	}
	if peak := budget.Peak(); peak == 0 || peak > memLimit {
		t.Fatalf("budget.Peak() = %d bytes, want (0, %d]", peak, memLimit)
	}
	if used := budget.Used(); used != 0 {
		t.Fatalf("budget.Used() = %d after stream completion, want 0", used)
	}
}

// TestStream_BoundedMemory_ColstoreMultiBlock verifies bounded mem.Budget
// across a real multi-block colstore table (not only ExternalSource).
func TestStream_BoundedMemory_ColstoreMultiBlock(t *testing.T) {
	t.Parallel()

	const (
		numParts   = 4
		rowsPerPrt = 2048
		memLimit   = 32 << 20
	)
	payload := strings.Repeat("x", 512)
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	baseT := testNow.UnixMicro()
	var handles []*colstore.Handle
	for pIdx := 0; pIdx < numParts; pIdx++ {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{})
		for bIdx := 0; bIdx < rowsPerPrt/512; bIdx++ {
			batch := shred.NewBatch(shred.Options{TimeField: "ts"})
			for i := 0; i < 512; i++ {
				rowNum := pIdx*rowsPerPrt + bIdx*512 + i
				doc := fmt.Sprintf(`{"ts":%d,"host":"h%d","level":"info","msg":%q}`, baseT+int64(rowNum), rowNum%4, payload)
				if err := batch.AddJSON([]byte(doc), 0); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, colstore.NewHandle(p, nil))
	}
	if err := tbl.Apply(handles, nil); err != nil {
		t.Fatal(err)
	}

	c, err := query.CompileWith(`source=wide | fields _time, host, level, msg`, query.Options{Unordered: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	budget := mem.NewBudget(memLimit, cancel)
	ctx = mem.WithBudget(ctx, budget)

	var batches int
	meta, err := Stream(ctx, c.Plan, testTables{"wide": tbl}, Options{Now: testNow, Workers: 4}, func(batch *exec.Result, _ ir.Schema) error {
		batches++
		return nil
	})
	if err != nil {
		t.Fatalf("Stream colstore: %v", err)
	}
	if meta.Rows != numParts*rowsPerPrt || batches < numParts*2 {
		t.Fatalf("rows=%d batches=%d, want %d rows across multiple batches", meta.Rows, batches, numParts*rowsPerPrt)
	}
	if !meta.HasStats || meta.Stats.Blocks == 0 {
		t.Fatalf("expected non-empty stats, got HasStats=%v Stats=%+v", meta.HasStats, meta.Stats)
	}
	if budget.Peak() == 0 || budget.Peak() > memLimit {
		t.Fatalf("budget.Peak() = %d, want (0, %d]", budget.Peak(), memLimit)
	}
	if budget.Used() != 0 {
		t.Fatalf("budget.Used() = %d, want 0", budget.Used())
	}
}

// TestStream_MidStreamCancellation verifies cancelling ctx stops scan workers
// within 100ms and releases all budget bytes.
func TestStream_MidStreamCancellation(t *testing.T) {
	t.Parallel()

	exited := make(chan struct{})
	src := &syntheticWideSource{
		blocks:      10_000,
		rowsPerBlk:  1024,
		payloadSize: 128,
		scanExited:  exited,
	}
	c, err := query.CompileWith(`source=events | fields _time, host, payload`, query.Options{Unordered: true})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	budget := mem.NewBudget(32<<20, cancel)
	ctx = mem.WithBudget(ctx, budget)

	var batches int
	_, err = Stream(ctx, c.Plan, externalOnlyTables{src: src}, Options{Now: testNow, Workers: 2}, func(_ *exec.Result, _ ir.Schema) error {
		batches++
		if batches == 2 {
			cancel()
			return context.Canceled
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	select {
	case <-exited:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("scan worker did not exit within 100ms after cancellation")
	}
	if budget.Used() != 0 {
		t.Fatalf("budget.Used() = %d after cancellation, want 0", budget.Used())
	}
	if read := src.blocksRead.Load(); read > 20 {
		t.Fatalf("read %d blocks after cancelling at batch 2, expected early stop", read)
	}
}

// TestStream_MidStreamError verifies that an I/O error on block 3 surfaces
// cleanly after blocks 1-2 were delivered and leaves budget.Used() == 0.
func TestStream_MidStreamError(t *testing.T) {
	t.Parallel()

	ioErr := errors.New("injected block 3 I/O failure")
	src := &syntheticWideSource{
		blocks:      5,
		rowsPerBlk:  64,
		payloadSize: 64,
		onBlock: func(_ context.Context, blk int) error {
			if blk == 2 {
				return ioErr
			}
			return nil
		},
	}
	c, err := query.CompileWith(`source=events | fields _time, host, payload`, query.Options{Unordered: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	budget := mem.NewBudget(32<<20, cancel)
	ctx = mem.WithBudget(ctx, budget)

	var rows int64
	meta, err := Stream(ctx, c.Plan, externalOnlyTables{src: src}, Options{Now: testNow, Workers: 1}, func(batch *exec.Result, _ ir.Schema) error {
		rows += int64(batch.Rows)
		return nil
	})
	if !errors.Is(err, ioErr) {
		t.Fatalf("err = %v, want %v", err, ioErr)
	}
	if rows != 128 || meta.Rows != 128 {
		t.Fatalf("rows = %d (meta=%d), want 128 from blocks 1-2", rows, meta.Rows)
	}
	if budget.Used() != 0 {
		t.Fatalf("budget.Used() = %d, want 0", budget.Used())
	}
}
