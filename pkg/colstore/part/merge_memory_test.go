package part

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/internal/benchdata/sparse"
)

func TestMergeEstimateAccountsForEverySparseInput(t *testing.T) {
	const fields = 256
	var srcs []*Part
	for run := range 2 {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true})
		if err := w.WriteBatch(sparse.Run(run, fields)); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		srcs = append(srcs, p)
	}
	first, err := EstimateMergeRange(srcs[:1], nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	both, err := EstimateMergeRange(srcs, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	// The arithmetic sequences compress well, but both cursors hold
	// every present int64 until the two interleaved blocks are consumed.
	const ints = 8 * fields * (sparse.Rows / 2)
	if got := both.Bytes(1) - first.Bytes(1); got < ints {
		t.Fatalf("second input adds %d bytes, need at least %d", got, ints)
	}
	if got := both.Bytes(1); got < 2*ints {
		t.Fatalf("minimum reservation %d, want at least %d", got, 2*ints)
	}
}

func TestMergeEstimateIncludesRangeBoundaryAndExpandsConstants(t *testing.T) {
	const rows, size = 128, 4096
	docs := make([]string, 2*rows)
	for i := range rows {
		docs[i] = `{"svc":"a","text":"ok"}`
		docs[rows+i] = `{"svc":"b","text":"` + strings.Repeat("x", size) + `"}`
	}
	p := orderedBlocks(t, docs, make([]int64, len(docs)), rows)
	srcs := []*Part{p}
	split := p.firstKeys[1]
	narrow, err := EstimateMergeRange(srcs, nil, split, false)
	if err != nil {
		t.Fatal(err)
	}
	wide, err := EstimateMergeRange(srcs, split, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if narrow.Bytes(rows) >= rows*size || wide.Bytes(rows) < rows*size || wide.Bytes(1) >= wide.Bytes(rows) {
		t.Fatalf("narrow %d, wide %d, wide with one output row %d", narrow.Bytes(rows), wide.Bytes(rows), wide.Bytes(1))
	}
	limit := wide.Bytes(rows / 2)
	if smaller, need := wide.Fit(rows, limit); smaller != rows/2 || need > limit {
		t.Fatalf("got %d rows using %d bytes under %d", smaller, need, limit)
	}
	p.dirs[len(p.dirs)-1] ^= 1
	if _, err := EstimateMergeRange(srcs, nil, split, false); err != nil {
		t.Fatalf("read a block outside the range: %v", err)
	}
	if _, err := EstimateMergeRange(srcs, split, nil, false); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt directory returned %v", err)
	}
}

func TestMergeEstimateSizesBlockDictionary(t *testing.T) {
	const rows = 4096
	vals := make([]string, rows)
	for i := range vals {
		vals[i] = strings.Repeat("a", 384+i%2)
	}
	p, _, ref := writeTestPartStrings(t, vals, nil, Options{Ordered: true})
	if !ref.Dict() {
		t.Fatal("expected dictionary")
	}
	e, err := EstimateMergeRange([]*Part{p}, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if e.Bytes(rows) < rows*384 {
		t.Fatalf("reservation %d omits expanded dictionary values", e.Bytes(rows))
	}
}

func BenchmarkEstimateMergeRange(b *testing.B) {
	srcs := blueskyRuns(b, 16*defaultBlockRows, 4, defaultBlockRows)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := EstimateMergeRange(srcs, nil, nil, false); err != nil {
			b.Fatal(err)
		}
	}
}

func TestSmallerOutputKeepsRoomForLongValues(t *testing.T) {
	const size = 1 << 20
	values := make([]string, 512)
	values[0] = strings.Repeat("x", size)
	for i := 1; i < len(values); i++ {
		values[i] = strings.Repeat("y", i)
	}
	p, _, ref := writeTestPartStrings(t, values, nil, Options{Ordered: true})
	if ref.enc != encFlat {
		t.Fatal("expected flat strings")
	}
	e, err := EstimateMergeRange([]*Part{p, p}, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	// Both inputs can place their largest string at the front of the
	// same output block, regardless of its target number of rows.
	rows, need := e.Fit(len(values), e.fixed+size)
	if rows != 1 || need-e.fixed < 2*size {
		t.Fatalf("rows %d, output allowance %d", rows, need-e.fixed)
	}
}
