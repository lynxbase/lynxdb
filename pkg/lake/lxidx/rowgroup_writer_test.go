package lxidx

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestRowGroupWriter_MatchesAddVBlockAndSpillsCleanly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cols := []ColumnDesc{
		{Path: part.TimePath, Kind: vec.KindInt, LeafColIdx: 0, NoWords: true},
		{Path: "service", Kind: vec.KindString, LeafColIdx: 1},
		{Path: "body", Kind: vec.KindString, LeafColIdx: 2},
		{Path: "status", Kind: vec.KindInt, LeafColIdx: 3},
		{Path: "latency", Kind: vec.KindFloat, LeafColIdx: 4},
	}

	const rowsPerRG = 10000
	const vbRows = 4096
	times := make([]int64, rowsPerRG)
	svcs := make([][]byte, rowsPerRG)
	bodies := make([][]byte, rowsPerRG)
	statuses := make([]int64, rowsPerRG)
	latencies := make([]float64, rowsPerRG)

	baseTime := int64(1_700_000_000) * 1e9
	for i := range rowsPerRG {
		times[i] = baseTime + int64(i)*1e6
		svcs[i] = []byte(fmt.Sprintf("svc-%d", i%4))
		if i == 5000 {
			bodies[i] = []byte("unique_rg_parity_needle payload_padding_for_own_column_threshold_abcdef")
		} else {
			bodies[i] = []byte(fmt.Sprintf("regular_log_line_%03d payload_padding_for_own_column_threshold_abcdef", i%128))
		}
		statuses[i] = 200 + int64(i%5)
		latencies[i] = 1.25 + float64(i%20)*0.5
	}

	src := SourceBinding{URI: "s3://bench/parity.parquet", Size: 4 << 20, ETag: "etag-1"}

	// Build via AddVBlock.
	var bufA bytes.Buffer
	wA, err := NewWriter(&bufA, cols, WriterOptions{
		Source:     src,
		VBlockRows: vbRows,
	})
	if err != nil {
		t.Fatal(err)
	}
	for off := 0; off < rowsPerRG; off += vbRows {
		end := min(off+vbRows, rowsPerRG)
		if err := wA.AddVBlock(VBlockInput{
			RowGroupIdx:   0,
			RGRowOffset:   uint32(off),
			FileRowOffset: uint64(off),
			Rows:          uint32(end - off),
			Times:         times[off:end],
			Columns: []VBlockColumn{
				{ColID: 0, Ints: times[off:end]},
				{ColID: 1, Strings: svcs[off:end]},
				{ColID: 2, Strings: bodies[off:end]},
				{ColID: 3, Ints: statuses[off:end]},
				{ColID: 4, Floats: latencies[off:end]},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := wA.Close(); err != nil {
		t.Fatal(err)
	}

	// Build via BeginRowGroup + column-at-a-time streaming with low spill threshold.
	var bufB bytes.Buffer
	budget := mem.NewBudget(16<<20, nil)
	wB, err := NewWriter(&bufB, cols, WriterOptions{
		Source:              src,
		VBlockRows:          vbRows,
		FilterGroupMaxBytes: 32 << 10,
		SpillThresholdBytes: 32 << 10,
		SpillDir:            t.TempDir(),
		Budget:              budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	rgw, err := wB.BeginRowGroup(0, rowsPerRG)
	if err != nil {
		t.Fatal(err)
	}
	for vb := range rgw.NumVBlocks() {
		lo := vb * vbRows
		hi := min(lo+vbRows, rowsPerRG)
		if err := rgw.SetVBlockTimes(vb, times[lo:hi]); err != nil {
			t.Fatal(err)
		}
		if err := rgw.AddColumnVBlock(vb, VBlockColumn{ColID: 0, Ints: times[lo:hi]}); err != nil {
			t.Fatal(err)
		}
	}
	for vb := range rgw.NumVBlocks() {
		lo := vb * vbRows
		hi := min(lo+vbRows, rowsPerRG)
		if err := rgw.AddColumnVBlock(vb, VBlockColumn{ColID: 1, Strings: svcs[lo:hi]}); err != nil {
			t.Fatal(err)
		}
	}
	for vb := range rgw.NumVBlocks() {
		lo := vb * vbRows
		hi := min(lo+vbRows, rowsPerRG)
		if err := rgw.AddColumnVBlock(vb, VBlockColumn{ColID: 2, Strings: bodies[lo:hi]}); err != nil {
			t.Fatal(err)
		}
	}
	for vb := range rgw.NumVBlocks() {
		lo := vb * vbRows
		hi := min(lo+vbRows, rowsPerRG)
		if err := rgw.AddColumnVBlock(vb, VBlockColumn{ColID: 3, Ints: statuses[lo:hi]}); err != nil {
			t.Fatal(err)
		}
	}
	for vb := range rgw.NumVBlocks() {
		lo := vb * vbRows
		hi := min(lo+vbRows, rowsPerRG)
		if err := rgw.AddColumnVBlock(vb, VBlockColumn{ColID: 4, Floats: latencies[lo:hi]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := rgw.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := wB.Close(); err != nil {
		t.Fatal(err)
	}
	if budget.Used() != 0 {
		t.Fatalf("budget leaked %d bytes after Close", budget.Used())
	}

	ixA, err := Open(ctx, newDirectMemSource(bufA.Bytes()), src, 0, nil)
	if err != nil {
		t.Fatalf("Open A: %v", err)
	}
	defer ixA.Close()
	ixB, err := Open(ctx, newDirectMemSource(bufB.Bytes()), src, 0, nil)
	if err != nil {
		t.Fatalf("Open B: %v", err)
	}
	defer ixB.Close()

	if ixA.Hotcache().SourceRows != ixB.Hotcache().SourceRows ||
		len(ixA.Hotcache().VBlocks) != len(ixB.Hotcache().VBlocks) {
		t.Fatalf("metadata mismatch A vs B")
	}

	probe := part.FilterProbe{Hashes: tokenfilter.AppendHashes(nil, []byte("unique_rg_parity_needle"))}
	mA, err := ixA.PruneBlocksInColumn(ctx, 2, vec.KindString, probe, 1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	mB, err := ixB.PruneBlocksInColumn(ctx, 2, vec.KindString, probe, 1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(mA) != 1 || len(mB) != 1 || mA[0] != 1 || mB[0] != 1 {
		t.Fatalf("prune mismatch: mA=%v mB=%v", mA, mB)
	}
}
