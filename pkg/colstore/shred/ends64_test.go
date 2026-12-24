package shred

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func setEnds64ThresholdForTest(t *testing.T, limit uint64) {
	t.Helper()
	prev := ends64Threshold
	ends64Threshold = limit
	t.Cleanup(func() { ends64Threshold = prev })
}

func TestColumnEnds64PromotionIdentical(t *testing.T) {
	const n = 200
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"k":"k%03d","msg":"payload-value-%04d-abcdef","nested":{"arr":[%d,%d]}}`,
			1_700_000_000_000+int64(n-i), i%13, i, i, i*2))
	}

	// Build baseline 32-bit batch.
	base := NewBatch(Options{TimeField: "ts"})
	for i, d := range docs {
		if err := base.AddJSON(d, int64(i)); err != nil {
			t.Fatalf("base AddJSON(%d): %v", i, err)
		}
	}

	// Build promoted 64-bit batch using a lowered promotion threshold.
	setEnds64ThresholdForTest(t, 64)
	prom := NewBatch(Options{TimeField: "ts"})
	for i, d := range docs {
		if err := prom.AddJSON(d, int64(i)); err != nil {
			t.Fatalf("prom AddJSON(%d): %v", i, err)
		}
	}

	msgBase := base.Lookup("msg", vec.KindString)
	msgProm := prom.Lookup("msg", vec.KindString)
	if msgProm == nil || msgProm.Ends64 == nil || msgProm.Ends != nil {
		t.Fatalf("expected msg column to promote to Ends64; Ends=%v Ends64=%v", len(msgProm.Ends), len(msgProm.Ends64))
	}
	if msgBase.Count != msgProm.Count {
		t.Fatalf("count mismatch: base=%d prom=%d", msgBase.Count, msgProm.Count)
	}
	for i := 0; i < msgBase.Count; i++ {
		if !bytes.Equal(msgBase.Bytes(i), msgProm.Bytes(i)) {
			t.Fatalf("Bytes(%d) mismatch: base=%q prom=%q", i, msgBase.Bytes(i), msgProm.Bytes(i))
		}
		if msgBase.End(i) != msgProm.End(i) {
			t.Fatalf("End(%d) mismatch: base=%d prom=%d", i, msgBase.End(i), msgProm.End(i))
		}
	}

	// Verify SortBy (both permuteRuns and general permute) preserves bit-for-bit payloads.
	base.SortBy([]string{"k"})
	prom.SortBy([]string{"k"})
	for i := 0; i < msgBase.Count; i++ {
		if !bytes.Equal(msgBase.Bytes(i), msgProm.Bytes(i)) {
			t.Fatalf("after SortBy Bytes(%d) mismatch: base=%q prom=%q", i, msgBase.Bytes(i), msgProm.Bytes(i))
		}
	}

	// Verify CopyRows produces identical bytes.
	baseCopy := NewBatch(Options{TimeField: "ts"})
	promCopy := NewBatch(Options{TimeField: "ts"})
	base.CopyRows(baseCopy, 10, 150)
	prom.CopyRows(promCopy, 10, 150)
	cBase := baseCopy.Lookup("msg", vec.KindString)
	cProm := promCopy.Lookup("msg", vec.KindString)
	if cProm.Ends64 == nil {
		t.Fatalf("expected CopyRows destination to promote to Ends64")
	}
	for i := 0; i < cBase.Count; i++ {
		if !bytes.Equal(cBase.Bytes(i), cProm.Bytes(i)) {
			t.Fatalf("CopyRows Bytes(%d) mismatch: base=%q prom=%q", i, cBase.Bytes(i), cProm.Bytes(i))
		}
	}

	// Verify Interleave across promoted batches.
	interBase := NewBatch(Options{TimeField: "ts"})
	interProm := NewBatch(Options{TimeField: "ts"})
	picks := make([]uint32, 40)
	for i := range picks {
		picks[i] = uint32(i % 2)
	}
	interBase.Interleave([]Run{{Batch: base, From: 0, To: 20}, {Batch: baseCopy, From: 0, To: 20}}, picks)
	interProm.Interleave([]Run{{Batch: prom, From: 0, To: 20}, {Batch: promCopy, From: 0, To: 20}}, picks)
	iBase := interBase.Lookup("msg", vec.KindString)
	iProm := interProm.Lookup("msg", vec.KindString)
	for i := 0; i < iBase.Count; i++ {
		if !bytes.Equal(iBase.Bytes(i), iProm.Bytes(i)) {
			t.Fatalf("Interleave Bytes(%d) mismatch: base=%q prom=%q", i, iBase.Bytes(i), iProm.Bytes(i))
		}
	}

	// Verify SplitHead preserves both head and tail bit-for-bit.
	var headBase, headProm [][]byte
	if err := base.SplitHead(75, func(b *Batch) error {
		c := b.Lookup("msg", vec.KindString)
		for i := 0; i < c.Count; i++ {
			headBase = append(headBase, append([]byte(nil), c.Bytes(i)...))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := prom.SplitHead(75, func(b *Batch) error {
		c := b.Lookup("msg", vec.KindString)
		for i := 0; i < c.Count; i++ {
			headProm = append(headProm, append([]byte(nil), c.Bytes(i)...))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(headBase) != len(headProm) {
		t.Fatalf("SplitHead len mismatch: %d vs %d", len(headBase), len(headProm))
	}
	for i := range headBase {
		if !bytes.Equal(headBase[i], headProm[i]) {
			t.Fatalf("SplitHead head[%d] mismatch: %q vs %q", i, headBase[i], headProm[i])
		}
	}
	for i := 0; i < msgBase.Count; i++ {
		if !bytes.Equal(msgBase.Bytes(i), msgProm.Bytes(i)) {
			t.Fatalf("SplitHead tail[%d] mismatch: %q vs %q", i, msgBase.Bytes(i), msgProm.Bytes(i))
		}
	}
}

func TestColumnEnds64PopRollbackAndPutRest(t *testing.T) {
	setEnds64ThresholdForTest(t, 32)
	b := NewBatch(Options{MaxColumns: 2})
	f1 := b.FieldOfString("a")
	f2 := b.FieldOfString("b")
	if f1 == nil || f2 == nil {
		t.Fatal("expected fields a and b")
	}

	// Row 0: committed, pushes column a past 32 bytes.
	b.NextRow()
	b.PutStr(f1, 0, "012345678901234567890123456789012345")
	var vbuf []byte
	vbuf = variant.AppendStr(vbuf[:0], "overflow-row-0-payload-exceeds-threshold")
	b.PutRestStr(0, "extra", vbuf)

	// Row 1: appended then rolled back across Ends64.
	b.NextRow()
	b.PutStr(f1, 1, "rollback-value-that-should-be-popped")
	vbuf = variant.AppendStr(vbuf[:0], "rollback-rest")
	b.PutRestStr(1, "extra", vbuf)
	b.RollbackRow(1)

	// Row 1 (replacement): committed.
	b.NextRow()
	b.PutStr(f1, 1, "kept-row-1-value")
	vbuf = variant.AppendStr(vbuf[:0], "kept-rest-1")
	b.PutRestStr(1, "extra", vbuf)

	b.AppendRows([]int64{100, 200}, 128)

	colA := b.Lookup("a", vec.KindString)
	if colA.Ends64 == nil || colA.Count != 2 {
		t.Fatalf("expected promoted colA with 2 rows; count=%d ends64=%v", colA.Count, colA.Ends64)
	}
	if got := string(colA.Bytes(0)); got != "012345678901234567890123456789012345" {
		t.Fatalf("colA[0] = %q", got)
	}
	if got := string(colA.Bytes(1)); got != "kept-row-1-value" {
		t.Fatalf("colA[1] = %q", got)
	}
	if b.RestSpilled() != 2 {
		t.Fatalf("RestSpilled = %d, want 2 (rolled-back row excluded)", b.RestSpilled())
	}
	restCol := b.Lookup(RestPath, vec.KindVariant)
	if restCol == nil || restCol.Count != 2 || restCol.Ends64 == nil {
		t.Fatalf("expected promoted _rest column with 2 rows; restCol=%+v", restCol)
	}

	// Verify pool drops Ends64-promoted batches instead of reusing them.
	if batchPool.Reset(b) {
		t.Fatal("expected batchPool.Reset to reject Ends64-promoted batch")
	}
}

func TestBatchPoolReleasesOversizedColumnSpikes(t *testing.T) {
	b := NewBatch(Options{MaxColumns: MaxAllowedColumns})
	b.NextRow()
	for i := 0; i < maxPooledColumns+10; i++ {
		f := b.FieldOfString(fmt.Sprintf("k%d", i))
		b.PutInt(f, 0, int64(i))
	}
	b.AppendRows([]int64{1}, 64)
	if batchPool.Reset(b) {
		t.Fatalf("expected batchPool.Reset to release batch with %d columns (> %d)", len(b.cols), maxPooledColumns)
	}
}

func TestColumnEnds64ZeroOverheadOnNarrowBatches(t *testing.T) {
	b := NewBatch(Options{TimeField: "ts"})
	for i := 0; i < 64; i++ {
		if err := b.AddJSON([]byte(fmt.Sprintf(`{"ts":%d,"msg":"narrow-%d"}`, i+1, i)), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	col := b.Lookup("msg", vec.KindString)
	if col.Ends64 != nil {
		t.Fatal("narrow batch unexpectedly allocated Ends64")
	}
	if len(col.Ends) != 64 {
		t.Fatalf("len(Ends) = %d, want 64", len(col.Ends))
	}
}

func TestColumnEnds64Real2GiBThreshold(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping >2 GiB sparse buffer test in -short mode")
	}
	// Pre-size Data to just below 2 GiB using anonymous zero pages (only
	// touched boundary pages consume physical RSS) and cross 1<<31 with the
	// real defaultEnds64Threshold.
	const preLen = int(defaultEnds64Threshold) - 4
	c := &Column{
		Path:    "prompt",
		Kind:    vec.KindString,
		Count:   1,
		Ends:    []uint32{uint32(preLen)},
		Data:    make([]byte, preLen, preLen+64),
		lastRow: 0,
	}
	copy(c.Data[preLen-4:preLen], "tail")
	c.place(1)
	c.Data = append(c.Data, "beyond-2gib"...)
	c.appendEnd(len(c.Data))

	if c.Ends != nil || len(c.Ends64) != 2 {
		t.Fatalf("expected real 2 GiB promotion; Ends=%v len(Ends64)=%d", c.Ends, len(c.Ends64))
	}
	if got := string(c.Bytes(1)); got != "beyond-2gib" {
		t.Fatalf("Bytes(1) = %q, want %q", got, "beyond-2gib")
	}
	if got := c.End(1); got != defaultEnds64Threshold+7 {
		t.Fatalf("End(1) = %d, want %d", got, defaultEnds64Threshold+7)
	}
	c.pop()
	if c.Count != 1 || len(c.Ends64) != 1 || len(c.Data) != preLen {
		t.Fatalf("after pop: count=%d len(Ends64)=%d len(Data)=%d", c.Count, len(c.Ends64), len(c.Data))
	}
}
