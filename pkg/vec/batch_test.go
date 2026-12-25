package vec

import "testing"

func TestBatchAppendAndResetReuse(t *testing.T) {
	names := []string{"name", "count", "ratio", "active"}
	kinds := []Kind{KindString, KindInt, KindFloat, KindBool}
	b := NewBatch(names, kinds, 160)

	if idx := b.ColIndex("ratio"); idx != 2 {
		t.Fatalf("ColIndex(ratio) = %d, want 2", idx)
	}
	if idx := b.ColIndex("missing"); idx != -1 {
		t.Fatalf("ColIndex(missing) = %d, want -1", idx)
	}

	// Pass 1: 150 non-null rows — Valid bitmaps must remain nil.
	for i := 0; i < 150; i++ {
		b.Cols[0].AppendString("item")
		b.Cols[1].AppendInt(int64(i * 10))
		b.Cols[2].AppendFloat(float64(i) * 0.5)
		b.Cols[3].AppendBool(i%2 == 0)
		b.Rows++
	}
	for c := range b.Cols {
		if b.Cols[c].Valid != nil {
			t.Fatalf("col %d allocated Valid bitmap without any null rows", c)
		}
		if b.Cols[c].Rows != 150 {
			t.Fatalf("col %d Rows = %d, want 150", c, b.Cols[c].Rows)
		}
	}

	// Append null at row 150 across multi-word (>128) boundary, then valid row 151.
	for c := range b.Cols {
		b.Cols[c].AppendNull()
	}
	b.Rows++
	b.Cols[0].AppendBytes([]byte("tail"))
	b.Cols[1].AppendInt(999)
	b.Cols[2].AppendFloat(42.25)
	b.Cols[3].AppendBool(true)
	b.Rows++

	for i := 0; i < 150; i++ {
		for c := range b.Cols {
			if !b.Cols[c].IsValid(i) {
				t.Fatalf("col %d row %d unexpectedly null", c, i)
			}
		}
		if got := string(b.Cols[0].Bytes(i)); got != "item" {
			t.Fatalf("row %d str = %q, want item", i, got)
		}
		if got := b.Cols[1].Int(i); got != int64(i*10) {
			t.Fatalf("row %d int = %d, want %d", i, got, i*10)
		}
		if got := b.Cols[3].Bool(i); got != (i%2 == 0) {
			t.Fatalf("row %d bool = %v, want %v", i, got, i%2 == 0)
		}
	}
	for c := range b.Cols {
		if b.Cols[c].IsValid(150) {
			t.Fatalf("col %d row 150 expected null", c)
		}
		if !b.Cols[c].IsValid(151) {
			t.Fatalf("col %d row 151 expected valid", c)
		}
	}
	if got := string(b.Cols[0].Bytes(151)); got != "tail" {
		t.Fatalf("row 151 str = %q, want tail", got)
	}
	if b.RetainedBytes() <= 0 {
		t.Fatalf("RetainedBytes() = %d, want > 0", b.RetainedBytes())
	}

	// Reset and verify 0 allocations when reusing warmed buffers.
	b.Reset()
	if b.Rows != 0 {
		t.Fatalf("after Reset Rows = %d, want 0", b.Rows)
	}
	allocs := testing.AllocsPerRun(20, func() {
		b.Reset()
		for i := 0; i < 100; i++ {
			b.Cols[0].AppendString("item")
			b.Cols[1].AppendInt(int64(i))
			b.Cols[2].AppendFloat(1.5)
			b.Cols[3].AppendBool(true)
			b.Rows++
		}
	})
	if allocs != 0 {
		t.Fatalf("reused Batch allocated %.1f allocs/op, want 0", allocs)
	}
}
