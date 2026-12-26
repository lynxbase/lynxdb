package shred

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestSlabRuns(t *testing.T) {
	b := NewBatch(Options{TargetBytes: 4 << 20})
	c := b.Col("body", vec.KindString)
	c.AppendBytes(0, []byte("first"))
	first := &c.Bytes(0)[0]
	data := []byte("prefix")
	offsets := []uint32{uint32(len(data))}
	for i, n := range []int{0, slabSize - 5, 0, 6, slabSize + 1, 0, 33, slabSize} {
		data = append(data, bytes.Repeat([]byte{byte(i)}, n)...)
		offsets = append(offsets, uint32(len(data)))
	}
	c.AppendByteRun(1, data, offsets)
	if &c.Bytes(0)[0] != first || len(c.chunks) < 2 {
		t.Fatal("growth moved earlier payloads or failed to roll pages")
	}
	for i := 1; i < len(offsets); i++ {
		if !bytes.Equal(c.Bytes(i), data[offsets[i-1]:offsets[i]]) {
			t.Fatalf("bad run value %d", i)
		}
	}
	fill := c.ReserveRun(c.Count, 3, slabSize/2)
	for i := range fill {
		fill[i] = byte(i)
	}
	c.ReserveRun(c.Count, 2, 0)
	b.AppendRows(make([]int64, c.Count), len(data)+len(fill))
	if !bytes.Equal(c.Bytes(c.Count-3), fill[slabSize:]) || len(c.Bytes(c.Count-1)) != 0 {
		t.Fatal("bad reserved run")
	}
	if c.DataEnd() != uint64(len(data)-1+len(fill)) {
		t.Fatal(c.DataEnd())
	}
	if b.Retained() < int(c.DataEnd()) {
		t.Fatal("missing slab or standalone allocation")
	}
	flat := b.FlatColumns()[0]
	if len(flat.Data) != int(c.DataEnd()) {
		t.Fatal("bad flat length")
	}
	for i := range c.Count {
		if !bytes.Equal(c.Bytes(i), flat.Bytes(i)) {
			t.Fatal(i)
		}
	}
	b.Reset()
	if c.Data != nil || c.base != 0 || len(c.chunks) != 0 || b.Retained() >= slabSize {
		t.Fatal("retained payloads after reset")
	}
	for _, p := range c.chunks[:cap(c.chunks)] {
		if p.data != nil {
			t.Fatal("stale chunk")
		}
	}
	for _, p := range b.slabs.pages[:cap(b.slabs.pages)] {
		if p != nil {
			t.Fatal("stale slab")
		}
	}
}

func TestSlabRows(t *testing.T) {
	for _, limit := range []uint64{128, defaultEnds64Threshold} {
		setEnds64ThresholdForTest(t, limit)
		for _, ordered := range []bool{false, true} {
			flat, paged := NewBatch(Options{}), NewBatch(Options{TargetBytes: 1 << 20})
			for i := range 256 {
				v := strings.Repeat("x", i%19*300)
				doc := fmt.Sprintf(`{"s":"%s%d","v":[%d],"s":"tail","k":"%d","msg":"%s\\n%d"}`, v, i, i, i%9, v, i)
				if i%3 == 0 {
					doc = fmt.Sprintf(`{"msg":"%s","v":[%d],"k":"%d"}`, v, i, i%9)
				}
				ts := (i * 53) % 256
				if ordered {
					ts = (i + 128) % 256
				}
				for _, b := range []*Batch{flat, paged} {
					if err := b.AddJSON([]byte(doc), int64(ts)); err != nil {
						t.Fatal(err)
					}
					if err := b.AddJSON([]byte(`{"msg":"`+v+`","s":[],"s":3,}`), 0); err == nil {
						t.Fatal("accepted malformed row")
					}
				}
			}
			comparePayloads(t, flat, paged)
			for _, b := range []*Batch{flat, paged} {
				if ordered {
					b.SortBy(nil)
				} else {
					b.SortBy([]string{"k"})
				}
			}
			comparePayloads(t, flat, paged)
			a, z := NewBatch(Options{}), NewBatch(Options{TargetBytes: 1 << 20})
			flat.CopyRows(a, 3, 83)
			paged.CopyRows(z, 3, 83)
			picks := make([]uint32, 256)
			for i := range picks {
				picks[i] = uint32(i % 2)
			}
			a.Interleave([]Run{{Batch: flat, To: 128}, {Batch: flat, From: 128, To: 256}}, picks)
			z.Interleave([]Run{{Batch: paged, To: 128}, {Batch: paged, From: 128, To: 256}}, picks)
			comparePayloads(t, a, z)
			head := NewBatch(Options{})
			a.CopyRows(head, 0, 145)
			if err := z.SplitHead(145, func(b *Batch) error { comparePayloads(t, head, b); return nil }); err != nil {
				t.Fatal(err)
			}
			tail := NewBatch(Options{})
			a.CopyRows(tail, 145, a.Rows)
			comparePayloads(t, tail, z)
			z.Reset()
			paged.Reset()
		}
	}
}

func TestSlabSortFixedWidth(t *testing.T) {
	const n = 1024
	for _, limit := range []uint64{128, defaultEnds64Threshold} {
		setEnds64ThresholdForTest(t, limit)
		a, b := NewBatch(Options{}), NewBatch(Options{TargetBytes: 1 << 20})
		times := make([]int64, n)
		for i := range times {
			times[i] = int64(i * 53 % n)
			v := bytes.Repeat([]byte{byte(i)}, 514)
			// Same total and first width as the fixed column.
			width := 513
			if i == 42 {
				width--
			} else if i == 43 {
				width++
			}
			for _, batch := range []*Batch{a, b} {
				batch.Col("fixed", vec.KindString).AppendBytes(i, v[:513])
				batch.Col("varying", vec.KindString).AppendBytes(i, v[:width])
			}
		}
		for _, batch := range []*Batch{a, b} {
			batch.AppendRows(times, 2*n*513)
			batch.SortBy(nil)
		}
		comparePayloads(t, a, b)
		b.Reset()
	}
}

func comparePayloads(t *testing.T, a, b *Batch) {
	t.Helper()
	if !slices.Equal(a.Times, b.Times) || !slices.Equal(a.Sizes(nil), b.Sizes(nil)) {
		t.Fatal("batch sizes or times differ")
	}
	for _, c := range a.Columns() {
		if !c.HasPayloads() {
			continue
		}
		d := b.Lookup(c.Path, c.Kind)
		for i := range c.Count {
			if c.Row(i) != d.Row(i) || c.End(i) != d.End(i) || !bytes.Equal(c.Bytes(i), d.Bytes(i)) {
				t.Fatalf("%s[%d] differs", c.Path, i)
			}
		}
	}
}

func TestSlabReservation(t *testing.T) {
	b := NewBatch(Options{TargetBytes: 64000})
	sizes := []ColumnSize{{Values: 2000},
		{Path: "msg", Kind: vec.KindString, Values: 1000, Bytes: 12000, Sparse: true},
		{Path: "i", Kind: vec.KindInt, Values: 2000},
		{Path: "f", Kind: vec.KindFloat, Values: 1000, Sparse: true},
	}
	b.Reserve(sizes)
	msg := b.Lookup("msg", vec.KindString)
	i := b.Lookup("i", vec.KindInt)
	f := b.Lookup("f", vec.KindFloat)
	if cap(msg.Ends)+cap(msg.RowIDs)+cap(i.Ints)+cap(f.Floats)+len(b.slabs.pages) != 0 {
		t.Fatal("eager allocation")
	}
	msg.AppendBytes(1, []byte("x"))
	i.AppendInt(0, 1)
	f.AppendFloat(1, 1)
	if cap(msg.Ends) < 1000 || cap(msg.RowIDs) < 1000 || cap(i.Ints) < 2000 || cap(f.Floats) < 1000 || cap(msg.Data) < 12000 {
		t.Fatal("missing first-touch reservation")
	}
	b.AppendRows([]int64{0, 1}, 1)
	b.Reset()
	if msg.hint.values != 500 || msg.hint.bytes != 6000 || i.hint.values != 1000 {
		t.Fatal("estimates did not decay")
	}
	b.Reserve([]ColumnSize{{Values: 1 << 24}, {Path: "other", Kind: vec.KindBool, Values: 1 << 24, Sparse: true}})
	other := b.Lookup("other", vec.KindBool)
	other.AppendBool(1, true)
	reserved := cap(b.Times)*8 + cap(other.Bools) + 4*cap(other.RowIDs)
	if reserved > b.opts.TargetBytes || other.hint.values == 0 {
		t.Fatalf("reservation %d exceeds target", reserved)
	}
}

func TestSlabReleaseLeavesActiveBatchesAlone(t *testing.T) {
	active := NewBatch(Options{TargetBytes: slabSize})
	defer active.Reset()
	active.AddText([]byte("active"), 1)
	spare := NewBatch(Options{TargetBytes: slabSize})
	spare.AddText([]byte("spare"), 2)
	spare.Reset()
	ReleaseSlabs(0)
	slabPool.Lock()
	cached := len(slabPool.free)
	slabPool.Unlock()
	if cached != 0 || string(active.Columns()[0].Bytes(0)) != "active" {
		t.Fatal("pressure release must drop only idle pages")
	}
}
