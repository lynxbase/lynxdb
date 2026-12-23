package shred

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestProgrammaticAppendBuildsTheSameColumns(t *testing.T) {
	parsed := NewBatch(Options{})
	for i, d := range []string{`{"n":1,"s":"a","f":0.5,"b":true}`, `{"s":"bb","z":null}`, `{"n":3,"s":"","b":false}`} {
		if err := parsed.AddJSON([]byte(d), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	built := NewBatch(Options{})
	built.Col("n", vec.KindInt).AppendInt(0, 1)
	built.Col("s", vec.KindString).AppendBytes(0, []byte("a"))
	built.Col("f", vec.KindFloat).AppendFloat(0, 0.5)
	built.Col("b", vec.KindBool).AppendBool(0, true)
	built.Col("s", vec.KindString).AppendByteRun(1, []byte("xxbb"), []uint32{2, 4, 4})
	built.Col("z", vec.KindNull).AppendNull(1)
	built.Col("n", vec.KindInt).AppendInts(2, []int64{3})
	built.Col("b", vec.KindBool).AppendBool(2, false)
	built.AppendRows([]int64{0, 1, 2}, 0)
	if !reflect.DeepEqual(rowsOf(t, built), rowsOf(t, parsed)) {
		t.Fatalf("built %v\nparsed %v", rowsOf(t, built), rowsOf(t, parsed))
	}
	if !reflect.DeepEqual(built.Times, parsed.Times) || built.Rows != 3 {
		t.Fatalf("times %v rows %d", built.Times, built.Rows)
	}
}

func TestCopyRowsSlicesEveryColumnShape(t *testing.T) {
	src := NewBatch(Options{})
	for i := 0; i < 500; i++ {
		doc := fmt.Sprintf(`{"dense":%d,"s":"v%d"`, i, i%7)
		if i%3 == 0 {
			doc += fmt.Sprintf(`,"sparse":%g,"flag":%v`, float64(i)/2, i%2 == 0)
		}
		if i < 40 {
			doc += `,"early":"x"`
		}
		if i == 250 {
			doc += `,"once":[1,"two"],"nothing":null`
		}
		if err := src.AddJSON([]byte(doc+"}"), int64(1000+i)); err != nil {
			t.Fatal(err)
		}
	}
	want := rowsOf(t, src)
	for _, cut := range [][]int{{0, 500}, {0, 1}, {30, 50}, {249, 252}, {251, 500}, {100, 100}, {37, 463}} {
		dst := NewBatch(Options{})
		// Rows already in the destination must keep their values.
		if err := dst.AddJSON([]byte(`{"dense":-1,"own":true}`), 5); err != nil {
			t.Fatal(err)
		}
		src.CopyRows(dst, cut[0], cut[1])
		src.CopyRows(dst, cut[0], cut[1])
		got := rowsOf(t, dst)
		n := cut[1] - cut[0]
		if len(got) != 1+2*n || !reflect.DeepEqual(got[0], map[string]any{"dense": int64(-1), "own": true}) {
			t.Fatalf("cut %v: %d rows, first %v", cut, len(got), got[0])
		}
		for i := 0; i < 2*n; i++ {
			if !reflect.DeepEqual(got[1+i], want[cut[0]+i%n]) || dst.Times[1+i] != int64(1000+cut[0]+i%n) {
				t.Fatalf("cut %v: copied row %d = %v @%d, want %v", cut, i, got[1+i], dst.Times[1+i], want[cut[0]+i%n])
			}
		}
	}
}

func TestSplitHeadSlicesEveryColumnShape(t *testing.T) {
	build := func() *Batch {
		b := NewBatch(Options{})
		for i := 0; i < 200; i++ {
			doc := fmt.Sprintf(`{"dense":%d,"s":"v%d"`, i, i%11)
			if i%3 == 0 {
				doc += fmt.Sprintf(`,"sparse":%g,"flag":%v`, float64(i)/4, i%2 == 0)
			}
			if i < 60 {
				doc += `,"early":"head_only"`
			}
			if i >= 140 {
				doc += `,"late":"tail_only"`
			}
			if i < 120 {
				doc += fmt.Sprintf(`,"trailing_gap":%d`, i)
			}
			if i == 100 {
				doc += `,"empty":"","once":[1,"two"],"nothing":null`
			}
			if err := b.AddJSON([]byte(doc+"}"), int64(2000+i)); err != nil {
				t.Fatal(err)
			}
		}

		return b
	}

	full := build()
	wantRows := rowsOf(t, full)
	wantBytes := full.Bytes

	for _, split := range []int{1, 59, 60, 100, 120, 140, 199} {
		b := build()
		var headRows []map[string]any
		var headTimes []int64
		var headBytes int
		err := b.SplitHead(split, func(head *Batch) error {
			if head.Rows != split {
				t.Fatalf("split %d: head.Rows = %d", split, head.Rows)
			}
			headRows = rowsOf(t, head)
			headTimes = append([]int64(nil), head.Times...)
			headBytes = head.Bytes

			return nil
		})
		if err != nil {
			t.Fatalf("split %d: %v", split, err)
		}
		if b.Rows != 200-split {
			t.Fatalf("split %d: tail.Rows = %d, want %d", split, b.Rows, 200-split)
		}
		if headBytes+b.Bytes != wantBytes {
			t.Fatalf("split %d: bytes %d + %d != %d", split, headBytes, b.Bytes, wantBytes)
		}
		tailRows := rowsOf(t, b)
		got := append(headRows, tailRows...)
		gotTimes := append(headTimes, b.Times...)
		if !reflect.DeepEqual(got, wantRows) {
			t.Fatalf("split %d: rows mismatch", split)
		}
		for i, ts := range gotTimes {
			if ts != int64(2000+i) {
				t.Fatalf("split %d: time[%d] = %d, want %d", split, i, ts, 2000+i)
			}
		}
		// Appending another batch via CopyRows into the shifted tail must work.
		extra := NewBatch(Options{})
		if err := extra.AddJSON([]byte(`{"dense":999,"s":"extra","trailing_gap":999,"extra_only":true}`), 9999); err != nil {
			t.Fatal(err)
		}
		extra.CopyRows(b, 0, extra.Rows)
		if b.Rows != 200-split+1 {
			t.Fatalf("split %d: after CopyRows got %d rows", split, b.Rows)
		}
	}

	// Places-only string columns (as merged sharedPlan uses, len(Ends) == 0).
	pb := NewBatch(Options{})
	p := pb.Col("places", vec.KindString)
	times := make([]int64, 200)
	for i := range 200 {
		times[i] = int64(i)
		if i%2 == 0 {
			p.AppendPlaces(i, 1)
		}
	}
	pb.AppendRows(times, 200)
	var headPlaces int
	if err := pb.SplitHead(101, func(head *Batch) error {
		headPlaces = head.Lookup("places", vec.KindString).Count

		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tailCol := pb.Lookup("places", vec.KindString)
	if headPlaces != 51 || tailCol.Count != 49 {
		t.Fatalf("places split = %d + %d, want 51 + 49", headPlaces, tailCol.Count)
	}
	extra := NewBatch(Options{})
	extra.Col("places", vec.KindString).AppendPlaces(0, 1)
	extra.AppendRows([]int64{999}, 1)
	extra.CopyRows(pb, 0, extra.Rows)
	if tailCol.Count != 50 || tailCol.Row(tailCol.Count-1) != pb.Rows-1 {
		t.Fatalf("places after CopyRows: count=%d lastRow=%d batchRows=%d", tailCol.Count, tailCol.Row(tailCol.Count-1), pb.Rows)
	}
}
