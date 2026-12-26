package shred

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// randomBatch returns a batch of rows of sparse and mixed columns.
func randomBatch(t *testing.T, seed int64, n int) *Batch {
	t.Helper()
	r := rand.New(rand.NewSource(seed))
	b := NewBatch(Options{})
	for i := 0; i < n; i++ {
		doc := fmt.Sprintf(`{"seq":%d,"src":%d`, i, seed)
		if r.Intn(8) != 0 {
			doc += fmt.Sprintf(`,"svc":"s%d"`, r.Intn(6))
		}
		switch r.Intn(5) {
		case 0:
			doc += fmt.Sprintf(`,"mixed":%d`, r.Intn(9)-4)
		case 1:
			doc += fmt.Sprintf(`,"mixed":"m%d"`, r.Intn(4))
		case 2:
			doc += `,"mixed":null`
		case 3:
			doc += fmt.Sprintf(`,"mixed":%v,"flag":%v`, r.Intn(2) == 0, r.Intn(3) == 0)
		}
		if r.Intn(30) == 0 {
			doc += fmt.Sprintf(`,"rare":{"f":%g,"tags":["a",%d]}`, float64(i)/7, i)
		}
		if err := b.AddJSON([]byte(doc+"}"), int64(r.Intn(1000))); err != nil {
			t.Fatal(err)
		}
	}

	return b
}

func TestInterleaveTakesTheRowsOfRunsInTheOrderPicked(t *testing.T) {
	only := NewBatch(Options{})
	for i := range 40 {
		if err := only.AddJSON([]byte(fmt.Sprintf(`{"only":"here","svc":%d}`, i)), 5); err != nil {
			t.Fatal(err)
		}
	}
	batches := []*Batch{randomBatch(t, 1, 900), randomBatch(t, 2, 1300), only}
	runs := []Run{{batches[0], 100, 900}, {batches[1], 0, 1250}, {batches[2], 3, 40}}
	all := make([][]map[string]any, len(batches))
	for i, b := range batches {
		all[i] = rowsOf(t, b)
	}
	r := rand.New(rand.NewSource(9))
	next := []int{runs[0].From, runs[1].From, runs[2].From}
	var picks []uint32
	var want []map[string]any
	var times []int64
	for len(picks) < 2000 {
		src := r.Intn(len(runs))
		if next[src] == runs[src].To {
			continue
		}
		picks = append(picks, uint32(src))
		want = append(want, all[src][next[src]])
		times = append(times, batches[src].Times[next[src]])
		next[src]++
	}
	out := NewBatch(Options{})
	out.Interleave(runs, picks[:700])
	out.Interleave(runs, picks[700:1999])
	out.Interleave(runs, picks[1999:])
	if got := rowsOf(t, out); !reflect.DeepEqual(got, want) || !reflect.DeepEqual(out.Times, times) {
		t.Fatal("the rows interleaved differ from the rows picked")
	}
	for i := range runs {
		if runs[i].From != next[i] {
			t.Fatalf("run %d is left at row %d, want %d", i, runs[i].From, next[i])
		}
	}
}

func TestInterleaveDenseSlices(t *testing.T) {
	setEnds64ThresholdForTest(t, 6)
	makeBatch := func(values ...string) *Batch {
		b := NewBatch(Options{})
		for i, v := range values {
			b.Col("name", vec.KindString).AppendBytes(i, []byte(v))
			b.Col("payload", vec.KindVariant).AppendBytes(i, []byte(v))
			b.Col("length", vec.KindInt).AppendInt(i, int64(len(v)))
			b.Col("size", vec.KindFloat).AppendFloat(i, float64(len(v)))
			b.Col("empty", vec.KindBool).AppendBool(i, v == "")
			b.Col("null", vec.KindNull).AppendNull(i)
		}
		b.AppendRows(make([]int64, len(values)), 0)

		return b
	}
	// The second run is never picked. Only the last has promoted offsets.
	runs := []Run{{makeBatch("x", "", "ab"), 1, 3}, {}, {makeBatch("ignore", "c", "defg"), 1, 3}}
	out := makeBatch("z")
	out.Interleave(runs, []uint32{2, 0})
	out.Interleave(runs, []uint32{0, 2})
	want := makeBatch("z", "c", "", "ab", "defg")
	for _, c := range want.cols {
		if got := out.Lookup(c.Path, c.Kind); !reflect.DeepEqual(got, c) {
			t.Fatalf("%s: got %+v, want %+v", c.Path, got, c)
		}
	}
	if out.interleave.present != nil || out.interleave.before != nil {
		t.Fatal("dense interleave allocated rank scratch")
	}
}

func TestInterleavePartialColumns(t *testing.T) {
	src := NewBatch(Options{})
	src.Col("partial", vec.KindInt).AppendInt(0, 1)
	src.Col("late", vec.KindInt).AppendInts(0, []int64{2, 3})
	src.AppendRows([]int64{1, 2}, 0)
	out := NewBatch(Options{})
	out.AppendRows([]int64{0}, 0)
	runs := []Run{{src, 0, 2}, {src, 0, 2}}
	out.Interleave(runs, []uint32{0, 0, 1})
	out.Interleave(runs, []uint32{1})
	for path, want := range map[string][]uint32{"partial": {1, 3}, "late": {1, 2, 3, 4}} {
		c := out.Lookup(path, vec.KindInt)
		if !c.Sparse || !reflect.DeepEqual(c.RowIDs, want) {
			t.Fatalf("%s: rows %v, want %v", path, c.RowIDs, want)
		}
	}
}
