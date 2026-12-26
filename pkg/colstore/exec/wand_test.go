package exec_test

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func ranking(t testing.TB, score *ir.BM25, k int, filtered bool) *exec.Sort {
	t.Helper()
	v, err := exec.BM25Expr(score)
	if err != nil {
		t.Fatal(err)
	}
	scan := &exec.Scan{}
	if filtered {
		scan.Filter = exec.Gt(v, exec.Float(0))
	}
	return &exec.Sort{Input: &exec.Project{Input: scan, Exprs: []exec.Named{{Name: "id", Expr: exec.Col("id", vec.KindInt)}, {Name: "score", Expr: v}}}, By: []exec.Order{{Column: "score", Desc: true}}, Limit: k}
}

func wordsScore(words ...string) *ir.BM25 {
	score := ir.NewBM25()
	for _, word := range words {
		score.Clauses = append(score.Clauses, ir.BM25Clause{Boost: 1, Search: &ir.Search{Field: "body", Mode: ir.SearchWord, Pattern: word}})
	}
	return score
}

func TestBM25Wand(t *testing.T) {
	words := strings.Fields("a b c d e f g h i j")
	rng := rand.New(rand.NewSource(202))
	zipf := rand.NewZipf(rng, 1.3, 1, 9)
	docs := make([][]byte, 8192)
	for i := range docs {
		var text strings.Builder
		for range rng.Intn(19) {
			text.WriteString(words[zipf.Uint64()])
			text.WriteByte(' ')
		}
		if i%103 == 0 {
			text.WriteString(strings.Repeat("a ", 500))
		}
		if i%17 == 0 {
			docs[i] = fmt.Appendf(nil, `{"id":%d}`, i)
			continue
		}
		docs[i] = fmt.Appendf(nil, `{"id":%d,"body":"%s"}`, i, text.String())
	}
	snap := buildTable(t, docs, "", layout{blockRows: 1024, parts: 2}).Snapshot()
	defer snap.Release()
	check := func(s *ir.BM25, k int, filtered bool) {
		t.Helper()
		plan := ranking(t, s, k, filtered)
		want, err := exec.Run(t.Context(), snap, plan, exec.Options{ScanText: true, Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range []int{1, 4} {
			got, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: n})
			if err != nil {
				t.Fatal(err)
			}
			if got.Rows != want.Rows || !slices.Equal(got.Columns[0].Ints(), want.Columns[0].Ints()) || !slices.EqualFunc(got.Columns[1].Floats(), want.Columns[1].Floats(), func(a, b float64) bool { return math.Abs(a-b) <= 1e-5*b }) {
				t.Fatalf("%v k=%d filtered=%v workers=%d got %d %v %v want %d %v %v", s, k, filtered, n, got.Rows, got.Columns[0].Ints(), got.Columns[1].Floats(), want.Rows, want.Columns[0].Ints(), want.Columns[1].Floats())
			}
		}
	}
	for k := 1; k <= 10; k++ {
		s := wordsScore(words[:k]...)
		check(s, 10, true)
		s.MinShouldMatch = k / 2
		check(s, 13, false)
		s.MinShouldMatch = 0
		s.Op = ir.BM25And
		check(s, 17, true)
	}
	s := wordsScore("a b")
	s.Clauses[0].Search.Mode = ir.SearchPhrase
	s.Clauses[0].Search.Slop = 2
	check(s, 10, true)
	check(wordsScore("missing"), 3, false)
	check(wordsScore("missing"), 3, true)
}

func TestBM25SnapshotStatistics(t *testing.T) {
	docs := [][]byte{[]byte(`{"id":1,"body":"Cat cat"}`), []byte(`{"id":2,"body":"dog"}`), []byte(`{"id":3,"body":""}`), []byte(`{"id":4}`)}
	snap := buildTable(t, docs, "", layout{blockRows: 2, parts: 2}).Snapshot()
	defer snap.Release()
	plan := ranking(t, wordsScore("cat"), 3, false)
	got, err := exec.Run(t.Context(), snap, plan, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	want := math.Log1p(2.5/1.5) * 2 * 2.2 / (2 + 1.2*(0.25+0.75*2))
	if got.Rows != 3 || !slices.Equal(got.Columns[0].Ints(), []int64{1, 2, 3}) || math.Abs(got.Columns[1].Floats()[0]-want) > 1e-10 || got.Columns[1].Floats()[1] != 0 {
		t.Fatalf("got %v %v want %g", got.Columns[0].Ints(), got.Columns[1].Floats(), want)
	}
	budget := mem.NewBudget(1024, nil)
	defer budget.Close()
	_, err = exec.Run(t.Context(), snap, plan, exec.Options{Budget: budget})
	if _, ok := errors.AsType[*mem.LimitError](err); !ok || budget.Used() != 0 {
		t.Fatalf("err=%v held=%d", err, budget.Used())
	}
}

func TestBM25HybridDictionary(t *testing.T) {
	docs := make([][]byte, 32768)
	for i := range docs {
		text := "a b c d"
		if i%1500%7 == 0 {
			text = "d d d d"
		}
		docs[i] = fmt.Appendf(nil, `{"id":%d,"body":"%s request completed for client connection to backend with response number %d","allowed":%d}`, i, text, i%1500, i%3)
	}
	snap := buildTable(t, docs, "", layout{blockRows: 16384, parts: 2}).Snapshot()
	defer snap.Release()
	plan := ranking(t, wordsScore("a", "d"), 17, true)
	scan := plan.Input.(*exec.Project).Input.(*exec.Scan)
	scan.Filter = exec.And(scan.Filter, exec.Eq(exec.Col("allowed", vec.KindInt), exec.Int(1)))
	want, err := exec.Run(t.Context(), snap, plan, exec.Options{ScanText: true, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, mb := range []int64{1, 8, 64} {
		b := mem.NewBudget(mb<<20, nil)
		got, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: 2, Budget: b})
		if err != nil {
			t.Fatal(err)
		}
		if got.Rows != 17 || !slices.Equal(got.Columns[0].Ints(), want.Columns[0].Ints()) || !slices.Equal(got.Columns[1].Floats(), want.Columns[1].Floats()) || b.Used() != 0 || got.Stats.WordsByList == 0 {
			t.Fatalf("got %v %v want %v %v, held=%d stats=%+v", got.Columns[0].Ints(), got.Columns[1].Floats(), want.Columns[0].Ints(), want.Columns[1].Floats(), b.Used(), got.Stats)
		}
		b.Close()
	}
}

func TestBM25Variant(t *testing.T) {
	docs := [][]byte{[]byte(`{"id":1,"body":["error","error"]}`), []byte(`{"id":2,"body":"error retry"}`), []byte(`{"id":3,"body":["ok"]}`)}
	snap := buildTable(t, docs, "", layout{blockRows: 3, parts: 1}).Snapshot()
	defer snap.Release()
	for _, scan := range []bool{false, true} {
		got, err := exec.Run(t.Context(), snap, ranking(t, wordsScore("error"), 3, true), exec.Options{ScanText: scan})
		if err != nil {
			t.Fatal(err)
		}
		if got.Rows != 2 || !slices.Equal(got.Columns[0].Ints(), []int64{1, 2}) {
			t.Fatalf("rows %d want [1 2], got %v", got.Rows, got.Columns[0].Ints())
		}
	}
}

func FuzzBM25TopK(f *testing.F) {
	f.Add(int64(202), uint8(3), uint8(10), true)
	f.Add(int64(1), uint8(1), uint8(2), false)
	f.Add(int64(55), uint8(9), uint8(17), true)
	f.Fuzz(func(t *testing.T, seed int64, width, limit uint8, filtered bool) {
		words := strings.Fields("a b c d e f g h café 東京")
		rng := rand.New(rand.NewSource(seed))
		z := rand.NewZipf(rng, 1.25, 1, uint64(len(words)-1))
		docs := make([][]byte, 1024)
		for i := range docs {
			if rng.Intn(10) == 0 {
				docs[i] = fmt.Appendf(nil, `{"id":%d}`, i)
				continue
			}
			var text strings.Builder
			for range rng.Intn(16) {
				text.WriteString(words[z.Uint64()])
				text.WriteByte(' ')
			}
			if i%59 == 0 {
				text.WriteString(strings.Repeat(words[z.Uint64()]+" ", 1+rng.Intn(500)))
			}
			docs[i] = fmt.Appendf(nil, `{"id":%d,"body":"%s"}`, i, text.String())
		}
		snap := buildTable(t, docs, "", layout{blockRows: 512, parts: 2}).Snapshot()
		defer snap.Release()
		n := 1 + int(width)%len(words)
		s := wordsScore(words[:n]...)
		switch rng.Intn(4) {
		case 0:
			s.Op = ir.BM25And
		case 1:
			s.MinShouldMatch = 1 + rng.Intn(n)
		case 2:
			s = wordsScore(strings.Join(words[:n], " "))
			s.Clauses[0].Search.Mode = ir.SearchPhrase
			s.Clauses[0].Search.Slop = rng.Intn(4)
		}
		plan := ranking(t, s, 1+int(limit), filtered)
		want, err := exec.Run(t.Context(), snap, plan, exec.Options{ScanText: true, Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatal(err)
		}
		if got.Rows != want.Rows || !slices.Equal(got.Columns[0].Ints(), want.Columns[0].Ints()) || !slices.Equal(got.Columns[1].Floats(), want.Columns[1].Floats()) {
			t.Fatalf("%v got %v %v, want %v %v", s, got.Columns[0].Ints(), got.Columns[1].Floats(), want.Columns[0].Ints(), want.Columns[1].Floats())
		}
	})
}
