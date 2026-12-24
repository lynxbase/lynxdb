package exec_test

import (
	"context"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type sliceLakeSource struct {
	batches []exec.LakeBatch
	tier0   *exec.LakeTier0Outcome
	cols    []string
}

type sliceLakeStream struct {
	batches []exec.LakeBatch
	i       int
}

func (s *sliceLakeStream) Next(_ context.Context, dst *exec.LakeBatch) (bool, error) {
	if s.i >= len(s.batches) {
		return false, nil
	}
	*dst = s.batches[s.i]
	s.i++

	return true, nil
}
func (s *sliceLakeStream) Close() error { return nil }

func (s *sliceLakeSource) OpenStream(_ context.Context, _ exec.LakePlan, _ exec.Options) (exec.LakeStream, *exec.LakeTier0Outcome, error) {
	return &sliceLakeStream{batches: s.batches}, s.tier0, nil
}

func (s *sliceLakeSource) LakeColumns(_ context.Context) ([]string, error) {
	return s.cols, nil
}

func makeStringCol(vals []string) *vec.Column {
	c := &vec.Column{Kind: vec.KindString, Layout: vec.Flat, Rows: len(vals), Offsets: make([]uint32, 1, len(vals)+1)}
	for _, v := range vals {
		c.Data = append(c.Data, v...)
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))
	}

	return c
}

func TestRunLakeHybridTier0AndStream(t *testing.T) {
	t.Parallel()
	src := &sliceLakeSource{
		tier0: &exec.LakeTier0Outcome{
			Handled:        true,
			StringCounts:   map[string]uint64{"ERROR": 10, "INFO": 25},
			Blocks:         2,
			CountedByIndex: 2,
			RowsMatched:    35,
		},
		batches: []exec.LakeBatch{
			{
				Rows:  3,
				Times: []int64{1000, 2000, 3000},
				Columns: map[string]*vec.Column{
					"severity": makeStringCol([]string{"ERROR", "WARN", "ERROR"}),
				},
				Tier: 2,
			},
		},
		cols: []string{"_time", "severity"},
	}

	plan := &exec.Sort{
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "severity", Expr: exec.ColumnExpr("severity", exec.KindAny)}},
			Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
		},
		By: []exec.Order{{Column: "severity"}},
	}

	res, err := exec.RunLake(context.Background(), src, plan, exec.Options{Workers: 2})
	if err != nil {
		t.Fatalf("RunLake: %v", err)
	}
	if res.Rows != 3 {
		t.Fatalf("got %d rows, want 3", res.Rows)
	}
	want := map[string]int64{"ERROR": 12, "INFO": 25, "WARN": 1}
	for r := range res.Rows {
		k := string(res.Value(r, 0).Bytes)
		v := res.Value(r, 1).Int
		if want[k] != v {
			t.Fatalf("group %q: got %d, want %d", k, v, want[k])
		}
	}
	if res.Stats.CountedByIndex != 2 {
		t.Fatalf("expected CountedByIndex=2, got %d", res.Stats.CountedByIndex)
	}
}

func TestRunLakeMatchAnyAndRestProject(t *testing.T) {
	t.Parallel()
	src := &sliceLakeSource{
		batches: []exec.LakeBatch{
			{
				Rows:  3,
				Times: []int64{10, 20, 30},
				Columns: map[string]*vec.Column{
					"service": makeStringCol([]string{"checkout", "billing", "checkout"}),
					"body":    makeStringCol([]string{"ok", "timeout waiting", "deadlock detected"}),
				},
				Tier: 1,
			},
		},
		cols: []string{"_time", "body", "service"},
	}

	plan := &exec.Project{
		Input: &exec.Scan{
			Filter: &exec.Expr{Op: exec.OpMatchAny, Pattern: tokenfilter.Word("deadlock").IgnoreCase()},
		},
		Rest: true,
	}

	res, err := exec.RunLake(context.Background(), src, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatalf("RunLake: %v", err)
	}
	if res.Rows != 1 {
		t.Fatalf("got %d rows, want 1", res.Rows)
	}
	if len(res.Columns) != 3 {
		t.Fatalf("got %d cols, want 3", len(res.Columns))
	}
}
