package exec_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// withFilter returns plan with the filter of its scan replaced by what f
// makes of it.
func withFilter(n exec.Node, f func(*exec.Expr) *exec.Expr) exec.Node {
	switch n := n.(type) {
	case *exec.Sort:
		c := *n
		c.Input = withFilter(n.Input, f)

		return &c
	case *exec.Project:
		c := *n
		c.Input = withFilter(n.Input, f)

		return &c
	case *exec.Filter:
		c := *n
		c.Input = withFilter(n.Input, f)

		return &c
	case *exec.Aggregate:
		c := *n
		c.Input = withFilter(n.Input, f)

		return &c
	case *exec.Scan:
		c := *n
		c.Filter = f(n.Filter)

		return &c
	}

	return n
}

// hidden returns e or false, which holds where e does and tells the scan
// nothing it can narrow by.
func hidden(e *exec.Expr) *exec.Expr { return exec.Or(e, exec.Bool(false)) }

// hideLists hides every disjunction among the conjuncts of a filter.
func hideLists(e *exec.Expr) *exec.Expr {
	switch {
	case e == nil:
		return nil
	case e.Op == exec.OpOr:
		return hidden(e)
	case e.Op != exec.OpAnd:
		return e
	}
	args := make([]*exec.Expr, len(e.Args))
	for i, a := range e.Args {
		args[i] = hideLists(a)
	}

	return exec.And(args...)
}

func TestKeyListsNarrowTheScanToTheRowsTheyHold(t *testing.T) {
	s := timeCountStore(t)
	defer s.Close()
	snap := s.Table().Snapshot()
	defer snap.Release()
	created := `kind = 'commit' and commit.operation = 'create'`
	cases := []struct {
		name, where string
		// narrows is set when the list leaves out blocks that the
		// equalities before it keep.
		narrows bool
	}{
		{"the third query's list", created + ` and commit.collection in ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like')`, true},
		{"values that do not occur", created + ` and commit.collection in ('app.bsky.feed.like', 'no.such.collection', 'app.bsky.feed.post')`, true},
		{"values out of order and twice", created + ` and commit.collection in ('app.bsky.graph.follow', 'app.bsky.feed.like', 'app.bsky.graph.follow', 'app.bsky.feed.like')`, true},
		{"equalities joined by or", created + ` and (commit.collection = 'app.bsky.feed.repost' or commit.collection = 'app.bsky.graph.block')`, true},
		{"a list after one equality", `kind = 'commit' and commit.operation in ('update', 'delete')`, true},
		{"a list on the first key path", `kind in ('identity', 'account')`, true},
		{"a list on the first key path of values that do not occur", `kind in ('none', 'nothing')`, true},
		{"a list on the last key path", created + ` and commit.collection = 'app.bsky.feed.like' and did in ('did:plc:none', 'did:plc:untimed')`, true},
		{"one value in a list", created + ` and commit.collection in ('app.bsky.feed.repost')`, true},
		// Lists that do not follow the equalities, or are not lists, narrow
		// the scan only through the token filters of their values, which are
		// not probed for values that most blocks hold.
		{"a list after a gap", `kind = 'commit' and commit.collection in ('app.bsky.feed.post', 'app.bsky.feed.like')`, false},
		{"a list beside another path", created + ` and (commit.collection = 'app.bsky.feed.post' or did = 'did:plc:untimed')`, true},
		{"values left out", created + ` and commit.collection not in ('app.bsky.feed.post', 'app.bsky.feed.like')`, false},
	}
	run := func(t *testing.T, plan exec.Node) *exec.Result {
		t.Helper()
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}

		return res
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			text := `source=x | where ` + c.where + ` | stats count() as n, dc(did) as users by kind, commit.operation, commit.collection | sort kind, commit.operation, commit.collection`
			plan, err := pplPlan(text, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			got := run(t, plan)
			want := run(t, withFilter(plan, hidden))
			if g, w := rendered(got), rendered(want); g != w {
				t.Fatalf("answer\n %s\nwant\n %s", g, w)
			}
			prefixed := run(t, withFilter(plan, hideLists))
			if rendered(prefixed) != rendered(want) {
				t.Fatal("the answer without lists is not that of the rows")
			}
			if st := got.Stats; st.Blocks > prefixed.Stats.Blocks || (st.Blocks < prefixed.Stats.Blocks) != c.narrows {
				t.Fatalf("%d blocks opened, %d without the list, %d without narrowing", st.Blocks, prefixed.Stats.Blocks, want.Stats.Blocks)
			}
		})
	}
}

func TestSearchFieldTermsNarrowTheScan(t *testing.T) {
	s := timeCountStore(t)
	defer s.Close()
	snap := s.Table().Snapshot()
	defer snap.Release()

	run := func(t *testing.T, plan exec.Node) *exec.Result {
		t.Helper()
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}

		return res
	}
	cases := []struct {
		name      string
		search    string
		wantKey   bool
		wantToken bool
		zeroRead  bool
	}{
		{"word equality on key columns", "kind=commit commit.operation=create commit.collection=repost", true, false, false},
		{"IN list on key column", "kind=commit commit.operation=create commit.collection IN (post, like)", true, false, false},
		{"prefix wildcard on counted key column", "kind=ident*", true, false, false},
		{"absent word on counted column", "kind=nonexistent", false, true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			text := `search source=x ` + c.search + ` | stats count() as n, dc(did) as users by kind, commit.operation, commit.collection | sort kind, commit.operation, commit.collection`
			plan, err := pplPlan(text, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			got := run(t, plan)
			want := run(t, withFilter(plan, hidden))
			if g, w := rendered(got), rendered(want); g != w {
				t.Fatalf("answer\n%s\nwant\n%s", g, w)
			}
			if c.wantKey && (got.Stats.SkippedByKey == 0 || got.Stats.Blocks >= want.Stats.Blocks) {
				t.Fatalf("expected key pruning: got %+v, unpruned %+v", got.Stats, want.Stats)
			}
			if c.wantToken && got.Stats.SkippedByToken == 0 {
				t.Fatalf("expected token pruning: got %+v", got.Stats)
			}
			if c.zeroRead && got.Stats.Blocks != 0 {
				t.Fatalf("expected 0 blocks opened, got %+v", got.Stats)
			}
		})
	}
}

func TestPushdownUncountedOrderedPartFallsBackSafely(t *testing.T) {
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		SortKey:       []string{"tag"},
		BlockRows:     100,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Part 1: <= 256 distinct values (counted).
	var b1 strings.Builder
	for i := 0; i < 300; i++ {
		fmt.Fprintf(&b1, `{"tag":"small-%d"}`+"\n", i%3)
	}
	if _, err := s.Append([]byte(b1.String())); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	// Part 2: > 256 distinct values (uncounted).
	var b2 strings.Builder
	for i := 0; i < 300; i++ {
		fmt.Fprintf(&b2, `{"tag":"many-%03d"}`+"\n", i)
	}
	if _, err := s.Append([]byte(b2.String())); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	snap := s.Table().Snapshot()
	defer snap.Release()

	// Prefix match with no token hashes cannot build opts.Key across an uncounted ordered part,
	// yet still returns every matching row from both parts.
	opts := exec.Pushdown(snap, exec.Match(exec.Col("tag", exec.KindAny), tokenfilter.Prefix("many")))
	if len(opts.Key.Paths) != 0 || len(opts.Key.In) != 0 {
		t.Fatalf("expected empty KeyFilter when an ordered part is uncounted, got %+v", opts.Key)
	}

	plan, err := pplPlan(`search source=x tag=many* | stats count() as n`, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	got, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	want, err := exec.Run(context.Background(), snap, withFilter(plan, hidden), exec.Options{Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if rendered(got) != rendered(want) || rendered(got) != "3:300:0:false:" {
		t.Fatalf("got %q, want %q", rendered(got), rendered(want))
	}
}
