package columnar

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestUnionPushdownSemanticsAndStats(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, name := range []string{"a", "b", "c", "empty_a", "empty_b"} {
		if _, _, err := db.Create(name, Settings{TimeFields: []string{"ts"}, SortKey: []string{"svc"}}); err != nil {
			t.Fatal(err)
		}
	}

	// Construct data with deliberate ties across branches and within branches:
	// - In "a", row 0 has sev=21, ts=100 (earlier in scan order), and row 4 has
	//   sev=21, ts=500 (later in scan order, newer timestamp).
	// - In "b", row 0 has sev=21, ts=300 (between row 0 and row 4 of "a").
	// Under append | sort - sev | head 2: ties break by input order -> a#0 (ts=100), a#4 (ts=500)
	// Under multisearch | sort - sev | head 2: ties break by _time DESC -> a#4 (ts=500), b#0 (ts=300)!
	docsA := []string{
		`{"ts":1700000000100000,"id":"a0","svc":"pay","sev":21,"dur":10,"f":1.5,"tag":"x"}`,
		`{"ts":1700000000200000,"id":"a1","svc":"pay","sev":17,"dur":20,"f":2.0,"tag":"y"}`,
		`{"ts":1700000000400000,"id":"a2","svc":"auth","sev":9,"dur":null,"tag":"z"}`,
		`{"ts":1700000000150000,"id":"a3","svc":null,"sev":13,"dur":5}`,
		`{"ts":1700000000500000,"id":"a4","svc":"pay","sev":21,"dur":30,"f":0.5,"tag":"w"}`,
	}
	docsB := []string{
		`{"ts":1700000000300000,"id":"b0","svc":"pay","sev":21,"dur":40,"tag":"m"}`,
		`{"ts":1700000000350000,"id":"b1","svc":"pay","sev":17,"dur":50,"tag":"n"}`,
		`{"ts":1700000000600000,"id":"b2","svc":"auth","sev":17,"dur":60,"tag":"o"}`,
		`{"ts":1700000000250000,"id":"b3","svc":null,"sev":5,"dur":7}`,
	}
	docsC := []string{
		`{"ts":1700000000450000,"id":"c0","svc":"pay","sev":21,"dur":80,"tag":"p"}`,
		`{"ts":1700000000050000,"id":"c1","svc":"cart","sev":13,"dur":90,"tag":"q"}`,
	}
	for name, docs := range map[string][]string{"a": docsA, "b": docsB, "c": docsC} {
		if rejected, err := appendTo(db, name, []byte(strings.Join(docs, "\n")+"\n")); err != nil || rejected != 0 {
			t.Fatalf("append %s: rejected=%d err=%v", name, rejected, err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	cases := []struct {
		name      string
		ppl       string
		ordered   bool
		wantStats bool
		wantIDs   []string
	}{
		{
			name:      "append topn by time",
			ppl:       `source=a svc=pay | append [search source=b svc=pay] | sort - _time | head 3 | fields id, _time, sev`,
			ordered:   true,
			wantStats: true,
			wantIDs:   []string{"a4", "b1", "b0"},
		},
		{
			name:      "append topn by sev preserves branch input order on ties",
			ppl:       `source=a svc=pay | append [search source=b svc=pay] | sort - sev | head 2 | fields id, sev`,
			ordered:   true,
			wantStats: true,
		},
		{
			name:      "multisearch topn by sev preserves time order on ties",
			ppl:       `| multisearch [search source=a svc=pay] [search source=b svc=pay] | sort - sev | head 2 | fields id, sev`,
			ordered:   true,
			wantStats: true,
			wantIDs:   []string{"a4", "b0"},
		},
		{
			name:      "multisearch topn by sev with offset",
			ppl:       `| multisearch [search source=a svc=pay] [search source=b svc=pay] | sort - sev | head 2 from 1 | fields id, sev`,
			ordered:   true,
			wantStats: true,
			wantIDs:   []string{"b0", "a0"},
		},
		{
			name:      "multisearch topn by time",
			ppl:       `| multisearch [search source=a svc=pay] [search source=b svc=pay] | sort - _time | head 3 | fields id, _time, sev`,
			ordered:   true,
			wantStats: true,
			wantIDs:   []string{"a4", "b1", "b0"},
		},
		{
			name:      "multisearch head without sort",
			ppl:       `| multisearch [search source=a svc=pay] [search source=b svc=pay] | head 3 | fields id, sev`,
			ordered:   true,
			wantStats: true,
			wantIDs:   []string{"a4", "b1", "b0"},
		},
		{
			name:      "multisearch fields dropping _time then head",
			ppl:       `| multisearch [search source=a svc=pay] [search source=b svc=pay] | fields id, sev | head 3`,
			ordered:   true,
			wantStats: true,
			wantIDs:   []string{"a4", "b1", "b0"},
		},
		{
			name:      "multisearch fields dropping _time then sort sev head",
			ppl:       `| multisearch [search source=a svc=pay] [search source=b svc=pay] | fields id, sev | sort - sev | head 2`,
			ordered:   true,
			wantStats: true,
			wantIDs:   []string{"a4", "b0"},
		},
		{
			name:      "append head with offset",
			ppl:       `source=a svc=pay | append [search source=b svc=pay] | head 2 from 2 | fields id, sev`,
			ordered:   true,
			wantStats: true,
		},
		{
			name:      "union maxout",
			ppl:       `| union maxout=3 [search source=a svc=pay] [search source=b svc=pay] | fields id, sev`,
			ordered:   true,
			wantStats: true,
		},
		{
			name:      "three-way nested append topn",
			ppl:       `source=a svc=pay | append [search source=b svc=pay] | append [search source=c svc=pay] | sort - _time | head 3 | fields id, sev`,
			ordered:   true,
			wantStats: true,
			wantIDs:   []string{"a4", "c0", "b1"},
		},
		{
			name:      "append ungrouped mergeable stats",
			ppl:       `source=a | append [search source=b] | stats count() as c, count(dur) as cd, sum(dur) as s, min(sev) as lo, max(sev) as hi, min(_time) as tmin, max(_time) as tmax`,
			wantStats: true,
		},
		{
			name:      "append grouped mergeable stats including null group",
			ppl:       `source=a | append [search source=b] | append [search source=c] | stats count() as c, sum(dur) as s, sum(f) as sf, min(sev) as lo, max(sev) as hi by svc`,
			wantStats: true,
		},
		{
			name:      "append grouped mergeable stats drop null groups",
			ppl:       `source=a | append [search source=b] | stats bucket_nullable=false count() as c, sum(dur) as s, min(sev) as lo, max(sev) as hi by svc`,
			wantStats: true,
		},
		{
			name:      "multisearch grouped mergeable stats",
			ppl:       `| multisearch [search source=a] [search source=b] | stats count() as c, sum(dur) as s, min(sev) as lo, max(sev) as hi by svc`,
			wantStats: true,
		},
		{
			name:      "append conditional mergeable stats",
			ppl:       `source=a | append [search source=b] | stats count(eval(sev >= 17)) as hi_c, sum(if(sev >= 17, dur, null)) as hi_dur by svc`,
			wantStats: true,
		},
		{
			name:      "append empty branches ungrouped stats returns count 0 and null sum/min/max",
			ppl:       `source=empty_a | append [search source=empty_b] | stats count() as c, count(dur) as cd, sum(dur) as s, min(sev) as lo, max(sev) as hi`,
			wantStats: true,
		},
		{
			name:      "append one empty branch ungrouped stats",
			ppl:       `source=empty_a | append [search source=b] | stats count() as c, sum(dur) as s, min(sev) as lo, max(sev) as hi`,
			wantStats: true,
		},
		{
			name:      "append empty branches grouped stats returns zero rows",
			ppl:       `source=empty_a | append [search source=empty_b] | stats count() as c, sum(dur) as s by svc`,
			wantStats: true,
		},
		{
			name:      "append stats by time bin",
			ppl:       `source=a | append [search source=b] | stats count() as c, sum(dur) as s by span(_time, 1m)`,
			wantStats: true,
		},
		{
			name:      "append non-mergeable avg still matches unoptimized",
			ppl:       `source=a | append [search source=b] | stats avg(dur) as a, dc(svc) as d by svc`,
			wantStats: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := query.Compile(tc.ppl)
			if err != nil {
				t.Fatalf("Compile(%q): %v", tc.ppl, err)
			}
			// Compare optimized columnar execution against the unoptimized logical
			// plan running on row operators (Workers=1 for deterministic scan order).
			gotRes, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 4})
			if err != nil {
				t.Fatalf("Run optimized: %v", err)
			}
			wantRes, err := Run(ctx, compiled.Logical, db, Options{Now: testNow, Workers: 1, rows: true})
			if err != nil {
				t.Fatalf("Run logical: %v", err)
			}

			got := shownRows(gotRes.Maps())
			want := shownRows(wantRes.Maps())
			if !tc.ordered {
				sort.Strings(got)
				sort.Strings(want)
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("mismatch for %s\nplan:\n%s\ngot:\n  %s\nwant:\n  %s",
					tc.ppl, ir.Render(compiled.Plan), strings.Join(got, "\n  "), strings.Join(want, "\n  "))
			}

			if tc.wantIDs != nil {
				rows := gotRes.Maps()
				if len(rows) != len(tc.wantIDs) {
					t.Fatalf("len(rows) = %d, want %d", len(rows), len(tc.wantIDs))
				}
				for i, wantID := range tc.wantIDs {
					if gotID := rows[i]["id"].AsString(); gotID != wantID {
						t.Fatalf("row %d id = %q, want %q (all=%v)", i, gotID, wantID, got)
					}
				}
			}

			st, ok := gotRes.Stats()
			if tc.wantStats && !ok {
				t.Fatalf("expected res.Stats() ok=true, got false\nplan:\n%s", ir.Render(compiled.Plan))
			}
			if tc.wantStats && !strings.Contains(tc.name, "empty branches") && st.Blocks == 0 {
				t.Fatalf("expected non-zero blocks in stats, got %+v", st)
			}
		})
	}
}

func TestUnionPushdownMixedTypesAgree(t *testing.T) {
	t.Parallel()
	db := agreeDB(t)
	ctx := context.Background()
	queries := []string{
		`source=events | append [search source=events] | stats count() as c, sum(n) as sn, sum(f) as sf, sum(s) as ss, min(n) as mn, max(n) as mxn, min(s) as ms, max(s) as mxs`,
		`source=events | append [search source=events] | stats count() as c, sum(n) as sn, sum(f) as sf, min(v) as mv, max(v) as mxv by host`,
		`source=events | append [search source=text | fields _raw] | stats count() as c`,
		`| multisearch [search source=events | where n > 0] [search source=events | where n <= 0] | sort - n | head 5 | fields host, n, _time`,
		`source=events | append [search source=events] | sort - n | head 5 | fields host, n`,
		`source=events | append [search source=events] | head 4 | fields host, n`,
		`| multisearch [search source=events] [search source=events] | head 4 | fields host, n`,
		`| union maxout=5 [search source=events | where level = 'error'] [search source=events | where level = 'info'] | fields host, level`,
	}
	for _, q := range queries {
		t.Run(q, func(t *testing.T) {
			compiled, err := query.Compile(q)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			gotRes, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("Run optimized: %v", err)
			}
			wantRes, err := Run(ctx, compiled.Logical, db, Options{Now: testNow, Workers: 1, rows: true})
			if err != nil {
				t.Fatalf("Run logical: %v", err)
			}
			got := shownRows(gotRes.Maps())
			want := shownRows(wantRes.Maps())
			if !ordered(compiled.Logical.Root) {
				sort.Strings(got)
				sort.Strings(want)
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("mismatch for %s\ngot:\n  %s\nwant:\n  %s", q, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
			}
			if _, ok := gotRes.Stats(); !ok {
				t.Fatalf("expected res.Stats() ok=true for %s", q)
			}
		})
	}
}

func TestUnionLimitSkipsUnreadBranch(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, name := range []string{"first", "second"} {
		if _, _, err := db.Create(name, Settings{TimeFields: []string{"ts"}}); err != nil {
			t.Fatal(err)
		}
		var sb strings.Builder
		for i := range 20 {
			fmt.Fprintf(&sb, `{"ts":%d,"src":%q,"v":%d}`+"\n", 1700000000000000+int64(i)*1000, name, i)
		}
		if rejected, err := appendTo(db, name, []byte(sb.String())); err != nil || rejected != 0 {
			t.Fatalf("append %s: rejected=%d err=%v", name, rejected, err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	compiled, err := query.Compile(`source=first | append [search source=second] | head 5 | fields src, v`)
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(context.Background(), compiled.Plan, db, Options{Now: testNow, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	if res.Len() != 5 {
		t.Fatalf("len = %d, want 5", res.Len())
	}
	st, ok := res.Stats()
	if !ok {
		t.Fatal("expected res.Stats() ok=true")
	}
	if st.Blocks != 1 {
		t.Fatalf("Blocks = %d, want 1 (second branch should remain unread)", st.Blocks)
	}
}
