package query

import (
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestRestrictedPlans(t *testing.T) {
	const src = "source=a | where card='x' or k in [source=b | where k in [source=c | fields k] | fields k] | fields k | head 1"
	base, err := Compile(src)
	if err != nil {
		t.Fatal(err)
	}
	before := Explain(base)
	outer, err := (Policy{}).Narrow("team='blue' and _time >= '2025-01-01T00:00:00Z'", []string{"team", "card"})
	if err != nil {
		t.Fatal(err)
	}
	both, err := outer.Narrow("card='probe'", nil)
	if err != nil {
		t.Fatal(err)
	}
	c, err := both.Compile(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, plan := range []*ir.Plan{c.Logical, c.Plan} {
		if strings.Count(ir.Render(plan), "Hide(") != 6 {
			t.Fatal(ir.Render(plan))
		}
	}
	ir.WalkPlan(c.Plan.Root, func(n ir.Node) bool {
		if s, ok := n.(*ir.Scan); ok && (len(s.Prune) != 1 || s.Time.IsZero() || s.Limit != 0 || !slices.Contains(s.Columns, "team") || slices.Contains(s.Columns, "card")) {
			t.Errorf("unsafe hints: %s", s.Label())
		}
		return true
	})
	again, err := Compile(src)
	if err != nil || Explain(again) != before || c.PolicyID == outer.ID() {
		t.Fatalf("cache or policy identity: %v", err)
	}
}

func TestHidePatterns(t *testing.T) {
	for _, name := range []string{"", "a.b*.*", "a..b", "a.", "*.a", "*", "_time", "_t*", "@timestamp", "@time*", "a?", " a"} {
		if _, err := (Policy{}).Narrow("", []string{name}); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
}

func TestPolicyCompileWithSQL(t *testing.T) {
	pol, err := (Policy{}).Narrow("tenant = 'acme'", []string{"secret", "pii.*"})
	if err != nil {
		t.Fatal(err)
	}

	queries := []struct {
		name      string
		sql       string
		wantHides int
	}{
		{"top_level_select", `SELECT * FROM logs LIMIT 10`, 1},
		{"select_exclude", `SELECT * EXCLUDE (raw) FROM logs`, 1},
		{"group_by_all", `SELECT host, count(*) FROM logs GROUP BY ALL`, 1},
		{"order_by_all", `SELECT host, status FROM logs ORDER BY ALL DESC`, 1},
		{"cte_inlined", `WITH c AS (SELECT host FROM logs) SELECT host FROM c`, 1},
		{"cte_materialized", `WITH c AS (SELECT host FROM logs) SELECT a.host FROM c a JOIN c b ON a.host = b.host`, 1},
		{"derived_table", `SELECT sub.host FROM (SELECT host FROM logs) sub`, 1},
		{"union_all", `SELECT host FROM logs UNION ALL SELECT host FROM archive`, 2},
		{"join", `SELECT a.host, b.role FROM logs a JOIN users b ON a.uid = b.id`, 2},
		{"in_and_exists_subqueries", `SELECT host FROM logs WHERE uid IN (SELECT id FROM users) AND EXISTS (SELECT 1 FROM flags WHERE active = true)`, 3},
		{"scalar_subquery", `SELECT host, (SELECT count(*) FROM audit) AS n FROM logs`, 2},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			c, err := pol.CompileWith(tc.sql, Options{Dialect: DialectSQL})
			if err != nil {
				t.Fatalf("CompileWith(%q): %v", tc.sql, err)
			}
			if c.PolicyID != pol.ID() {
				t.Fatalf("PolicyID mismatch")
			}
			for _, plan := range []*ir.Plan{c.Logical, c.Plan} {
				rendered := ir.Render(plan)
				if got := strings.Count(rendered, "Hide("); got != tc.wantHides {
					t.Errorf("got %d Hide nodes, want %d:\n%s", got, tc.wantHides, rendered)
				}
			}
			// Every Scan must carry Policy's filter above it, never bypass via Scan.Limit.
			ir.WalkPlan(c.Plan.Root, func(n ir.Node) bool {
				if s, ok := n.(*ir.Scan); ok {
					if s.Limit != 0 {
						t.Errorf("restricted scan must not carry user limit: %s", s.Label())
					}
					if slices.Contains(s.Columns, "secret") {
						t.Errorf("hidden column leaked into scan columns: %s", s.Label())
					}
				}
				return true
			})
		})
	}
}
