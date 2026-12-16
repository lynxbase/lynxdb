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
