package query

import (
	"errors"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl"
)

// TestCorrelatedSubqueriesFailToCompile pins unsupported correlated subqueries
// (non-equality EXISTS and correlated IN): they fail to compile instead of
// matching nothing.
func TestCorrelatedSubqueriesFailToCompile(t *testing.T) {
	for q, field := range map[string]string{
		"source=logs | where exists [ source=users | where score > logs.score ] | fields host":                                 "logs.score",
		"source=logs | eval top = 100 | where host in [ source=users | fields host, owner | where owner = top | fields host ]": "field top",
	} {
		_, err := Compile(q)
		pe, ok := ppl.AsError(err)
		if !ok || pe.Kind != ppl.ErrUnsupportedFeature || !strings.Contains(pe.Msg, "correlated subqueries are not supported") || !strings.Contains(pe.Msg, field) {
			t.Errorf("%s: got %v, want an unsupported_feature error naming %s", q, err, field)
		}
	}
}

// TestProjectingEventColumnsKeepsOnlyThem pins that a projection of _time or
// _raw plans those columns and no event metadata.
func TestProjectingEventColumnsKeepsOnlyThem(t *testing.T) {
	for q, want := range map[string]string{
		"source=logs | fields _time":       "_time",
		"source=logs | fields _raw":        "_raw",
		"source=logs | fields _raw, _time": "_raw _time",
		"source=logs | table _time, host":  "_time host",
	} {
		c, err := Compile(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := strings.Join(c.Plan.Root.Schema().Names(), " "); got != want {
			t.Errorf("%s: plans columns %s, want %s", q, got, want)
		}
	}
}

func TestSQLUnorderedLimitPushesIntoScanWithoutTimeSort(t *testing.T) {
	c, err := CompileWith("SELECT id, msg FROM logs LIMIT 10", Options{Dialect: DialectSQL})
	if err != nil {
		t.Fatalf("CompileWith SQL failed: %v", err)
	}
	rendered := ir.Render(c.Plan)
	if strings.Contains(rendered, "Sort(") || strings.Contains(rendered, "TopN(") {
		t.Fatalf("unordered SQL LIMIT must not inject synthetic Sort/TopN:\n%s", rendered)
	}
	var foundScan *ir.Scan
	ir.WalkPlan(c.Plan.Root, func(n ir.Node) bool {
		if s, ok := n.(*ir.Scan); ok {
			foundScan = s
		}
		return true
	})
	if foundScan == nil || foundScan.Limit != 10 {
		t.Fatalf("expected Scan.Limit=10 via limit-into-scan, got:\n%s", rendered)
	}
}

func TestDialectAutoDetection(t *testing.T) {
	sqlQueries := []string{
		"SELECT a FROM logs",
		"  -- leading comment\n  SELECT a FROM logs",
		"/* block comment */ WITH c AS (SELECT a FROM logs) SELECT a FROM c",
		"EXPLAIN SELECT a FROM logs",
		"EXPLAIN ANALYZE WITH c AS (SELECT a FROM logs) SELECT a FROM c",
		"DESCRIBE logs",
		"SHOW TABLES LIKE 'logs%'",
	}
	for _, q := range sqlQueries {
		if got := detectDialect(q); got != DialectSQL {
			t.Errorf("detectDialect(%q) = %v, want DialectSQL", q, got)
		}
	}

	pplQueries := []string{
		"source=logs | where status = 200",
		"search source=logs | head 10",
		"explain source=logs | stats count()",
		"selector = 1",
		"within = '1h'",
	}
	for _, q := range pplQueries {
		if got := detectDialect(q); got != DialectPPL {
			t.Errorf("detectDialect(%q) = %v, want DialectPPL", q, got)
		}
	}

	// End-to-end CompileWith(DialectAuto) dispatches both SQL and PPL.
	cSQL, err := CompileWith("/* test */ SELECT host FROM logs LIMIT 5", Options{Dialect: DialectAuto})
	if err != nil {
		t.Fatalf("DialectAuto SQL failed: %v", err)
	}
	if strings.Contains(ir.Render(cSQL.Plan), "TopN(") {
		t.Fatalf("DialectAuto SQL injected PPL eventOrder:\n%s", ir.Render(cSQL.Plan))
	}
	cPPL, err := CompileWith("source=logs | fields host | head 5", Options{Dialect: DialectAuto})
	if err != nil {
		t.Fatalf("DialectAuto PPL failed: %v", err)
	}
	if !strings.Contains(ir.Render(cPPL.Plan), "TopN(5, _time DESC") {
		t.Fatalf("DialectAuto PPL lost eventOrder:\n%s", ir.Render(cPPL.Plan))
	}
}

func TestCompileErrorInterfaceParity(t *testing.T) {
	_, pplErr := CompileWith("source=logs | where", Options{Dialect: DialectPPL})
	var ce CompileError
	if !errors.As(pplErr, &ce) {
		t.Fatalf("expected *ppl.Error to implement CompileError, got %T", pplErr)
	}
	if ce.ErrorKind() == "" {
		t.Error("expected non-empty ErrorKind from *ppl.Error")
	}

	_, sqlErr := CompileWith("SELEC a FROM logs", Options{Dialect: DialectSQL})
	var sce CompileError
	if !errors.As(sqlErr, &sce) {
		t.Fatalf("expected *sql.Error to implement CompileError, got %T", sqlErr)
	}
	if sce.ErrorKind() != "syntax" {
		t.Errorf("got ErrorKind %q, want syntax", sce.ErrorKind())
	}
	if sce.Suggestion() == "" {
		t.Error("expected typo suggestion on misspelled SELECT")
	}
}

func TestUnorderedPPLSkipsTopLevelSortButPreservesHeadOrder(t *testing.T) {
	// Unbounded PPL scans with Unordered: true omit the implicit _time DESC sort.
	for _, q := range []string{
		"source=logs",
		"source=logs | where status >= 400 | fields _time, host, status",
	} {
		c, err := CompileWith(q, Options{Unordered: true})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		rendered := ir.Render(c.Plan)
		if strings.Contains(rendered, "Sort(") || strings.Contains(rendered, "TopN(") {
			t.Fatalf("%s with Unordered=true injected Sort/TopN:\n%s", q, rendered)
		}
	}

	// PPL head still orders newest-first via TopN even when Unordered is set.
	cHead, err := CompileWith("source=logs | fields host | head 10", Options{Unordered: true})
	if err != nil {
		t.Fatalf("head query: %v", err)
	}
	if rendered := ir.Render(cHead.Plan); !strings.Contains(rendered, "TopN(10, _time DESC") {
		t.Fatalf("head with Unordered=true lost newest-first order:\n%s", rendered)
	}
}
