// Package query is the single entry point that turns query text into an
// optimized plan: it compiles PPL or SQL to the canonical IR and optimizes
// the plan.
package query

import (
	"fmt"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/ppl/parser"
	"github.com/lynxbase/lynxdb/pkg/sql"
)

// Dialect selects the query language frontend.
type Dialect uint8

const (
	// DialectPPL compiles OpenSearch Piped Processing Language (zero value for
	// backwards compatibility).
	DialectPPL Dialect = iota
	// DialectSQL compiles SQL queries without implicit PPL _time DESC ordering.
	DialectSQL
	// DialectAuto detects leading SQL keywords after skipping comments and
	// whitespace, defaulting to DialectPPL otherwise.
	DialectAuto
)

// String returns the canonical lowercase dialect label ("ppl" or "sql").
func (d Dialect) String() string {
	if d == DialectSQL {
		return "sql"
	}

	return "ppl"
}

// CompileError is implemented by both *ppl.Error and *sql.Error so REST,
// ClickHouse HTTP, and CLI report positions and suggestions uniformly.
type CompileError interface {
	error
	ErrorKind() string
	Span() (start, end int)
	Suggestion() string
}

var (
	_ CompileError = (*ppl.Error)(nil)
	_ CompileError = (*sql.Error)(nil)
)

// Compiled is an optimized plan ready for execution.
type Compiled struct {
	// PolicyID identifies the ordered restrictions bound to this plan.
	PolicyID [32]byte
	// Source is the query text.
	Source string
	// Logical is the plan as the frontend produced it.
	Logical *ir.Plan
	// Plan is the optimized plan.
	Plan *ir.Plan
	// Applied lists the optimizer rules that fired.
	Applied []opt.Applied
	// Explain and ExplainMode carry an explain prefix of the query.
	Explain         bool
	Dialect         Dialect
	SystemFlushLogs bool
	LakeIndexerOp   *sql.LakeIndexerOp
	ExplainMode     string
	// Sources lists the source names the query reads.
	Sources []string
}

// Options changes how CompileWith reads query text.
type Options struct {
	// DefaultSource is the index a query reads when it names none; with it,
	// a query may start with a command or with search terms.
	DefaultSource string
	// Dialect selects the query language frontend (default DialectPPL).
	Dialect Dialect
	// Unordered omits the implicit top-level _time DESC sort on unbounded PPL
	// event scans without an explicit sort or head command, allowing streaming
	// exports to emit blocks incrementally in O(block) memory while preserving
	// newest-first ordering for head.
	Unordered bool
}

// Compile parses, analyzes and optimizes a PPL query. Plans of recent
// queries are reused; each call returns its own Compiled, whose plans are
// immutable and may be shared.
func Compile(src string) (*Compiled, error) { return CompileWith(src, Options{}) }

// CompileWith is Compile with opts.
func CompileWith(src string, opts Options) (*Compiled, error) {
	key := planKey{src: src, opts: opts}
	c, ok := plans.get(key)
	if !ok {
		var err error
		if c, err = compile(src, opts); err != nil {
			return nil, err
		}
		c.Applied = c.Applied[:len(c.Applied):len(c.Applied)]
		c.Sources = c.Sources[:len(c.Sources):len(c.Sources)]
		if c.LakeIndexerOp == nil {
			plans.put(key, c)
		}
	}
	return c.copy(), nil
}

// copy returns a Compiled that shares only immutable values with c.
func (c *Compiled) copy() *Compiled {
	cp := *c
	logical, plan := *c.Logical, *c.Plan
	cp.Logical, cp.Plan = &logical, &plan
	if c.LakeIndexerOp != nil {
		cp.LakeIndexerOp = c.LakeIndexerOp.Clone()
	}
	return &cp
}

func compile(src string, opts Options) (*Compiled, error) {
	resolvedDialect := opts.Dialect
	if resolvedDialect == DialectAuto {
		resolvedDialect = detectDialect(src)
	}
	var (
		logical         *ir.Plan
		explain         bool
		explainMode     string
		systemFlushLogs bool
		lakeIndexerOp   *sql.LakeIndexerOp
		sources         []string
	)
	if resolvedDialect == DialectSQL {
		res, err := sql.CompileWith(src, sql.Options{DefaultSource: opts.DefaultSource})
		if err != nil {
			return nil, err
		}
		logical = res.Plan
		explain, explainMode, systemFlushLogs, lakeIndexerOp, sources = res.Explain, res.ExplainMode, res.SystemFlushLogs, res.LakeIndexerOp, res.Sources
	} else {
		res, err := ppl.CompileWith(src, parser.Options{DefaultSource: opts.DefaultSource})
		if err != nil {
			return nil, err
		}
		root := ir.Transform(res.Plan.Root, orderSubqueries)
		root = eventOrder(root, !opts.Unordered)
		logical = &ir.Plan{Root: root}
		explain, explainMode, sources = res.Explain, res.ExplainMode, res.Sources
	}
	plan, applied := opt.Optimize(logical, opt.Options{Fold: Fold})
	if err := ir.Validate(plan); err != nil {
		return nil, fmt.Errorf("optimizer produced an invalid plan: %w", err)
	}
	return &Compiled{Source: src, Logical: logical, Plan: plan, Applied: applied,
		Explain: explain, ExplainMode: explainMode, Dialect: resolvedDialect,
		SystemFlushLogs: systemFlushLogs, LakeIndexerOp: lakeIndexerOp, Sources: sources}, nil
}

// detectDialect inspects leading keywords after skipping whitespace and SQL
// comments. It recognizes SELECT, WITH, EXPLAIN, DESCRIBE, SHOW, SYSTEM, and
// Lake Indexer DDL commands as SQL and defaults to DialectPPL otherwise.
func detectDialect(src string) Dialect {
	kw, rest := nextWord(src)
	if isSQLStatementLead(kw, rest) {
		return DialectSQL
	}
	if strings.EqualFold(kw, "EXPLAIN") {
		cur := skipWSAndComments(rest)
		if strings.HasPrefix(cur, "(") {
			if closeIdx := strings.IndexByte(cur, ')'); closeIdx >= 0 {
				cur = cur[closeIdx+1:]
			}
		} else {
			for {
				w, after := nextWord(cur)
				if strings.EqualFold(w, "ANALYZE") {
					cur = after
					continue
				}
				if strings.EqualFold(w, "FORMAT") {
					_, cur = nextWord(after)
					continue
				}
				break
			}
		}
		next, afterNext := nextWord(cur)
		if isSQLStatementLead(next, afterNext) {
			return DialectSQL
		}
	}
	return DialectPPL
}

func isSQLStatementLead(kw, rest string) bool {
	switch {
	case strings.EqualFold(kw, "SELECT"), strings.EqualFold(kw, "WITH"),
		strings.EqualFold(kw, "DESCRIBE"), strings.EqualFold(kw, "DESC"):
		return true
	case strings.EqualFold(kw, "SYSTEM"):
		next, _ := nextWord(rest)
		return strings.EqualFold(next, "FLUSH") ||
			strings.EqualFold(next, "PAUSE") ||
			strings.EqualFold(next, "RESUME") ||
			strings.EqualFold(next, "BACKFILL")
	case strings.EqualFold(kw, "SHOW"):
		next, _ := nextWord(rest)
		return strings.EqualFold(next, "TABLES") ||
			strings.EqualFold(next, "LAKE") ||
			strings.EqualFold(next, "CREATE")
	case strings.EqualFold(kw, "CREATE"):
		next, after := nextWord(rest)
		if strings.EqualFold(next, "LAKE") {
			return true
		}
		if strings.EqualFold(next, "OR") {
			rep, afterRep := nextWord(after)
			if strings.EqualFold(rep, "REPLACE") {
				lakeWord, _ := nextWord(afterRep)
				return strings.EqualFold(lakeWord, "LAKE")
			}
		}
	case strings.EqualFold(kw, "ALTER"), strings.EqualFold(kw, "DROP"):
		next, _ := nextWord(rest)
		return strings.EqualFold(next, "LAKE")
	}
	return false
}

func skipWSAndComments(s string) string {
	for len(s) > 0 {
		switch {
		case s[0] == ' ' || s[0] == '\t' || s[0] == '\n' || s[0] == '\r':
			s = s[1:]
		case len(s) >= 2 && s[0] == '-' && s[1] == '-':
			if nl := strings.IndexByte(s, '\n'); nl >= 0 {
				s = s[nl+1:]
			} else {
				return ""
			}
		case len(s) >= 2 && s[0] == '/' && s[1] == '*':
			if end := strings.Index(s[2:], "*/"); end >= 0 {
				s = s[2+end+2:]
			} else {
				return ""
			}
		default:
			return s
		}
	}
	return s
}

func nextWord(s string) (string, string) {
	s = skipWSAndComments(s)
	i := 0
	for i < len(s) && isWordByte(s[i]) {
		i++
	}
	return s[:i], s[i:]
}

func isWordByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

// Fold computes a constant expression as the executor computes it.
func Fold(e ir.Expr) (*ir.Literal, bool) {
	x, err := pipeline.NewExpr(e, time.Time{})
	if err != nil {
		return nil, false
	}
	v, present := x.Value(nil)
	if !present {
		return nil, false
	}
	lit, ok := Literal(v)
	if !ok {
		return nil, false
	}
	if !e.Type().IsDynamic() && lit.T.Kind != ir.KindNull && !e.Type().Accepts(lit.T) {
		return nil, false
	}
	return lit, true
}

// Literal converts a scalar event value to an IR literal.
func Literal(v event.Value) (*ir.Literal, bool) {
	switch v.Type() {
	case event.FieldTypeNull:
		return ir.NullLit(), true
	case event.FieldTypeBool:
		return ir.BoolLit(v.AsBool()), true
	case event.FieldTypeInt:
		return ir.IntLit(v.AsInt()), true
	case event.FieldTypeFloat:
		return ir.FloatLit(v.AsFloat()), true
	case event.FieldTypeString:
		return ir.StringLit(v.AsString()), true
	case event.FieldTypeTimestamp:
		return ir.TimestampLit(v.AsTimestamp()), true
	case event.FieldTypeDuration:
		return ir.DurationLit(v.AsDuration()), true
	}
	return nil, false
}

// Explain renders the logical and optimized plans of a compiled query and
// the optimizer rules that rewrote it.
func Explain(c *Compiled) string {
	var b strings.Builder
	b.WriteString("Logical plan:\n")
	b.WriteString(ir.Render(c.Logical))
	b.WriteString("\nOptimized plan:\n")
	b.WriteString(ir.Render(c.Plan))
	if len(c.Applied) > 0 {
		b.WriteString("\nOptimizer rules:\n")
		for _, a := range c.Applied {
			fmt.Fprintf(&b, "  %s x%d\n", a.Rule, a.Count)
		}
	}
	return b.String()
}
