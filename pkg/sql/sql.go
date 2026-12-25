// Package sql compiles SQL queries into LynxDB's canonical IR.
//
// Compilation parses SQL text (pkg/sql/parser), binds identifiers using the
// four-stage schema-on-read dot-path resolver, expands DuckDB ergonomics
// (GROUP BY ALL, ORDER BY ALL, * EXCLUDE/REPLACE, QUALIFY), checks static
// types, and lowers the statement into a validated *ir.Plan.
package sql

import (
	"strings"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/parser"
)

// Options configures SQL compilation.
type Options struct {
	// DefaultSource is reserved for dialect-uniform options with pkg/query.
	DefaultSource string
}

// Result is a compiled SQL query.
type Result struct {
	Plan            *ir.Plan
	Explain         bool
	ExplainMode     string
	SystemFlushLogs bool
	LakeIndexerOp   *LakeIndexerOp
	// Sources lists the source names the query reads, in first-use order.
	Sources []string
}

// EventSchema is the open schema of events read from a colstore index or
// external table function: _time and _raw are typed, and every other field is
// discovered at read time.
func EventSchema() ir.Schema {
	return ir.OpenSchema(eventColumns...)
}

var eventColumns = []ir.Column{
	{Name: ir.TimeColumn, Type: ir.Timestamp},
	{Name: ir.RawColumn, Type: ir.String, Nullable: true},
}

// Compile parses and compiles a SQL query into a validated canonical IR plan.
func Compile(src string) (*Result, error) {
	return CompileWith(src, Options{})
}

// CompileWith parses and compiles a SQL query with opts.
func CompileWith(src string, opts Options) (*Result, error) {
	stmt, err := parser.Parse(src)
	if err != nil {
		if se, ok := AsError(err); ok {
			return nil, se
		}
		return nil, err
	}
	return CompileStatement(stmt, opts)
}

// CompileStatement binds and lowers a parsed SQL statement into an IR plan.
func CompileStatement(stmt ast.Statement, opts Options) (*Result, error) {
	c := &compiler{opts: opts}
	var (
		root        ir.Node
		explain     bool
		explainMode string
		err         error
	)
	switch s := stmt.(type) {
	case *ast.ExplainStmt:
		explain = true
		if s.Analyze {
			explainMode = "analyze"
		} else if s.Format != "" {
			explainMode = s.Format
		}
		inner, err := CompileStatement(s.Stmt, opts)
		if err != nil {
			return nil, err
		}
		inner.Explain = explain
		inner.ExplainMode = explainMode
		return inner, nil
	case *ast.QueryStmt:
		root, err = c.lowerQuery(s)
	case *ast.DescribeStmt:
		root, err = c.lowerDescribe(s)
	case *ast.SystemFlushLogsStmt:
		return &Result{
			Plan: &ir.Plan{
				Root: &ir.Values{
					Out: ir.ClosedSchema(ir.Column{Name: "status", Type: ir.String}),
				},
			},
			SystemFlushLogs: true,
		}, nil
	case *ast.ShowLakeIndexersStmt:
		return compileShowLakeIndexers(s)
	case *ast.ShowCreateLakeIndexerStmt:
		return compileShowCreateLakeIndexer(s)
	case *ast.CreateLakeIndexerStmt:
		return compileCreateLakeIndexer(s)
	case *ast.AlterLakeIndexerStmt:
		return compileAlterLakeIndexer(s)
	case *ast.DropLakeIndexerStmt:
		return compileDropLakeIndexer(s)
	case *ast.SystemLakeIndexerStmt:
		return compileSystemLakeIndexer(s)
	case *ast.ShowTablesStmt:
		return nil, unsupportedFeature(s, "SHOW TABLES is not supported in query IR")
	default:
		return nil, unsupportedFeature(stmt, "unsupported SQL statement")
	}
	if err != nil {
		return nil, err
	}
	plan := &ir.Plan{Root: root}
	if err := ir.Validate(plan); err != nil {
		start, end := stmt.Span()
		return nil, errPos(ErrSemantic, start, end, "%s", err.Error())
	}
	return &Result{
		Plan:        plan,
		Explain:     explain,
		ExplainMode: explainMode,
		Sources:     c.sources,
	}, nil
}

func (c *compiler) lowerDescribe(d *ast.DescribeStmt) (ir.Node, error) {
	switch t := d.Target.(type) {
	case *ast.TableName:
		name := joinIdentParts(t.Parts)
		c.noteSource(name)
		return &ir.SourceSchema{Source: ir.Source{Name: name, Pattern: strings.ContainsRune(name, '*')}}, nil
	default:
		return nil, unsupportedFeature(d, "DESCRIBE is only supported on table names")
	}
}

func (c *compiler) noteSource(name string) {
	for _, s := range c.sources {
		if s == name {
			return
		}
	}
	c.sources = append(c.sources, name)
}

func joinIdentParts(parts []ast.IdentPart) string {
	if len(parts) == 1 {
		return parts[0].Name
	}
	var b strings.Builder
	for i, p := range parts {
		if i > 0 {
			b.WriteByte('.')
		}
		b.WriteString(p.Name)
	}
	return b.String()
}
