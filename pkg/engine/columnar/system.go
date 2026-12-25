package columnar

import (
	"context"
	"slices"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

// SchemaTables is an optional extension of Tables providing closed IR schemas
// for virtual, ring, and persisted system.* tables.
type SchemaTables interface {
	Schema(name string) (ir.Schema, bool)
}

// SystemTablesProvider supplies catalog names, minimum RBAC scopes, closed
// schemas, persisted snapshots, and virtual/ring ExternalSources for the
// system.* namespace.
type SystemTablesProvider interface {
	TableNames() []string
	MinScope(name string) (auth.Scope, bool)
	Schema(name string) (ir.Schema, bool)
	Snapshot(ctx context.Context, name string) (*colstore.Snapshot, bool, error)
	ExternalSource(ctx context.Context, name string, scan *ir.Scan) (exec.ExternalSource, bool, error)
}

func schemaOfTable(tables Tables, name string) (ir.Schema, bool) {
	st, ok := tables.(SchemaTables)
	if !ok {
		return ir.Schema{}, false
	}

	return st.Schema(name)
}

func planReferencesSystem(root ir.Node, defaultSource string) bool {
	if auth.IsSystemIndex(defaultSource) {
		return true
	}

	return nodeReferencesSystem(root)
}

func nodeReferencesSystem(n ir.Node) bool {
	if n == nil {
		return false
	}
	switch x := n.(type) {
	case *ir.Scan:
		for i := range x.Sources {
			if auth.IsSystemIndex(x.Sources[i].Name) {
				return true
			}
		}

		return false
	case *ir.SourceSchema:
		if auth.IsSystemIndex(x.Source.Name) {
			return true
		}

		return nodeReferencesSystem(x.Input)
	case *ir.Filter:
		return exprReferencesSystem(x.Cond) || nodeReferencesSystem(x.Input)
	case *ir.Compute:
		for i := range x.Assigns {
			if exprReferencesSystem(x.Assigns[i].Expr) {
				return true
			}
		}

		return nodeReferencesSystem(x.Input)
	case *ir.Aggregate:
		for i := range x.Groups {
			if exprReferencesSystem(x.Groups[i].Expr) {
				return true
			}
		}
		for i := range x.Aggs {
			if exprReferencesSystem(x.Aggs[i].Agg) {
				return true
			}
		}

		return nodeReferencesSystem(x.Input)
	case *ir.Window:
		for i := range x.PartitionBy {
			if exprReferencesSystem(x.PartitionBy[i].Expr) {
				return true
			}
		}
		for i := range x.OrderBy {
			if exprReferencesSystem(x.OrderBy[i].Expr) {
				return true
			}
		}
		for i := range x.Funcs {
			if exprReferencesSystem(x.Funcs[i].Agg) {
				return true
			}
		}

		return nodeReferencesSystem(x.Input)
	case *ir.Sort:
		for i := range x.Keys {
			if exprReferencesSystem(x.Keys[i].Expr) {
				return true
			}
		}

		return nodeReferencesSystem(x.Input)
	case *ir.TopN:
		for i := range x.Keys {
			if exprReferencesSystem(x.Keys[i].Expr) {
				return true
			}
		}

		return nodeReferencesSystem(x.Input)
	case *ir.Dedup:
		for _, k := range x.Keys {
			if exprReferencesSystem(k) {
				return true
			}
		}

		return nodeReferencesSystem(x.Input)
	case *ir.Join:
		for _, k := range x.LeftKeys {
			if exprReferencesSystem(k) {
				return true
			}
		}
		for _, k := range x.RightKeys {
			if exprReferencesSystem(k) {
				return true
			}
		}
		if exprReferencesSystem(x.Cond) {
			return true
		}

		return nodeReferencesSystem(x.Left) || nodeReferencesSystem(x.Right)
	case *ir.Union:
		for _, src := range x.Sources {
			if nodeReferencesSystem(src) {
				return true
			}
		}

		return false
	case *ir.ZipColumns:
		return nodeReferencesSystem(x.Left) || nodeReferencesSystem(x.Right)
	case *ir.With:
		for i := range x.CTEs {
			if nodeReferencesSystem(x.CTEs[i].Plan) {
				return true
			}
		}

		return nodeReferencesSystem(x.Body)
	case *ir.Extract:
		return exprReferencesSystem(x.Source) || nodeReferencesSystem(x.Input)
	case *ir.Patterns:
		if exprReferencesSystem(x.Source) {
			return true
		}
		for _, g := range x.GroupBy {
			if exprReferencesSystem(g) {
				return true
			}
		}

		return nodeReferencesSystem(x.Input)
	case *ir.FillNull:
		for i := range x.Fields {
			if exprReferencesSystem(x.Fields[i].Expr) {
				return true
			}
		}
		if exprReferencesSystem(x.Default) {
			return true
		}

		return nodeReferencesSystem(x.Input)
	case *ir.Values:
		for _, row := range x.Rows {
			for _, cell := range row {
				if exprReferencesSystem(cell) {
					return true
				}
			}
		}

		return false
	}

	var inBuf [2]ir.Node
	for _, in := range ir.AppendInputs(inBuf[:0], n) {
		if nodeReferencesSystem(in) {
			return true
		}
	}

	return false
}

func exprReferencesSystem(e ir.Expr) bool {
	switch x := e.(type) {
	case nil, *ir.Literal, *ir.FieldRef, *ir.RelativeTime, *ir.Search, *ir.LambdaParam:
		return false
	case *ir.Binary:
		return exprReferencesSystem(x.L) || exprReferencesSystem(x.R)
	case *ir.Unary:
		return exprReferencesSystem(x.X)
	case *ir.Call:
		for _, a := range x.Args {
			if exprReferencesSystem(a) {
				return true
			}
		}

		return false
	case *ir.AggCall:
		for _, a := range x.Args {
			if exprReferencesSystem(a) {
				return true
			}
		}

		return exprReferencesSystem(x.Filter)
	case *ir.Subquery:
		if nodeReferencesSystem(x.Plan) {
			return true
		}
		for _, a := range x.Args {
			if exprReferencesSystem(a) {
				return true
			}
		}

		return false
	}
	var buf [4]ir.Expr
	for _, c := range ir.AppendExprChildren(buf[:0], e) {
		if exprReferencesSystem(c) {
			return true
		}
	}

	return false
}

// bindSystemTables binds closed schemas, row-level key scoping, and wildcard
// system.* expansions onto a private copy of root when any system.* source is
// referenced, returning root unchanged with zero allocations for user queries.
func bindSystemTables(r *run, root ir.Node) (ir.Node, bool) {
	if root == nil || !planReferencesSystem(root, r.opts.DefaultSource) {
		return root, false
	}

	return bindSystemNode(r, root), true
}

func bindSystemNode(r *run, n ir.Node) ir.Node {
	if n == nil {
		return nil
	}
	if scan, ok := n.(*ir.Scan); ok {
		return bindSystemScan(r, scan)
	}

	ins := n.Inputs()
	var newIns []ir.Node
	for i, in := range ins {
		bound := bindSystemNode(r, in)
		if bound != in {
			if newIns == nil {
				newIns = slices.Clone(ins)
			}
			newIns[i] = bound
		}
	}
	if newIns != nil {
		n = n.WithInputs(newIns)
		ins = newIns
	}

	// Unwrap PPL's implicit _time DESC sort when the input has a closed schema
	// without a _time column.
	if srt, ok := n.(*ir.Sort); ok && len(srt.Keys) == 1 {
		if ref, isField := srt.Keys[0].Expr.(*ir.FieldRef); isField && ref.Name == ir.TimeColumn {
			inSchema := srt.Input.Schema()
			if !inSchema.Open {
				if _, hasTime := inSchema.Lookup(ir.TimeColumn); !hasTime {
					return srt.Input
				}
			}
		}
	}

	var closedIn ir.Schema
	hasClosedIn := len(ins) == 1 && !ins[0].Schema().Open
	if hasClosedIn {
		closedIn = ins[0].Schema()
	}

	// Rewrite expression subqueries and retype dynamic FieldRefs from closed inputs.
	n = ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
		return ir.RewriteExpr(e, func(x ir.Expr) ir.Expr {
			switch v := x.(type) {
			case *ir.Subquery:
				boundSub := bindSystemNode(r, v.Plan)
				if boundSub != v.Plan {
					cp := *v
					cp.Plan = boundSub

					return &cp
				}
			case *ir.FieldRef:
				if hasClosedIn && v.T.Kind == ir.KindAny {
					if col, ok := closedIn.Lookup(v.Name); ok {
						cp := *v
						cp.T = col.Type

						return &cp
					}
				}
			}

			return x
		})
	})

	return n
}

func bindSystemScan(r *run, scan *ir.Scan) ir.Node {
	if scan.TableFunc != nil {
		return scan
	}
	names, _ := r.sources(scan)
	if len(names) > 1 && slices.ContainsFunc(names, auth.IsSystemIndex) {
		branches := make([]ir.Node, len(names))
		for i, name := range names {
			cp := *scan
			cp.Sources = []ir.Source{{Name: name}}
			branches[i] = bindSingleSystemScan(r, &cp, name)
		}

		return &ir.Union{Mode: ir.UnionAll, Sources: branches}
	}
	if len(names) == 1 && auth.IsSystemIndex(names[0]) {
		return bindSingleSystemScan(r, scan, names[0])
	}

	return scan
}

func bindSingleSystemScan(r *run, scan *ir.Scan, name string) ir.Node {
	schema, ok := schemaOfTable(r.tables, name)
	if !ok || schema.Open {
		return scan
	}
	cp := *scan
	cp.Out = schema

	_, hasTime := schema.Lookup(ir.TimeColumn)
	if !hasTime {
		cp.Time = nil
		if cp.Columns != nil {
			filtered := make([]string, 0, len(cp.Columns))
			for _, c := range cp.Columns {
				if c != ir.TimeColumn {
					filtered = append(filtered, c)
				}
			}
			cp.Columns = filtered
		}
	}
	if cp.Columns == nil {
		cp.Columns = schema.Names()
	}

	// Enforce row-level key scoping on system.query_log for non-admin callers.
	if name == "system.query_log" {
		if p := auth.PrincipalFromContext(r.ctx); p != nil && !p.IsRoot && !p.Allows(auth.ScopeAdmin) {
			keyCond := &ir.Binary{
				Op: ir.OpEq,
				L:  &ir.FieldRef{Name: "key_id", T: ir.String},
				R:  ir.StringLit(p.ID),
				T:  ir.Bool,
			}
			cp.Prune = append(slices.Clone(cp.Prune), keyCond)

			return &ir.Filter{Input: &cp, Cond: keyCond}
		}
	}

	return &cp
}

func describeClosedSchema(tableName string, schema ir.Schema) []map[string]event.Value {
	rows := make([]map[string]event.Value, len(schema.Columns))
	for i, c := range schema.Columns {
		rows[i] = map[string]event.Value{
			"TABLE_NAME":       event.StringValue(tableName),
			"COLUMN_NAME":      event.StringValue(c.Name),
			"TYPE_NAME":        event.StringValue(strings.ToLower(c.Type.String())),
			"ORDINAL_POSITION": event.IntValue(int64(i + 1)),
		}
	}

	return rows
}
