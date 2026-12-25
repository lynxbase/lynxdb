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
	found := false
	var checkNode func(n ir.Node)
	checkNode = func(n ir.Node) {
		if n == nil || found {
			return
		}
		ir.WalkPlan(n, func(cur ir.Node) bool {
			if found {
				return false
			}
			switch x := cur.(type) {
			case *ir.Scan:
				for _, s := range x.Sources {
					if auth.IsSystemIndex(s.Name) {
						found = true

						return false
					}
				}
			case *ir.SourceSchema:
				if auth.IsSystemIndex(x.Source.Name) {
					found = true

					return false
				}
			}
			for _, e := range ir.NodeExprs(cur) {
				ir.WalkExpr(e, func(ex ir.Expr) bool {
					if sq, ok := ex.(*ir.Subquery); ok {
						checkNode(sq.Plan)

						return false
					}

					return !found
				})
				if found {
					return false
				}
			}

			return !found
		})
	}
	checkNode(root)

	return found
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
