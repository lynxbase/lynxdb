package columnar

import (
	"fmt"

	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// resolved returns the plan under n with every subquery replaced by what it
// gives, after running it once: an EXISTS by whether it has a row, a scalar
// subquery by the value of its row, and a test for membership among its
// rows by the test among the values of those rows. It returns the warnings
// of the subqueries too.
func resolved(r *run, n ir.Node) (ir.Node, []string, error) {
	var failed error
	var warnings []string
	answer := func(e ir.Expr) ir.Expr {
		sq, ok := e.(*ir.Subquery)
		if !ok || failed != nil {
			return e
		}
		out, warned, err := answered(r, sq)
		if err != nil {
			failed = err

			return e
		}
		warnings = append(warnings, warned...)

		return out
	}
	out := ir.Transform(n, func(n ir.Node) ir.Node { return ir.RewriteNodeExprs(n, answer) })

	return out, warnings, failed
}

// answered runs a subquery and returns the expression that stands for it
// and the warnings of the run.
func answered(r *run, sq *ir.Subquery) (ir.Expr, []string, error) {
	plan := sq.Plan
	switch sq.Mode {
	case ir.SubqueryExists:
		plan = &ir.Limit{Input: plan, Count: 1}
	case ir.SubqueryScalar:
		plan = &ir.Limit{Input: plan, Count: 2}
	}
	names := sq.Plan.Schema().Names()
	if sq.Mode != ir.SubqueryExists && len(names) == 0 {
		return nil, nil, fmt.Errorf("subquery: its columns are not known before it runs; end it with fields or stats")
	}
	res, err := Run(r.ctx, &ir.Plan{Root: plan}, r.tables, r.opts)
	if err != nil {
		return nil, nil, fmt.Errorf("subquery: %w", r.budget.Check(err))
	}
	sqAcct := mem.NewAccount(r.budget, "subquery")
	defer sqAcct.ReleaseAll()
	if err := sqAcct.ReserveNow(res.RetainedBytes()); err != nil {
		return nil, nil, err
	}
	switch sq.Mode {
	case ir.SubqueryExists:
		return ir.BoolLit(res.Len() > 0), res.Warnings, nil
	case ir.SubqueryScalar:
		switch res.Len() {
		case 0:
			return ir.NullLit(), res.Warnings, nil
		case 1:
			lit, err := literalOf(res.Values(names[0])[0])

			return lit, res.Warnings, err
		}

		return nil, nil, fmt.Errorf("subquery: a scalar subquery gives more than one row")
	}
	if len(names) != len(sq.Args) {
		return nil, nil, fmt.Errorf("subquery: %d columns for a test of %d values", len(names), len(sq.Args))
	}
	if len(sq.Args) == 1 {
		// The values of a long list are read from their column: a map for
		// each row would take several times their bytes.
		if err := sqAcct.ReserveNow(int64(res.Len()) * 32); err != nil {
			return nil, nil, err
		}
		values := res.Values(names[0])
		if err := r.acct.ReserveNow(int64(len(values)) * 16); err != nil {
			return nil, nil, err
		}
		list := make([]ir.Expr, len(values))
		for i, v := range values {
			if i&4095 == 0 {
				if err := r.ctx.Err(); err != nil {
					return nil, nil, r.budget.Check(err)
				}
			}
			if list[i], err = literalOf(v); err != nil {
				return nil, nil, err
			}
			if err := r.acct.Add(48 + pipeline.ValueBytes(v)); err != nil {
				return nil, nil, err
			}
		}
		if err := r.acct.Flush(); err != nil {
			return nil, nil, err
		}
		if len(list) == 0 {
			return ir.BoolLit(sq.Not), res.Warnings, nil
		}

		return &ir.InList{X: sq.Args[0], List: list, Not: sq.Not}, res.Warnings, nil
	}
	// A tuple is among the rows where it equals one of them in every value.
	if err := sqAcct.ReserveNow(int64(res.Len()) * int64(64+len(names)*48)); err != nil {
		return nil, nil, err
	}
	rows := res.Maps()
	if err := sqAcct.SetNow(res.RetainedBytes() + pipeline.RowsBytes(rows)); err != nil {
		return nil, nil, err
	}
	if err := r.acct.ReserveNow(int64(len(rows)) * 16); err != nil {
		return nil, nil, err
	}
	equal := make([]ir.Expr, len(rows))
	for i, row := range rows {
		if i&1023 == 0 {
			if err := r.ctx.Err(); err != nil {
				return nil, nil, r.budget.Check(err)
			}
		}
		all := make([]ir.Expr, len(names))
		var rowBytes int64
		for j, name := range names {
			v := row[name]
			lit, err := literalOf(v)
			if err != nil {
				return nil, nil, err
			}
			all[j] = &ir.Binary{Op: ir.OpEq, L: sq.Args[j], R: lit, T: ir.Bool}
			rowBytes += 128 + pipeline.ValueBytes(v)
		}
		equal[i] = ir.And(all...)
		if err := r.acct.Add(rowBytes); err != nil {
			return nil, nil, err
		}
	}
	if err := r.acct.Flush(); err != nil {
		return nil, nil, err
	}
	if len(equal) == 0 {
		return ir.BoolLit(sq.Not), res.Warnings, nil
	}
	in := equal[0]
	for _, e := range equal[1:] {
		in = &ir.Binary{Op: ir.OpOr, L: in, R: e, T: ir.Bool}
	}
	if sq.Not {
		in = &ir.Unary{Op: ir.OpNot, X: in, T: ir.Bool}
	}

	return in, res.Warnings, nil
}

// literalOf returns a scalar value of a row as a literal of a plan.
func literalOf(v event.Value) (*ir.Literal, error) {
	switch v.Type() {
	case event.FieldTypeNull:
		return ir.NullLit(), nil
	case event.FieldTypeBool:
		return ir.BoolLit(v.AsBool()), nil
	case event.FieldTypeInt:
		return ir.IntLit(v.AsInt()), nil
	case event.FieldTypeFloat:
		return &ir.Literal{V: v.AsFloat(), T: ir.Float}, nil
	case event.FieldTypeString:
		return ir.StringLit(v.AsString()), nil
	case event.FieldTypeTimestamp:
		return &ir.Literal{V: v.AsTimestamp(), T: ir.Timestamp}, nil
	case event.FieldTypeDuration:
		return &ir.Literal{V: v.AsDuration(), T: ir.Duration}, nil
	}

	return nil, fmt.Errorf("subquery: a value of type %s is not a value to compare with", v.Type())
}
