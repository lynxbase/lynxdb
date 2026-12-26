package query

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
	"github.com/lynxbase/lynxdb/pkg/ppl"
)

// Policy is an immutable sequence of restrictions, outermost first.
type Policy struct {
	layers []layer
	id     [32]byte
}

type layer struct {
	cond ir.Expr
	hide ir.HiddenFields
}

// ID identifies the exact sequence, independent of request transport.
func (p Policy) ID() [32]byte { return p.id }

// Active reports whether any layer is present.
func (p Policy) Active() bool { return len(p.layers) > 0 }

// Hides reports whether a field is excluded from output by any policy layer.
func (p Policy) Hides(name string) bool {
	for _, l := range p.layers {
		if l.hide.Hides(name) {
			return true
		}
	}
	return false
}

// Narrow adds a filter evaluated on the previous layer's visible fields,
// then removes fields from the surviving events.
func (p Policy) Narrow(filter string, hide []string) (Policy, error) {
	if len(hide) == 0 {
		hide = nil
	}
	if ir.HiddenFields(hide).Hides(ppl.TimestampAlias) {
		return Policy{}, fmt.Errorf("cannot hide %s", ppl.TimestampAlias)
	}
	l := layer{hide: slices.Clone(hide)}
	if filter == "" && len(hide) == 0 {
		return Policy{}, fmt.Errorf("restrict requires filter or hide")
	}
	if err := l.hide.Validate(); err != nil {
		return Policy{}, err
	}
	if filter != "" {
		cond, err := ppl.CompileCondition(filter)
		if err == nil {
			_, err = pipeline.NewCond(cond, time.Time{})
		}
		if err != nil {
			return Policy{}, fmt.Errorf("restrict.filter: %w", err)
		}
		l.cond = cond
	}
	data, err := json.Marshal(struct {
		Previous [32]byte
		Filter   string
		Hide     []string
	}{p.id, filter, hide})
	if err != nil {
		return Policy{}, err
	}
	return Policy{layers: append(slices.Clip(p.layers), l), id: sha256.Sum256(data)}, nil
}

// Compile applies the policy to a private rewrite of the cached logical
// plan compiled as PPL. Optimized scans may already carry a user limit or
// pruning hints.
func (p Policy) Compile(src string) (*Compiled, error) {
	return p.CompileWith(src, Options{Dialect: DialectPPL})
}

// CompileWith applies the policy to a private rewrite of the cached logical
// plan compiled with opts (supporting both PPL and SQL dialects).
func (p Policy) CompileWith(src string, opts Options) (*Compiled, error) {
	c, err := CompileWith(src, opts)
	if err != nil || !p.Active() {
		return c, err
	}
	if c.LakeIndexerOp != nil && c.LakeIndexerOp.IsMutation() {
		return nil, fmt.Errorf("lake indexer DDL and lifecycle commands cannot run under a restricted query policy")
	}
	c.PolicyID = p.id
	c.Logical.Root = p.restrict(c.Logical.Root)
	if err := ir.Validate(c.Logical); err != nil {
		return nil, err
	}
	c.Applied = nil
	c.Plan.Root = optimizeRestricted(c.Logical.Root, &c.Applied)
	if err := ir.Validate(c.Plan); err != nil {
		return nil, err
	}
	return c, nil
}

func (p Policy) visible(n ir.Node) ir.Node {
	for _, l := range p.layers {
		if l.cond != nil {
			n = &ir.Filter{Input: n, Cond: l.cond}
		}
		n = &ir.Hide{Input: n, Fields: l.hide}
	}
	return n
}

func isSystemSourcesOnly(sources []ir.Source) bool {
	if len(sources) == 0 {
		return false
	}
	for _, s := range sources {
		if !strings.HasPrefix(s.Name, "system.") {
			return false
		}
	}

	return true
}

func (p Policy) restrict(root ir.Node) ir.Node {
	return ir.Transform(root, func(n ir.Node) ir.Node {
		switch x := n.(type) {
		case *ir.Scan:
			if isSystemSourcesOnly(x.Sources) {
				return x
			}
			return p.visible(x)
		case *ir.SourceSchema:
			if strings.HasPrefix(x.Source.Name, "system.") {
				return x
			}
			return &ir.SourceSchema{Source: x.Source, Input: p.visible(&ir.Scan{Sources: []ir.Source{x.Source}, Out: ppl.EventSchema()})}
		}
		return rewriteSubplans(n, p.restrict)
	})
}

// A subquery has its own output requirements for column pruning.
func optimizeRestricted(root ir.Node, applied *[]opt.Applied) ir.Node {
	root = ir.Transform(root, func(n ir.Node) ir.Node {
		return rewriteSubplans(n, func(child ir.Node) ir.Node { return optimizeRestricted(child, applied) })
	})
	plan, rules := opt.Optimize(&ir.Plan{Root: root}, opt.Options{Fold: Fold})
	*applied = append(*applied, rules...)
	return plan.Root
}

func rewriteSubplans(n ir.Node, rewrite func(ir.Node) ir.Node) ir.Node {
	return ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
		if sq, ok := e.(*ir.Subquery); ok {
			cp := *sq
			cp.Plan = rewrite(sq.Plan)
			return &cp
		}
		return e
	})
}
