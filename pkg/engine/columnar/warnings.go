package columnar

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type maxColumnsTables interface {
	MaxColumns(name string) int
}

func (r *run) maxColumnsOf(name string) int {
	if mt, ok := r.tables.(maxColumnsTables); ok {
		if n := mt.MaxColumns(name); n > 0 {
			return n
		}
	}

	return shred.DefaultMaxColumns
}

// snapshotRestHasKeys checks whether any field in want (exact key or object
// prefix) appears in the _rest overflow column of snap. It returns the subset
// of want keys found and stops scanning as soon as every key in want is found.
func snapshotRestHasKeys(ctx context.Context, snap *colstore.Snapshot, want []string) map[string]bool {
	if len(want) == 0 || snap == nil {
		return nil
	}
	found := make(map[string]bool, len(want))
	remaining := len(want)
	var b part.Block
	b.SetContext(ctx)
	defer b.Release()
	var col vec.Column
	for _, h := range snap.Parts() {
		if remaining == 0 {
			break
		}
		p, lease, ok := h.TryPin()
		if !ok {
			continue
		}
		restID, ok := p.PathID(shred.RestPath)
		if !ok {
			lease.Release()
			continue
		}
		n := p.NumBlocks()
		for i := 0; i < n && remaining > 0; i++ {
			if ctx != nil && ctx.Err() != nil {
				b.Release()
				lease.Release()
				return found
			}
			has, err := p.HasColumnKindContext(ctx, i, restID, vec.KindVariant)
			if err != nil || !has {
				continue
			}
			if err := p.OpenBlock(i, &b); err != nil {
				continue
			}
			ref, ok := b.Column(restID, vec.KindVariant)
			if !ok || ref.Count == 0 {
				continue
			}
			if err := b.Decode(ref, &col); err != nil {
				continue
			}
			for row := 0; row < col.Rows && remaining > 0; row++ {
				if !col.IsValid(row) {
					continue
				}
				variant.ForEachObjectKey(col.Bytes(row), func(k []byte, _ byte) bool {
					ks := string(k)
					for _, w := range want {
						if found[w] {
							continue
						}
						if ks == w || (len(ks) > len(w) && ks[len(w)] == '.' && strings.HasPrefix(ks, w)) {
							found[w] = true
							remaining--
						}
					}

					return remaining > 0
				})
			}
		}
		b.Release()
		lease.Release()
	}

	return found
}

// absentFields returns a warning for every field that the plan under n
// reads from a scan whose indexes hold events but none of which holds the
// field. A field that an operator above the scan computes, renames or
// takes out of text is that operator's, not the scan's.
func (r *run) absentFields(n ir.Node) []string {
	var warnings []string
	var walk func(n ir.Node, above []ir.Node)
	walk = func(n ir.Node, above []ir.Node) {
		// Part directories include fields held solely by denied events.
		// Never use them for diagnostics on a restricted branch.
		if _, ok := n.(*ir.Hide); ok {
			return
		}
		if scan, ok := n.(*ir.Scan); ok {
			warnings = append(warnings, r.absentFrom(scan, readFrom(n, above))...)

			return
		}
		for _, in := range n.Inputs() {
			walk(in, append(above[:len(above):len(above)], n))
		}
	}
	walk(n, nil)

	return warnings
}

// readFrom returns the fields that the operators above, nearest last, read
// from the rows of in, in the order they first read them: up to an operator
// whose fields come from elsewhere or cannot be told.
func readFrom(in ir.Node, above []ir.Node) []string {
	var read []string
	made := map[string]bool{ir.TimeColumn: true}
	reads := func(e ir.Expr) {
		ir.WalkExpr(e, func(x ir.Expr) bool {
			name := ""
			switch x := x.(type) {
			case *ir.FieldRef:
				name = x.Name
			case *ir.Search:
				name = x.Field
			case *ir.Subquery:
				return false
			}
			if name != "" && !made[name] && !slices.Contains(read, name) {
				read = append(read, name)
			}

			return true
		})
	}
	for i := len(above) - 1; i >= 0; i-- {
		switch x := above[i].(type) {
		case *ir.Filter, *ir.Sort, *ir.TopN, *ir.Dedup, *ir.Extract, *ir.Patterns:
			for _, e := range ir.NodeExprs(x) {
				reads(e)
			}
			switch x := x.(type) {
			case *ir.Extract:
				for _, c := range x.Outputs {
					made[c.Name] = true
				}
			case *ir.Patterns:
				made[x.Output] = true
			}
		case *ir.Compute:
			for _, a := range x.Assigns {
				reads(a.Expr)
				made[a.Name] = true
			}
		case *ir.FillNull:
			// It makes the fields it fills.
			for _, a := range x.Fields {
				made[a.Name] = true
			}
		case *ir.Window:
			for _, e := range ir.NodeExprs(x) {
				reads(e)
			}
			for _, f := range x.Funcs {
				made[f.Name] = true
			}
		case *ir.Project:
			if !x.Drop {
				for _, name := range x.Names {
					if !ir.IsNamePattern(name) {
						reads(&ir.FieldRef{Name: name})
					}
				}
			}
		case *ir.RenameColumns:
			for _, rn := range x.Renames {
				if !ir.IsNamePattern(rn.From) {
					reads(&ir.FieldRef{Name: rn.From})
					made[rn.To] = true
				}
			}
		case *ir.Unnest:
			reads(&ir.FieldRef{Name: x.Field})
			made[x.As] = true
		case *ir.Join:
			// The side the rows of in reach the join by.
			from, keys := in, x.LeftKeys
			if i+1 < len(above) {
				from = above[i+1]
			}
			if from == x.Right {
				keys = x.RightKeys
			}
			for _, k := range keys {
				reads(k)
			}

			return read
		case *ir.Aggregate:
			for _, e := range ir.NodeExprs(x) {
				reads(e)
			}

			return read
		case *ir.Limit, *ir.Reverse, *ir.ChartSeries:
		default:
			return read
		}
	}

	return read
}

// absentFrom returns the warnings for the fields of read that none of the
// indexes of a scan holds, when they hold events.
func (r *run) absentFrom(scan *ir.Scan, read []string) []string {
	if scan.TableFunc != nil || len(read) == 0 || (len(scan.Sources) == 1 && strings.HasPrefix(scan.Sources[0].Name, pushedSource)) {
		return nil
	}
	if !scan.Out.Open {
		// Closed-schema tables (such as system.*) legitimately have missing
		// columns on older LXPT parts after SchemaVersion upgrades; those read
		// as NULL without emitting absent-field warnings.
		filtered := make([]string, 0, len(read))
		for _, f := range read {
			if _, declared := scan.Out.Lookup(f); !declared {
				filtered = append(filtered, f)
			}
		}
		if len(filtered) == 0 {
			return nil
		}
		read = filtered
	}
	names, _ := r.sources(scan)
	held := make([]bool, len(read))
	fromRest := make([]bool, len(read))
	events := false
	hasUnopened := false
	hasRest := false
	var indexes []string
	maxCols := shred.DefaultMaxColumns
	for _, name := range names {
		snap, ok := r.tableSnapshot(name)
		if !ok {
			continue
		}
		indexes = append(indexes, name)
		if len(indexes) == 1 {
			maxCols = r.maxColumnsOf(name)
		}
		func() {
			defer snap.Release()
			partHasRest := false
			for _, h := range snap.Parts() {
				p, lease, ok := h.TryPin()
				if !ok {
					hasUnopened = true
					continue
				}
				events = events || p.Rows > 0
				if _, ok := p.PathID(shred.RestPath); ok {
					partHasRest = true
					hasRest = true
				}
				for i, f := range read {
					if _, ok := p.PathID(f); ok || p.HasObject(f) {
						held[i] = true
					}
				}
				lease.Release()
			}
			if partHasRest {
				var missing []string
				for i, f := range read {
					if !held[i] && f != shred.RestPath {
						missing = append(missing, f)
					}
				}
				if len(missing) > 0 {
					found := snapshotRestHasKeys(r.ctx, snap, missing)
					for i, f := range read {
						if found[f] {
							held[i] = true
							fromRest[i] = true
						}
					}
				}
			}
		}()
	}
	if !events || hasUnopened {
		return nil
	}
	var out []string
	for i, f := range read {
		if fromRest[i] {
			out = append(out, fmt.Sprintf("field %s resolved from _rest overflow (max_columns=%d)", f, maxCols))
			continue
		}
		if held[i] {
			continue
		}
		which := "the index " + indexes[0]
		if len(indexes) > 1 {
			which = "the indexes " + strings.Join(indexes, ", ")
		}
		out = append(out, fmt.Sprintf("no event of %s holds the field %s", which, f))
	}
	_ = hasRest

	return out
}

type missingColdTables interface {
	MissingCold(name string) ([]manifest.PartEntry, string)
}

// missingColdWarnings reports warnings and sets incomplete=true whenever any
// scan in n overlaps unavailable LocationLocalCold parts set aside at startup.
func (r *run) missingColdWarnings(n ir.Node) ([]string, bool) {
	mt, ok := r.tables.(missingColdTables)
	if !ok {
		return nil, false
	}
	var (
		warnings   []string
		warnedIdx  map[string]bool
		incomplete bool
	)
	ir.WalkPlan(n, func(node ir.Node) bool {
		scan, isScan := node.(*ir.Scan)
		if !isScan || scan.TableFunc != nil || (len(scan.Sources) == 1 && strings.HasPrefix(scan.Sources[0].Name, pushedSource)) {
			return true
		}
		earliest, latest := scan.Time.Resolve(r.opts.Now)
		names, _ := r.sources(scan)
		for _, name := range names {
			if warnedIdx[name] {
				continue
			}
			missing, coldDir := mt.MissingCold(name)
			if len(missing) == 0 {
				continue
			}
			overlap := 0
			for i := range missing {
				p := &missing[i]
				if !earliest.IsZero() && p.MaxTime < earliest.UnixNano() {
					continue
				}
				if !latest.IsZero() && p.MinTime >= latest.UnixNano() {
					continue
				}
				overlap++
			}
			if overlap == 0 {
				continue
			}
			if warnedIdx == nil {
				warnedIdx = make(map[string]bool)
			}
			warnedIdx[name] = true
			incomplete = true
			if coldDir != "" {
				warnings = append(warnings, fmt.Sprintf("index %s has %d unavailable cold part(s) on %s; results are incomplete", name, overlap, coldDir))
			} else {
				warnings = append(warnings, fmt.Sprintf("index %s has %d unavailable cold part(s); results are incomplete", name, overlap))
			}
		}
		return true
	})
	return warnings, incomplete
}

type unavailableTables interface {
	SkippedUnavailable() map[string]error
	IsSkippedUnavailable(name string) bool
}

// unavailableWarnings returns deterministic warnings and sets incomplete=true
// when a multi-index query skipped one or more set-aside indexes.
func (r *run) unavailableWarnings() ([]string, bool) {
	ut, ok := r.tables.(unavailableTables)
	if !ok {
		return nil, false
	}
	skipped := ut.SkippedUnavailable()
	if len(skipped) == 0 {
		return nil, false
	}
	names := make([]string, 0, len(skipped))
	for name := range skipped {
		names = append(names, name)
	}
	slices.Sort(names)
	warnings := make([]string, 0, len(names))
	for _, name := range names {
		err := skipped[name]
		var ue *UnavailableIndexError
		if errors.As(err, &ue) && ue.Cause != nil {
			warnings = append(warnings, fmt.Sprintf("index %s is unavailable and was skipped: %v", name, ue.Cause))
		} else if err != nil {
			warnings = append(warnings, fmt.Sprintf("index %s is unavailable and was skipped: %v", name, err))
		} else {
			warnings = append(warnings, fmt.Sprintf("index %s is unavailable and was skipped", name))
		}
	}
	return warnings, true
}
