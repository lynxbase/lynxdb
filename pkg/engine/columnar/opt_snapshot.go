package columnar

import (
	"context"
	"math/bits"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var optStatsBlockPool = mem.Pool[part.Block]{Reset: func(b *part.Block) bool {
	b.Release()
	b.SetContext(context.Background())

	return true
}}

type scanColKey struct {
	sources string
	col     string
}

func (r *run) tableSnapshot(name string) (*colstore.Snapshot, bool) {
	if s, ok := r.pinned[name]; ok {
		if s == nil {
			return nil, false
		}
		return s.Narrow(colstore.KeyFilter{}), true
	}
	s, ok := r.tables.Snapshot(name)
	if r.pinned == nil {
		r.pinned = make(map[string]*colstore.Snapshot, 2)
	}
	if !ok || s == nil {
		r.pinned[name] = nil
		return nil, false
	}
	r.pinned[name] = s
	return s.Narrow(colstore.KeyFilter{}), true
}

func planNeedsSnapshotOpt(n ir.Node) bool {
	found := false
	var walk func(ir.Node)
	walk = func(cur ir.Node) {
		if cur == nil || found {
			return
		}
		ir.WalkPlan(cur, func(x ir.Node) bool {
			if found {
				return false
			}
			switch x.(type) {
			case *ir.Aggregate, *ir.Dedup:
				found = true
				return false
			}
			for _, e := range ir.NodeExprs(x) {
				ir.WalkExpr(e, func(ex ir.Expr) bool {
					if found {
						return false
					}
					switch v := ex.(type) {
					case *ir.Subquery:
						if v.Plan != nil {
							walk(v.Plan)
						}
					case *ir.Call:
						if v.Func != nil && v.Func.Name == "like" && len(v.Args) >= 2 {
							if inner, ok := v.Args[0].(*ir.Call); ok && inner.Func != nil &&
								(inner.Func.Name == "lower" || inner.Func.Name == "upper") {
								found = true
								return false
							}
						}
					}
					return !found
				})
			}
			return !found
		})
	}
	walk(n)
	return found
}

// optimizeWithSnapshots runs snapshot-guarded IR optimizations (such as bounded
// integer affine aggregate folding and representation-safe FD group-key pruning)
// over pinned table snapshots before physical lowering.
func (r *run) optimizeWithSnapshots(root ir.Node) (ir.Node, []opt.Applied) {
	if !planNeedsSnapshotOpt(root) {
		return root, nil
	}
	cache := make(map[scanColKey]cachedColStats, 8)
	statsFn := func(scan *ir.Scan, col string) (opt.ColumnStats, bool) {
		return r.scanColumnStats(scan, col, cache)
	}
	var allApplied []opt.Applied
	var optTree func(ir.Node) ir.Node
	optTree = func(n ir.Node) ir.Node {
		n = ir.Transform(n, func(cur ir.Node) ir.Node {
			return ir.RewriteNodeExprs(cur, func(e ir.Expr) ir.Expr {
				if sq, ok := e.(*ir.Subquery); ok && sq.Plan != nil {
					cp := *sq
					cp.Plan = optTree(sq.Plan)
					return &cp
				}
				return e
			})
		})
		out, applied := opt.Optimize(&ir.Plan{Root: n, Optimized: true}, opt.Options{ColumnStats: statsFn})
		allApplied = append(allApplied, applied...)
		return out.Root
	}
	return optTree(root), allApplied
}

type cachedColStats struct {
	stats opt.ColumnStats
	ok    bool
}

func (r *run) scanColumnStats(scan *ir.Scan, col string, cache map[scanColKey]cachedColStats) (opt.ColumnStats, bool) {
	if scan == nil || scan.TableFunc != nil || col == "" ||
		col == ir.TimeColumn || col == ir.RawColumn || col == shred.RestPath {
		return opt.ColumnStats{}, false
	}
	if len(scan.Sources) == 1 && strings.HasPrefix(scan.Sources[0].Name, pushedSource) {
		return opt.ColumnStats{}, false
	}
	names, _ := r.sources(scan)
	if len(names) == 0 {
		return opt.ColumnStats{}, false
	}
	key := scanColKey{sources: strings.Join(names, "\x00"), col: col}
	if hit, found := cache[key]; found {
		return hit.stats, hit.ok
	}
	st, ok := r.computeColumnStats(names, col)
	cache[key] = cachedColStats{stats: st, ok: ok}
	return st, ok
}

func (r *run) computeColumnStats(names []string, col string) (opt.ColumnStats, bool) {
	ut, _ := r.tables.(unavailableTables)
	snaps := make([]*colstore.Snapshot, 0, len(names))
	defer func() {
		for _, s := range snaps {
			s.Release()
		}
	}()
	for _, name := range names {
		if isExternalURISource(name) || strings.HasPrefix(name, "system.") {
			return opt.ColumnStats{}, false
		}
		if ut != nil && ut.IsSkippedUnavailable(name) {
			return opt.ColumnStats{}, false
		}
		snap, ok := r.tableSnapshot(name)
		if !ok {
			return opt.ColumnStats{}, false
		}
		snaps = append(snaps, snap)
	}

	var (
		observedKinds uint8
		maxRows       uint64
		minInt        int64
		maxInt        int64
		hasIntBounds  bool
		b             *part.Block
	)
	defer func() {
		if b != nil {
			optStatsBlockPool.Put(b)
		}
	}()

	const (
		intBit  = uint8(1) << vec.KindInt
		strBit  = uint8(1) << vec.KindString
		nullBit = uint8(1) << vec.KindNull
	)

	for _, snap := range snaps {
		for _, h := range snap.Parts() {
			if h.MetaRows() == 0 {
				continue
			}
			p, lease, ok := h.TryPin()
			if !ok || p.HasRest() || p.HasObject(col) {
				lease.Release()
				return opt.ColumnStats{}, false
			}
			for i := 1; i < len(col); i++ {
				if col[i] == '.' {
					if ancID, ok := p.PathID(col[:i]); ok {
						stored, known := p.CachedKinds(ancID)
						if !known || stored&^nullBit != 0 {
							lease.Release()
							return opt.ColumnStats{}, false
						}
					}
				}
			}
			pid, hasPath := p.PathID(col)
			if !hasPath {
				lease.Release()
				continue
			}
			stored, known := p.CachedKinds(pid)
			if known {
				nonNull := stored &^ nullBit
				observedKinds |= nonNull
				if observedKinds != 0 && observedKinds != intBit && observedKinds != strBit {
					lease.Release()
					return opt.ColumnStats{}, false
				}
				if nonNull == 0 {
					lease.Release()
					continue
				}
				if nonNull == strBit {
					var carry uint64
					maxRows, carry = bits.Add64(maxRows, p.Rows, 0)
					lease.Release()
					if carry != 0 {
						return opt.ColumnStats{}, false
					}
					continue
				}
				if b == nil {
					b = optStatsBlockPool.Get()
					b.SetContext(r.ctx)
				}
				numBlocks := p.NumBlocks()
				for blk := range numBlocks {
					if err := p.OpenBlock(blk, b); err != nil {
						b.Release()
						lease.Release()
						return opt.ColumnStats{}, false
					}
					ref, ok := b.Column(pid, vec.KindInt)
					if !ok || ref.Count == 0 {
						continue
					}
					if !hasIntBounds {
						minInt, maxInt, hasIntBounds = ref.MinInt, ref.MaxInt, true
					} else {
						minInt = min(minInt, ref.MinInt)
						maxInt = max(maxInt, ref.MaxInt)
					}
					var carry uint64
					maxRows, carry = bits.Add64(maxRows, uint64(ref.Count), 0)
					if carry != 0 {
						b.Release()
						lease.Release()
						return opt.ColumnStats{}, false
					}
				}
				b.Release()
				lease.Release()
				continue
			}

			// Fallback when part-level CachedKinds is unavailable: inspect
			// block directories directly without decoding chunks.
			if b == nil {
				b = optStatsBlockPool.Get()
				b.SetContext(r.ctx)
			}
			numBlocks := p.NumBlocks()
			for blk := range numBlocks {
				if err := p.OpenBlock(blk, b); err != nil {
					b.Release()
					lease.Release()
					return opt.ColumnStats{}, false
				}
				for kind := vec.KindBool; kind <= vec.KindVariant; kind++ {
					ref, ok := b.Column(pid, kind)
					if !ok || ref.Count == 0 {
						continue
					}
					observedKinds |= uint8(1) << kind
					if observedKinds != intBit && observedKinds != strBit {
						b.Release()
						lease.Release()
						return opt.ColumnStats{}, false
					}
					if kind == vec.KindInt {
						if !hasIntBounds {
							minInt, maxInt, hasIntBounds = ref.MinInt, ref.MaxInt, true
						} else {
							minInt = min(minInt, ref.MinInt)
							maxInt = max(maxInt, ref.MaxInt)
						}
					}
					var carry uint64
					maxRows, carry = bits.Add64(maxRows, uint64(ref.Count), 0)
					if carry != 0 {
						b.Release()
						lease.Release()
						return opt.ColumnStats{}, false
					}
				}
			}
			b.Release()
			lease.Release()
		}
	}

	switch observedKinds {
	case 0:
		return opt.ColumnStats{PureInt: true, PureString: true, MaxRows: 0}, true
	case intBit:
		return opt.ColumnStats{
			PureInt: true,
			MaxRows: maxRows,
			MinInt:  minInt,
			MaxInt:  maxInt,
		}, true
	case strBit:
		return opt.ColumnStats{
			PureString: true,
			MaxRows:    maxRows,
		}, true
	default:
		return opt.ColumnStats{}, false
	}
}
