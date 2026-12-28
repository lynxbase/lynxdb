package exec

import (
	"cmp"
	"context"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/querysort"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// placed is a row of the result and the place of the table row whose value
// it shows.
type placed struct {
	loc int64
	row int32
}

// heldField records a block column that at least one picked row holds and
// its assigned output field id.
type heldField struct {
	ref   int32
	field int32
}

// resolver is what one goroutine keeps while it reads located rows.
type resolver struct {
	b   part.Block
	col vec.Column
	// bufs hold the bytes of the values read, in chunks that stay where
	// they are; cur is the chunk being filled.
	bufs [][]byte
	cur  int
	// cells and spans are what the resolver read of whole rows.
	cells []cell
	spans []fieldSpan
	// rows holds the rows of the picks of one block, wants its fields for
	// Block.Ahead, and held the fields present in the picked rows.
	rows  []uint32
	wants []part.Want
	held  []heldField
	// jsonScratch decodes _rest overflow members on demand during late resolution.
	jsonScratch jsonScratch
}

func (r *resolver) resetBytes() {
	for j := range r.bufs {
		r.bufs[j] = r.bufs[j][:0]
	}
	r.cur = 0
}

// decode reads the column values at the rows that survived selection.
func (r *resolver) decode(ref *part.ColumnRef, picks []placed) error {
	r.rows = r.rows[:0]
	for _, pk := range picks {
		r.rows = append(r.rows, uint32(pk.loc&0xFFFF))
	}

	return r.b.DecodeRows(ref, r.rows, &r.col)
}

// keep copies v into memory that stays where it is.
func (r *resolver) keep(v []byte) []byte {
	for ; r.cur < len(r.bufs); r.cur++ {
		if b := r.bufs[r.cur]; cap(b)-len(b) >= len(v) {
			b = append(b, v...)
			r.bufs[r.cur] = b

			return b[len(b)-len(v) : len(b) : len(b)]
		}
	}
	r.bufs = append(r.bufs, append(make([]byte, 0, max(64<<10, len(v))), v...))

	return r.bufs[r.cur][:len(v):len(v)]
}

// resolveScratch is the memory that reading located rows keeps between
// queries.
type resolveScratch struct {
	rs     []resolver
	picks  []placed
	starts []int
	vals   []Value
	spans  []fieldSpan
	cells  []cell
}

var resolvePool = mem.Pool[resolveScratch]{Reset: func(s *resolveScratch) bool {
	for i := range s.rs {
		s.rs[i].b.Release()
		s.rs[i].b.SetContext(context.Background())
	}

	return true
}}
var pageDecoderPool = mem.Pool[resolver]{Reset: func(r *resolver) bool {
	r.b.Release()
	r.b.SetContext(context.Background())

	return true
}}

// A decoder can keep whole integer streams and dictionary buffers for a
// single selected value. Share decoders across projected pages as needed.
const (
	largePageRows = 256
	pageDecoders  = 8
)

// read stores in vals the values that column e holds in the rows of picks,
// all of which are in one block.
func (r *resolver) read(x *execution, snap *colstore.Snapshot, parts []*colstore.Handle, q *query, e *sexpr, picks []placed, vals []Value) error {
	block := picks[0].loc >> 16
	h := parts[block>>28]
	p, lease, err := snap.PinPart(x.ctx, h)
	if err != nil {
		return err
	}
	defer lease.Release()
	if err := p.OpenBlock(int(block&(1<<28-1)), &r.b); err != nil {
		return err
	}
	defer r.b.Release()
	targetPath := q.paths[e.path]
	pathID, ok := p.PathID(targetPath)
	// A row that holds values of several kinds gives the lowest.
	for kind := vec.KindVariant; ok && kind >= vec.KindNull; kind-- {
		ref, has := r.b.Column(pathID, kind)
		// A field read whatever its kind also gives the nulls it holds.
		if wanted := e.kinds&kindBit(kind) != 0 || (kind == vec.KindNull && e.kind == KindAny); !wanted || !has || ref.Count == 0 {
			continue
		}
		var err error
		if kind == vec.KindNull {
			err = r.b.DecodePresence(ref, &r.col)
		} else {
			err = r.decode(ref, picks)
		}
		if err != nil {
			return err
		}
		for _, pk := range picks {
			row := int(pk.loc & 0xFFFF)
			if !r.col.IsValid(row) {
				continue
			}
			v := Value{Kind: kind}
			switch kind {
			case vec.KindNull:
			case vec.KindBool:
				v.Bool = r.col.Bool(row)
			case vec.KindInt:
				v.Int = r.col.Int(row)
			case vec.KindFloat:
				v.Float = r.col.Float(row)
			default:
				v.Bytes = r.keep(r.col.Bytes(row))
			}
			vals[pk.row] = v
		}
	}
	if q.restPath >= 0 && targetPath != shred.RestPath && targetPath != part.TimePath {
		if restID, hasRest := p.RestPathID(); hasRest {
			if ref, has := r.b.Column(restID, vec.KindVariant); has && ref.Count > 0 {
				missing := false
				for _, pk := range picks {
					if vals[pk.row].Kind == KindAny {
						missing = true
						break
					}
				}
				if missing {
					if err := r.decode(ref, picks); err != nil {
						return err
					}
					hit := false
					for _, pk := range picks {
						if vals[pk.row].Kind != KindAny {
							continue
						}
						row := int(pk.loc & 0xFFFF)
						if !r.col.IsValid(row) {
							continue
						}
						rv, found := r.jsonScratch.scanVariantRestPath(r.col.Bytes(row), targetPath, nil, true)
						if !found {
							continue
						}
						wanted := e.kinds&kindBit(rv.Kind) != 0 || (rv.Kind == vec.KindNull && e.kind == KindAny)
						if !wanted {
							continue
						}
						if rv.Kind == vec.KindString || rv.Kind == vec.KindVariant {
							rv.Bytes = r.keep(rv.Bytes)
						}
						vals[pk.row] = rv
						hit = true
					}
					if hit {
						x.markRestResolved(targetPath)
					}
				}
			}
		}
	}

	return nil
}

// resolve replaces, in the n rows of cols, the places that picks left in
// the columns located names by the values the rows at those places hold. It
// opens each block that holds such a row once per column, on every worker,
// so its cost follows the rows it is given.
func (x *execution) resolve(snap *colstore.Snapshot, q *query, located []*sexpr, cols []colVec, n, workers int) error {
	if located == nil || n == 0 {
		return nil
	}
	if (q.byTime < 0 || q.rowTop != nil) && n <= largePageRows && workers >= 12 && len(located) > 1 {
		var fields []int
		for i, e := range located {
			if e != nil {
				fields = append(fields, i)
			}
		}
		if len(fields) > 1 && workers/len(fields) >= 6 {
			// A small page may occupy fewer blocks than there are workers.
			// Decode independent fields together within the scan's worker budget.
			perField := workers / len(fields)
			return forEachChecked(x.ctx, x.budget, len(fields), workers, func(_, i int) error {
				c := fields[i]
				return x.resolveColumns(snap, q, located[c:c+1], cols[c:c+1], n, perField)
			})
		}
	}
	return x.resolveColumns(snap, q, located, cols, n, workers)
}

func (x *execution) resolveColumns(snap *colstore.Snapshot, q *query, located []*sexpr, cols []colVec, n, workers int) error {
	parts := snap.Parts()
	s := resolvePool.Get()
	defer resolvePool.Put(s)
	workers = max(workers, 1)
	var shared [pageDecoders]*resolver
	pooled := q.agg == nil && (n > largePageRows || q.byTime < 0 || q.rowTop != nil)
	if pooled {
		workers = min(workers, len(shared))
		defer func() {
			for _, r := range shared[:workers] {
				pageDecoderPool.Put(r)
			}
		}()
	}
	s.vals = fit(s.vals, n)
	picks, starts, vals := s.picks, s.starts, s.vals
	defer func() {
		// The values point into the buffers, which serve the next query.
		clear(vals)
		s.picks, s.starts = picks, starts
	}()
	for c, e := range located {
		if err := x.check(); err != nil {
			return err
		}
		if e == nil {
			continue
		}
		picks, starts = picks[:0], starts[:0]
		for r := 0; r < n; r++ {
			if r&4095 == 0 {
				if err := x.check(); err != nil {
					return err
				}
			}
			if v := cols[c].value(r); v.Kind == vec.KindInt {
				picks = append(picks, placed{v.Int, int32(r)})
			}
		}
		if err := querysort.Sort(x.ctx, picks, func(a, b placed) int { return cmp.Compare(a.loc, b.loc) }); err != nil {
			return err
		}
		for i := range picks {
			if i == 0 || picks[i].loc>>16 != picks[i-1].loc>>16 {
				starts = append(starts, i)
			}
		}
		starts = append(starts, len(picks))
		slots := min(workers, len(starts)-1)
		// Up to two blocks can reuse this column's scratch without passing
		// decoders between workers. Larger selections share the decoders.
		separate := pooled && (n > largePageRows || slots > 2)
		if separate {
			for _, r := range shared[:slots] {
				if r != nil {
					r.resetBytes()
				}
			}
		} else {
			s.rs = fit(s.rs, slots)
			for i := range s.rs {
				s.rs[i].resetBytes()
			}
		}
		clear(vals)
		err := forEachChecked(x.ctx, x.budget, len(starts)-1, slots, func(slot, i int) error {
			var r *resolver
			if separate {
				if shared[slot] == nil {
					shared[slot] = pageDecoderPool.Get()
					shared[slot].resetBytes()
				}
				r = shared[slot]
			} else {
				r = &s.rs[slot]
			}
			r.b.SetContext(x.ctx)
			return r.read(x, snap, parts, q, e, picks[starts[i]:starts[i+1]], vals)
		})
		if err != nil {
			return err
		}
		total := 0
		for i := range vals {
			if i&4095 == 0 {
				if err := x.check(); err != nil {
					return err
				}
			}
			total += len(vals[i].Bytes)
		}
		cols[c].reset()
		cols[c].reserve(n, total)
		for i, v := range vals {
			if i&4095 == 0 {
				if err := x.check(); err != nil {
					return err
				}
			}
			cols[c].appendValue(v)
		}
	}

	return nil
}

// uses reports whether e has a node of op.
func uses(e *Expr, op Op) bool {
	if e == nil {
		return false
	}
	for _, a := range e.Args {
		if uses(a, op) {
			return true
		}
	}

	return e.Op == op
}

// reads reports whether e refers to a column of names that locates a row.
func reads(e *Expr, names []string, located []*sexpr) bool {
	if e == nil {
		return false
	}
	if e.Op == OpColumn {
		for i, name := range names {
			if name == e.Path && located[i] != nil {
				return true
			}
		}
	}
	for _, a := range e.Args {
		if reads(a, names, located) {
			return true
		}
	}

	return false
}

// finish turns what the sinks hold into the columns of the result.
func (x *execution) finish(snap *colstore.Snapshot, sinks []*sink) ([]Column, int, error) {
	if x.dedup != nil {
		return x.finishDedup(snap)
	}
	q := x.q
	if !q.early {
		out, n, err := gather(x.ctx, q, sinks, x.budget, x.op)
		if err != nil {
			return nil, 0, err
		}
		if x.pageRows > 0 && n > x.pageRows {
			n, x.hasMore = x.pageRows, true
			for i := range out {
				out[i].truncate(n)
			}
		}
		if err := x.resolve(snap, q, q.final, out, n, len(x.workers)); err != nil {
			return nil, 0, err
		}
		if q.postAfterTop {
			if n > 0 {
				post := postEval{x: x, rows: x.rows}
				out = post.run(q, out, n)
				if err := x.check(); err != nil {
					return nil, 0, err
				}
			} else {
				out = make([]colVec, len(q.post))
			}
		}

		return x.shown(snap, out, n)
	}
	// The sinks hold every group as the aggregate left it: the located
	// values are read first, and what the plan does above the aggregate
	// runs over all groups at once.
	rawAcct := mem.NewAccount(x.budget, x.op)
	defer rawAcct.ReleaseAll()
	raw := make([]colVec, len(q.agg.names))
	if len(sinks) == 1 {
		raw = sinks[0].cols
	} else {
		if need := estimateMergedBytes(len(raw), sinks); need > 0 {
			if err := rawAcct.ReserveNow(need); err != nil {
				return nil, 0, err
			}
		}
		reserveAll(raw, sinks)
		for _, s := range sinks {
			for c := range raw {
				if err := x.check(); err != nil {
					return nil, 0, err
				}
				raw[c].appendAll(&s.cols[c])
			}
		}
		if err := rawAcct.SetNow(colVecsHeld(raw)); err != nil {
			return nil, 0, err
		}
	}
	n := raw[0].len()
	if err := x.resolve(snap, q, q.located, raw, n, len(x.workers)); err != nil {
		return nil, 0, err
	}
	var having havingEval
	having.post.x = x
	post := postEval{x: x, rows: x.rows}
	out := raw
	if q.having != nil && n > 0 {
		out = having.run(q, out, n)
		if err := x.check(); err != nil {
			return nil, 0, err
		}
		n = out[0].len()
	}
	if q.post != nil {
		out = post.run(q, out, n)
		if err := x.check(); err != nil {
			return nil, 0, err
		}
	}
	var last sink
	last.initFinal(q)
	last.initBudget(x.budget, x.op)
	last.initSpill(x.spill, x.queryID, x)
	defer last.release()
	if n > 0 {
		if err := last.add(out); err != nil {
			return nil, 0, err
		}
	}
	var err error
	out, n, err = gather(x.ctx, q, []*sink{&last}, x.budget, x.op)
	if err != nil {
		return nil, 0, err
	}

	return x.shown(snap, out, n)
}

// shown turns the n rows of out into the columns of the result: the places
// of a plan that asks for the rest of the fields become those fields, and
// the hidden columns go.
func (x *execution) shown(snap *colstore.Snapshot, out []colVec, n int) ([]Column, int, error) {
	return x.shownWithWorkers(snap, out, n, len(x.workers))
}

func (x *execution) shownWithWorkers(snap *colstore.Snapshot, out []colVec, n, restWorkers int) ([]Column, int, error) {
	q := x.q
	names, named := q.names, len(q.names)
	if q.rest {
		named--
		others, cols, err := x.rest(snap, q, &out[named], n, restWorkers)
		if err != nil {
			return nil, 0, err
		}
		names, out = append(names[:named:named], others...), append(out[:named:named], cols...)
	}
	shown := make([]Column, 0, len(out))
	for c, name := range names {
		if err := x.check(); err != nil {
			return nil, 0, err
		}
		if name == placeName || slices.Contains(q.hide, name) {
			continue
		}
		col := out[c].column(name)
		// The fields that the plan does not name come as they are stored.
		col.Field = c >= named || (c < len(q.fields) && q.fields[c])
		shown = append(shown, col)
	}

	return shown, n, nil
}
