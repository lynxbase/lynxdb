package exec

import (
	"cmp"
	"slices"
	"strings"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/querysort"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// cell is the value that a row of the result holds in one field.
type cell struct {
	row int32
	v   Value
}

// fieldSpan is the cells that the rows of one block hold in one field, in
// the order of the rows' places: cells from to to of a resolver.
type fieldSpan struct {
	field, block, slot int32
	from, to           int32
}

// fieldNames numbers the fields that the rows of a result hold, as the
// goroutines that read the rows meet them.
type fieldNames struct {
	q     *query
	mu    sync.Mutex
	ids   map[string]int32
	names []string
}

// inside reports whether path is a member of the object at one of objects.
func inside(path string, objects []string) bool {
	for _, o := range objects {
		if len(path) > len(o) && path[len(o)] == '.' && strings.HasPrefix(path, o) {
			return true
		}
	}

	return false
}

// skip reports whether path is hidden or outside under.
func (f *fieldNames) skip(path string) bool {
	if len(f.q.excluded) > 0 && f.q.excluded.Hides(path) {
		return true
	}
	if f.q.under != nil {
		return !inside(path, f.q.under) || slices.Contains(f.q.hidden, path)
	}
	for _, h := range f.q.hidden {
		if path == h || (strings.HasPrefix(path, h) && path[len(h)] == '.') {
			return true
		}
	}

	return false
}

// id returns the number of the field at path, or -1 for one that the plan
// hides: a hidden path, or a member of one.
func (f *fieldNames) id(path string) int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if id, ok := f.ids[path]; ok {
		return id
	}
	id := int32(len(f.names))
	if f.skip(path) {
		id = -1
	} else {
		f.names = append(f.names, path)
	}
	f.ids[path] = id

	return id
}

// fields adds to the resolver's cells the values that the rows of picks,
// all of which are in block, hold in every field that is not hidden, one
// span per field.
func (r *resolver) fields(x *execution, snap *colstore.Snapshot, parts []*colstore.Handle, names *fieldNames, block int32, picks []placed) error {
	loc := picks[0].loc >> 16
	h := parts[loc>>28]
	p, lease, err := snap.PinPart(x.ctx, h)
	if err != nil {
		return err
	}
	defer lease.Release()
	r.b.SetContext(x.ctx)
	if err := p.OpenBlock(int(loc&(1<<28-1)), &r.b); err != nil {
		return err
	}
	defer r.b.Release()
	paths := p.Paths()
	refs := r.b.Columns()
	// Ask for dense non-hidden columns in full (every picked row holds them)
	// and only the presence bytes of sparse columns first, so unheld sparse
	// fields never fault in their value chunks.
	r.wants = r.wants[:0]
	for i := range refs {
		if i&63 == 0 {
			if err := x.check(); err != nil {
				return err
			}
		}
		ref := &refs[i]
		id := ref.PathID
		if (len(r.wants) > 0 && r.wants[len(r.wants)-1].ID == id) || names.skip(paths[id]) {
			continue
		}
		use := part.UsePresence
		if ref.Count == r.b.Rows && ref.Kind != vec.KindNull {
			use = part.UseValues
		}
		r.wants = append(r.wants, part.Want{ID: id, Use: use})
	}
	r.b.Ahead(r.wants)
	r.held = r.held[:0]
	r.wants = r.wants[:0]
	dense := 0
	for i := range refs {
		if i&63 == 0 {
			if err := x.check(); err != nil {
				return err
			}
		}
		ref := &refs[i]
		if ref.Count == 0 || ref.Kind < vec.KindNull || ref.Kind > vec.KindVariant {
			continue
		}
		if names.skip(paths[ref.PathID]) {
			continue
		}
		// Most fields of a wide table are in few rows: which rows hold the
		// field costs less to read than its values.
		if err := r.b.DecodePresence(ref, &r.col); err != nil {
			return err
		}
		held := false
		for _, pk := range picks {
			held = held || r.col.IsValid(int(pk.loc&0xFFFF))
		}
		if !held {
			continue
		}
		id := names.id(paths[ref.PathID])
		if id < 0 {
			continue
		}
		r.held = append(r.held, heldField{ref: int32(i), field: id})
		if ref.Count == r.b.Rows {
			dense++
		}
		if ref.Count < r.b.Rows && ref.Kind != vec.KindNull &&
			(len(r.wants) == 0 || r.wants[len(r.wants)-1].ID != ref.PathID) {
			r.wants = append(r.wants, part.Want{ID: ref.PathID, Use: part.UseValues})
		}
	}
	r.b.Ahead(r.wants)
	// Every pick contributes one cell per dense field. Reserve those once
	// instead of repeatedly copying wide pages. Sparse fields stay demand-driven.
	if dense > 0 && dense <= keptCells/len(picks) {
		r.cells = slices.Grow(r.cells, dense*len(picks))
	}
	for _, h := range r.held {
		if err := x.check(); err != nil {
			return err
		}
		ref := &refs[h.ref]
		if ref.Kind == vec.KindNull {
			if err := r.b.DecodePresence(ref, &r.col); err != nil {
				return err
			}
		} else if err := r.decode(ref, picks); err != nil {
			return err
		}
		from := len(r.cells)
		for _, pk := range picks {
			row := int(pk.loc & 0xFFFF)
			if !r.col.IsValid(row) {
				continue
			}
			v := Value{Kind: ref.Kind}
			switch ref.Kind {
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
			r.cells = append(r.cells, cell{pk.row, v})
		}
		r.spans = append(r.spans, fieldSpan{field: h.field, block: block, from: int32(from), to: int32(len(r.cells))})
	}
	if names.q.under != nil {
		if restID, hasRest := p.RestPathID(); hasRest {
			if restRef, has := r.b.Column(restID, vec.KindVariant); has && restRef.Count > 0 {
				if err := r.decode(restRef, picks); err != nil {
					return err
				}
				var matchedKeys []string
				seenKeys := map[string]struct{}{}
				for _, pk := range picks {
					row := int(pk.loc & 0xFFFF)
					if !r.col.IsValid(row) {
						continue
					}
					variant.ForEachObjectKey(r.col.Bytes(row), func(k []byte, _ byte) bool {
						ks := string(k)
						if !names.skip(ks) {
							if _, dup := seenKeys[ks]; !dup {
								seenKeys[ks] = struct{}{}
								matchedKeys = append(matchedKeys, ks)
							}
						}

						return true
					})
				}
				for _, ks := range matchedKeys {
					id := names.id(ks)
					if id < 0 {
						continue
					}
					from := len(r.cells)
					for _, pk := range picks {
						row := int(pk.loc & 0xFFFF)
						if !r.col.IsValid(row) {
							continue
						}
						if rv, ok := r.jsonScratch.scanVariantRestPath(r.col.Bytes(row), ks, nil, true); ok {
							if rv.Kind == vec.KindString || rv.Kind == vec.KindVariant {
								rv.Bytes = r.keep(rv.Bytes)
							}
							r.cells = append(r.cells, cell{pk.row, rv})
						}
					}
					if len(r.cells) > from {
						r.spans = append(r.spans, fieldSpan{field: id, block: block, from: int32(from), to: int32(len(r.cells))})
						x.markRestResolved(ks)
					}
				}
			}
		}
	}

	return nil
}

// ahead asks for the pages of part dictionaries that reading the fields of
// the rows of picks, all of which are in one block, takes: those of every
// column that the block stores as codes, before any of them is read, so
// that they come together and not column after column.
func (r *resolver) ahead(x *execution, snap *colstore.Snapshot, parts []*colstore.Handle, names *fieldNames, picks []placed) {
	loc := picks[0].loc >> 16
	h := parts[loc>>28]
	p, lease, err := snap.PinPart(x.ctx, h)
	if err != nil {
		return
	}
	defer lease.Release()
	if !p.Shares() || p.OpenBlock(int(loc&(1<<28-1)), &r.b) != nil {
		return
	}
	defer r.b.Release()
	r.rows = r.rows[:0]
	for _, pk := range picks {
		r.rows = append(r.rows, uint32(pk.loc&0xFFFF))
	}
	paths := p.Paths()
	refs := r.b.Columns()
	for i := range refs {
		// A column that cannot be asked for fails when it is read.
		if (refs[i].Shared() || refs[i].SharedResidual()) && !names.skip(paths[refs[i].PathID]) && r.b.AheadRows(&refs[i], r.rows) != nil {
			return
		}
	}
}

// keptCells bounds the cells that a resolver keeps for the next query.
const keptCells = 1 << 18

// rest reads the fields of the n rows whose places at holds and returns
// them as one column per field, in the order of the fields' names. It opens
// each block that holds such a row once, on every worker.
func (x *execution) rest(snap *colstore.Snapshot, q *query, at *colVec, n, workers int) ([]string, []colVec, error) {
	if n == 0 {
		return nil, nil, nil
	}
	parts := snap.Parts()
	picks := make([]placed, 0, n)
	var recent map[*part.Part]int
	var parents []*part.Part
	// Keep RecentBlock shortcut only when parts remain pinned for the snapshot
	// (unbounded/pinned views); under a bounded pool, read directly via
	// per-block PinPart so rest resolution never holds unbounded parent leases.
	allowRecent := q.byTime < 0 && !snap.NeedsPin()
	for r := 0; r < n; r++ {
		if r&4095 == 0 {
			if err := x.check(); err != nil {
				return nil, nil, err
			}
		}
		if v := at.value(r); v.Kind == vec.KindInt {
			loc := v.Int
			// The upper 19 bits of a nonnegative location address its part.
			if allowRecent && len(parts)+len(parents) < 1<<19 {
				if parent, _, ok := snap.TryPinPart(parts[loc>>44]); ok {
					if row, ok := parent.RecentPosition(uint64(loc) & (1<<44 - 1)); ok {
						if recent == nil {
							recent = make(map[*part.Part]int)
						}
						i, found := recent[parent]
						if !found {
							i = len(parts) + len(parents)
							recent[parent] = i
							parents = append(parents, parent)
							parent.AheadRecent()
						}
						loc = int64(i)<<44 | int64(row)
					}
				}
			}
			picks = append(picks, placed{loc, int32(r)})
		}
	}
	parts = slices.Grow(parts[:len(parts):len(parts)], len(parents))
	for _, parent := range parents {
		small, err := parent.RecentBlock()
		if err != nil {
			return nil, nil, err
		}
		parts = append(parts, colstore.NewHandle(small, nil))
	}
	if len(picks) == 0 {
		return nil, nil, nil
	}
	if err := querysort.Sort(x.ctx, picks, func(a, b placed) int { return cmp.Compare(a.loc, b.loc) }); err != nil {
		return nil, nil, err
	}
	var starts []int
	for i := range picks {
		if i == 0 || picks[i].loc>>16 != picks[i-1].loc>>16 {
			starts = append(starts, i)
		}
	}
	starts = append(starts, len(picks))
	blocks := len(starts) - 1
	names := &fieldNames{q: q, ids: map[string]int32{}}
	// The blocks and the columns decoded from them serve the next query.
	scratch := resolvePool.Get()
	defer resolvePool.Put(scratch)
	scratch.rs = fit(scratch.rs, max(1, min(workers, blocks)))
	rs := scratch.rs
	for i := range rs {
		for j := range rs[i].bufs {
			rs[i].bufs[j] = rs[i].bufs[j][:0]
		}
		rs[i].cur, rs[i].cells, rs[i].spans = 0, rs[i].cells[:0], rs[i].spans[:0]
	}
	defer func() {
		for i := range rs {
			if cap(rs[i].cells) > keptCells {
				rs[i].cells = nil
			}
		}
	}()
	// What the rows take of part dictionaries is asked for in every block
	// before a block is read. Under a bounded pool, skip the cross-block
	// pre-pass so blocks are opened once per part lease inside fields().
	if !snap.NeedsPin() {
		shares := false
		for i := 0; i < blocks && !shares; i++ {
			if p, lease, ok := snap.TryPinPart(parts[picks[starts[i]].loc>>44]); ok {
				shares = p.Shares()
				lease.Release()
			}
		}
		if shares {
			if err := forEachChecked(x.ctx, x.budget, blocks, len(rs), func(slot, i int) error {
				rs[slot].ahead(x, snap, parts, names, picks[starts[i]:starts[i+1]])
				return nil
			}); err != nil {
				return nil, nil, err
			}
		}
	}
	err := forEachChecked(x.ctx, x.budget, blocks, len(rs), func(slot, i int) error {
		return rs[slot].fields(x, snap, parts, names, int32(i), picks[starts[i]:starts[i+1]])
	})
	if err != nil {
		return nil, nil, err
	}
	// The fields in the order of their names, whatever goroutine met which
	// first.
	order := make([]int32, len(names.names))
	for i := range order {
		order[i] = int32(i)
	}
	if err := querysort.Sort(x.ctx, order, func(a, b int32) int { return strings.Compare(names.names[a], names.names[b]) }); err != nil {
		return nil, nil, err
	}
	column := make([]int32, len(order))
	sorted := make([]string, len(order))
	for c, id := range order {
		column[id], sorted[c] = int32(c), names.names[id]
	}
	// The blocks in the order of the first row of the result that each
	// holds: a result in the order of the scan then has the cells of a
	// field in the order of its rows.
	first := make([]int32, blocks)
	rank := make([]int32, blocks)
	for i := range first {
		first[i], rank[i] = picks[starts[i]].row, int32(i)
		for _, pk := range picks[starts[i]+1 : starts[i+1]] {
			first[i] = min(first[i], pk.row)
		}
	}
	if err := querysort.Sort(x.ctx, rank, func(a, b int32) int { return cmp.Compare(first[a], first[b]) }); err != nil {
		return nil, nil, err
	}
	for r, i := range rank {
		first[i] = int32(r)
	}
	spans := scratch.spans[:0]
	for slot := range rs {
		for _, sp := range rs[slot].spans {
			sp.field, sp.block, sp.slot = column[sp.field], first[sp.block], int32(slot)
			spans = append(spans, sp)
		}
	}
	scratch.spans = spans
	if err := querysort.Sort(x.ctx, spans, func(a, b fieldSpan) int {
		return cmp.Or(cmp.Compare(a.field, b.field), cmp.Compare(a.block, b.block), cmp.Compare(a.from, b.from))
	}); err != nil {
		return nil, nil, err
	}
	cols := make([]colVec, len(order))
	for i := 0; i < len(spans); {
		end := i + 1
		for end < len(spans) && spans[end].field == spans[i].field {
			end++
		}
		scratch.cells, err = x.fill(&cols[spans[i].field], rs, spans[i:end], n, scratch.cells)
		if err != nil {
			return nil, nil, err
		}
		i = end
	}
	if cap(scratch.cells) > keptCells {
		scratch.cells = nil
	}
	for c := range cols {
		for cols[c].len() < n {
			if cols[c].len()&4095 == 0 {
				if err := x.check(); err != nil {
					return nil, nil, err
				}
			}
			cols[c].appendNull()
		}
	}

	return sorted, cols, nil
}

// fill makes c, which is empty, the column of n rows that hold the values
// of the cells in spans and nothing where no cell is. It returns tmp, which
// it uses for cells that are not in the order of their rows.
func (x *execution) fill(c *colVec, rs []resolver, spans []fieldSpan, n int, tmp []cell) ([]cell, error) {
	cells, bytes := 0, 0
	for _, sp := range spans {
		cells += int(sp.to - sp.from)
	}
	if first := rs[spans[0].slot].cells[spans[0].from]; first.v.Kind == vec.KindString || first.v.Kind == vec.KindVariant {
		for _, sp := range spans {
			for i, cl := range rs[sp.slot].cells[sp.from:sp.to] {
				if i&4095 == 0 {
					if err := x.check(); err != nil {
						return tmp, err
					}
				}
				bytes += len(cl.v.Bytes)
			}
		}
	}
	c.reserve(n, bytes)
	last, ascending := int32(-1), true
	for _, sp := range spans {
		for i, cl := range rs[sp.slot].cells[sp.from:sp.to] {
			if i&4095 == 0 {
				if err := x.check(); err != nil {
					return tmp, err
				}
			}
			if ascending = cl.row > last; !ascending {
				break
			}
			for c.len() < int(cl.row) {
				if c.len()&4095 == 0 {
					if err := x.check(); err != nil {
						return tmp, err
					}
				}
				c.appendNull()
			}
			c.appendValue(cl.v)
			last = cl.row
		}
		if !ascending {
			break
		}
	}
	if ascending {
		return tmp, nil
	}
	// The result is not in the order of the scan, or a row holds values of
	// several kinds in the field, of which it gives the lowest.
	c.reset()
	tmp = slices.Grow(tmp[:0], cells)
	for _, sp := range spans {
		tmp = append(tmp, rs[sp.slot].cells[sp.from:sp.to]...)
	}
	if err := querysort.Sort(x.ctx, tmp, func(a, b cell) int { return cmp.Or(cmp.Compare(a.row, b.row), cmp.Compare(a.v.Kind, b.v.Kind)) }); err != nil {
		return tmp, err
	}
	for i, cl := range tmp {
		if i&4095 == 0 {
			if err := x.check(); err != nil {
				return tmp, err
			}
		}
		if c.len() > int(cl.row) {
			continue
		}
		for c.len() < int(cl.row) {
			if c.len()&4095 == 0 {
				if err := x.check(); err != nil {
					return tmp, err
				}
			}
			c.appendNull()
		}
		c.appendValue(cl.v)
	}

	return tmp, nil
}
