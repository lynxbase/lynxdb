package exec

import (
	"bytes"
	"context"
	"errors"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ErrSpillRequired is returned by ValueSet builders when StopOnSpill is set
// and the query memory budget crosses its cooperative SoftLimit.
var ErrSpillRequired = errors.New("exec: value set reached memory soft limit")

// ValueSetOptions configures CollectValueSet, IntersectValueSet,
// CountValueSetMatches, and EstimateFilterRows.
type ValueSetOptions struct {
	Workers    int
	MaxWorkers int
	Forgetful  bool
	ScanText   bool
	Budget     *mem.Budget
	// MaxKeys caps distinct string keys before returning ErrValueSetTooLarge.
	// Zero disables the cardinality cap.
	MaxKeys int
	// DropNulls skips NULL and missing values instead of recording HasNull.
	DropNulls bool
	// SkipEmpty skips empty string ("") values without evaluating a row-level
	// col != "" filter.
	SkipEmpty bool
	// StopOnSpill aborts CollectValueSet with ErrSpillRequired if Budget
	// reaches its cooperative SoftLimit so spillable joins can fall back to
	// disk-backed execution.
	StopOnSpill bool
	// Op names the operator in memory-limit errors (defaults to "subquery").
	Op string
	// ShardStart and ShardEnd restrict string keys collected to shards in
	// [ShardStart, ShardEnd) when ShardEnd > 0.
	ShardStart int
	ShardEnd   int
	// Filter, when non-nil, retains only values matching Filter while still
	// preserving full metadata flags for exact IN/NOT IN semantics.
	Filter *ValueSet
}

// resolveWorkers computes the scan worker count without allocating a closure.
// When tracked is true, the caller must defer running.Add(-1).
func resolveWorkers(workers, maxWorkers int) (n int, tracked bool) {
	if workers > 0 {
		if maxWorkers > 0 && workers > maxWorkers {
			return maxWorkers, false
		}
		return workers, false
	}
	cpus := runtime.GOMAXPROCS(0)
	if maxWorkers > 0 && maxWorkers < cpus {
		cpus = maxWorkers
	}
	return max(1, min(cpus, 2*cpus/int(running.Add(1)))), true
}

func onlyStringInBlock(w *worker, path int, kind vec.Kind) bool {
	if kind == vec.KindString {
		return true
	}
	if kind != KindAny {
		return false
	}

	return w.ref(path, vec.KindInt) == nil &&
		w.ref(path, vec.KindFloat) == nil &&
		w.ref(path, vec.KindBool) == nil &&
		w.ref(path, vec.KindVariant) == nil
}

// CollectValueSet streams the single column of plan (a 1-column Project over a
// Scan) directly from scan workers into a frozen ValueSet.
func CollectValueSet(ctx context.Context, snap *colstore.Snapshot, plan Node, opts ValueSetOptions) (out *ValueSet, retErr error) {
	q, err := compileContext(ctx, snap, plan)
	if err != nil {
		return nil, err
	}
	if q.agg != nil || len(q.order) != 0 || q.limit != 0 || q.rest || len(q.rowExprs) != 1 {
		return nil, unsupported("value set requires a single-column scan projection")
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}

	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	op := opts.Op
	if op == "" {
		op = "subquery"
	}
	vs := NewValueSet(budget, op)
	defer func() {
		if out == nil {
			vs.Release()
		}
	}()

	x := &execution{ctx: ctx, budget: budget, op: op, q: q, workers: make([]*worker, n), deferFilterValues: true}
	defer x.release()

	writers := make([]*ValueSetWriter, n)
	defer func() {
		for _, wr := range writers {
			wr.Release()
		}
	}()
	seenCodes := make([][]uint64, n)
	sawAny := make([]bool, n)
	keyExpr := q.rowExprs[0]
	filter := opts.Filter
	sharded := opts.ShardEnd > 0
	sStart, sEnd := opts.ShardStart, opts.ShardEnd

	scan := q.opts
	scan.Workers = n
	if opts.Forgetful {
		scan.Condition = ""
	}
	if x.scanText = opts.ScanText; x.scanText {
		scanText(q, &scan)
	}
	if filter != nil && opts.DropNulls && keyExpr.op == OpColumn &&
		!filter.HasNumber() && !filter.HasBool() && !filter.HasOther() &&
		filter.StringLen() <= maxInSetTokenProbes {
		if hashes := filter.TokenHashes(); len(hashes) > 0 && len(hashes) <= maxInSetTokenProbes {
			scan.ColumnTokens = append(scan.ColumnTokens, colstore.ColumnTokens{
				Path:   q.paths[keyExpr.path],
				Hashes: hashes,
				Match:  filter.ContainsBytes,
				Any:    true,
			})
			scan.Condition = ""
		}
	}
	x.condition = scan.Condition

	addHex := func(wr *ValueSetWriter, lo, hi uint64, id int) error {
		sawAny[id] = true
		if sharded {
			si := int(hashHex16(lo, hi) & valueSetMask)
			if si < sStart || si >= sEnd {
				if sStart == 0 && !wr.hasNonNumeric {
					if !hexMayBeNumeric(lo, hi) {
						wr.hasNonNumeric = true
					} else {
						buf := part.FormatHex32Array(lo, hi)
						if _, ok := numberText(buf[:]); !ok {
							wr.hasNonNumeric = true
						}
					}
				}

				return nil
			}
		}
		if filter != nil {
			matched := filter.ContainsHex16(lo, hi)
			if matched {
				return wr.AddHex16(lo, hi)
			}
			if !hexMayBeNumeric(lo, hi) {
				wr.hasNonNumeric = true

				return nil
			}
			buf := part.FormatHex32Array(lo, hi)
			if num, ok := numberText(buf[:]); ok {
				if filter.HasNumber() && filter.Numbers().HasValue(num) {
					return vs.addNumericText(num)
				}
			} else {
				wr.hasNonNumeric = true
			}

			return nil
		}

		return wr.AddHex16(lo, hi)
	}

	addBytes := func(wr *ValueSetWriter, b []byte, id int) error {
		if opts.SkipEmpty && len(b) == 0 {
			return nil
		}
		sawAny[id] = true
		if len(b) == 32 {
			if lo, hi, ok := part.ParseHex32(b); ok {
				return addHex(wr, lo, hi, id)
			}
		}
		if sharded {
			si := int(vec.Hash(b) & valueSetMask)
			if si < sStart || si >= sEnd {
				if sStart == 0 && !wr.hasNonNumeric {
					if _, ok := numberText(b); !ok {
						wr.hasNonNumeric = true
					}
				}

				return nil
			}
		}
		if filter != nil {
			if filter.ContainsBytes(b) {
				return wr.AddBytes(b)
			}
			if num, ok := numberText(b); ok {
				if filter.HasNumber() && filter.Numbers().HasValue(num) {
					return vs.addNumericText(num)
				}
			} else {
				wr.hasNonNumeric = true
			}

			return nil
		}

		return wr.AddBytes(b)
	}

	addVal := func(wr *ValueSetWriter, v Value, id int) error {
		if v.IsNull() {
			if !opts.DropNulls {
				sawAny[id] = true
				wr.AddNull()
			}

			return nil
		}
		if v.Kind == vec.KindVariant {
			return unsupported("subquery value of variant kind")
		}
		sawAny[id] = true
		if v.Kind == vec.KindString {
			return addBytes(wr, v.Bytes, id)
		}
		if sharded && sStart != 0 {
			return nil
		}
		if filter != nil {
			switch v.Kind {
			case vec.KindInt, vec.KindFloat:
				vs.metaMu.Lock()
				vs.hasNumber = true
				if v.Kind == vec.KindFloat && v.Float != v.Float {
					vs.hasNaN = true
				}
				vs.metaMu.Unlock()
				if filter.Numbers().HasValue(v) || filter.NumericTexts().HasValue(v) {
					return wr.AddValue(v)
				}

				return nil
			case vec.KindBool:
				vs.metaMu.Lock()
				vs.hasBool = true
				vs.metaMu.Unlock()
				if is, known := filter.Holds(v); is && known {
					return wr.AddValue(v)
				}

				return nil
			}
		}

		return wr.AddValue(v)
	}

	blockFn := func(id int, p *part.Part, b *part.Block) error {
		if err := ctx.Err(); err != nil {
			return budget.Check(err)
		}
		if err := budget.Err(); err != nil {
			return err
		}
		if opts.StopOnSpill && budget != nil && budget.ShouldSpill() {
			return ErrSpillRequired
		}
		w := x.workers[id]
		if w == nil {
			w = newWorker(x)
			x.workers[id] = w
		}
		if writers[id] == nil {
			writers[id] = vs.NewWriter(ctx, opts.MaxKeys)
		}
		wr := writers[id]
		w.open(p, b)

		var idx []uint32
		rows := w.rows
		if q.filter != nil {
			if w.early > 0 {
				w.aheadEarly(false)
				if err := w.faulted(nil); err != nil {
					return err
				}
			}
			v, _, err := w.evalBlock()
			if err != nil {
				return err
			}
			switch v {
			case none:
				return nil
			case some:
				idx = w.toIndexes(&w.sels[0])
				rows = len(idx)
				if rows == 0 {
					return nil
				}
			}
		}

		// Fast paths for direct column reads when this block holds only strings.
		if keyExpr.op == OpColumn && onlyStringInBlock(w, keyExpr.path, keyExpr.kind) {
			ref := w.ref(keyExpr.path, vec.KindString)
			if ref == nil {
				if !opts.DropNulls {
					sawAny[id] = true
					wr.AddNull()
				}

				return nil
			}
			if idx == nil {
				if w.filtered < len(w.wants) {
					b.Ahead(w.wants[w.filtered:])
				}
				if !opts.DropNulls && ref.Count < w.rows {
					sawAny[id] = true
					wr.AddNull()
				}
				vals, hasEmpty, ok, err := b.DecodePackedHex16Values(ref, w.hexVals)
				if err != nil {
					return err
				}
				if ok {
					w.hexVals = vals
					if hasEmpty && !opts.SkipEmpty {
						if err := addBytes(wr, nil, id); err != nil {
							return err
						}
					}
					if !sharded && filter == nil {
						if len(vals) > 0 {
							sawAny[id] = true
						}

						return wr.AddHex16Batch(vals)
					}
					for _, k := range vals {
						if err := addHex(wr, k[0], k[1], id); err != nil {
							return err
						}
					}

					return nil
				}
				c, err := w.column(keyExpr.path, vec.KindString)
				if err != nil || c == nil {
					return err
				}
				switch c.Layout {
				case vec.Const:
					return addBytes(wr, c.DictValue(0), id)
				case vec.Dict:
					dn := c.DictLen()
					for code := 0; code < dn; code++ {
						if err := addBytes(wr, c.DictValue(code), id); err != nil {
							return err
						}
					}

					return nil
				default:
					for r := 0; r < w.rows; r++ {
						if c.IsValid(r) {
							if err := addBytes(wr, c.Bytes(r), id); err != nil {
								return err
							}
						}
					}

					return nil
				}
			}

			// Filtered block (idx != nil): use sparse paged / hex16 / dict paths before
			// full-block DecodePackedHex16 or Decode.
			slot := keyExpr.path*kindSlots + int(vec.KindString) - 1
			if w.state[slot] != slotDecoded && (ref.Paged() || ref.Blob()) && !ref.Const() {
				if ref.Dict() && len(idx) <= w.rows/8 {
					c, err := w.entryCodes(keyExpr.path)
					if err != nil {
						return err
					}
					if c.Valid != nil {
						before := len(idx)
						idx = vec.IndexesAndBitmap(idx, c.Valid)
						if !opts.DropNulls && len(idx) < before {
							sawAny[id] = true
							wr.AddNull()
						}
						if len(idx) == 0 {
							return nil
						}
					}
					cands := w.collectDictCodes(c, idx)
					if len(cands) <= 256 {
						if _, _, err := b.TextOf(ref, cands, &w.candText); err != nil {
							return err
						}
						t := &w.candText
						for k := range cands {
							if err := addBytes(wr, t.Data[t.Offsets[k]:t.Offsets[k+1]], id); err != nil {
								return err
							}
						}

						return nil
					}
				} else if !ref.Dict() && len(idx) <= w.rows/8 {
					if ref.Count < w.rows {
						valid, err := w.presence(keyExpr.path, vec.KindString)
						if err != nil {
							return err
						}
						if valid != nil {
							before := len(idx)
							idx = vec.IndexesAndBitmap(idx, valid)
							if !opts.DropNulls && len(idx) < before {
								sawAny[id] = true
								wr.AddNull()
							}
							if len(idx) == 0 {
								return nil
							}
						}
					}
					if _, _, err := b.TextOf(ref, idx, &w.candText); err != nil {
						return err
					}
					t := &w.candText
					for k := range idx {
						if err := addBytes(wr, t.Data[t.Offsets[k]:t.Offsets[k+1]], id); err != nil {
							return err
						}
					}

					return nil
				}
			}
			if w.state[slot] != slotDecoded && !ref.Paged() && !ref.Blob() && !ref.Const() {
				if ref.Dict() && len(idx) < w.rows/2 {
					c, err := w.entryCodes(keyExpr.path)
					if err != nil {
						return err
					}
					if c.Valid != nil {
						before := len(idx)
						idx = vec.IndexesAndBitmap(idx, c.Valid)
						if !opts.DropNulls && len(idx) < before {
							sawAny[id] = true
							wr.AddNull()
						}
						if len(idx) == 0 {
							return nil
						}
					}
					cands := w.collectDictCodes(c, idx)
					if ok, err := b.DecodePackedHex16Rows(ref, cands, &w.hexRows); err != nil {
						return err
					} else if ok {
						hr := &w.hexRows
						for k, v := range hr.Values {
							if hr.HasEmpty && hr.Empty[k] != 0 {
								if err := addBytes(wr, nil, id); err != nil {
									return err
								}
							} else if err := addHex(wr, v[0], v[1], id); err != nil {
								return err
							}
						}

						return nil
					}
				} else if !ref.Dict() && len(idx) <= w.rows/4 {
					if ref.Count < w.rows {
						valid, err := w.presence(keyExpr.path, vec.KindString)
						if err != nil {
							return err
						}
						if valid != nil {
							before := len(idx)
							idx = vec.IndexesAndBitmap(idx, valid)
							if !opts.DropNulls && len(idx) < before {
								sawAny[id] = true
								wr.AddNull()
							}
							if len(idx) == 0 {
								return nil
							}
						}
					}
					if ok, err := b.DecodePackedHex16Rows(ref, idx, &w.hexRows); err != nil {
						return err
					} else if ok {
						hr := &w.hexRows
						for k, v := range hr.Values {
							if hr.HasEmpty && hr.Empty[k] != 0 {
								if err := addBytes(wr, nil, id); err != nil {
									return err
								}
							} else if err := addHex(wr, v[0], v[1], id); err != nil {
								return err
							}
						}

						return nil
					}
				}
				if w.filtered < len(w.wants) {
					b.Ahead(w.wants[w.filtered:])
				}
				ok, err := b.DecodePackedHex16(ref, &w.hexCol)
				if err != nil {
					return err
				}
				if ok {
					hc := &w.hexCol
					switch hc.Layout {
					case vec.Const:
						gotVal, gotNull := false, false
						for _, r := range idx {
							if hc.IsValid(int(r)) {
								if !gotVal {
									gotVal = true
									if hc.HasEmpty {
										if err := addBytes(wr, nil, id); err != nil {
											return err
										}
									} else if err := addHex(wr, hc.Values[0][0], hc.Values[0][1], id); err != nil {
										return err
									}
								}
							} else if !opts.DropNulls && !gotNull {
								gotNull = true
								sawAny[id] = true
								wr.AddNull()
							}
							if gotVal && (gotNull || opts.DropNulls) {
								break
							}
						}

						return nil
					case vec.Dict:
						dedup := len(idx) > 64 && len(idx) > len(hc.Values)/2
						var seen []uint64
						if dedup {
							words := (len(hc.Values) + 1 + 63) >> 6
							if cap(seenCodes[id]) < words {
								seenCodes[id] = make([]uint64, words)
							} else {
								seenCodes[id] = seenCodes[id][:words]
								clear(seenCodes[id])
							}
							seen = seenCodes[id]
						}
						for _, r := range idx {
							ri := int(r)
							if !hc.IsValid(ri) {
								if !opts.DropNulls {
									sawAny[id] = true
									wr.AddNull()
								}

								continue
							}
							code := hc.Code(ri)
							if dedup {
								wi := code >> 6
								bit := uint64(1) << (uint(code) & 63)
								if seen[wi]&bit != 0 {
									continue
								}
								seen[wi] |= bit
							}
							if hc.HasEmpty {
								if code == 0 {
									if err := addBytes(wr, nil, id); err != nil {
										return err
									}
								} else {
									k := hc.Values[code-1]
									if err := addHex(wr, k[0], k[1], id); err != nil {
										return err
									}
								}
							} else {
								k := hc.Values[code]
								if err := addHex(wr, k[0], k[1], id); err != nil {
									return err
								}
							}
						}

						return nil
					default:
						for _, r := range idx {
							ri := int(r)
							if !hc.IsValid(ri) {
								if !opts.DropNulls {
									sawAny[id] = true
									wr.AddNull()
								}

								continue
							}
							if hc.Empty != nil && hc.Empty.Get(ri) {
								if err := addBytes(wr, nil, id); err != nil {
									return err
								}
							} else {
								k := hc.Values[ri]
								if err := addHex(wr, k[0], k[1], id); err != nil {
									return err
								}
							}
						}

						return nil
					}
				}
			}

			if w.filtered < len(w.wants) {
				b.Ahead(w.wants[w.filtered:])
			}
			c, err := w.column(keyExpr.path, vec.KindString)
			if err != nil {
				return err
			}
			if c != nil && c.Layout == vec.Dict && len(idx) > 64 && len(idx) > c.DictLen()/2 {
				words := (c.DictLen() + 63) >> 6
				if cap(seenCodes[id]) < words {
					seenCodes[id] = make([]uint64, words)
				} else {
					seenCodes[id] = seenCodes[id][:words]
					clear(seenCodes[id])
				}
				seen := seenCodes[id]
				for _, r := range idx {
					ri := int(r)
					if !c.IsValid(ri) {
						if !opts.DropNulls {
							sawAny[id] = true
							wr.AddNull()
						}

						continue
					}
					code := c.Code(ri)
					wi := code >> 6
					bit := uint64(1) << (uint(code) & 63)
					if seen[wi]&bit != 0 {
						continue
					}
					seen[wi] |= bit
					if err := addBytes(wr, c.DictValue(code), id); err != nil {
						return err
					}
				}

				return nil
			}
			for _, r := range idx {
				ri := int(r)
				if c == nil || !c.IsValid(ri) {
					if !opts.DropNulls {
						sawAny[id] = true
						wr.AddNull()
					}

					continue
				}
				if err := addBytes(wr, c.Bytes(ri), id); err != nil {
					return err
				}
			}

			return nil
		}

		// General path: computed expressions or mixed-kind columns.
		if w.filtered < len(w.wants) {
			b.Ahead(w.wants[w.filtered:])
		}
		o, err := w.operand(keyExpr, rows, idx)
		if err != nil {
			return err
		}
		for j := 0; j < rows; j++ {
			r := j
			if idx != nil && !o.dense {
				r = int(idx[j])
			}
			if err := addVal(wr, o.at(r), id); err != nil {
				return err
			}
		}

		return nil
	}

	if !snap.NeedsPin() && scan.ByTime == 0 && scan.Bound == nil && !scan.Ramp && x.snapNeedsLocalBatchPrefetch(snap) {
		scan.BatchFunc = x.valueSetBatch
	}
	if _, err := snap.Scan(ctx, scan, blockFn); err != nil {
		return nil, budget.Check(err)
	}
	for id, wr := range writers {
		if wr == nil {
			continue
		}
		if err := wr.Flush(); err != nil {
			return nil, budget.Check(err)
		}
		if sawAny[id] {
			vs.metaMu.Lock()
			vs.hasAny = true
			vs.metaMu.Unlock()
		}
	}
	if err := vs.Freeze(ctx); err != nil {
		return nil, budget.Check(err)
	}

	return vs, nil
}

// IntersectValueSet scans plan (a 1-column Project over a Scan) over snap,
// probes each row's value against frozen probe (covering shards
// [shardStart, shardEnd)), and writes matching values into dst.
func IntersectValueSet(ctx context.Context, snap *colstore.Snapshot, plan Node, opts ValueSetOptions, probe, dst *ValueSet, shardStart, shardEnd int) error {
	q, err := compileContext(ctx, snap, plan)
	if err != nil {
		return err
	}
	if q.agg != nil || len(q.order) != 0 || q.limit != 0 || q.rest || len(q.rowExprs) != 1 {
		return unsupported("semi-join probe requires a single-column scan projection")
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}

	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	op := opts.Op
	if op == "" {
		op = "subquery"
	}

	x := &execution{ctx: ctx, budget: budget, op: op, q: q, workers: make([]*worker, n), deferFilterValues: true}
	defer x.release()

	writers := make([]*ValueSetWriter, n)
	defer func() {
		for _, wr := range writers {
			wr.Release()
		}
	}()
	keyExpr := q.rowExprs[0]
	sharded := shardEnd > 0

	scan := q.opts
	scan.Workers = n
	if opts.Forgetful {
		scan.Condition = ""
	}
	if x.scanText = opts.ScanText; x.scanText {
		scanText(q, &scan)
	}
	x.condition = scan.Condition

	probeHex := func(wr *ValueSetWriter, lo, hi uint64) error {
		inShard := !sharded
		if sharded {
			si := int(hashHex16(lo, hi) & valueSetMask)
			inShard = si >= shardStart && si < shardEnd
		}
		if inShard && probe.ContainsHex16(lo, hi) {
			if err := wr.AddHex16(lo, hi); err != nil {
				return err
			}
		}
		if (!sharded || shardStart == 0) && probe.HasNumber() && hexMayBeNumeric(lo, hi) {
			buf := part.FormatHex32Array(lo, hi)
			if num, ok := numberText(buf[:]); ok && probe.Numbers().HasValue(num) {
				return dst.AddValue(num)
			}
		}

		return nil
	}

	probeBytes := func(wr *ValueSetWriter, b []byte) error {
		if len(b) == 32 {
			if lo, hi, ok := part.ParseHex32(b); ok {
				return probeHex(wr, lo, hi)
			}
		}
		inShard := !sharded
		if sharded {
			si := int(vec.Hash(b) & valueSetMask)
			inShard = si >= shardStart && si < shardEnd
		}
		if inShard && probe.ContainsBytes(b) {
			if err := wr.AddBytes(b); err != nil {
				return err
			}
		}
		if (!sharded || shardStart == 0) && probe.HasNumber() {
			if num, ok := numberText(b); ok && probe.Numbers().HasValue(num) {
				return dst.AddValue(num)
			}
		}

		return nil
	}

	probeVal := func(wr *ValueSetWriter, v Value) error {
		switch v.Kind {
		case KindAny, vec.KindNull, vec.KindVariant:
			return nil
		case vec.KindString:
			return probeBytes(wr, v.Bytes)
		case vec.KindInt, vec.KindFloat:
			if probe.NumericTexts().HasValue(v) {
				if err := dst.addNumericText(v); err != nil {
					return err
				}
			}
			if (!sharded || shardStart == 0) && probe.Numbers().HasValue(v) {
				return dst.AddValue(v)
			}

			return nil
		case vec.KindBool:
			if (!sharded || shardStart == 0) && probe.HasBool() {
				if is, known := probe.Holds(v); is && known {
					return dst.AddValue(v)
				}
			}

			return nil
		}

		return nil
	}

	blockFn := func(id int, p *part.Part, b *part.Block) error {
		if err := ctx.Err(); err != nil {
			return budget.Check(err)
		}
		if err := budget.Err(); err != nil {
			return err
		}
		if opts.StopOnSpill && budget != nil && budget.ShouldSpill() {
			return ErrSpillRequired
		}
		w := x.workers[id]
		if w == nil {
			w = newWorker(x)
			x.workers[id] = w
		}
		if writers[id] == nil {
			writers[id] = dst.NewWriter(ctx, 0)
		}
		wr := writers[id]
		w.open(p, b)

		var idx []uint32
		rows := w.rows
		if q.filter != nil {
			if w.early > 0 {
				w.aheadEarly(false)
				if err := w.faulted(nil); err != nil {
					return err
				}
			}
			v, _, err := w.evalBlock()
			if err != nil {
				return err
			}
			switch v {
			case none:
				return nil
			case some:
				idx = w.toIndexes(&w.sels[0])
				rows = len(idx)
				if rows == 0 {
					return nil
				}
			}
		}
		if keyExpr.op == OpColumn && onlyStringInBlock(w, keyExpr.path, keyExpr.kind) {
			ref := w.ref(keyExpr.path, vec.KindString)
			if ref == nil {
				return nil
			}
			if idx != nil {
				slot := keyExpr.path*kindSlots + int(vec.KindString) - 1
				if w.state[slot] != slotDecoded && (ref.Paged() || ref.Blob()) && !ref.Const() && !ref.Dict() && len(idx) <= w.rows/8 {
					if ref.Count < w.rows {
						valid, err := w.presence(keyExpr.path, vec.KindString)
						if err != nil {
							return err
						}
						if valid != nil {
							idx = vec.IndexesAndBitmap(idx, valid)
							if len(idx) == 0 {
								return nil
							}
						}
					}
					if _, _, err := b.TextOf(ref, idx, &w.candText); err != nil {
						return err
					}
					t := &w.candText
					for k := range idx {
						if err := probeBytes(wr, t.Data[t.Offsets[k]:t.Offsets[k+1]]); err != nil {
							return err
						}
					}

					return nil
				}
			}
			if w.filtered < len(w.wants) {
				b.Ahead(w.wants[w.filtered:])
			}
			if idx == nil {
				vals, hasEmpty, ok, err := b.DecodePackedHex16Values(ref, w.hexVals)
				if err != nil {
					return err
				}
				if ok {
					w.hexVals = vals
					if hasEmpty {
						if err := probeBytes(wr, nil); err != nil {
							return err
						}
					}
					for _, k := range vals {
						if err := probeHex(wr, k[0], k[1]); err != nil {
							return err
						}
					}

					return nil
				}
				c, err := w.column(keyExpr.path, vec.KindString)
				if err != nil || c == nil {
					return err
				}
				switch c.Layout {
				case vec.Const:
					return probeBytes(wr, c.DictValue(0))
				case vec.Dict:
					dn := c.DictLen()
					for code := 0; code < dn; code++ {
						if err := probeBytes(wr, c.DictValue(code)); err != nil {
							return err
						}
					}

					return nil
				default:
					for r := 0; r < w.rows; r++ {
						if c.IsValid(r) {
							if err := probeBytes(wr, c.Bytes(r)); err != nil {
								return err
							}
						}
					}

					return nil
				}
			}

			slot := keyExpr.path*kindSlots + int(vec.KindString) - 1
			if w.state[slot] != slotDecoded {
				ok, err := b.DecodePackedHex16(ref, &w.hexCol)
				if err != nil {
					return err
				}
				if ok {
					hc := &w.hexCol
					switch hc.Layout {
					case vec.Const:
						for _, r := range idx {
							if hc.IsValid(int(r)) {
								if hc.HasEmpty {
									return probeBytes(wr, nil)
								}

								return probeHex(wr, hc.Values[0][0], hc.Values[0][1])
							}
						}

						return nil
					case vec.Dict:
						for _, r := range idx {
							ri := int(r)
							if !hc.IsValid(ri) {
								continue
							}
							code := hc.Code(ri)
							if hc.HasEmpty {
								if code == 0 {
									if err := probeBytes(wr, nil); err != nil {
										return err
									}
								} else {
									k := hc.Values[code-1]
									if err := probeHex(wr, k[0], k[1]); err != nil {
										return err
									}
								}
							} else {
								k := hc.Values[code]
								if err := probeHex(wr, k[0], k[1]); err != nil {
									return err
								}
							}
						}

						return nil
					default:
						for _, r := range idx {
							ri := int(r)
							if !hc.IsValid(ri) {
								continue
							}
							if hc.Empty != nil && hc.Empty.Get(ri) {
								if err := probeBytes(wr, nil); err != nil {
									return err
								}
							} else {
								k := hc.Values[ri]
								if err := probeHex(wr, k[0], k[1]); err != nil {
									return err
								}
							}
						}

						return nil
					}
				}
			}

			c, err := w.column(keyExpr.path, vec.KindString)
			if err != nil || c == nil {
				return err
			}
			for _, r := range idx {
				ri := int(r)
				if c.IsValid(ri) {
					if err := probeBytes(wr, c.Bytes(ri)); err != nil {
						return err
					}
				}
			}

			return nil
		}

		if w.filtered < len(w.wants) {
			b.Ahead(w.wants[w.filtered:])
		}
		o, err := w.operand(keyExpr, rows, idx)
		if err != nil {
			return err
		}
		for j := 0; j < rows; j++ {
			r := j
			if idx != nil && !o.dense {
				r = int(idx[j])
			}
			if err := probeVal(wr, o.at(r)); err != nil {
				return err
			}
		}

		return nil
	}

	if !snap.NeedsPin() && scan.ByTime == 0 && scan.Bound == nil && !scan.Ramp && x.snapNeedsLocalBatchPrefetch(snap) {
		scan.BatchFunc = x.valueSetBatch
	}
	if _, err := snap.Scan(ctx, scan, blockFn); err != nil && !errors.Is(err, errEnough) {
		return budget.Check(err)
	}
	for _, wr := range writers {
		if wr == nil {
			continue
		}
		if err := wr.Flush(); err != nil {
			return budget.Check(err)
		}
	}

	return budget.Err()
}

// IntScalarResult constructs a 1-row, 1-column integer Result.
func IntScalarResult(name string, v int64) *Result {
	return &Result{
		Rows: 1,
		Columns: []Column{{
			Name:   name,
			Kind:   vec.KindInt,
			values: vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: 1, Ints: []int64{v}},
		}},
	}
}

const estimateSampleBlocks = 16

var estimateBlockPool = mem.Pool[part.Block]{Reset: func(b *part.Block) bool {
	b.Release()
	b.SetContext(context.Background())

	return true
}}

// EstimateFilterRows estimates the number of rows matching plan's scan filter
// over snap by evaluating only the filter on up to 16 evenly-spaced blocks
// across time-matching parts without decoding the projected key column.
func EstimateFilterRows(ctx context.Context, snap *colstore.Snapshot, plan Node, opts ValueSetOptions) (estRows, totalRows uint64, err error) {
	if snap.NeedsPrepare() {
		minT, maxT := scanTimeBounds(plan)
		prepared, owned, perr := snap.PrepareTimeRange(ctx, minT, maxT)
		if perr != nil {
			return 0, 0, perr
		}
		if owned {
			defer prepared.Release()
			snap = prepared
		}
	}
	q, err := compileContext(ctx, snap, plan)
	if err != nil {
		return 0, 0, err
	}
	defer q.close()
	type partBlocks struct {
		h      *colstore.Handle
		blocks int
	}
	var plist []partBlocks
	totalBlocks := 0
	hasTime := q.opts.MinTime != 0 || q.opts.MaxTime != 0
	for _, h := range snap.Parts() {
		lo, hi := h.MetaTimeBounds()
		if hasTime && (hi < q.opts.MinTime || lo > q.opts.MaxTime) {
			continue
		}
		totalRows += h.MetaRows()
		if q.filter == nil {
			continue
		}
		nb := h.MetaNumBlocks()
		if nb == 0 && !h.IsOpen() {
			p, lease, perr := snap.PinPart(ctx, h)
			if perr != nil {
				return 0, 0, perr
			}
			nb = p.NumBlocks()
			lease.Release()
		}
		if nb > 0 {
			plist = append(plist, partBlocks{h: h, blocks: nb})
			totalBlocks += nb
		}
	}
	if q.filter == nil || totalBlocks == 0 {
		return totalRows, totalRows, nil
	}

	type sampleRef struct {
		h  *colstore.Handle
		bi int
	}
	sampleCount := min(totalBlocks, estimateSampleBlocks)
	samples := make([]sampleRef, 0, sampleCount)
	locate := func(idx int) sampleRef {
		for _, pb := range plist {
			if idx < pb.blocks {
				return sampleRef{h: pb.h, bi: idx}
			}
			idx -= pb.blocks
		}
		last := plist[len(plist)-1]
		return sampleRef{h: last.h, bi: last.blocks - 1}
	}
	if sampleCount == totalBlocks {
		for _, pb := range plist {
			for bi := 0; bi < pb.blocks; bi++ {
				samples = append(samples, sampleRef{h: pb.h, bi: bi})
			}
		}
	} else {
		for i := 0; i < sampleCount; i++ {
			pos := i * (totalBlocks - 1) / (sampleCount - 1)
			samples = append(samples, locate(pos))
		}
	}

	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	n = min(n, len(samples), 4)
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	op := opts.Op
	if op == "" {
		op = "subquery"
	}
	x := &execution{ctx: ctx, budget: budget, op: op, q: q, workers: make([]*worker, n)}
	defer x.release()
	if x.scanText = opts.ScanText; x.scanText {
		scan := q.opts
		scanText(q, &scan)
	}

	var (
		nextIdx     atomic.Int64
		matchedRows atomic.Uint64
		sampledRows atomic.Uint64
		firstErr    atomic.Pointer[error]
		wg          sync.WaitGroup
	)
	runWorker := func(id int) {
		defer wg.Done()
		w := newWorker(x)
		x.workers[id] = w
		b := estimateBlockPool.Get()
		b.SetContext(ctx)
		defer estimateBlockPool.Put(b)
		var localMatch, localSample uint64
		for {
			if ctx.Err() != nil || firstErr.Load() != nil {
				break
			}
			i := int(nextIdx.Add(1) - 1)
			if i >= len(samples) {
				break
			}
			s := samples[i]
			p, lease, err := snap.PinPart(ctx, s.h)
			if err != nil {
				firstErr.CompareAndSwap(nil, &err)
				break
			}
			if err := p.OpenBlock(s.bi, b); err != nil {
				lease.Release()
				firstErr.CompareAndSwap(nil, &err)
				break
			}
			w.open(p, b)
			localSample += uint64(w.rows)
			v, _, err := w.evalBlock()
			if err != nil {
				b.ReleaseBlock()
				lease.Release()
				firstErr.CompareAndSwap(nil, &err)
				break
			}
			switch v {
			case all:
				localMatch += uint64(w.rows)
			case some:
				localMatch += uint64(w.count(&w.sels[0]))
			}
			b.ReleaseBlock()
			lease.Release()
		}
		matchedRows.Add(localMatch)
		sampledRows.Add(localSample)
	}
	wg.Add(n)
	for id := 0; id < n; id++ {
		if id == n-1 {
			runWorker(id)
		} else {
			go runWorker(id)
		}
	}
	wg.Wait()
	if ep := firstErr.Load(); ep != nil {
		return 0, 0, budget.Check(*ep)
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, budget.Check(err)
	}
	sr := sampledRows.Load()
	mr := matchedRows.Load()
	if sr == 0 {
		return 0, totalRows, nil
	}
	if sampleCount == totalBlocks {
		return mr, totalRows, nil
	}
	est := uint64(float64(mr) / float64(sr) * float64(totalRows))
	return min(est, totalRows), totalRows, nil
}

// ValueSetMatchStats reports the exact distinct-key overlap between a scanned
// 1-column projection and a frozen string-only ValueSet.
type ValueSetMatchStats struct {
	Matched  int64
	SawNull  bool
	SawOther bool
}

// CountValueSetMatches scans plan (a 1-column Project over a Scan) over snap
// and counts how many distinct string keys in frozen string-only probe appear
// in plan, using probe's dense IDs 0..probe.StringLen()-1 in a bitset.
// When requireStringOnly is true, encountering a non-string column in any
// matching block returns ErrUnsupported so the caller can fall back for
// cross-type numeric-string coercion. When pruneByProbe is true, probe's
// token hashes are pushed into the storage scan to skip non-matching blocks.
func CountValueSetMatches(ctx context.Context, snap *colstore.Snapshot, plan Node, opts ValueSetOptions, probe *ValueSet, requireStringOnly, pruneByProbe bool) (ValueSetMatchStats, error) {
	if probe == nil || !probe.HasStrings() || probe.HasNumber() || probe.HasBool() || probe.HasOther() || probe.HasNaN() {
		return ValueSetMatchStats{}, unsupported("count matches requires a frozen string-only value set")
	}
	q, err := compileContext(ctx, snap, plan)
	if err != nil {
		return ValueSetMatchStats{}, err
	}
	if q.agg != nil || len(q.order) != 0 || q.limit != 0 || q.rest || len(q.rowExprs) != 1 {
		return ValueSetMatchStats{}, unsupported("count matches requires a single-column scan projection")
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	op := opts.Op
	if op == "" {
		op = "subquery"
	}

	strCount := probe.StringLen()
	words := (strCount + 63) >> 6
	usePerWorker := int64(words)*8*int64(n) <= 4<<20

	var (
		workerBits [][]uint64
		sharedBits []atomic.Uint64
		bitBytes   int64
	)
	if usePerWorker {
		bitBytes = int64(words) * 8 * int64(n)
		if budget != nil {
			if err := budget.Reserve(bitBytes, op); err != nil {
				return ValueSetMatchStats{}, err
			}
			defer budget.Release(bitBytes)
		}
		flat := valueSetEntries64.Get(words * n)
		clear(flat)
		defer valueSetEntries64.Put(flat)
		workerBits = make([][]uint64, n)
		for i := range n {
			workerBits[i] = flat[i*words : (i+1)*words]
		}
	} else {
		bitBytes = int64(words) * 8
		if budget != nil {
			if err := budget.Reserve(bitBytes, op); err != nil {
				return ValueSetMatchStats{}, err
			}
			defer budget.Release(bitBytes)
		}
		sharedBits = make([]atomic.Uint64, words)
	}

	x := &execution{ctx: ctx, budget: budget, op: op, q: q, workers: make([]*worker, n), deferFilterValues: true}
	defer x.release()

	seenCodes := make([][]uint64, n)
	sawNull := make([]bool, n)
	sawOther := make([]bool, n)
	keyExpr := q.rowExprs[0]

	scan := q.opts
	scan.Workers = n
	if opts.Forgetful {
		scan.Condition = ""
	}
	if x.scanText = opts.ScanText; x.scanText {
		scanText(q, &scan)
	}
	if pruneByProbe && keyExpr.op == OpColumn && probe.StringLen() <= maxInSetTokenProbes {
		if hashes := probe.TokenHashes(); len(hashes) > 0 && len(hashes) <= maxInSetTokenProbes {
			scan.ColumnTokens = append(scan.ColumnTokens, colstore.ColumnTokens{
				Path:   q.paths[keyExpr.path],
				Hashes: hashes,
				Match:  probe.ContainsBytes,
				Any:    true,
			})
			scan.Condition = ""
		}
	}
	x.condition = scan.Condition

	markID := func(id int, keyID uint32) {
		wi := keyID >> 6
		bit := uint64(1) << (keyID & 63)
		if usePerWorker {
			workerBits[id][wi] |= bit
		} else if sharedBits[wi].Load()&bit == 0 {
			sharedBits[wi].Or(bit)
		}
	}

	minHex, maxHex := probe.MinHex(), probe.MaxHex()
	minKey, maxKey := probe.MinKey(), probe.MaxKey()
	hasHex := probe.HasHex()

	blockFn := func(id int, p *part.Part, b *part.Block) error {
		if err := ctx.Err(); err != nil {
			return budget.Check(err)
		}
		if err := budget.Err(); err != nil {
			return err
		}
		w := x.workers[id]
		if w == nil {
			w = newWorker(x)
			x.workers[id] = w
		}
		w.open(p, b)

		var idx []uint32
		rows := w.rows
		if q.filter != nil {
			if w.early > 0 {
				w.aheadEarly(false)
				if err := w.faulted(nil); err != nil {
					return err
				}
			}
			v, _, err := w.evalBlock()
			if err != nil {
				return err
			}
			switch v {
			case none:
				return nil
			case some:
				idx = w.toIndexes(&w.sels[0])
				rows = len(idx)
				if rows == 0 {
					return nil
				}
			}
		}
		if w.filtered < len(w.wants) {
			b.Ahead(w.wants[w.filtered:])
		}

		if keyExpr.op == OpColumn && onlyStringInBlock(w, keyExpr.path, keyExpr.kind) {
			ref := w.ref(keyExpr.path, vec.KindString)
			if ref == nil {
				sawNull[id] = true
				return nil
			}
			if idx == nil {
				if ref.Count < w.rows {
					sawNull[id] = true
				}
				vals, hasEmpty, ok, err := b.DecodePackedHex16Values(ref, w.hexVals)
				if err != nil {
					return err
				}
				if ok {
					w.hexVals = vals
					if hasEmpty {
						if keyID, hit := probe.LookupBytes(nil); hit {
							markID(id, keyID)
						}
					}
					if hasHex {
						for _, k := range vals {
							if keyID, hit := probe.LookupHex16(k[0], k[1]); hit {
								markID(id, keyID)
							}
						}
					}
					return nil
				}
				c, err := w.column(keyExpr.path, vec.KindString)
				if err != nil || c == nil {
					return err
				}
				switch c.Layout {
				case vec.Const:
					if keyID, hit := probe.LookupBytes(c.DictValue(0)); hit {
						markID(id, keyID)
					}
					return nil
				case vec.Dict:
					dn := c.DictLen()
					for code := 0; code < dn; code++ {
						v := c.DictValue(code)
						if bytes.Compare(v, minKey) < 0 {
							continue
						}
						if bytes.Compare(v, maxKey) > 0 {
							break
						}
						if keyID, hit := probe.LookupBytes(v); hit {
							markID(id, keyID)
						}
					}
					return nil
				default:
					for r := 0; r < w.rows; r++ {
						if c.IsValid(r) {
							if keyID, hit := probe.LookupBytes(c.Bytes(r)); hit {
								markID(id, keyID)
							}
						}
					}
					return nil
				}
			}

			// Filtered block (idx != nil).
			slot := keyExpr.path*kindSlots + int(vec.KindString) - 1
			if w.state[slot] != slotDecoded {
				ok, err := b.DecodePackedHex16(ref, &w.hexCol)
				if err != nil {
					return err
				}
				if ok {
					hc := &w.hexCol
					switch hc.Layout {
					case vec.Const:
						gotVal, gotNull := false, false
						for _, r := range idx {
							if hc.IsValid(int(r)) {
								if !gotVal {
									gotVal = true
									if hc.HasEmpty {
										if keyID, hit := probe.LookupBytes(nil); hit {
											markID(id, keyID)
										}
									} else if hasHex {
										if keyID, hit := probe.LookupHex16(hc.Values[0][0], hc.Values[0][1]); hit {
											markID(id, keyID)
										}
									}
								}
							} else if !gotNull {
								gotNull = true
								sawNull[id] = true
							}
							if gotVal && gotNull {
								break
							}
						}
						return nil
					case vec.Dict:
						dedup := len(idx) > 64 && len(idx) > len(hc.Values)/2
						var seen []uint64
						if dedup {
							wlen := (len(hc.Values) + 1 + 63) >> 6
							if cap(seenCodes[id]) < wlen {
								seenCodes[id] = make([]uint64, wlen)
							} else {
								seenCodes[id] = seenCodes[id][:wlen]
								clear(seenCodes[id])
							}
							seen = seenCodes[id]
						}
						for _, r := range idx {
							ri := int(r)
							if !hc.IsValid(ri) {
								sawNull[id] = true
								continue
							}
							code := hc.Code(ri)
							if dedup {
								wi := code >> 6
								bit := uint64(1) << (uint(code) & 63)
								if seen[wi]&bit != 0 {
									continue
								}
								seen[wi] |= bit
							}
							if hc.HasEmpty {
								if code == 0 {
									if keyID, hit := probe.LookupBytes(nil); hit {
										markID(id, keyID)
									}
								} else if hasHex {
									k := hc.Values[code-1]
									if part.CompareHex16(k, minHex) >= 0 && part.CompareHex16(k, maxHex) <= 0 {
										if keyID, hit := probe.LookupHex16(k[0], k[1]); hit {
											markID(id, keyID)
										}
									}
								}
							} else if hasHex {
								k := hc.Values[code]
								if part.CompareHex16(k, minHex) >= 0 && part.CompareHex16(k, maxHex) <= 0 {
									if keyID, hit := probe.LookupHex16(k[0], k[1]); hit {
										markID(id, keyID)
									}
								}
							}
						}
						return nil
					default:
						for _, r := range idx {
							ri := int(r)
							if !hc.IsValid(ri) {
								sawNull[id] = true
								continue
							}
							if hc.Empty != nil && hc.Empty.Get(ri) {
								if keyID, hit := probe.LookupBytes(nil); hit {
									markID(id, keyID)
								}
							} else if hasHex {
								k := hc.Values[ri]
								if keyID, hit := probe.LookupHex16(k[0], k[1]); hit {
									markID(id, keyID)
								}
							}
						}
						return nil
					}
				}
			}

			c, err := w.column(keyExpr.path, vec.KindString)
			if err != nil {
				return err
			}
			if c != nil && c.Layout == vec.Dict && len(idx) > 64 && len(idx) > c.DictLen()/2 {
				wlen := (c.DictLen() + 63) >> 6
				if cap(seenCodes[id]) < wlen {
					seenCodes[id] = make([]uint64, wlen)
				} else {
					seenCodes[id] = seenCodes[id][:wlen]
					clear(seenCodes[id])
				}
				seen := seenCodes[id]
				for _, r := range idx {
					ri := int(r)
					if !c.IsValid(ri) {
						sawNull[id] = true
						continue
					}
					code := c.Code(ri)
					wi := code >> 6
					bit := uint64(1) << (uint(code) & 63)
					if seen[wi]&bit != 0 {
						continue
					}
					seen[wi] |= bit
					if keyID, hit := probe.LookupBytes(c.DictValue(code)); hit {
						markID(id, keyID)
					}
				}
				return nil
			}
			for _, r := range idx {
				ri := int(r)
				if c == nil || !c.IsValid(ri) {
					sawNull[id] = true
					continue
				}
				if keyID, hit := probe.LookupBytes(c.Bytes(ri)); hit {
					markID(id, keyID)
				}
			}
			return nil
		}

		if requireStringOnly {
			return unsupported("mixed-kind block requires full value set evaluation")
		}
		o, err := w.operand(keyExpr, rows, idx)
		if err != nil {
			return err
		}
		for j := 0; j < rows; j++ {
			r := j
			if idx != nil && !o.dense {
				r = int(idx[j])
			}
			v := o.at(r)
			switch {
			case v.IsNull():
				sawNull[id] = true
			case v.Kind == vec.KindString:
				if keyID, hit := probe.LookupBytes(v.Bytes); hit {
					markID(id, keyID)
				}
			default:
				sawOther[id] = true
			}
		}
		return nil
	}

	if !snap.NeedsPin() && scan.ByTime == 0 && scan.Bound == nil && !scan.Ramp && x.snapNeedsLocalBatchPrefetch(snap) {
		scan.BatchFunc = x.valueSetBatch
	}
	if _, err := snap.Scan(ctx, scan, blockFn); err != nil {
		return ValueSetMatchStats{}, budget.Check(err)
	}
	var out ValueSetMatchStats
	for id := range n {
		if sawNull[id] {
			out.SawNull = true
		}
		if sawOther[id] {
			out.SawOther = true
		}
	}
	if usePerWorker {
		for w := 0; w < words; w++ {
			var acc uint64
			for id := range n {
				acc |= workerBits[id][w]
			}
			out.Matched += int64(bits.OnesCount64(acc))
		}
	} else {
		for w := 0; w < words; w++ {
			out.Matched += int64(bits.OnesCount64(sharedBits[w].Load()))
		}
	}
	return out, nil
}
