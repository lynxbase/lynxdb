package exec

import (
	"encoding/binary"
	"math"

	"github.com/lynxbase/lynxdb/internal/querysort"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// chartSeriesEntry caches the formatted string label and dense series ID of
// one raw encoded series key value.
type chartSeriesEntry struct {
	id      int32
	label   string
	drop    bool
	sameKey bool
}

// seriesRank accumulates the sum of the ranking aggregate across row keys for
// one formatted series label, using the exact rules of Sum over numbers and
// numeric strings.
type seriesRank struct {
	id         int32
	labelBytes []byte
	ints       vec.Int128
	floats     float64
	hasFloat   bool
	hasVal     bool
}

func (r *seriesRank) add(v Value) {
	switch v.Kind {
	case vec.KindInt:
		r.ints.AddInt64(v.Int)
		r.hasVal = true
	case vec.KindFloat:
		r.floats += v.Float
		r.hasFloat = true
		r.hasVal = true
	case vec.KindString:
		if n, ok := numberText(v.Bytes); ok {
			r.add(n)
		}
	}
}

func (r *seriesRank) value() Value {
	if !r.hasVal {
		return Value{}
	}
	if !r.hasFloat {
		if n, ok := r.ints.Int64(); ok {
			return Value{Kind: vec.KindInt, Int: n}
		}
	}

	return Value{Kind: vec.KindFloat, Float: r.ints.Float64() + r.floats}
}

// chartSerialGroups, chartSerialStateGroups, and chartStagedBytes bound direct
// worker absorption into m0.own before finishChart spills to 256 partitions.
// Unlike general aggregates, finishChart must fold all series into m0 anyway,
// so avoiding per-worker KeyPartitions spills saves tens of MiB on timechart
// queries (including when a small tail block staged rows via byRow).
var (
	chartSerialGroups      = 1 << 20
	chartSerialStateGroups = 1 << 16
	chartStagedBytes       = 32 << 20
)

// finishChart merges worker states for an Aggregate carrying ChartSeries,
// formats the series key to text, ranks series by the sum of the value
// aggregate across row keys, folds or drops series beyond Limit, and emits
// the resulting rows into merger 0's sink.
func (x *execution) finishChart(ws []*worker, floats []bool, staged bool, total int) ([]*sink, error) {
	plan := x.q.agg
	cs := plan.chart
	stride := len(plan.words)
	slots := len(x.workers)
	numKeys := len(plan.keys)
	seriesLast := cs.SeriesKey == numKeys-1

	m0 := x.merger(0)
	labeled := &m0.own

	rawCache := make(map[string]chartSeriesEntry, 32)
	labelID := make(map[string]int32, 32)
	var seriesLabels []string
	var groupSeries []int32
	var keyBuf, fmtBuf []byte
	var fmtFn Func

	resolveSeries := func(seriesRaw []byte) (chartSeriesEntry, error) {
		if entry, ok := rawCache[string(seriesRaw)]; ok {
			return entry, nil
		}
		var entry chartSeriesEntry
		switch seriesRaw[0] {
		case tagNull:
			if !cs.UseNull {
				entry.drop = true
			} else {
				entry.label = cs.NullStr
			}
		case tagString:
			b := seriesRaw[1:]
			if !seriesLast {
				n, used := binary.Uvarint(b)
				b = b[used : used+int(n)]
			}
			entry.label = string(b)
			entry.sameKey = true
		default:
			if fmtFn == nil {
				if cs.Format == nil {
					return chartSeriesEntry{}, unsupported("chart series formatter missing for non-string key")
				}
				fmtFn = cs.Format()
			}
			var arg [1]Value
			arg[0] = decodeChartSeriesRaw(seriesRaw, seriesLast)
			var out Value
			out, fmtBuf = fmtFn(arg[:], fmtBuf[:0])
			if out.IsNull() {
				if !cs.UseNull {
					entry.drop = true
				} else {
					entry.label = cs.NullStr
				}
			} else {
				entry.label = string(out.Bytes)
			}
		}
		if !entry.drop {
			sid, ok := labelID[entry.label]
			if !ok {
				sid = int32(len(seriesLabels))
				labelID[entry.label] = sid
				seriesLabels = append(seriesLabels, entry.label)
			}
			entry.id = sid
		}
		rawCache[string(seriesRaw)] = entry

		return entry, nil
	}

	var rawToLabeled []int32
	collided := false
	if plan.distinct > 0 {
		rawGroups := 0
		if x.shared != nil {
			rawGroups = int(x.shared.count.Load())
		}
		rawToLabeled = make([]int32, rawGroups)
		for i := range rawToLabeled {
			rawToLabeled[i] = -1
		}
	}

	absorb := func(rawKey []byte, rawHash uint64, state []int64, fromHeap *stateHeap) error {
		prefix, seriesRaw, suffix := splitChartKey(rawKey, cs.SeriesKey, numKeys)
		entry, err := resolveSeries(seriesRaw)
		if err != nil {
			return err
		}
		if entry.drop {
			return nil
		}
		key, h := rawKey, rawHash
		if !entry.sameKey {
			keyBuf = rebuildChartKey(keyBuf, prefix, entry.label, suffix, seriesLast)
			key, h = keyBuf, keyHash(keyBuf)
		}
		id := labeled.table.IDHashed(key, h)
		if plan.distinct > 0 {
			rawToLabeled[int(state[plan.group])] = int32(id)
		}
		if id == labeled.n {
			labeled.n++
			labeled.words = append(wordPool.Grow(labeled.words, stride), state...)
			if len(plan.states) != 0 {
				plan.adoptStates(&labeled.heap, labeled.words[id*stride:], &stateSource{heap: fromHeap, words: state})
			}
			groupSeries = append(groupSeries, entry.id)
			if labeled.n&4095 == 0 {
				if err := labeled.acct.Set(int64(labeled.held())); err != nil {
					return err
				}
			}

			return x.budget.Err()
		}
		if plan.distinct > 0 {
			collided = true
		}
		plan.merge(&labeled.heap, labeled.words[id*stride:(id+1)*stride], fromHeap, state)

		return x.budget.Err()
	}

	absorbRecord := func(rawKey []byte, rawHash uint64, rec []byte) error {
		prefix, seriesRaw, suffix := splitChartKey(rawKey, cs.SeriesKey, numKeys)
		entry, err := resolveSeries(seriesRaw)
		if err != nil {
			return err
		}
		if entry.drop {
			return nil
		}
		key, h := rawKey, rawHash
		if !entry.sameKey {
			keyBuf = rebuildChartKey(keyBuf, prefix, entry.label, suffix, seriesLast)
			key, h = keyBuf, keyHash(keyBuf)
		}
		id := labeled.table.IDHashed(key, h)
		if id == labeled.n {
			labeled.n++
			labeled.words = wordPool.Grow(labeled.words, stride)
			for i := 0; i < stride; i++ {
				labeled.words = append(labeled.words, int64(binary.LittleEndian.Uint64(rec[8*i:])))
			}
			if len(plan.states) != 0 {
				plan.adoptStates(&labeled.heap, labeled.words[id*stride:], &stateSource{tail: rec[8*stride:]})
			}
			groupSeries = append(groupSeries, entry.id)
			if labeled.n&4095 == 0 {
				if err := labeled.acct.Set(int64(labeled.held())); err != nil {
					return err
				}
			}

			return x.budget.Err()
		}
		plan.mergeRecord(labeled.words[id*stride:(id+1)*stride], rec)
		if len(plan.states) != 0 {
			plan.mergeStates(&labeled.heap, labeled.words[id*stride:(id+1)*stride], &stateSource{tail: rec[8*stride:]})
		}

		return x.budget.Err()
	}

	stagedBytes := 0
	for _, w := range ws {
		if w.agg.staged != nil {
			stagedBytes += w.agg.staged.Size()
		}
	}
	chartLimit := chartSerialGroups
	if len(plan.states) != 0 {
		chartLimit = chartSerialStateGroups
	}
	switch {
	case plan.distinct == 0 && x.shared == nil && x.parts == nil &&
		(len(ws) == 1 || (total <= chartLimit && stagedBytes <= chartStagedBytes)):
		fixed, hasStates := 8*stride, len(plan.states) != 0
		for _, w := range ws {
			for g := 0; g < w.agg.groups; g++ {
				if g&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				state := w.agg.words[g*stride : (g+1)*stride]
				if err := absorb(w.agg.table.Key(g), w.agg.table.KeyHash(g), state, &w.agg.heap); err != nil {
					return nil, err
				}
			}
			if w.agg.staged != nil {
				var recErr error
				for p := 0; p < w.agg.staged.Partitions() && recErr == nil; p++ {
					w.agg.staged.Chunks(p, func(chunk []byte) {
						for at, records := 0, 0; at < len(chunk) && recErr == nil; records++ {
							if records&1023 == 0 {
								if recErr = x.check(); recErr != nil {
									return
								}
							}
							h, start, end := vec.RecordAt(chunk, at)
							at = end
							if hasStates {
								end -= 4 + int(binary.LittleEndian.Uint32(chunk[end-4:]))
							}
							end -= fixed
							recErr = absorbRecord(chunk[start:end], h, chunk[end:])
						}
					})
				}
				if recErr != nil {
					return nil, recErr
				}
			}
		}
	case !staged && total <= x.limits.SerialGroups && x.shared != nil:
		groups := int(x.shared.count.Load())
		if groups > 0 {
			rawWords := make([]int64, 0, groups*stride)
			for g := 0; g < groups; g++ {
				if g&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				rawWords = append(rawWords, plan.init...)
			}
			var rawHeap stateHeap
			rawHeap.init(m0.arena)
			for _, w := range ws {
				for g := 0; g < w.agg.groups; g++ {
					if g&1023 == 0 {
						if err := x.check(); err != nil {
							return nil, err
						}
					}
					id := int(w.agg.global[g])
					plan.merge(&rawHeap, rawWords[id*stride:(id+1)*stride], &w.agg.heap, w.agg.words[g*stride:(g+1)*stride])
				}
			}
			for i := range x.shared.shards {
				if i&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				sh := &x.shared.shards[i]
				if sh.table == nil {
					continue
				}
				for local := range sh.table.Len() {
					if local&1023 == 0 {
						if err := x.check(); err != nil {
							return nil, err
						}
					}
					g := int(sh.global(local))
					state := rawWords[g*stride : (g+1)*stride]
					if state[plan.rows] == 0 {
						continue
					}
					if err := absorb(sh.table.Key(local), sh.table.KeyHash(local), state, &rawHeap); err != nil {
						return nil, err
					}
				}
			}
		}
	default:
		if err := forEachChecked(x.ctx, x.budget, len(ws), slots, func(_, i int) error {
			ws[i].agg.spill()

			return x.check()
		}); err != nil {
			return nil, err
		}
		nParts := 1 << x.partBits
		localParts := make([]groupPartition, nParts)
		for i := range localParts {
			localParts[i].acct = mem.NewAccount(x.budget, x.op)
		}
		defer func() {
			for i := range localParts {
				localParts[i].release()
			}
		}()
		err := forEachChecked(x.ctx, x.budget, nParts, slots, func(slot, p int) error {
			m := x.merger(slot)
			gp, cold := &localParts[p], false
			if x.parts != nil && x.parts[p].table != nil {
				gp, cold = &x.parts[p], true
			}
			var mergeErr error
			for _, w := range ws {
				if w.agg.staged != nil {
					w.agg.staged.Chunks(p, func(chunk []byte) {
						if mergeErr != nil {
							return
						}
						mergeErr = gp.merge(plan, chunk, m.arena, &m.lookup, cold, x)
					})
					if mergeErr != nil {
						return mergeErr
					}
				}
			}

			return x.check()
		})
		if err != nil {
			return nil, err
		}
		for p := 0; p < nParts; p++ {
			gp := &localParts[p]
			if x.parts != nil && x.parts[p].table != nil {
				gp = &x.parts[p]
			}
			for g := 0; g < gp.n; g++ {
				if g&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				state := gp.words[g*stride : (g+1)*stride]
				if err := absorb(gp.table.Key(g), gp.table.KeyHash(g), state, &gp.heap); err != nil {
					return nil, err
				}
			}
			localParts[p].release()
		}
	}
	if err := labeled.acct.Set(int64(labeled.held())); err != nil {
		return nil, err
	}

	if labeled.n == 0 {
		return nil, nil
	}

	valOut := &plan.outs[cs.ValueAgg]
	folding := cs.Limit > 0 && len(seriesLabels) > cs.Limit

	var labeledDistinct [][]int64
	if plan.distinct > 0 {
		switch {
		case collided:
			if x.dparts != nil {
				return nil, unsupported("chart distinct_count with colliding series labels after spill")
			}
			for g := 0; g < labeled.n; g++ {
				if g&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				labeled.words[g*stride+plan.group] = int64(g)
			}
			var err error
			if labeledDistinct, err = x.countDistinctRemapped(ws, rawToLabeled, labeled.n, nil); err != nil {
				return nil, err
			}
		case valOut.distinct >= 0 || !folding:
			var err error
			if labeledDistinct, err = x.mergeDistinct(ws); err != nil {
				return nil, err
			}
		}
	}

	if !folding {
		finalFloats := chartFloats(plan, labeled.words, labeled.n, floats)
		if err := m0.emit(x, labeled.table, labeled.words, &labeled.heap, 0, labeled.n, finalFloats, labeledDistinct); err != nil {
			return nil, err
		}

		return []*sink{&m0.sink}, nil
	}

	ranks := make([]seriesRank, len(seriesLabels))
	for i, lbl := range seriesLabels {
		if i&1023 == 0 {
			if err := x.check(); err != nil {
				return nil, err
			}
		}
		ranks[i] = seriesRank{id: int32(i), labelBytes: []byte(lbl)}
	}
	if valOut.fn == Count {
		idx := valOut.rows
		if idx < 0 {
			idx = valOut.count
		}
		for g := 0; g < labeled.n; g++ {
			if g&1023 == 0 {
				if err := x.check(); err != nil {
					return nil, err
				}
			}
			r := &ranks[groupSeries[g]]
			r.ints.AddInt64(labeled.words[g*stride+idx])
			r.hasVal = true
		}
	} else {
		labeledFloats := chartFloats(plan, labeled.words, labeled.n, floats)
		m0.batch = fit(m0.batch, max(len(m0.batch), 1))
		valCols := m0.batch[:1]
		plan.column(valOut, labeled.words, &labeled.heap, labeled.n, labeledFloats, labeledDistinct, &valCols[0])
		if valOut.located != nil {
			if err := x.resolve(x.q.snap, x.q, []*sexpr{valOut.located}, valCols, labeled.n, slots); err != nil {
				return nil, err
			}
		}
		for g := 0; g < labeled.n; g++ {
			if g&1023 == 0 {
				if err := x.check(); err != nil {
					return nil, err
				}
			}
			ranks[groupSeries[g]].add(valCols[0].value(g))
		}
	}
	rankOrder := orderSpec{desc: !cs.Bottom, nullsFirst: false}
	labelOrder := orderSpec{desc: false, nullsFirst: true}
	if err := querysort.Sort(x.ctx, ranks, func(a, b seriesRank) int {
		if c := compareOrdered(a.value(), b.value(), rankOrder); c != 0 {
			return c
		}

		return compareOrdered(
			Value{Kind: vec.KindString, Bytes: a.labelBytes},
			Value{Kind: vec.KindString, Bytes: b.labelBytes},
			labelOrder,
		)
	}); err != nil {
		return nil, err
	}
	kept := make([]bool, len(seriesLabels))
	for i := 0; i < cs.Limit; i++ {
		if i&1023 == 0 {
			if err := x.check(); err != nil {
				return nil, err
			}
		}
		kept[ranks[i].id] = true
	}

	var final groupPartition
	final.table = vec.NewByteTable(m0.arena)
	final.acct = mem.NewAccount(x.budget, x.op)
	defer final.release()

	var labeledToFinal []int32
	if plan.distinct > 0 && cs.UseOther {
		labeledToFinal = make([]int32, labeled.n)
	}
	for g := 0; g < labeled.n; g++ {
		if g&1023 == 0 {
			if err := x.check(); err != nil {
				return nil, err
			}
		}
		state := labeled.words[g*stride : (g+1)*stride]
		isKept := kept[groupSeries[g]]
		if !isKept && !cs.UseOther {
			continue
		}
		var key []byte
		var h uint64
		if isKept {
			key, h = labeled.table.Key(g), labeled.table.KeyHash(g)
		} else {
			prefix, _, suffix := splitChartKey(labeled.table.Key(g), cs.SeriesKey, numKeys)
			keyBuf = rebuildChartKey(keyBuf, prefix, cs.OtherStr, suffix, seriesLast)
			key, h = keyBuf, keyHash(keyBuf)
		}
		fid := final.table.IDHashed(key, h)
		if labeledToFinal != nil {
			labeledToFinal[g] = int32(fid)
		}
		if fid == final.n {
			final.n++
			final.words = append(wordPool.Grow(final.words, stride), state...)

			continue
		}
		plan.merge(&labeled.heap, final.words[fid*stride:(fid+1)*stride], &labeled.heap, state)
	}

	if final.n == 0 {
		return nil, nil
	}

	finalDistinct := labeledDistinct
	if plan.distinct > 0 {
		if !cs.UseOther {
			if finalDistinct == nil {
				var err error
				if finalDistinct, err = x.mergeDistinct(ws); err != nil {
					return nil, err
				}
			}
		} else {
			if x.dparts != nil {
				return nil, unsupported("chart distinct_count with OTHER folding after spill")
			}
			rawToFinal := make([]int32, len(rawToLabeled))
			for oldID, lid := range rawToLabeled {
				if oldID&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				if lid < 0 {
					rawToFinal[oldID] = -1
				} else {
					rawToFinal[oldID] = labeledToFinal[lid]
				}
			}
			for fid := 0; fid < final.n; fid++ {
				if fid&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				final.words[fid*stride+plan.group] = int64(fid)
			}
			var base [][]int64
			if !collided && labeledDistinct != nil {
				base = labeledDistinct
			}
			var err error
			if finalDistinct, err = x.countDistinctRemapped(ws, rawToFinal, final.n, base); err != nil {
				return nil, err
			}
		}
	}

	finalFloats := chartFloats(plan, final.words, final.n, floats)
	if err := m0.emit(x, final.table, final.words, &labeled.heap, 0, final.n, finalFloats, finalDistinct); err != nil {
		return nil, err
	}

	return []*sink{&m0.sink}, nil
}

// countDistinctRemapped recounts exact distinct values from workers' dlogs
// after mapping raw shared group IDs through remap (negative entries are
// dropped). When base is non-nil (indexed by raw shared group ID), groups
// with a single pre-image reuse their count from base and skip re-hashing.
func (x *execution) countDistinctRemapped(ws []*worker, remap []int32, outGroups int, base [][]int64) ([][]int64, error) {
	plan := x.q.agg
	out := make([][]int64, plan.distinct)
	for d := range out {
		out[d] = make([]int64, outGroups)
	}
	active := remap
	needScan := true
	if base != nil {
		preimages := make([]int32, outGroups)
		for _, ng := range remap {
			if ng >= 0 {
				preimages[ng]++
			}
		}
		active = make([]int32, len(remap))
		needScan = false
		for oldID, ng := range remap {
			if oldID&1023 == 0 {
				if err := x.check(); err != nil {
					return nil, err
				}
			}
			if ng < 0 {
				active[oldID] = -1

				continue
			}
			if preimages[ng] == 1 {
				for d := range out {
					if oldID < len(base[d]) {
						out[d][ng] = base[d][oldID]
					}
				}
				active[oldID] = -1

				continue
			}
			active[oldID] = ng
			needScan = true
		}
	}
	if !needScan {
		return out, nil
	}
	nParts := 1 << partitionBits
	err := forEachChecked(x.ctx, x.budget, plan.distinct, len(x.mergers), func(slot, d int) error {
		m := x.merger(slot)
		if m.set == nil {
			m.set = vec.NewHashSet128()
		} else {
			m.set.Clear()
		}
		set := m.set
		counts := out[d]
		var loopErr error
		for _, w := range ws {
			if d >= len(w.agg.dlogs) || w.agg.dlogs[d] == nil {
				continue
			}
			log := w.agg.dlogs[d]
			for p := 0; p < nParts && loopErr == nil; p++ {
				log.Chunks(p, func(chunk []byte) {
					if loopErr != nil {
						return
					}
					for at := 0; at < len(chunk); at += distinctRecord {
						if at%(256*distinctRecord) == 0 {
							if loopErr = x.check(); loopErr != nil {
								return
							}
						}
						oldGroup := binary.LittleEndian.Uint32(chunk[at+17:])
						if int(oldGroup) >= len(active) {
							continue
						}
						ng := active[oldGroup]
						if ng < 0 {
							continue
						}
						mixedLo := binary.LittleEndian.Uint64(chunk[at:])
						hi := binary.LittleEndian.Uint64(chunk[at+9:])
						lo := mixedLo ^ vec.Mix64(uint64(oldGroup)+1)
						newLo := lo ^ vec.Mix64(uint64(ng)+1)
						if set.Add(newLo, hi) {
							counts[ng]++
						}
					}
					if x.budget != nil {
						if r := int64(set.Retained()); r != m.setAcct.Held() {
							if err := m.setAcct.SetNow(r); err != nil {
								loopErr = err

								return
							}
						}
						loopErr = x.check()
					}
				})
			}
		}

		return loopErr
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

// chartFloats computes per-argument float presence from the n surviving group
// states so dropping null or non-top series does not promote integer columns
// to float.
func chartFloats(plan *aggPlan, words []int64, n int, scanFloats []bool) []bool {
	stride := len(plan.words)
	floats := make([]bool, len(plan.args))
	for i := range plan.outs {
		o := &plan.outs[i]
		if o.arg < 0 || floats[o.arg] || !scanFloats[o.arg] {
			continue
		}
		if o.countFloat < 0 {
			floats[o.arg] = true

			continue
		}
		for g := 0; g < n; g++ {
			if words[g*stride+o.countFloat] > 0 {
				floats[o.arg] = true

				break
			}
		}
	}

	return floats
}

// splitChartKey splits an encoded group key of numKeys parts around the
// seriesKey part; returned slices alias key.
func splitChartKey(key []byte, seriesKey, numKeys int) (prefix, seriesRaw, suffix []byte) {
	pos := 0
	for i := 0; i < numKeys; i++ {
		start := pos
		tag := key[pos]
		pos++
		switch tag {
		case tagInt, tagFloat:
			pos += 8
		case tagString, tagVariant:
			if i == numKeys-1 {
				pos = len(key)
			} else {
				n, used := binary.Uvarint(key[pos:])
				pos += used + int(n)
			}
		}
		if i == seriesKey {
			return key[:start], key[start:pos], key[pos:]
		}
	}

	return nil, nil, nil
}

// decodeChartSeriesRaw decodes one encoded key part into a Value whose bytes
// alias raw.
func decodeChartSeriesRaw(raw []byte, last bool) Value {
	tag := raw[0]
	rest := raw[1:]
	switch tag {
	case tagFalse, tagTrue:
		return Value{Kind: vec.KindBool, Bool: tag == tagTrue}
	case tagInt:
		return Value{Kind: vec.KindInt, Int: int64(binary.LittleEndian.Uint64(rest))}
	case tagFloat:
		return Value{Kind: vec.KindFloat, Float: math.Float64frombits(binary.LittleEndian.Uint64(rest))}
	case tagString, tagVariant:
		if !last {
			n, used := binary.Uvarint(rest)
			rest = rest[used : used+int(n)]
		}
		kind := vec.KindString
		if tag == tagVariant {
			kind = vec.KindVariant
		}

		return Value{Kind: kind, Bytes: rest}
	}

	return Value{}
}

// rebuildChartKey writes prefix, string label, and suffix into dst.
func rebuildChartKey(dst, prefix []byte, label string, suffix []byte, seriesLast bool) []byte {
	dst = append(dst[:0], prefix...)
	dst = appendKeyString(dst, label, seriesLast)

	return append(dst, suffix...)
}
