package exec

import (
	"encoding/binary"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	partialBlobVersion byte = 1

	partialFlagUngrouped byte = 1 << 0
	partialFlagHasStates byte = 1 << 1
)

func uvarintLen(x uint64) int {
	if x < 0x80 {
		return 1
	}
	return (bits.Len64(x) + 6) / 7
}

// encodePartialAgg serializes a worker's completed partial aggregate state
// into a single exact-sized, pointer-free byte slice suitable for ResultCache.
// Returns (nil, false) before allocating when the encoded size exceeds maxBytes.
func encodePartialAgg(plan *aggPlan, table *vec.ByteTable, words []int64, heap *stateHeap, groups int, floats []bool, rowsMatched, blocksMatched int64, maxBytes int64) ([]byte, bool) {
	stride := len(plan.words)
	ungrouped := len(plan.keys) == 0
	hasStates := len(plan.states) != 0

	var flags byte
	if ungrouped {
		flags |= partialFlagUngrouped
	}
	if hasStates {
		flags |= partialFlagHasStates
	}

	groupCount := groups
	if ungrouped {
		if rowsMatched > 0 {
			groupCount = 1
		} else {
			groupCount = 0
		}
	}

	floatBytes := (len(plan.args) + 7) / 8
	total := 2 +
		uvarintLen(uint64(groupCount)) +
		uvarintLen(uint64(rowsMatched)) +
		uvarintLen(uint64(blocksMatched)) +
		uvarintLen(uint64(floatBytes)) +
		floatBytes

	wordBytes := 8 * stride
	if groupCount > 0 {
		if ungrouped {
			total += wordBytes
			if hasStates {
				total += partialStatesLen(plan, heap, words[:stride])
			}
		} else {
			for g := 0; g < groups; g++ {
				klen := len(table.Key(g))
				total += 8 + uvarintLen(uint64(klen)) + klen + wordBytes
				if hasStates {
					base := g * stride
					total += partialStatesLen(plan, heap, words[base:base+stride])
				}
				if int64(total) > maxBytes {
					return nil, false
				}
			}
		}
	}
	if int64(total) > maxBytes {
		return nil, false
	}

	out := make([]byte, total)
	out[0] = partialBlobVersion
	out[1] = flags
	at := 2
	at += binary.PutUvarint(out[at:], uint64(groupCount))
	at += binary.PutUvarint(out[at:], uint64(rowsMatched))
	at += binary.PutUvarint(out[at:], uint64(blocksMatched))
	at += binary.PutUvarint(out[at:], uint64(floatBytes))
	if floatBytes > 0 {
		for i, f := range floats {
			if f && i < len(plan.args) {
				out[at+i/8] |= 1 << (uint(i) & 7)
			}
		}
		at += floatBytes
	}

	if groupCount == 0 {
		return out, true
	}

	if ungrouped {
		for i := 0; i < stride; i++ {
			binary.LittleEndian.PutUint64(out[at:], uint64(words[i]))
			at += 8
		}
		if hasStates {
			at = putPartialStates(out, at, plan, heap, words[:stride])
		}
		return out[:at], true
	}

	// Grouped: store precomputed 64-bit key hash so merging on cache hits
	// skips hashing and feeds ByteTable.IDHashed directly.
	for g := 0; g < groups; g++ {
		binary.LittleEndian.PutUint64(out[at:], table.KeyHash(g))
		at += 8
		key := table.Key(g)
		at += binary.PutUvarint(out[at:], uint64(len(key)))
		at += copy(out[at:], key)
		base := g * stride
		for i := 0; i < stride; i++ {
			binary.LittleEndian.PutUint64(out[at:], uint64(words[base+i]))
			at += 8
		}
		if hasStates {
			at = putPartialStates(out, at, plan, heap, words[base:base+stride])
		}
	}
	return out[:at], true
}

func partialStatesLen(plan *aggPlan, h *stateHeap, words []int64) int {
	n := 0
	for i := range plan.states {
		b := h.get(stateRef(words[plan.states[i].word]))
		n += uvarintLen(uint64(len(b))) + len(b)
	}
	return n
}

func putPartialStates(out []byte, at int, plan *aggPlan, h *stateHeap, words []int64) int {
	for i := range plan.states {
		b := h.get(stateRef(words[plan.states[i].word]))
		at += binary.PutUvarint(out[at:], uint64(len(b)))
		at += copy(out[at:], b)
	}
	return at
}

// mergePartialBlob folds an immutable cached partial aggregate blob directly
// into w.agg with zero per-key allocations and zero key re-hashing.
func mergePartialBlob(w *worker, blob []byte) error {
	if len(blob) < 2 || blob[0] != partialBlobVersion {
		return nil
	}
	flags := blob[1]
	ungrouped := flags&partialFlagUngrouped != 0
	hasStates := flags&partialFlagHasStates != 0

	a := &w.agg
	plan := a.plan
	stride := a.stride
	if ungrouped != (len(plan.keys) == 0) || hasStates != (len(plan.states) != 0) {
		return nil
	}

	at := 2
	groupCount, n := binary.Uvarint(blob[at:])
	if n <= 0 {
		return nil
	}
	at += n
	rowsMatched, n := binary.Uvarint(blob[at:])
	if n <= 0 {
		return nil
	}
	at += n
	blocksMatched, n := binary.Uvarint(blob[at:])
	if n <= 0 {
		return nil
	}
	at += n
	floatBytes, n := binary.Uvarint(blob[at:])
	if n <= 0 || at+n+int(floatBytes) > len(blob) {
		return nil
	}
	at += n
	for i := 0; i < len(a.floats) && i/8 < int(floatBytes); i++ {
		if blob[at+i/8]&(1<<(uint(i)&7)) != 0 {
			a.floats[i] = true
		}
	}
	at += int(floatBytes)

	w.matched += int64(rowsMatched)
	w.blocks += int64(blocksMatched)

	if groupCount == 0 {
		return nil
	}

	wordBytes := 8 * stride
	if ungrouped {
		if groupCount != 1 || at+wordBytes > len(blob) {
			return nil
		}
		if stride > 0 {
			plan.mergeRecord(a.words[:stride], blob[at:at+wordBytes])
		}
		at += wordBytes
		if hasStates {
			src := stateSource{tail: blob[at:]}
			plan.mergeStates(&a.heap, a.words[:stride], &src)
		}
		return a.charge()
	}

	if a.table == nil {
		a.table = vec.NewByteTable(a.w.arena)
	}
	// Grouped: decode records in a single pass directly into w.agg.
	for g := uint64(0); g < groupCount; g++ {
		if g&1023 == 0 {
			if err := w.x.check(); err != nil {
				return err
			}
			if g > 0 {
				if err := a.charge(); err != nil {
					return err
				}
			}
		}
		if at+8 > len(blob) {
			return nil
		}
		h := binary.LittleEndian.Uint64(blob[at:])
		at += 8
		klen, n := binary.Uvarint(blob[at:])
		if n <= 0 || at+n+int(klen)+wordBytes > len(blob) {
			return nil
		}
		at += n
		key := blob[at : at+int(klen)]
		at += int(klen)
		recWords := blob[at : at+wordBytes]
		at += wordBytes

		var src stateSource
		var srcPtr *stateSource
		if hasStates {
			src.tail = blob[at:]
			srcPtr = &src
		}
		mergeGroupFromBlob(a, key, h, recWords, srcPtr)
		if hasStates {
			at = len(blob) - len(src.tail)
		}
	}
	return a.charge()
}

// mergeGroupFromBlob folds one serialized group record into a, spilling when
// the worker's local group table reaches its limit. Callers must ensure
// a.table != nil and len(recWords) >= 8*a.stride.
func mergeGroupFromBlob(a *aggWorker, key []byte, h uint64, recWords []byte, src *stateSource) {
	plan := a.plan
	stride := a.stride
	if a.groups >= a.w.x.limits.TableGroups {
		a.spill()
	}
	id := a.table.IDHashed(key, h)
	if id == a.groups {
		a.groups++
		if stride > 0 {
			if cap(a.words)-len(a.words) < stride {
				old := cap(a.words)
				a.words = wordPool.Grow(a.words, stride)
				_ = a.acct.ReserveNow(8 * int64(cap(a.words)-old))
			}
			base := len(a.words)
			a.words = a.words[:base+stride]
			dst := a.words[base : base+stride]
			rem := recWords[:8*stride]
			for i := range dst {
				dst[i] = int64(binary.LittleEndian.Uint64(rem))
				rem = rem[8:]
			}
			if src != nil {
				plan.adoptStates(&a.heap, dst, src)
			}
		}
		return
	}
	if stride > 0 {
		dst := a.words[id*stride : (id+1)*stride]
		plan.mergeRecord(dst, recWords)
		if src != nil {
			plan.mergeStates(&a.heap, dst, src)
		}
	}
}

// foldAggWorker merges all groups, float flags, and matched counters from src
// directly into dst in memory without serialization overhead.
func foldAggWorker(dst, src *worker) error {
	da, sa := &dst.agg, &src.agg
	plan := da.plan
	stride := da.stride

	for i, f := range sa.floats {
		if f {
			da.floats[i] = true
		}
	}
	dst.blocks += src.blocks
	dst.matched += src.matched

	if len(plan.keys) == 0 {
		if src.matched > 0 && stride > 0 {
			plan.merge(&da.heap, da.words[:stride], &sa.heap, sa.words[:stride])
		}
		return da.charge()
	}

	if sa.groups == 0 || sa.table == nil {
		return nil
	}
	if da.table == nil {
		da.table = vec.NewByteTable(dst.arena)
	}
	for g := 0; g < sa.groups; g++ {
		if g&1023 == 0 {
			if err := dst.x.check(); err != nil {
				return err
			}
			if g > 0 {
				if err := da.charge(); err != nil {
					return err
				}
			}
		}
		if da.groups >= dst.x.limits.TableGroups {
			da.spill()
		}
		key := sa.table.Key(g)
		h := sa.table.KeyHash(g)
		id := da.table.IDHashed(key, h)
		if id == da.groups {
			da.groups++
			if stride > 0 {
				if cap(da.words)-len(da.words) < stride {
					old := cap(da.words)
					da.words = wordPool.Grow(da.words, stride)
					_ = da.acct.ReserveNow(8 * int64(cap(da.words)-old))
				}
				state := sa.words[g*stride : (g+1)*stride]
				da.words = append(da.words, state...)
				if len(plan.states) != 0 {
					plan.adoptStates(&da.heap, da.words[id*stride:(id+1)*stride], &stateSource{heap: &sa.heap, words: state})
				}
			}
			continue
		}
		if stride > 0 {
			plan.merge(&da.heap, da.words[id*stride:(id+1)*stride], &sa.heap, sa.words[g*stride:(g+1)*stride])
		}
	}
	return da.charge()
}

// foldGroupPartition merges all groups from a spilled groupPartition into dst.
func foldGroupPartition(dst *worker, gp *groupPartition) error {
	if gp.n == 0 || gp.table == nil {
		return nil
	}
	da := &dst.agg
	plan := da.plan
	stride := da.stride
	if da.table == nil {
		da.table = vec.NewByteTable(dst.arena)
	}
	for g := 0; g < gp.n; g++ {
		if g&1023 == 0 {
			if err := dst.x.check(); err != nil {
				return err
			}
			if g > 0 {
				if err := da.charge(); err != nil {
					return err
				}
			}
		}
		if da.groups >= dst.x.limits.TableGroups {
			da.spill()
		}
		key := gp.table.Key(g)
		h := gp.table.KeyHash(g)
		id := da.table.IDHashed(key, h)
		if id == da.groups {
			da.groups++
			if stride > 0 {
				if cap(da.words)-len(da.words) < stride {
					old := cap(da.words)
					da.words = wordPool.Grow(da.words, stride)
					_ = da.acct.ReserveNow(8 * int64(cap(da.words)-old))
				}
				state := gp.words[g*stride : (g+1)*stride]
				da.words = append(da.words, state...)
				if len(plan.states) != 0 {
					plan.adoptStates(&da.heap, da.words[id*stride:(id+1)*stride], &stateSource{heap: &gp.heap, words: state})
				}
			}
			continue
		}
		if stride > 0 {
			plan.merge(&da.heap, da.words[id*stride:(id+1)*stride], &gp.heap, gp.words[g*stride:(g+1)*stride])
		}
	}
	return da.charge()
}

// absorbStagedIfSmall merges staged records (e.g. resolved part-dictionary
// groups from finishCoded) into dst when dst.groups + stagedCount fits within
// min(maxGroups, TableGroups). Because it verifies the exact record bound
// before mutating dst, an oversized unit bails with zero mutation and zero
// risk of re-spilling into src.agg.staged.
func absorbStagedIfSmall(dst, src *worker, maxGroups int) (bool, error) {
	limit := min(maxGroups, dst.x.limits.TableGroups)
	sa := &src.agg
	if sa.staged == nil {
		return dst.agg.groups <= limit, nil
	}
	da := &dst.agg
	plan := da.plan
	stride := da.stride
	fixed := 8 * stride
	hasStates := len(plan.states) != 0

	// Exact upper bound on new groups: each record adds at most one group.
	stagedCount := 0
	partCount := 1 << src.x.partBits
	for p := 0; p < partCount; p++ {
		sa.staged.Chunks(p, func(chunk []byte) {
			for at := 0; at < len(chunk); {
				_, _, end := vec.RecordAt(chunk, at)
				at = end
				stagedCount++
			}
		})
		if da.groups+stagedCount > limit {
			return false, nil
		}
	}

	if da.table == nil {
		da.table = vec.NewByteTable(dst.arena)
	}
	for p := 0; p < partCount; p++ {
		sa.staged.Chunks(p, func(chunk []byte) {
			for at := 0; at < len(chunk); {
				h, start, end := vec.RecordAt(chunk, at)
				at = end
				recEnd := end
				if hasStates {
					recEnd -= 4 + int(binary.LittleEndian.Uint32(chunk[end-4:]))
				}
				keyEnd := recEnd - fixed
				key := chunk[start:keyEnd]
				recWords := chunk[keyEnd:recEnd]
				var stSrc stateSource
				var stPtr *stateSource
				if hasStates {
					stSrc.tail = chunk[recEnd : end-4]
					stPtr = &stSrc
				}
				mergeGroupFromBlob(da, key, h, recWords, stPtr)
			}
		})
	}
	sa.staged = nil
	if err := da.charge(); err != nil {
		return false, err
	}
	return da.groups <= limit, nil
}
