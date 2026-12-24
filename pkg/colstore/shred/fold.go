package shred

import (
	"bytes"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// maxIndexedDigits caps numeric array segments to 1..5 ASCII digits (0..99999).
	maxIndexedDigits = 5
	// maxSparseArrayGap caps null padding for sparse array indices so an
	// isolated high index cannot inflate a variant array with megabytes of nulls.
	maxSparseArrayGap = 1024
)

// IsCanonicalIndex reports whether seg is a canonical non-negative ASCII
// integer with 1..5 digits and no leading zeros other than "0".
func IsCanonicalIndex(seg string) (int, bool) {
	n := len(seg)
	if n == 0 || n > maxIndexedDigits {
		return 0, false
	}
	if n > 1 && seg[0] == '0' {
		return 0, false
	}
	val := 0
	for i := 0; i < n; i++ {
		c := seg[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		val = val*10 + int(c-'0')
	}

	return val, true
}

// IsCanonicalIndexBytes is IsCanonicalIndex for a byte slice.
func IsCanonicalIndexBytes(seg []byte) (int, bool) {
	n := len(seg)
	if n == 0 || n > maxIndexedDigits {
		return 0, false
	}
	if n > 1 && seg[0] == '0' {
		return 0, false
	}
	val := 0
	for i := 0; i < n; i++ {
		c := seg[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		val = val*10 + int(c-'0')
	}

	return val, true
}

// SplitIndexedPath scans key without regexes for the first dotted canonical
// integer segment (<prefix>.<uint> or <prefix>.<uint>.<suffix>), where <prefix>
// is non-empty and <uint> has 1..5 ASCII digits with no leading zeros except
// "0".
func SplitIndexedPath(key string) (prefix string, idx int, suffix string, ok bool) {
	n := len(key)
	for i := 1; i < n; i++ {
		if key[i] != '.' {
			continue
		}
		start := i + 1
		if start >= n {
			return "", 0, "", false
		}
		c0 := key[start]
		if c0 < '0' || c0 > '9' {
			continue
		}
		end := start + 1
		val := int(c0 - '0')
		for end < n && key[end] >= '0' && key[end] <= '9' {
			if end-start >= maxIndexedDigits {
				end = -1
				break
			}
			val = val*10 + int(key[end]-'0')
			end++
		}
		if end < 0 {
			continue
		}
		if end-start > 1 && c0 == '0' {
			continue
		}
		if end == n {
			return key[:i], val, "", true
		}
		if key[end] == '.' && end+1 < n {
			return key[:i], val, key[end+1:], true
		}
	}

	return "", 0, "", false
}

// SplitIndexedPathBytes is SplitIndexedPath for a byte slice.
func SplitIndexedPathBytes(key []byte) (prefix []byte, idx int, suffix []byte, ok bool) {
	n := len(key)
	for i := 1; i < n; i++ {
		if key[i] != '.' {
			continue
		}
		start := i + 1
		if start >= n {
			return nil, 0, nil, false
		}
		c0 := key[start]
		if c0 < '0' || c0 > '9' {
			continue
		}
		end := start + 1
		val := int(c0 - '0')
		for end < n && key[end] >= '0' && key[end] <= '9' {
			if end-start >= maxIndexedDigits {
				end = -1
				break
			}
			val = val*10 + int(key[end]-'0')
			end++
		}
		if end < 0 {
			continue
		}
		if end-start > 1 && c0 == '0' {
			continue
		}
		if end == n {
			return key[:i], val, nil, true
		}
		if key[end] == '.' && end+1 < n {
			return key[:i], val, key[end+1:], true
		}
	}

	return nil, 0, nil, false
}

type foldNode struct {
	isArray     bool
	nonArrayKey bool
	hasVal      bool
	valStart    int
	valEnd      int
	firstEdge   int32
	lastEdge    int32
	edgeCount   int32
	maxIdx      int32
}

type foldEdge struct {
	nextEdge int32
	child    int32
	idx      int32 // >= 0 for canonical integer segments; -1 for object keys
	keyStart int32
	keyEnd   int32
}

type foldGroup struct {
	prefixStart int32
	prefixEnd   int32
	root        int32
}

// IndexedFolder accumulates flattened numbered-array attributes (such as
// OpenInference llm.input_messages.0.message.role) for a single record in flat
// reusable arenas and serializes each prefix into a binary vec.KindVariant
// array.
type IndexedFolder struct {
	nodes     []foldNode
	edges     []foldEdge
	groups    []foldGroup
	lastGroup int
	keyBuf    []byte
	valBuf    []byte
	outBuf    []byte
	sortBuf   []int32
	groupOrd  []int
}

// Reset clears accumulated entries while retaining backing buffers for reuse.
func (f *IndexedFolder) Reset() {
	f.nodes = f.nodes[:0]
	f.edges = f.edges[:0]
	f.groups = f.groups[:0]
	f.lastGroup = -1
	f.keyBuf = f.keyBuf[:0]
	f.valBuf = f.valBuf[:0]
	f.outBuf = f.outBuf[:0]
	f.sortBuf = f.sortBuf[:0]
	f.groupOrd = f.groupOrd[:0]
}

// HasEntries reports whether at least one attribute has been folded since the
// last Reset.
func (f *IndexedFolder) HasEntries() bool { return len(f.groups) > 0 }

// Retained returns the backing buffer capacity held by f in bytes.
func (f *IndexedFolder) Retained() int {
	return cap(f.nodes)*48 + cap(f.edges)*24 + cap(f.groups)*16 +
		cap(f.keyBuf) + cap(f.valBuf) + cap(f.outBuf) + cap(f.sortBuf)*4 + cap(f.groupOrd)*8
}

func (f *IndexedFolder) newNode(isArray bool) int32 {
	id := int32(len(f.nodes))
	f.nodes = append(f.nodes, foldNode{
		isArray:   isArray,
		firstEdge: -1,
		lastEdge:  -1,
		maxIdx:    -1,
	})

	return id
}

func (f *IndexedFolder) findOrAddGroupStr(prefix string) int32 {
	if f.lastGroup >= 0 && f.lastGroup < len(f.groups) {
		g := &f.groups[f.lastGroup]
		if string(f.keyBuf[g.prefixStart:g.prefixEnd]) == prefix {
			return g.root
		}
	}
	for i := range f.groups {
		g := &f.groups[i]
		if string(f.keyBuf[g.prefixStart:g.prefixEnd]) == prefix {
			f.lastGroup = i

			return g.root
		}
	}
	start := int32(len(f.keyBuf))
	f.keyBuf = append(f.keyBuf, prefix...)
	end := int32(len(f.keyBuf))
	root := f.newNode(true)
	f.lastGroup = len(f.groups)
	f.groups = append(f.groups, foldGroup{prefixStart: start, prefixEnd: end, root: root})

	return root
}

func (f *IndexedFolder) findOrAddGroupBytes(parent string, prefix []byte) int32 {
	if parent == "" {
		return f.findOrAddGroupStr(string(prefix))
	}
	wantLen := len(parent) + 1 + len(prefix)
	match := func(g *foldGroup) bool {
		b := f.keyBuf[g.prefixStart:g.prefixEnd]
		return len(b) == wantLen && b[len(parent)] == '.' &&
			string(b[:len(parent)]) == parent && bytes.Equal(b[len(parent)+1:], prefix)
	}
	if f.lastGroup >= 0 && f.lastGroup < len(f.groups) && match(&f.groups[f.lastGroup]) {
		return f.groups[f.lastGroup].root
	}
	for i := range f.groups {
		if match(&f.groups[i]) {
			f.lastGroup = i

			return f.groups[i].root
		}
	}
	start := int32(len(f.keyBuf))
	f.keyBuf = append(f.keyBuf, parent...)
	f.keyBuf = append(f.keyBuf, '.')
	f.keyBuf = append(f.keyBuf, prefix...)
	end := int32(len(f.keyBuf))
	root := f.newNode(true)
	f.lastGroup = len(f.groups)
	f.groups = append(f.groups, foldGroup{prefixStart: start, prefixEnd: end, root: root})

	return root
}

// childByIdx returns the child node for canonical array index idx under nodeID,
// creating it when absent.
func (f *IndexedFolder) childByIdx(nodeID int32, idx int32) int32 {
	n := &f.nodes[nodeID]
	if n.lastEdge >= 0 && f.edges[n.lastEdge].idx == idx {
		return f.edges[n.lastEdge].child
	}
	// When idx exceeds maxIdx we know no existing child has this index,
	// avoiding an O(N) scan on monotonically ordered inputs.
	if idx <= n.maxIdx {
		for e := n.firstEdge; e >= 0; e = f.edges[e].nextEdge {
			if f.edges[e].idx == idx {
				n.lastEdge = e

				return f.edges[e].child
			}
		}
	}
	childID := f.newNode(false)
	n = &f.nodes[nodeID]
	if n.edgeCount == 0 && !n.nonArrayKey {
		n.isArray = true
	}
	if idx > n.maxIdx {
		n.maxIdx = idx
	}
	keyStart := int32(len(f.keyBuf))
	f.keyBuf = appendUintASCII(f.keyBuf, int(idx))
	keyEnd := int32(len(f.keyBuf))
	edgeID := int32(len(f.edges))
	f.edges = append(f.edges, foldEdge{
		nextEdge: -1,
		child:    childID,
		idx:      idx,
		keyStart: keyStart,
		keyEnd:   keyEnd,
	})
	if n.firstEdge < 0 {
		n.firstEdge = edgeID
	} else {
		// Append at tail via scanning or prepend? Prepend is O(1) and keeps
		// insertion O(1); serialization sorts or reverses as needed.
		f.edges[edgeID].nextEdge = n.firstEdge
		n.firstEdge = edgeID
	}
	n.lastEdge = edgeID
	n.edgeCount++

	return childID
}

// childByKeyStr returns the child node for string key under nodeID, creating it
// when absent.
func (f *IndexedFolder) childByKeyStr(nodeID int32, key string) int32 {
	if idx, ok := IsCanonicalIndex(key); ok {
		return f.childByIdx(nodeID, int32(idx))
	}
	n := &f.nodes[nodeID]
	if n.lastEdge >= 0 {
		le := &f.edges[n.lastEdge]
		if le.idx < 0 && string(f.keyBuf[le.keyStart:le.keyEnd]) == key {
			return le.child
		}
	}
	for e := n.firstEdge; e >= 0; e = f.edges[e].nextEdge {
		ed := &f.edges[e]
		if ed.idx < 0 && string(f.keyBuf[ed.keyStart:ed.keyEnd]) == key {
			n.lastEdge = e

			return ed.child
		}
	}
	childID := f.newNode(false)
	n = &f.nodes[nodeID]
	n.isArray = false
	n.nonArrayKey = true
	keyStart := int32(len(f.keyBuf))
	f.keyBuf = append(f.keyBuf, key...)
	keyEnd := int32(len(f.keyBuf))
	edgeID := int32(len(f.edges))
	f.edges = append(f.edges, foldEdge{
		nextEdge: n.firstEdge,
		child:    childID,
		idx:      -1,
		keyStart: keyStart,
		keyEnd:   keyEnd,
	})
	n.firstEdge = edgeID
	n.lastEdge = edgeID
	n.edgeCount++

	return childID
}

// childByKeyBytes is childByKeyStr for a byte slice.
func (f *IndexedFolder) childByKeyBytes(nodeID int32, key []byte) int32 {
	if idx, ok := IsCanonicalIndexBytes(key); ok {
		return f.childByIdx(nodeID, int32(idx))
	}
	n := &f.nodes[nodeID]
	if n.lastEdge >= 0 {
		le := &f.edges[n.lastEdge]
		if le.idx < 0 && bytes.Equal(f.keyBuf[le.keyStart:le.keyEnd], key) {
			return le.child
		}
	}
	for e := n.firstEdge; e >= 0; e = f.edges[e].nextEdge {
		ed := &f.edges[e]
		if ed.idx < 0 && bytes.Equal(f.keyBuf[ed.keyStart:ed.keyEnd], key) {
			n.lastEdge = e

			return ed.child
		}
	}
	childID := f.newNode(false)
	n = &f.nodes[nodeID]
	n.isArray = false
	n.nonArrayKey = true
	keyStart := int32(len(f.keyBuf))
	f.keyBuf = append(f.keyBuf, key...)
	keyEnd := int32(len(f.keyBuf))
	edgeID := int32(len(f.edges))
	f.edges = append(f.edges, foldEdge{
		nextEdge: n.firstEdge,
		child:    childID,
		idx:      -1,
		keyStart: keyStart,
		keyEnd:   keyEnd,
	})
	n.firstEdge = edgeID
	n.lastEdge = edgeID
	n.edgeCount++

	return childID
}

// Add inserts one variant-encoded attribute value for <prefix>.<idx>[.<suffix>].
func (f *IndexedFolder) Add(prefix string, idx int, suffix string, variantVal []byte) {
	cur := f.walkPathStr(prefix, idx, suffix)
	valStart := len(f.valBuf)
	f.valBuf = append(f.valBuf, variantVal...)
	n := &f.nodes[cur]
	n.hasVal = true
	n.valStart = valStart
	n.valEnd = len(f.valBuf)
}

// AddStr encodes s directly as a variant string into f's arena for
// <prefix>.<idx>[.<suffix>], avoiding an intermediate variant scratch copy.
func (f *IndexedFolder) AddStr(prefix string, idx int, suffix string, s string) {
	cur := f.walkPathStr(prefix, idx, suffix)
	valStart := len(f.valBuf)
	f.valBuf = variant.AppendStr(f.valBuf, s)
	n := &f.nodes[cur]
	n.hasVal = true
	n.valStart = valStart
	n.valEnd = len(f.valBuf)
}

func (f *IndexedFolder) walkPathStr(prefix string, idx int, suffix string) int32 {
	cur := f.findOrAddGroupStr(prefix)
	cur = f.childByIdx(cur, int32(idx))
	rem := suffix
	for rem != "" {
		dot := -1
		for i := 0; i < len(rem); i++ {
			if rem[i] == '.' {
				dot = i
				break
			}
		}
		var seg string
		if dot < 0 {
			seg, rem = rem, ""
		} else {
			seg, rem = rem[:dot], rem[dot+1:]
		}
		if seg == "" {
			continue
		}
		cur = f.childByKeyStr(cur, seg)
	}
	return cur
}

// AddBytes inserts one variant-encoded attribute value for
// [parent.]<prefix>.<idx>[.<suffix>] without allocating strings.
func (f *IndexedFolder) AddBytes(parent string, prefix []byte, idx int, suffix []byte, variantVal []byte) {
	cur := f.findOrAddGroupBytes(parent, prefix)
	cur = f.childByIdx(cur, int32(idx))
	rem := suffix
	for len(rem) > 0 {
		dot := bytes.IndexByte(rem, '.')
		var seg []byte
		if dot < 0 {
			seg, rem = rem, nil
		} else {
			seg, rem = rem[:dot], rem[dot+1:]
		}
		if len(seg) == 0 {
			continue
		}
		cur = f.childByKeyBytes(cur, seg)
	}
	valStart := len(f.valBuf)
	f.valBuf = append(f.valBuf, variantVal...)
	n := &f.nodes[cur]
	n.hasVal = true
	n.valStart = valStart
	n.valEnd = len(f.valBuf)
}

func (f *IndexedFolder) encodeNode(dst []byte, nodeID int32) []byte {
	n := &f.nodes[nodeID]
	if n.edgeCount == 0 {
		if n.hasVal {
			return append(dst, f.valBuf[n.valStart:n.valEnd]...)
		}

		return variant.AppendNull(dst)
	}
	base := len(f.sortBuf)
	for e := n.firstEdge; e >= 0; e = f.edges[e].nextEdge {
		f.sortBuf = append(f.sortBuf, e)
	}
	children := f.sortBuf[base:]
	if n.isArray && !n.nonArrayKey {
		// Edges were prepended, so reverse first: ordered inputs become sorted in O(k).
		slices.Reverse(children)
		sorted := true
		for i := 1; i < len(children); i++ {
			if f.edges[children[i-1]].idx > f.edges[children[i]].idx {
				sorted = false
				break
			}
		}
		if !sorted {
			slices.SortFunc(children, func(a, b int32) int {
				return int(f.edges[a].idx - f.edges[b].idx)
			})
		}
		var mark int
		dst, mark = variant.BeginArray(dst)
		prevIdx := int32(-1)
		for _, e := range children {
			idx := f.edges[e].idx
			if gap := idx - prevIdx - 1; gap > 0 && gap <= maxSparseArrayGap {
				for g := int32(0); g < gap; g++ {
					dst = variant.AppendNull(dst)
				}
			}
			dst = f.encodeNode(dst, f.edges[e].child)
			prevIdx = idx
		}
		dst = variant.End(dst, mark)
		f.sortBuf = f.sortBuf[:base]

		return dst
	}

	slices.Reverse(children)
	if len(children) > 1 {
		slices.SortFunc(children, func(a, b int32) int {
			ea, eb := &f.edges[a], &f.edges[b]
			return bytes.Compare(f.keyBuf[ea.keyStart:ea.keyEnd], f.keyBuf[eb.keyStart:eb.keyEnd])
		})
	}
	var mark int
	dst, mark = variant.BeginObject(dst)
	for _, e := range children {
		ed := &f.edges[e]
		dst = variant.AppendKey(dst, f.keyBuf[ed.keyStart:ed.keyEnd])
		dst = f.encodeNode(dst, ed.child)
	}
	dst = variant.End(dst, mark)
	f.sortBuf = f.sortBuf[:base]

	return dst
}

// FlushToBatch writes each folded prefix into b at row via PutVariant (or
// PutRest if MaxColumns is reached), returning the total encoded bytes, and
// resets f.
func (f *IndexedFolder) FlushToBatch(b *Batch, row int) int {
	return f.FlushToBatchWithCallback(b, row, nil)
}

// FlushToBatchWithCallback is FlushToBatch invoking onGroup for each encoded
// folded prefix (prefix and variantVal are valid only during the callback) and
// adding any bytes reported by onGroup to the returned total.
func (f *IndexedFolder) FlushToBatchWithCallback(b *Batch, row int, onGroup func(prefix []byte, variantVal []byte) int) int {
	if len(f.groups) == 0 {
		return 0
	}
	f.groupOrd = f.groupOrd[:0]
	for i := range f.groups {
		f.groupOrd = append(f.groupOrd, i)
	}
	if len(f.groupOrd) > 1 {
		slices.SortFunc(f.groupOrd, func(a, b int) int {
			ga, gb := &f.groups[a], &f.groups[b]
			return bytes.Compare(f.keyBuf[ga.prefixStart:ga.prefixEnd], f.keyBuf[gb.prefixStart:gb.prefixEnd])
		})
	}
	totalBytes := 0
	for _, gi := range f.groupOrd {
		g := &f.groups[gi]
		prefix := f.keyBuf[g.prefixStart:g.prefixEnd]
		f.outBuf = f.encodeNode(f.outBuf[:0], g.root)
		fld := b.FieldOf(prefix)
		if fld != nil {
			b.PutVariant(fld, row, f.outBuf)
		} else {
			b.PutRest(row, prefix, f.outBuf)
		}
		totalBytes += len(prefix) + len(f.outBuf)
		if onGroup != nil {
			totalBytes += onGroup(prefix, f.outBuf)
		}
	}
	f.Reset()

	return totalBytes
}

// flushJSONRow commits each folded prefix for the current JSON row in b (into
// its own KindVariant column, or into b.rest when MaxColumns is reached) and
// resets f.
func (f *IndexedFolder) flushJSONRow(b *Batch) {
	if len(f.groups) == 0 {
		return
	}
	f.groupOrd = f.groupOrd[:0]
	for i := range f.groups {
		f.groupOrd = append(f.groupOrd, i)
	}
	if len(f.groupOrd) > 1 {
		slices.SortFunc(f.groupOrd, func(a, b int) int {
			ga, gb := &f.groups[a], &f.groups[b]
			return bytes.Compare(f.keyBuf[ga.prefixStart:ga.prefixEnd], f.keyBuf[gb.prefixStart:gb.prefixEnd])
		})
	}
	for _, gi := range f.groupOrd {
		g := &f.groups[gi]
		prefix := f.keyBuf[g.prefixStart:g.prefixEnd]
		f.outBuf = f.encodeNode(f.outBuf[:0], g.root)
		fld := b.FieldOf(prefix)
		if fld != nil {
			if b.holds(fld, b.Rows) {
				vc := b.gather(fld, b.Rows)
				vc.Data = append(vc.Data, f.outBuf...)
				closeArray(vc)
			} else {
				c := b.put(fld, vec.KindVariant)
				c.Data = append(c.Data, f.outBuf...)
				c.appendEnd(len(c.Data))
			}
		} else {
			if b.restMark == 0 {
				b.rest, b.restMark = variant.BeginObject(b.rest[:0])
			}
			b.rest = variant.AppendKey(b.rest, prefix)
			b.rest = append(b.rest, f.outBuf...)
			b.restSpilledRow++
		}
	}
	f.Reset()
}

func appendUintASCII(dst []byte, v int) []byte {
	if v == 0 {
		return append(dst, '0')
	}
	var tmp [maxIndexedDigits]byte
	i := len(tmp)
	for v > 0 {
		i--
		tmp[i] = byte('0' + v%10)
		v /= 10
	}

	return append(dst, tmp[i:]...)
}
