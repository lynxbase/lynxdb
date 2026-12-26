package exec

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	maxJSONDepth = 1000
	jsonLowBits  = 0x0101010101010101
	jsonHighBits = 0x8080808080808080
)

// JSONPathStep is one navigation step of a parsed JSON or spath path.
type JSONPathStep struct {
	Key   string
	Index int
	All   bool
	IsKey bool
}

// JSONPath is a compiled path with its steps and whether any step is a wildcard.
type JSONPath struct {
	Steps    []JSONPathStep
	Wildcard bool
}

// JSONSpec holds the compiled constant paths for an OpJSONExtract node.
// When AsVariant is true (used by spath auto-extract member access), extracted
// objects and arrays stay in binary variant encoding and missing paths remain
// distinct from explicit JSON null.
type JSONSpec struct {
	Paths     []JSONPath
	Invalid   bool
	AsVariant bool
	Key       string
}

// ParseJSONPath parses a JSONPath or Splunk/spath path:
// optional leading '$', '.name' (or leading bare 'name'), "['name']", '["name"]',
// '[n]', '{n}' (signed 0-based index), '[*]', '.*', and '{}'. Leading '.' before
// '[' or '{' (as in "$.['a.b']" or "$.[0]") is accepted.
func ParseJSONPath(raw string) (JSONPath, bool) {
	p := strings.TrimSpace(raw)
	if p == "" {
		return JSONPath{}, true
	}
	var steps []JSONPathStep
	wild := false
	if p[0] == '$' {
		p = p[1:]
	} else if p[0] != '.' && p[0] != '[' && p[0] != '{' {
		i := 0
		for i < len(p) && isPathIdentByte(p[i]) {
			i++
		}
		if i == 0 {
			return JSONPath{}, false
		}
		steps = append(steps, JSONPathStep{Key: p[:i], IsKey: true})
		p = p[i:]
	}
	for len(p) > 0 {
		switch p[0] {
		case '.':
			if len(p) == 1 {
				return JSONPath{}, false
			}
			switch p[1] {
			case '*':
				steps = append(steps, JSONPathStep{All: true})
				wild = true
				p = p[2:]
			case '[', '{':
				p = p[1:]
			default:
				i := 1
				for i < len(p) && isPathIdentByte(p[i]) {
					i++
				}
				if i == 1 {
					return JSONPath{}, false
				}
				steps = append(steps, JSONPathStep{Key: p[1:i], IsKey: true})
				p = p[i:]
			}
		case '[':
			if len(p) < 3 {
				return JSONPath{}, false
			}
			switch p[1] {
			case '*':
				if p[2] != ']' {
					return JSONPath{}, false
				}
				steps = append(steps, JSONPathStep{All: true})
				wild = true
				p = p[3:]
			case '\'', '"':
				q := p[1]
				end := strings.IndexByte(p[2:], q)
				if end < 0 || 2+end+1 >= len(p) || p[2+end+1] != ']' {
					return JSONPath{}, false
				}
				steps = append(steps, JSONPathStep{Key: p[2 : 2+end], IsKey: true})
				p = p[2+end+2:]
			default:
				end := strings.IndexByte(p[1:], ']')
				if end <= 0 {
					return JSONPath{}, false
				}
				idx, ok := parsePathInt(p[1 : 1+end])
				if !ok {
					return JSONPath{}, false
				}
				steps = append(steps, JSONPathStep{Index: idx})
				p = p[1+end+1:]
			}
		case '{':
			if len(p) < 2 {
				return JSONPath{}, false
			}
			if p[1] == '}' {
				steps = append(steps, JSONPathStep{All: true})
				wild = true
				p = p[2:]
			} else {
				end := strings.IndexByte(p[1:], '}')
				if end <= 0 {
					return JSONPath{}, false
				}
				idx, ok := parsePathInt(p[1 : 1+end])
				if !ok {
					return JSONPath{}, false
				}
				steps = append(steps, JSONPathStep{Index: idx})
				p = p[1+end+1:]
			}
		default:
			return JSONPath{}, false
		}
	}

	return JSONPath{Steps: steps, Wildcard: wild}, true
}

func isPathIdentByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
		c == '_' || c == '@' || c == '$' || c == '-'
}

func parsePathInt(s string) (int, bool) {
	if s == "" {
		return 0, false
	}
	i := 0
	if s[0] == '-' {
		i = 1
		if len(s) == 1 {
			return 0, false
		}
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(s)

	return n, err == nil
}

// CompileJSONSpec parses constant path strings into a JSONSpec.
func CompileJSONSpec(rawPaths []string, asVariant bool) *JSONSpec {
	spec := &JSONSpec{AsVariant: asVariant}
	if len(rawPaths) > 0 {
		spec.Paths = make([]JSONPath, len(rawPaths))
		for i, raw := range rawPaths {
			p, ok := ParseJSONPath(raw)
			if !ok {
				spec.Invalid = true
				spec.Paths = nil
				spec.Key = buildJSONSpecKey(spec)

				return spec
			}
			spec.Paths[i] = p
		}
	}
	spec.Key = buildJSONSpecKey(spec)

	return spec
}

// CompileLiteralKeyJSONSpec builds a JSONSpec from literal object key segments,
// matching member lookup semantics without parsing path syntax.
func CompileLiteralKeyJSONSpec(keys []string, asVariant bool) *JSONSpec {
	steps := make([]JSONPathStep, len(keys))
	for i, k := range keys {
		steps[i] = JSONPathStep{Key: k, IsKey: true}
	}
	spec := &JSONSpec{
		Paths:     []JSONPath{{Steps: steps}},
		AsVariant: asVariant,
	}
	spec.Key = buildJSONSpecKey(spec)

	return spec
}

// AppendLiteralKeys returns a new JSONSpec with additional literal key steps
// appended to a single non-wildcard path spec.
func (s *JSONSpec) AppendLiteralKeys(keys []string) *JSONSpec {
	base := s.Paths[0].Steps
	steps := make([]JSONPathStep, len(base)+len(keys))
	copy(steps, base)
	for i, k := range keys {
		steps[len(base)+i] = JSONPathStep{Key: k, IsKey: true}
	}
	out := &JSONSpec{
		Paths:     []JSONPath{{Steps: steps}},
		AsVariant: s.AsVariant,
	}
	out.Key = buildJSONSpecKey(out)

	return out
}

// WithVariant returns a copy of a single non-wildcard path JSONSpec configured
// to keep extracted arrays and objects in binary variant encoding.
func (s *JSONSpec) WithVariant() *JSONSpec {
	if s == nil || s.AsVariant || s.Invalid || len(s.Paths) != 1 || s.Paths[0].Wildcard {
		return s
	}
	out := *s
	out.AsVariant = true
	out.Key = buildJSONSpecKey(&out)

	return &out
}

// resultKinds returns the bitmask of value kinds that s can produce.
func (s *JSONSpec) resultKinds() uint8 {
	if s == nil || s.Invalid {
		return 0
	}
	if len(s.Paths) > 1 || (len(s.Paths) == 1 && s.Paths[0].Wildcard) {
		return kindBit(vec.KindString)
	}
	if s.AsVariant {
		return allKinds | nullBit
	}

	return kindBit(vec.KindBool) | kindBit(vec.KindInt) | kindBit(vec.KindFloat) | kindBit(vec.KindString)
}

func buildJSONSpecKey(s *JSONSpec) string {
	var b []byte
	var flags byte
	if s.Invalid {
		flags |= 1
	}
	if s.AsVariant {
		flags |= 2
	}
	b = append(b, flags)
	b = binary.AppendUvarint(b, uint64(len(s.Paths)))
	for _, p := range s.Paths {
		b = binary.AppendUvarint(b, uint64(len(p.Steps)))
		for _, st := range p.Steps {
			switch {
			case st.All:
				b = append(b, 0)
			case st.IsKey:
				b = append(b, 1)
				b = binary.AppendUvarint(b, uint64(len(st.Key)))
				b = append(b, st.Key...)
			default:
				b = append(b, 2)
				b = binary.AppendVarint(b, int64(st.Index))
			}
		}
	}

	return string(b)
}

type jsonTargetKind uint8

const (
	targetSingle      jsonTargetKind = iota // single non-wildcard path (or 0-path root) -> native scalar/JSON/variant in single[slot]
	targetMultiSingle                       // non-wildcard sub-path of multi-path -> JSON bytes in single[slot]
	targetCollect                           // wildcard path (single or multi-path sub) -> JSON bytes appended to collectors[slot]
)

type jsonTarget struct {
	slot      int // single-value slot (targetSingle / targetMultiSingle) or collector index (targetCollect)
	kind      jsonTargetKind
	asVariant bool
	asJSON    bool // encode matched value as JSON text (for targetMultiSingle / targetCollect)
}

type jsonKeyEdge struct {
	key   string
	node  *jsonTrieNode
	small uint64 // little-endian bytes of key when 1 <= len(key) <= 8
}

var smallKeyMask = [9]uint64{
	0,
	0x00000000000000ff,
	0x000000000000ffff,
	0x0000000000ffffff,
	0x00000000ffffffff,
	0x000000ffffffffff,
	0x0000ffffffffffff,
	0x00ffffffffffffff,
	0xffffffffffffffff,
}

type jsonIndexEdge struct {
	index int
	node  *jsonTrieNode
}

type jsonTrieNode struct {
	targets           []jsonTarget
	keys              []jsonKeyEdge
	keyEdgeIdx        map[string]int
	keyLenMask        uint64          // bit min(len(key), 63) set for each key in keys
	keyFirstMask      [4]uint64       // bitmask over first byte for non-empty keys
	indices           []jsonIndexEdge // sorted ascending non-negative indices
	negIdx            []jsonIndexEdge // negative indices
	wild              *jsonTrieNode
	subtreeSlots      []int // non-wildcard capture slots reachable in this subtree
	hasWildDescendant bool
}

func (n *jsonTrieNode) hasChildren() bool {
	return len(n.keys) > 0 || len(n.indices) > 0 || len(n.negIdx) > 0 || n.wild != nil
}

func (n *jsonTrieNode) lookupKeyIndex(k []byte) (int, *jsonTrieNode) {
	klen := len(k)
	if klen < 63 {
		if n.keyLenMask&(uint64(1)<<klen) == 0 {
			return -1, nil
		}
	} else if n.keyLenMask&(uint64(1)<<63) == 0 {
		return -1, nil
	}
	if klen > 0 {
		b0 := k[0]
		if n.keyFirstMask[b0>>6]&(uint64(1)<<(b0&63)) == 0 {
			return -1, nil
		}
	}

	return n.lookupKeyMatch(k)
}

func (n *jsonTrieNode) lookupKeyMatch(k []byte) (int, *jsonTrieNode) {
	klen := len(k)
	if n.keyEdgeIdx != nil {
		if idx, ok := n.keyEdgeIdx[string(k)]; ok {
			return idx, n.keys[idx].node
		}

		return -1, nil
	}
	if klen > 0 {
		b0 := k[0]
		bLast := k[klen-1]
		for i := range n.keys {
			ek := n.keys[i].key
			if len(ek) == klen && ek[0] == b0 && ek[klen-1] == bLast && string(k) == ek {
				return i, n.keys[i].node
			}
		}

		return -1, nil
	}
	for i := range n.keys {
		if len(n.keys[i].key) == 0 {
			return i, n.keys[i].node
		}
	}

	return -1, nil
}

func (n *jsonTrieNode) lookupKey(k []byte) *jsonTrieNode {
	_, node := n.lookupKeyIndex(k)

	return node
}

type jsonOutMode uint8

const (
	outInvalid  jsonOutMode = iota
	outSingle               // reads singleSlots[slot]
	outWildcard             // joins collectors[slot] into JSON array
	outMulti                // joins multiSubs into JSON array
)

type jsonMultiSub struct {
	wild bool
	slot int // single slot if !wild, collector index if wild
}

type jsonOutPlan struct {
	mode      jsonOutMode
	slot      int
	asVariant bool
	subs      []jsonMultiSub
}

// jsonTrie is a compiled multi-path extraction plan shared across all outputs
// of a jsonGroup.
type jsonTrie struct {
	root            jsonTrieNode
	outputs         []jsonOutPlan
	numSingle       int
	numCollectors   int
	allDirectSingle bool
}

// compileJSONTrie compiles the specs of all outputs in a jsonGroup into a
// single shared prefix trie.
func compileJSONTrie(specs []*JSONSpec) *jsonTrie {
	t := &jsonTrie{
		outputs: make([]jsonOutPlan, len(specs)),
	}
	insert := func(steps []JSONPathStep) *jsonTrieNode {
		cur := &t.root
		for _, st := range steps {
			switch {
			case st.All:
				if cur.wild == nil {
					cur.wild = &jsonTrieNode{}
				}
				cur = cur.wild
			case st.IsKey:
				var next *jsonTrieNode
				for i := range cur.keys {
					if cur.keys[i].key == st.Key {
						next = cur.keys[i].node

						break
					}
				}
				if next == nil {
					next = &jsonTrieNode{}
					cur.keys = append(cur.keys, jsonKeyEdge{key: st.Key, node: next})
				}
				cur = next
			case st.Index >= 0:
				var next *jsonTrieNode
				for i := range cur.indices {
					if cur.indices[i].index == st.Index {
						next = cur.indices[i].node

						break
					}
				}
				if next == nil {
					next = &jsonTrieNode{}
					cur.indices = append(cur.indices, jsonIndexEdge{index: st.Index, node: next})
				}
				cur = next
			default:
				var next *jsonTrieNode
				for i := range cur.negIdx {
					if cur.negIdx[i].index == st.Index {
						next = cur.negIdx[i].node

						break
					}
				}
				if next == nil {
					next = &jsonTrieNode{}
					cur.negIdx = append(cur.negIdx, jsonIndexEdge{index: st.Index, node: next})
				}
				cur = next
			}
		}

		return cur
	}

	for i, spec := range specs {
		if spec == nil || spec.Invalid {
			t.outputs[i] = jsonOutPlan{mode: outInvalid}

			continue
		}
		switch {
		case len(spec.Paths) == 0:
			slot := t.numSingle
			t.numSingle++
			t.root.targets = append(t.root.targets, jsonTarget{
				slot:      slot,
				kind:      targetSingle,
				asVariant: spec.AsVariant,
			})
			t.outputs[i] = jsonOutPlan{mode: outSingle, slot: slot, asVariant: spec.AsVariant}
		case len(spec.Paths) == 1 && !spec.Paths[0].Wildcard:
			slot := t.numSingle
			t.numSingle++
			leaf := insert(spec.Paths[0].Steps)
			leaf.targets = append(leaf.targets, jsonTarget{
				slot:      slot,
				kind:      targetSingle,
				asVariant: spec.AsVariant,
			})
			t.outputs[i] = jsonOutPlan{mode: outSingle, slot: slot, asVariant: spec.AsVariant}
		case len(spec.Paths) == 1:
			col := t.numCollectors
			t.numCollectors++
			leaf := insert(spec.Paths[0].Steps)
			leaf.targets = append(leaf.targets, jsonTarget{
				slot:   col,
				kind:   targetCollect,
				asJSON: true,
			})
			t.outputs[i] = jsonOutPlan{mode: outWildcard, slot: col}
		default:
			subs := make([]jsonMultiSub, len(spec.Paths))
			for pi, p := range spec.Paths {
				leaf := insert(p.Steps)
				if p.Wildcard {
					col := t.numCollectors
					t.numCollectors++
					leaf.targets = append(leaf.targets, jsonTarget{
						slot:   col,
						kind:   targetCollect,
						asJSON: true,
					})
					subs[pi] = jsonMultiSub{wild: true, slot: col}
				} else {
					slot := t.numSingle
					t.numSingle++
					leaf.targets = append(leaf.targets, jsonTarget{
						slot:   slot,
						kind:   targetMultiSingle,
						asJSON: true,
					})
					subs[pi] = jsonMultiSub{wild: false, slot: slot}
				}
			}
			t.outputs[i] = jsonOutPlan{mode: outMulti, subs: subs}
		}
	}

	finalizeTrieNode(&t.root)
	direct := true
	for i, op := range t.outputs {
		if op.mode != outSingle || op.slot != i {
			direct = false

			break
		}
	}
	t.allDirectSingle = direct

	return t
}

func finalizeTrieNode(n *jsonTrieNode) {
	for i := range n.keys {
		e := &n.keys[i]
		kl := len(e.key)
		if kl < 63 {
			n.keyLenMask |= uint64(1) << kl
		} else {
			n.keyLenMask |= uint64(1) << 63
		}
		if kl > 0 {
			b0 := e.key[0]
			n.keyFirstMask[b0>>6] |= uint64(1) << (b0 & 63)
			if kl <= 8 {
				var buf [8]byte
				copy(buf[:], e.key)
				e.small = binary.LittleEndian.Uint64(buf[:])
			}
		}
		if len(n.keys) > 8 {
			if n.keyEdgeIdx == nil {
				n.keyEdgeIdx = make(map[string]int, len(n.keys))
			}
			n.keyEdgeIdx[e.key] = i
		}
	}
	if len(n.indices) > 1 {
		slices.SortFunc(n.indices, func(a, b jsonIndexEdge) int { return a.index - b.index })
	}
	seen := make(map[int]struct{})
	addSlot := func(slot int) {
		if _, ok := seen[slot]; !ok {
			seen[slot] = struct{}{}
			n.subtreeSlots = append(n.subtreeSlots, slot)
		}
	}
	for _, tgt := range n.targets {
		switch tgt.kind {
		case targetSingle, targetMultiSingle:
			addSlot(tgt.slot)
		case targetCollect:
			n.hasWildDescendant = true
		}
	}
	visitChild := func(ch *jsonTrieNode) {
		finalizeTrieNode(ch)
		if ch.hasWildDescendant {
			n.hasWildDescendant = true
		}
		for _, s := range ch.subtreeSlots {
			addSlot(s)
		}
	}
	for i := range n.keys {
		visitChild(n.keys[i].node)
	}
	for i := range n.indices {
		visitChild(n.indices[i].node)
	}
	for i := range n.negIdx {
		visitChild(n.negIdx[i].node)
	}
	if n.wild != nil {
		n.hasWildDescendant = true
		finalizeTrieNode(n.wild)
		// Clear only slots from non-wild children; wild child writes to collectors.
	}
}

type jsonCaptured struct {
	kind        vec.Kind // KindAny = absent, KindNull = explicit JSON null
	b           bool
	i           int64
	f           float64
	raw         []byte // direct slice into source buffer when !fromScratch
	scratchOff  int
	scratchLen  int
	fromScratch bool
}

func (c *jsonCaptured) value(buf []byte) Value {
	if c.kind == KindAny {
		return Value{}
	}
	v := Value{Kind: c.kind, Bool: c.b, Int: c.i, Float: c.f}
	if c.kind == vec.KindString || c.kind == vec.KindVariant {
		if c.fromScratch {
			v.Bytes = buf[c.scratchOff : c.scratchOff+c.scratchLen]
		} else {
			v.Bytes = c.raw
		}
	}

	return v
}

type byteSpan struct {
	start int
	end   int
}

type jsonObjField struct {
	keyStart int // offset in keyPool if keyPool, else in src
	keyEnd   int
	valStart int
	valEnd   int
	keyPool  bool
}

type variantObjField struct {
	key []byte
	val []byte
}

// jsonScratch holds reusable per-worker buffers for zero-allocation JSON and
// binary variant path scanning.
type jsonScratch struct {
	single     []jsonCaptured
	collectors [][]byteSpan
	valBuf     []byte
	outBuf     []byte
	keyBuf     []byte
	keyPool    []byte
	elemSpans  []byteSpan
	objFields  []jsonObjField
	varSpans   [][]byte
	varFields  []variantObjField
	results    []Value
}

const maxRetainedJSONScratch = 1 << 20

func (s *jsonScratch) resetForRow(trie *jsonTrie) {
	if cap(s.single) < trie.numSingle {
		s.single = make([]jsonCaptured, trie.numSingle)
	} else {
		s.single = s.single[:trie.numSingle]
		for i := range s.single {
			s.single[i].kind = KindAny
		}
	}
	if trie.numCollectors > 0 {
		if cap(s.collectors) < trie.numCollectors {
			old := s.collectors[:cap(s.collectors)]
			s.collectors = make([][]byteSpan, trie.numCollectors)
			copy(s.collectors, old)
		} else {
			s.collectors = s.collectors[:trie.numCollectors]
		}
		for i := range s.collectors {
			s.collectors[i] = s.collectors[i][:0]
		}
	}
	s.valBuf = s.valBuf[:0]
	s.outBuf = s.outBuf[:0]
	s.keyBuf = s.keyBuf[:0]
	s.keyPool = s.keyPool[:0]
	s.elemSpans = s.elemSpans[:0]
	s.objFields = s.objFields[:0]
	s.varSpans = s.varSpans[:0]
	s.varFields = s.varFields[:0]
}

func (s *jsonScratch) empty() {
	s.single = s.single[:0]
	for i := range s.collectors {
		s.collectors[i] = s.collectors[i][:0]
	}
	s.valBuf = s.valBuf[:0]
	s.outBuf = s.outBuf[:0]
	s.keyBuf = s.keyBuf[:0]
	s.keyPool = s.keyPool[:0]
	s.elemSpans = s.elemSpans[:0]
	s.objFields = s.objFields[:0]
	s.varSpans = s.varSpans[:0]
	s.varFields = s.varFields[:0]
	s.results = s.results[:0]
}

func (s *jsonScratch) release() {
	clear(s.single[:cap(s.single)])
	clear(s.varSpans[:cap(s.varSpans)])
	clear(s.varFields[:cap(s.varFields)])
	clear(s.results[:cap(s.results)])
	if cap(s.valBuf) > maxRetainedJSONScratch {
		s.valBuf = nil
	}
	if cap(s.outBuf) > maxRetainedJSONScratch {
		s.outBuf = nil
	}
	if cap(s.keyPool) > maxRetainedJSONScratch {
		s.keyPool = nil
	}
	if cap(s.keyBuf) > maxRetainedJSONScratch {
		s.keyBuf = nil
	}
}

func (s *jsonScratch) held() int {
	n := used(s.valBuf) + used(s.outBuf) + used(s.keyBuf) + used(s.keyPool) +
		int(unsafe.Sizeof(jsonCaptured{}))*used(s.single) +
		int(unsafe.Sizeof(byteSpan{}))*used(s.elemSpans) +
		int(unsafe.Sizeof(jsonObjField{}))*used(s.objFields) +
		int(unsafe.Sizeof([]byte(nil)))*used(s.varSpans) +
		int(unsafe.Sizeof(variantObjField{}))*used(s.varFields) +
		int(unsafe.Sizeof(Value{}))*used(s.results)
	for i := range s.collectors {
		n += int(unsafe.Sizeof(byteSpan{})) * used(s.collectors[i])
	}

	return n
}

func (s *jsonScratch) materializeOutputs(trie *jsonTrie) []Value {
	outs := trie.outputs
	if cap(s.results) < len(outs) {
		s.results = make([]Value, len(outs))
	} else {
		s.results = s.results[:len(outs)]
	}
	if trie.allDirectSingle {
		single := s.single
		valBuf := s.valBuf
		results := s.results
		for i := range outs {
			c := &single[i]
			if c.kind == KindAny {
				results[i] = Value{}
				continue
			}
			v := Value{Kind: c.kind, Bool: c.b, Int: c.i, Float: c.f}
			if c.kind == vec.KindString || c.kind == vec.KindVariant {
				if c.fromScratch {
					v.Bytes = valBuf[c.scratchOff : c.scratchOff+c.scratchLen]
				} else {
					v.Bytes = c.raw
				}
			}
			results[i] = v
		}

		return results
	}
	for i, op := range outs {
		switch op.mode {
		case outInvalid:
			s.results[i] = Value{}
		case outSingle:
			s.results[i] = s.single[op.slot].value(s.valBuf)
		case outWildcard:
			items := s.collectors[op.slot]
			if len(items) == 0 {
				s.results[i] = Value{}

				continue
			}
			start := len(s.outBuf)
			s.outBuf = append(s.outBuf, '[')
			for j, sp := range items {
				if j > 0 {
					s.outBuf = append(s.outBuf, ',')
				}
				s.outBuf = append(s.outBuf, s.valBuf[sp.start:sp.end]...)
			}
			s.outBuf = append(s.outBuf, ']')
			s.results[i] = Value{Kind: vec.KindString, Bytes: s.outBuf[start:]}
		case outMulti:
			start := len(s.outBuf)
			s.outBuf = append(s.outBuf, '[')
			for j, sub := range op.subs {
				if j > 0 {
					s.outBuf = append(s.outBuf, ',')
				}
				if sub.wild {
					items := s.collectors[sub.slot]
					if len(items) == 0 {
						s.outBuf = append(s.outBuf, "null"...)
					} else {
						s.outBuf = append(s.outBuf, '[')
						for k, sp := range items {
							if k > 0 {
								s.outBuf = append(s.outBuf, ',')
							}
							s.outBuf = append(s.outBuf, s.valBuf[sp.start:sp.end]...)
						}
						s.outBuf = append(s.outBuf, ']')
					}
				} else {
					c := &s.single[sub.slot]
					if c.kind != vec.KindString {
						s.outBuf = append(s.outBuf, "null"...)
					} else if c.fromScratch {
						s.outBuf = append(s.outBuf, s.valBuf[c.scratchOff:c.scratchOff+c.scratchLen]...)
					} else {
						s.outBuf = append(s.outBuf, c.raw...)
					}
				}
			}
			s.outBuf = append(s.outBuf, ']')
			s.results[i] = Value{Kind: vec.KindString, Bytes: s.outBuf[start:]}
		}
	}

	return s.results
}

// scanJSONPaths walks JSON text src once against trie, validating the full
// document and writing extracted outputs into scratch.results. Returns false
// when src is not valid JSON.
func (s *jsonScratch) scanJSONPaths(src []byte, trie *jsonTrie) ([]Value, bool) {
	s.resetForRow(trie)
	p := skipJSONSpace(src, 0)
	if p >= len(src) {
		return nil, false
	}
	next, ok := s.scanJSONValue(src, p, &trie.root, 0)
	if !ok {
		return nil, false
	}
	next = skipJSONSpace(src, next)
	if next != len(src) {
		return nil, false
	}

	return s.materializeOutputs(trie), true
}

func skipJSONSpace(src []byte, p int) int {
	if p < len(src) && src[p] > ' ' {
		return p
	}

	return skipJSONBlanks(src, p)
}

func skipJSONBlanks(src []byte, p int) int {
	for p < len(src) {
		c := src[p]
		if c != ' ' && c != '\n' && c != '\r' && c != '\t' {
			break
		}
		p++
	}

	return p
}

// skipJSONString validates and skips a JSON string starting at the opening '"'
// at p, returning the offset immediately after the closing '"'.
func skipJSONString(src []byte, p int) (int, bool) {
	p++ // consume '"'
	for p+8 <= len(src) {
		w := binary.LittleEndian.Uint64(src[p:])
		q := w ^ (jsonLowBits * '"')
		e := w ^ (jsonLowBits * '\\')
		m := (((w - jsonLowBits*0x20) &^ w) | ((q - jsonLowBits) &^ q) | ((e - jsonLowBits) &^ e)) & jsonHighBits
		if m != 0 {
			shift := uint(bits.TrailingZeros64(m) &^ 7)
			byteOff := int(shift >> 3)
			c := byte(w >> shift)
			if c == '"' {
				return p + byteOff + 1, true
			}
			if c == '\\' {
				return skipJSONEscapedString(src, p+byteOff)
			}

			return 0, false
		}
		p += 8
	}
	for p < len(src) {
		c := src[p]
		if c == '"' {
			return p + 1, true
		}
		if c == '\\' {
			return skipJSONEscapedString(src, p)
		}
		if c < 0x20 {
			return 0, false
		}
		p++
	}

	return 0, false
}

func skipJSONEscapedString(src []byte, p int) (int, bool) {
	for p < len(src) {
		c := src[p]
		if c == '"' {
			return p + 1, true
		}
		if c == '\\' {
			if p+1 >= len(src) {
				return 0, false
			}
			switch src[p+1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				p += 2
			case 'u':
				if p+6 > len(src) || !isHex4(src[p+2:p+6]) {
					return 0, false
				}
				p += 6
			default:
				return 0, false
			}

			continue
		}
		if c < 0x20 {
			return 0, false
		}
		p++
	}

	return 0, false
}

// scanJSONStringBounds scans a JSON string starting at the opening '"' at p,
// returning the inner byte bounds [start:end], next position after closing '"',
// whether backslash escapes were seen, whether any non-ASCII byte (>= 0x80) was
// seen inside an unescaped string, and syntax validity.
func scanJSONStringBounds(src []byte, p int) (start, end, next int, escaped, nonASCII, ok bool) {
	p++ // consume '"'
	start = p
	var asciiOr uint64
	for p+8 <= len(src) {
		w := binary.LittleEndian.Uint64(src[p:])
		q := w ^ (jsonLowBits * '"')
		e := w ^ (jsonLowBits * '\\')
		m := (((w - jsonLowBits*0x20) &^ w) | ((q - jsonLowBits) &^ q) | ((e - jsonLowBits) &^ e)) & jsonHighBits
		if m != 0 {
			shift := uint(bits.TrailingZeros64(m) &^ 7)
			byteOff := int(shift >> 3)
			c := byte(w >> shift)
			if c == '"' {
				prefixMask := (uint64(1) << shift) - 1

				return start, p + byteOff, p + byteOff + 1, false, ((asciiOr | (w & prefixMask)) & jsonHighBits) != 0, true
			}
			if c == '\\' {
				return scanJSONEscapedString(src, start, p+byteOff)
			}

			return 0, 0, 0, false, false, false
		}
		asciiOr |= w
		p += 8
	}
	var tailOr byte
	for p < len(src) {
		c := src[p]
		if c == '"' {
			return start, p, p + 1, false, (asciiOr&jsonHighBits) != 0 || tailOr >= 0x80, true
		}
		if c == '\\' {
			return scanJSONEscapedString(src, start, p)
		}
		if c < 0x20 {
			return 0, 0, 0, false, false, false
		}
		tailOr |= c
		p++
	}

	return 0, 0, 0, false, false, false
}

func scanJSONEscapedString(src []byte, start, p int) (int, int, int, bool, bool, bool) {
	for p < len(src) {
		c := src[p]
		if c == '"' {
			return start, p, p + 1, true, false, true
		}
		if c == '\\' {
			if p+1 >= len(src) {
				return 0, 0, 0, false, false, false
			}
			switch src[p+1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				p += 2
			case 'u':
				if p+6 > len(src) || !isHex4(src[p+2:p+6]) {
					return 0, 0, 0, false, false, false
				}
				p += 6
			default:
				return 0, 0, 0, false, false, false
			}

			continue
		}
		if c < 0x20 {
			return 0, 0, 0, false, false, false
		}
		p++
	}

	return 0, 0, 0, false, false, false
}

func isHex4(b []byte) bool {
	for i := 0; i < 4; i++ {
		c := b[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}

	return true
}

func decodeHex4(b []byte) rune {
	var r rune
	for i := 0; i < 4; i++ {
		c := b[i]
		switch {
		case c >= '0' && c <= '9':
			c -= '0'
		case c >= 'a' && c <= 'f':
			c -= 'a' - 10
		default:
			c -= 'A' - 10
		}
		r = r<<4 | rune(c)
	}

	return r
}

// unescapeJSON appends the decoded bytes of a validated JSON string body (with
// escapes and/or invalid UTF-8 replaced by U+FFFD, matching encoding/json).
func unescapeJSON(dst, s []byte) []byte {
	for i := 0; i < len(s); {
		c := s[i]
		if c == '\\' {
			switch e := s[i+1]; e {
			case '"', '\\', '/':
				dst = append(dst, e)
				i += 2
			case 'b':
				dst = append(dst, '\b')
				i += 2
			case 'f':
				dst = append(dst, '\f')
				i += 2
			case 'n':
				dst = append(dst, '\n')
				i += 2
			case 'r':
				dst = append(dst, '\r')
				i += 2
			case 't':
				dst = append(dst, '\t')
				i += 2
			case 'u':
				r := decodeHex4(s[i+2 : i+6])
				i += 6
				if utf16.IsSurrogate(r) {
					if i+6 <= len(s) && s[i] == '\\' && s[i+1] == 'u' {
						lo := decodeHex4(s[i+2 : i+6])
						if full := utf16.DecodeRune(r, lo); full != utf8.RuneError {
							r = full
							i += 6
						}
					}
					if utf16.IsSurrogate(r) {
						r = utf8.RuneError
					}
				}
				dst = utf8.AppendRune(dst, r)
			}

			continue
		}
		if c < utf8.RuneSelf {
			start := i
			i++
			for i < len(s) && s[i] != '\\' && s[i] < utf8.RuneSelf {
				i++
			}
			dst = append(dst, s[start:i]...)

			continue
		}
		r, sz := utf8.DecodeRune(s[i:])
		if r == utf8.RuneError && sz == 1 {
			dst = utf8.AppendRune(dst, utf8.RuneError)
			i++
		} else {
			dst = append(dst, s[i:i+sz]...)
			i += sz
		}
	}

	return dst
}

func skipJSONNumber(src []byte, p int) (end int, isFloat, ok bool) {
	n := len(src)
	if p < n && src[p] == '-' {
		p++
	}
	if p >= n {
		return 0, false, false
	}
	if src[p] == '0' {
		p++
		if p < n && src[p] >= '0' && src[p] <= '9' {
			return 0, false, false
		}
	} else if src[p] >= '1' && src[p] <= '9' {
		p++
		for p < n && src[p] >= '0' && src[p] <= '9' {
			p++
		}
	} else {
		return 0, false, false
	}
	if p < n && src[p] == '.' {
		isFloat = true
		p++
		if p >= n || src[p] < '0' || src[p] > '9' {
			return 0, false, false
		}
		p++
		for p < n && src[p] >= '0' && src[p] <= '9' {
			p++
		}
	}
	if p < n && (src[p] == 'e' || src[p] == 'E') {
		isFloat = true
		p++
		if p < n && (src[p] == '+' || src[p] == '-') {
			p++
		}
		if p >= n || src[p] < '0' || src[p] > '9' {
			return 0, false, false
		}
		p++
		for p < n && src[p] >= '0' && src[p] <= '9' {
			p++
		}
	}

	return p, isFloat, true
}

func parseJSONNumber(raw []byte, isFloat bool) (vec.Kind, int64, float64) {
	if !isFloat {
		p := 0
		neg := false
		if raw[0] == '-' {
			neg = true
			p = 1
		}
		digits := len(raw) - p
		if digits <= 18 {
			var u uint64
			for ; p < len(raw); p++ {
				u = u*10 + uint64(raw[p]-'0')
			}
			if neg {
				return vec.KindInt, -int64(u), 0
			}

			return vec.KindInt, int64(u), 0
		}
		tok := unsafe.String(unsafe.SliceData(raw), len(raw))
		if v, err := strconv.ParseInt(tok, 10, 64); err == nil {
			return vec.KindInt, v, 0
		}
		f, _ := strconv.ParseFloat(tok, 64)

		return vec.KindFloat, 0, f
	}
	tok := unsafe.String(unsafe.SliceData(raw), len(raw))
	f, _ := strconv.ParseFloat(tok, 64)

	return vec.KindFloat, 0, f
}

// skipJSONValue validates and skips one JSON value starting at p.
func skipJSONValue(src []byte, p, depth int) (int, bool) {
	n := len(src)
	if p >= n || depth > maxJSONDepth {
		return 0, false
	}
	switch src[p] {
	case '"':
		return skipJSONString(src, p)
	case '{':
		p++
		if p < n && src[p] <= ' ' {
			p = skipJSONBlanks(src, p)
		}
		if p < n && src[p] == '}' {
			return p + 1, true
		}
		if depth >= maxJSONDepth {
			return 0, false
		}
		for {
			if p >= n || src[p] != '"' {
				return 0, false
			}
			var ok bool
			if p, ok = skipJSONString(src, p); !ok {
				return 0, false
			}
			if p >= n {
				return 0, false
			}
			if src[p] != ':' {
				p = skipJSONBlanks(src, p)
				if p >= n || src[p] != ':' {
					return 0, false
				}
			}
			p++
			if p < n && src[p] <= ' ' {
				p = skipJSONBlanks(src, p)
			}
			if p >= n {
				return 0, false
			}
			switch src[p] {
			case '"':
				p, ok = skipJSONString(src, p)
			case '{', '[':
				p, ok = skipJSONValue(src, p, depth+1)
			case 't':
				ok = p+4 <= n && string(src[p:p+4]) == "true"
				p += 4
			case 'f':
				ok = p+5 <= n && string(src[p:p+5]) == "false"
				p += 5
			case 'n':
				ok = p+4 <= n && string(src[p:p+4]) == "null"
				p += 4
			default:
				p, _, ok = skipJSONNumber(src, p)
			}
			if !ok {
				return 0, false
			}
			if p >= n {
				return 0, false
			}
			c := src[p]
			if c <= ' ' {
				p = skipJSONBlanks(src, p)
				if p >= n {
					return 0, false
				}
				c = src[p]
			}
			if c == ',' {
				p++
				if p < n && src[p] == '"' {
					continue
				}
				p = skipJSONSpace(src, p)

				continue
			}
			if c == '}' {
				return p + 1, true
			}

			return 0, false
		}
	case '[':
		p++
		if p < n && src[p] <= ' ' {
			p = skipJSONBlanks(src, p)
		}
		if p < n && src[p] == ']' {
			return p + 1, true
		}
		if depth >= maxJSONDepth {
			return 0, false
		}
		for {
			if p >= n {
				return 0, false
			}
			var ok bool
			switch src[p] {
			case '"':
				p, ok = skipJSONString(src, p)
			case '{', '[':
				p, ok = skipJSONValue(src, p, depth+1)
			case 't':
				ok = p+4 <= n && string(src[p:p+4]) == "true"
				p += 4
			case 'f':
				ok = p+5 <= n && string(src[p:p+5]) == "false"
				p += 5
			case 'n':
				ok = p+4 <= n && string(src[p:p+4]) == "null"
				p += 4
			default:
				p, _, ok = skipJSONNumber(src, p)
			}
			if !ok {
				return 0, false
			}
			if p >= n {
				return 0, false
			}
			c := src[p]
			if c <= ' ' {
				p = skipJSONBlanks(src, p)
				if p >= n {
					return 0, false
				}
				c = src[p]
			}
			if c == ',' {
				p++
				if p < n && src[p] <= ' ' {
					p = skipJSONBlanks(src, p)
				}

				continue
			}
			if c == ']' {
				return p + 1, true
			}

			return 0, false
		}
	case 't':
		if p+4 <= n && string(src[p:p+4]) == "true" {
			return p + 4, true
		}

		return 0, false
	case 'f':
		if p+5 <= n && string(src[p:p+5]) == "false" {
			return p + 5, true
		}

		return 0, false
	case 'n':
		if p+4 <= n && string(src[p:p+4]) == "null" {
			return p + 4, true
		}

		return 0, false
	default:
		next, _, ok := skipJSONNumber(src, p)

		return next, ok
	}
}

// scanJSONValue scans a JSON value at src[p:] against trie node n.
func (s *jsonScratch) scanJSONValue(src []byte, p int, n *jsonTrieNode, depth int) (int, bool) {
	if p >= len(src) || depth > maxJSONDepth {
		return 0, false
	}
	if !n.hasChildren() {
		return s.captureJSONLeaf(src, p, n.targets, depth)
	}
	valStart := p
	c := src[p]
	var next int
	var ok bool
	switch {
	case c == '{' && (len(n.keys) > 0 || n.wild != nil):
		next, ok = s.scanJSONObject(src, p, n, depth)
	case c == '[' && (len(n.indices) > 0 || len(n.negIdx) > 0 || n.wild != nil):
		next, ok = s.scanJSONArray(src, p, n, depth)
	default:
		if len(n.targets) > 0 {
			return s.captureJSONLeaf(src, p, n.targets, depth)
		}

		return skipJSONValue(src, p, depth)
	}
	if !ok {
		return 0, false
	}
	if len(n.targets) > 0 {
		s.captureJSONValidatedSpan(src[valStart:next], n.targets)
	}

	return next, true
}

func (s *jsonScratch) clearSubtreeSlots(n *jsonTrieNode) {
	for _, slot := range n.subtreeSlots {
		s.single[slot].kind = KindAny
	}
}

func (s *jsonScratch) scanJSONObject(src []byte, p int, n *jsonTrieNode, depth int) (int, bool) {
	slen := len(src)
	p++
	if p < slen && src[p] <= ' ' {
		p = skipJSONBlanks(src, p)
	}
	if p < slen && src[p] == '}' {
		return p + 1, true
	}
	if n.wild != nil || n.hasWildDescendant {
		return s.scanJSONObjectCollected(src, p, n, depth)
	}
	if depth >= maxJSONDepth {
		return 0, false
	}
	var seenMask uint64
	keyLenMask := n.keyLenMask
	keyFirstMask := n.keyFirstMask
	keys := n.keys
	hasMap := n.keyEdgeIdx != nil
	for {
		if p >= slen || src[p] != '"' {
			return 0, false
		}
		ks, ke, nextP, esc, nonASCII, ok := scanJSONStringBounds(src, p)
		if !ok {
			return 0, false
		}
		p = nextP
		if p >= slen {
			return 0, false
		}
		if src[p] != ':' {
			p = skipJSONBlanks(src, p)
			if p >= slen || src[p] != ':' {
				return 0, false
			}
		}
		p++
		if p < slen && src[p] <= ' ' {
			p = skipJSONBlanks(src, p)
		}
		key := src[ks:ke]
		rawKey := true
		if esc || (nonASCII && !utf8.Valid(key)) {
			s.keyBuf = unescapeJSON(s.keyBuf[:0], key)
			key = s.keyBuf
			rawKey = false
		}
		var edgeIdx int
		var child *jsonTrieNode
		klen := len(key)
		lenBit := klen
		if lenBit > 63 {
			lenBit = 63
		}
		if keyLenMask&(uint64(1)<<lenBit) != 0 &&
			(klen == 0 || keyFirstMask[key[0]>>6]&(uint64(1)<<(key[0]&63)) != 0) {
			if !hasMap && rawKey && klen > 0 && klen <= 8 && ks+8 <= slen {
				kw := binary.LittleEndian.Uint64(src[ks:]) & smallKeyMask[klen]
				for i := range keys {
					if len(keys[i].key) == klen && keys[i].small == kw {
						edgeIdx, child = i, keys[i].node

						break
					}
				}
			} else {
				edgeIdx, child = n.lookupKeyMatch(key)
			}
		}
		if child != nil {
			if edgeIdx < 64 {
				bit := uint64(1) << edgeIdx
				if seenMask&bit != 0 {
					s.clearSubtreeSlots(child)
				}
				seenMask |= bit
			} else {
				s.clearSubtreeSlots(child)
			}
			p, ok = s.scanJSONValue(src, p, child, depth+1)
		} else {
			if p >= slen {
				return 0, false
			}
			switch src[p] {
			case '"':
				p, ok = skipJSONString(src, p)
			case '{', '[':
				p, ok = skipJSONValue(src, p, depth+1)
			case 't':
				ok = p+4 <= slen && string(src[p:p+4]) == "true"
				p += 4
			case 'f':
				ok = p+5 <= slen && string(src[p:p+5]) == "false"
				p += 5
			case 'n':
				ok = p+4 <= slen && string(src[p:p+4]) == "null"
				p += 4
			default:
				p, _, ok = skipJSONNumber(src, p)
			}
		}
		if !ok {
			return 0, false
		}
		if p >= slen {
			return 0, false
		}
		c := src[p]
		if c <= ' ' {
			p = skipJSONBlanks(src, p)
			if p >= slen {
				return 0, false
			}
			c = src[p]
		}
		if c == ',' {
			p++
			if p < slen && src[p] == '"' {
				continue
			}
			p = skipJSONSpace(src, p)

			continue
		}
		if c == '}' {
			return p + 1, true
		}

		return 0, false
	}
}

// scanJSONObjectCollected scans an object whose trie node has a wildcard child
// or a descendant wildcard, sorting/deduplicating keys (last wins) before
// recursing into matched children.
func (s *jsonScratch) scanJSONObjectCollected(src []byte, p int, n *jsonTrieNode, depth int) (int, bool) {
	base := len(s.objFields)
	keyBase := len(s.keyPool)
	defer func() {
		s.objFields = s.objFields[:base]
		s.keyPool = s.keyPool[:keyBase]
	}()
	for {
		if p >= len(src) || src[p] != '"' {
			return 0, false
		}
		ks, ke, nextP, esc, nonASCII, ok := scanJSONStringBounds(src, p)
		if !ok {
			return 0, false
		}
		p = skipJSONSpace(src, nextP)
		if p >= len(src) || src[p] != ':' {
			return 0, false
		}
		p = skipJSONSpace(src, p+1)
		valStart := p
		if p, ok = skipJSONValue(src, p, depth+1); !ok {
			return 0, false
		}
		valEnd := p
		f := jsonObjField{valStart: valStart, valEnd: valEnd}
		if esc || (nonASCII && !utf8.Valid(src[ks:ke])) {
			off := len(s.keyPool)
			s.keyPool = unescapeJSON(s.keyPool, src[ks:ke])
			f.keyStart, f.keyEnd, f.keyPool = off, len(s.keyPool), true
		} else {
			f.keyStart, f.keyEnd = ks, ke
		}
		s.objFields = append(s.objFields, f)
		p = skipJSONSpace(src, p)
		if p >= len(src) {
			return 0, false
		}
		switch src[p] {
		case ',':
			p = skipJSONSpace(src, p+1)
		case '}':
			p++
			fields := s.dedupSortedJSONFields(src, base)
			for i := range fields {
				k := s.fieldKey(src, fields[i])
				if child := n.lookupKey(k); child != nil {
					if _, ok := s.scanJSONValue(src, int(fields[i].valStart), child, depth+1); !ok {
						return 0, false
					}
				}
				if n.wild != nil {
					if _, ok := s.scanJSONValue(src, int(fields[i].valStart), n.wild, depth+1); !ok {
						return 0, false
					}
				}
			}

			return p, true
		default:
			return 0, false
		}
	}
}

func (s *jsonScratch) fieldKey(src []byte, f jsonObjField) []byte {
	if f.keyPool {
		return s.keyPool[f.keyStart:f.keyEnd]
	}

	return src[f.keyStart:f.keyEnd]
}

// dedupSortedJSONFields stable-sorts s.objFields[base:] by key and keeps the
// last entry for duplicate keys.
func (s *jsonScratch) dedupSortedJSONFields(src []byte, base int) []jsonObjField {
	fields := s.objFields[base:]
	if len(fields) <= 1 {
		return fields
	}
	if len(fields) <= 16 {
		for i := 1; i < len(fields); i++ {
			cur := fields[i]
			ck := s.fieldKey(src, cur)
			j := i - 1
			for j >= 0 && bytes.Compare(s.fieldKey(src, fields[j]), ck) > 0 {
				fields[j+1] = fields[j]
				j--
			}
			fields[j+1] = cur
		}
	} else {
		slices.SortStableFunc(fields, func(a, b jsonObjField) int {
			return bytes.Compare(s.fieldKey(src, a), s.fieldKey(src, b))
		})
	}
	w := 0
	for i := 0; i < len(fields); i++ {
		if i+1 < len(fields) && bytes.Equal(s.fieldKey(src, fields[i]), s.fieldKey(src, fields[i+1])) {
			continue
		}
		fields[w] = fields[i]
		w++
	}
	s.objFields = s.objFields[:base+w]

	return s.objFields[base : base+w]
}

func (s *jsonScratch) scanJSONArray(src []byte, p int, n *jsonTrieNode, depth int) (int, bool) {
	p = skipJSONSpace(src, p+1)
	if p < len(src) && src[p] == ']' {
		return p + 1, true
	}
	if len(n.negIdx) > 0 {
		return s.scanJSONArrayBuffered(src, p, n, depth)
	}
	idxPos := 0
	for elem := 0; ; elem++ {
		var matchedIdx *jsonTrieNode
		if idxPos < len(n.indices) && n.indices[idxPos].index == elem {
			matchedIdx = n.indices[idxPos].node
			idxPos++
		}
		var ok bool
		switch {
		case matchedIdx != nil && n.wild != nil:
			valStart := p
			if p, ok = s.scanJSONValue(src, valStart, matchedIdx, depth+1); !ok {
				return 0, false
			}
			if _, ok = s.scanJSONValue(src, valStart, n.wild, depth+1); !ok {
				return 0, false
			}
		case matchedIdx != nil:
			if p, ok = s.scanJSONValue(src, p, matchedIdx, depth+1); !ok {
				return 0, false
			}
		case n.wild != nil:
			if p, ok = s.scanJSONValue(src, p, n.wild, depth+1); !ok {
				return 0, false
			}
		default:
			if p, ok = skipJSONValue(src, p, depth+1); !ok {
				return 0, false
			}
		}
		p = skipJSONSpace(src, p)
		if p >= len(src) {
			return 0, false
		}
		switch src[p] {
		case ',':
			p = skipJSONSpace(src, p+1)
		case ']':
			return p + 1, true
		default:
			return 0, false
		}
	}
}

func (s *jsonScratch) scanJSONArrayBuffered(src []byte, p int, n *jsonTrieNode, depth int) (int, bool) {
	base := len(s.elemSpans)
	defer func() { s.elemSpans = s.elemSpans[:base] }()
	for {
		valStart := p
		var ok bool
		if p, ok = skipJSONValue(src, p, depth+1); !ok {
			return 0, false
		}
		s.elemSpans = append(s.elemSpans, byteSpan{start: valStart, end: p})
		p = skipJSONSpace(src, p)
		if p >= len(src) {
			return 0, false
		}
		switch src[p] {
		case ',':
			p = skipJSONSpace(src, p+1)
		case ']':
			p++
			spans := s.elemSpans[base:]
			arrLen := len(spans)
			for _, e := range n.indices {
				if e.index >= 0 && e.index < arrLen {
					if _, ok := s.scanJSONValue(src, int(spans[e.index].start), e.node, depth+1); !ok {
						return 0, false
					}
				}
			}
			for _, e := range n.negIdx {
				idx := arrLen + e.index
				if idx >= 0 && idx < arrLen {
					if _, ok := s.scanJSONValue(src, int(spans[idx].start), e.node, depth+1); !ok {
						return 0, false
					}
				}
			}
			if n.wild != nil {
				for i := range spans {
					if _, ok := s.scanJSONValue(src, int(spans[i].start), n.wild, depth+1); !ok {
						return 0, false
					}
				}
			}

			return p, true
		default:
			return 0, false
		}
	}
}

func (s *jsonScratch) captureJSONLeaf(src []byte, p int, targets []jsonTarget, depth int) (int, bool) {
	if p >= len(src) || depth > maxJSONDepth {
		return 0, false
	}
	switch src[p] {
	case '"':
		ks, ke, next, esc, nonASCII, ok := scanJSONStringBounds(src, p)
		if !ok {
			return 0, false
		}
		raw := src[ks:ke]
		needUnescape := esc || (nonASCII && !utf8.Valid(raw))
		var decodedOff, decodedLen int
		var decodedReady bool
		var jsonOff, jsonLen int
		var jsonReady bool
		for _, tgt := range targets {
			if tgt.asJSON {
				if !jsonReady {
					off := len(s.valBuf)
					if !needUnescape {
						s.valBuf = append(s.valBuf, src[p:next]...)
					} else {
						s.keyBuf = unescapeJSON(s.keyBuf[:0], raw)
						s.valBuf = variant.AppendJSONString(s.valBuf, s.keyBuf)
					}
					jsonOff, jsonLen, jsonReady = off, len(s.valBuf)-off, true
				}
				s.recordJSONTarget(tgt, jsonOff, jsonLen)

				continue
			}
			if !needUnescape {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindString, raw: raw}
			} else {
				if !decodedReady {
					off := len(s.valBuf)
					s.valBuf = unescapeJSON(s.valBuf, raw)
					decodedOff, decodedLen, decodedReady = off, len(s.valBuf)-off, true
				}
				s.single[tgt.slot] = jsonCaptured{
					kind:        vec.KindString,
					scratchOff:  decodedOff,
					scratchLen:  decodedLen,
					fromScratch: true,
				}
			}
		}

		return next, true
	case 't':
		if p+4 > len(src) || string(src[p:p+4]) != "true" {
			return 0, false
		}
		for _, tgt := range targets {
			if tgt.asJSON {
				off := len(s.valBuf)
				s.valBuf = append(s.valBuf, "true"...)
				s.recordJSONTarget(tgt, off, 4)
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindBool, b: true}
			}
		}

		return p + 4, true
	case 'f':
		if p+5 > len(src) || string(src[p:p+5]) != "false" {
			return 0, false
		}
		for _, tgt := range targets {
			if tgt.asJSON {
				off := len(s.valBuf)
				s.valBuf = append(s.valBuf, "false"...)
				s.recordJSONTarget(tgt, off, 5)
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindBool, b: false}
			}
		}

		return p + 5, true
	case 'n':
		if p+4 > len(src) || string(src[p:p+4]) != "null" {
			return 0, false
		}
		for _, tgt := range targets {
			if tgt.asJSON {
				off := len(s.valBuf)
				s.valBuf = append(s.valBuf, "null"...)
				s.recordJSONTarget(tgt, off, 4)
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindNull}
			}
		}

		return p + 4, true
	case '{', '[':
		next, ok := skipJSONValue(src, p, depth)
		if !ok {
			return 0, false
		}
		s.captureJSONValidatedSpan(src[p:next], targets)

		return next, true
	default:
		next, isFloat, ok := skipJSONNumber(src, p)
		if !ok {
			return 0, false
		}
		raw := src[p:next]
		var numParsed bool
		var nk vec.Kind
		var ni int64
		var nf float64
		for _, tgt := range targets {
			if tgt.asJSON {
				off := len(s.valBuf)
				s.valBuf = append(s.valBuf, raw...)
				s.recordJSONTarget(tgt, off, len(raw))
			} else {
				if !numParsed {
					nk, ni, nf = parseJSONNumber(raw, isFloat)
					numParsed = true
				}
				s.single[tgt.slot] = jsonCaptured{kind: nk, i: ni, f: nf}
			}
		}

		return next, true
	}
}

func (s *jsonScratch) recordJSONTarget(tgt jsonTarget, off, n int) {
	switch tgt.kind {
	case targetCollect:
		s.collectors[tgt.slot] = append(s.collectors[tgt.slot], byteSpan{start: off, end: off + n})
	case targetMultiSingle:
		s.single[tgt.slot] = jsonCaptured{kind: vec.KindString, scratchOff: off, scratchLen: n, fromScratch: true}
	}
}

func (s *jsonScratch) captureJSONValidatedSpan(raw []byte, targets []jsonTarget) {
	var jsonOff, jsonLen int
	var jsonReady bool
	var varOff, varLen int
	var varReady bool
	for _, tgt := range targets {
		if tgt.asVariant {
			if !varReady {
				off := len(s.valBuf)
				s.valBuf = s.appendCanonicalVariantFromJSON(s.valBuf, raw)
				varOff, varLen, varReady = off, len(s.valBuf)-off, true
			}
			s.single[tgt.slot] = jsonCaptured{
				kind:        vec.KindVariant,
				scratchOff:  varOff,
				scratchLen:  varLen,
				fromScratch: true,
			}

			continue
		}
		if !jsonReady {
			off := len(s.valBuf)
			s.valBuf = s.appendCanonicalJSON(s.valBuf, raw)
			jsonOff, jsonLen, jsonReady = off, len(s.valBuf)-off, true
		}
		if tgt.kind == targetCollect {
			s.collectors[tgt.slot] = append(s.collectors[tgt.slot], byteSpan{start: jsonOff, end: jsonOff + jsonLen})
		} else {
			s.single[tgt.slot] = jsonCaptured{
				kind:        vec.KindString,
				scratchOff:  jsonOff,
				scratchLen:  jsonLen,
				fromScratch: true,
			}
		}
	}
}

// appendCanonicalJSON appends compact canonical JSON (sorted, deduplicated
// object keys, no HTML escaping) for an already-validated JSON value raw.
func (s *jsonScratch) appendCanonicalJSON(dst, raw []byte) []byte {
	dst, _ = s.appendCanonicalJSONAt(dst, raw, 0)

	return dst
}

func (s *jsonScratch) appendCanonicalJSONAt(dst, src []byte, p int) ([]byte, int) {
	p = skipJSONSpace(src, p)
	switch src[p] {
	case '"':
		ks, ke, next, esc, nonASCII, _ := scanJSONStringBounds(src, p)
		raw := src[ks:ke]
		if !esc && (!nonASCII || utf8.Valid(raw)) {
			return append(dst, src[p:next]...), next
		}
		s.keyBuf = unescapeJSON(s.keyBuf[:0], raw)

		return variant.AppendJSONString(dst, s.keyBuf), next
	case '{':
		p = skipJSONSpace(src, p+1)
		if src[p] == '}' {
			return append(dst, "{}"...), p + 1
		}
		base := len(s.objFields)
		keyBase := len(s.keyPool)
		defer func() {
			s.objFields = s.objFields[:base]
			s.keyPool = s.keyPool[:keyBase]
		}()
		for {
			ks, ke, nextP, esc, nonASCII, _ := scanJSONStringBounds(src, p)
			p = skipJSONSpace(src, nextP)
			p = skipJSONSpace(src, p+1) // skip ':'
			valStart := p
			p, _ = skipJSONValue(src, p, 0)
			f := jsonObjField{valStart: valStart, valEnd: p}
			if esc || (nonASCII && !utf8.Valid(src[ks:ke])) {
				off := len(s.keyPool)
				s.keyPool = unescapeJSON(s.keyPool, src[ks:ke])
				f.keyStart, f.keyEnd, f.keyPool = off, len(s.keyPool), true
			} else {
				f.keyStart, f.keyEnd = ks, ke
			}
			s.objFields = append(s.objFields, f)
			p = skipJSONSpace(src, p)
			if src[p] == ',' {
				p = skipJSONSpace(src, p+1)

				continue
			}
			p++ // skip '}'
			fields := s.dedupSortedJSONFields(src, base)
			dst = append(dst, '{')
			for i := range fields {
				if i > 0 {
					dst = append(dst, ',')
				}
				dst = variant.AppendJSONString(dst, s.fieldKey(src, fields[i]))
				dst = append(dst, ':')
				dst, _ = s.appendCanonicalJSONAt(dst, src, int(fields[i].valStart))
			}

			return append(dst, '}'), p
		}
	case '[':
		p = skipJSONSpace(src, p+1)
		if src[p] == ']' {
			return append(dst, "[]"...), p + 1
		}
		dst = append(dst, '[')
		for i := 0; ; i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst, p = s.appendCanonicalJSONAt(dst, src, p)
			p = skipJSONSpace(src, p)
			if src[p] == ',' {
				p = skipJSONSpace(src, p+1)

				continue
			}

			return append(dst, ']'), p + 1
		}
	case 't':
		return append(dst, "true"...), p + 4
	case 'f':
		return append(dst, "false"...), p + 5
	case 'n':
		return append(dst, "null"...), p + 4
	default:
		next, _, _ := skipJSONNumber(src, p)

		return append(dst, src[p:next]...), next
	}
}

// appendCanonicalVariantFromJSON encodes an already-validated JSON value into
// canonical binary variant bytes (with sorted, deduplicated object keys).
func (s *jsonScratch) appendCanonicalVariantFromJSON(dst, raw []byte) []byte {
	dst, _ = s.appendCanonicalVariantFromJSONAt(dst, raw, 0)

	return dst
}

func (s *jsonScratch) appendCanonicalVariantFromJSONAt(dst, src []byte, p int) ([]byte, int) {
	p = skipJSONSpace(src, p)
	switch src[p] {
	case '"':
		ks, ke, next, esc, nonASCII, _ := scanJSONStringBounds(src, p)
		raw := src[ks:ke]
		if !esc && (!nonASCII || utf8.Valid(raw)) {
			return variant.AppendString(dst, raw), next
		}
		s.keyBuf = unescapeJSON(s.keyBuf[:0], raw)

		return variant.AppendString(dst, s.keyBuf), next
	case '{':
		p = skipJSONSpace(src, p+1)
		dst, mark := variant.BeginObject(dst)
		if src[p] == '}' {
			return variant.End(dst, mark), p + 1
		}
		base := len(s.objFields)
		keyBase := len(s.keyPool)
		defer func() {
			s.objFields = s.objFields[:base]
			s.keyPool = s.keyPool[:keyBase]
		}()
		for {
			ks, ke, nextP, esc, nonASCII, _ := scanJSONStringBounds(src, p)
			p = skipJSONSpace(src, nextP)
			p = skipJSONSpace(src, p+1)
			valStart := p
			p, _ = skipJSONValue(src, p, 0)
			f := jsonObjField{valStart: valStart, valEnd: p}
			if esc || (nonASCII && !utf8.Valid(src[ks:ke])) {
				off := len(s.keyPool)
				s.keyPool = unescapeJSON(s.keyPool, src[ks:ke])
				f.keyStart, f.keyEnd, f.keyPool = off, len(s.keyPool), true
			} else {
				f.keyStart, f.keyEnd = ks, ke
			}
			s.objFields = append(s.objFields, f)
			p = skipJSONSpace(src, p)
			if src[p] == ',' {
				p = skipJSONSpace(src, p+1)

				continue
			}
			p++
			fields := s.dedupSortedJSONFields(src, base)
			for i := range fields {
				dst = variant.AppendKey(dst, s.fieldKey(src, fields[i]))
				dst, _ = s.appendCanonicalVariantFromJSONAt(dst, src, int(fields[i].valStart))
			}

			return variant.End(dst, mark), p
		}
	case '[':
		p = skipJSONSpace(src, p+1)
		dst, mark := variant.BeginArray(dst)
		if src[p] == ']' {
			return variant.End(dst, mark), p + 1
		}
		for {
			dst, p = s.appendCanonicalVariantFromJSONAt(dst, src, p)
			p = skipJSONSpace(src, p)
			if src[p] == ',' {
				p = skipJSONSpace(src, p+1)

				continue
			}

			return variant.End(dst, mark), p + 1
		}
	case 't':
		return variant.AppendBool(dst, true), p + 4
	case 'f':
		return variant.AppendBool(dst, false), p + 5
	case 'n':
		return variant.AppendNull(dst), p + 4
	default:
		next, isFloat, _ := skipJSONNumber(src, p)
		k, i, f := parseJSONNumber(src[p:next], isFloat)
		if k == vec.KindInt {
			return variant.AppendInt(dst, i), next
		}

		return variant.AppendFloat(dst, f), next
	}
}

// skipVariantValue advances past one binary variant value in O(1) for
// containers (array/object store their byte length inline).
func skipVariantValue(b []byte) ([]byte, bool) {
	if len(b) == 0 {
		return nil, false
	}
	tag, rest := b[0], b[1:]
	switch tag {
	case 0x00, 0x01, 0x02:
		return rest, true
	case 0x03:
		_, n := binary.Uvarint(rest)
		if n <= 0 {
			return nil, false
		}

		return rest[n:], true
	case 0x04:
		if len(rest) < 8 {
			return nil, false
		}

		return rest[8:], true
	case 0x05, 0x08:
		u, n := binary.Uvarint(rest)
		if n <= 0 || u > uint64(len(rest)-n) {
			return nil, false
		}

		return rest[n+int(u):], true
	case 0x06, 0x07:
		if len(rest) < 4 {
			return nil, false
		}
		size := int(binary.LittleEndian.Uint32(rest))
		if size > len(rest)-4 {
			return nil, false
		}

		return rest[4+size:], true
	}

	return nil, false
}

// scanVariantPaths walks binary variant bytes against trie in one pass,
// skipping unselected containers in O(1) by stored byte length.
func (s *jsonScratch) scanVariantPaths(b []byte, trie *jsonTrie) ([]Value, bool) {
	if len(b) == 0 {
		return nil, false
	}
	if b[0] == 0x05 {
		u, n := binary.Uvarint(b[1:])
		if n <= 0 || u > uint64(len(b)-1-n) {
			return nil, false
		}

		return s.scanJSONPaths(b[1+n:1+n+int(u)], trie)
	}
	if b[0] != 0x06 && b[0] != 0x07 {
		return nil, false
	}
	s.resetForRow(trie)
	if !s.scanVariantNode(b, &trie.root, 0) {
		return nil, false
	}

	return s.materializeOutputs(trie), true
}

func (s *jsonScratch) scanVariantNode(val []byte, n *jsonTrieNode, depth int) bool {
	if len(val) == 0 || depth > maxJSONDepth {
		return false
	}
	if len(n.targets) > 0 {
		if !s.captureVariantValue(val, n.targets) {
			return false
		}
	}
	if !n.hasChildren() {
		return true
	}
	switch val[0] {
	case 0x07:
		if len(n.keys) == 0 && n.wild == nil {
			return true
		}
		if len(val) < 5 {
			return false
		}
		size := int(binary.LittleEndian.Uint32(val[1:5]))
		if size > len(val)-5 {
			return false
		}
		body := val[5 : 5+size]
		if n.wild != nil || n.hasWildDescendant {
			return s.scanVariantObjectCollected(body, n, depth)
		}
		var seenMask uint64
		for len(body) > 0 {
			u, kn := binary.Uvarint(body)
			if kn <= 0 || u > uint64(len(body)-kn) {
				return false
			}
			key := body[kn : kn+int(u)]
			vStart := body[kn+int(u):]
			next, ok := skipVariantValue(vStart)
			if !ok {
				return false
			}
			vSlice := vStart[:len(vStart)-len(next)]
			if edgeIdx, child := n.lookupKeyIndex(key); child != nil {
				if edgeIdx < 64 {
					bit := uint64(1) << edgeIdx
					if seenMask&bit != 0 {
						s.clearSubtreeSlots(child)
					}
					seenMask |= bit
				} else {
					s.clearSubtreeSlots(child)
				}
				if !s.scanVariantNode(vSlice, child, depth+1) {
					return false
				}
			}
			body = next
		}

		return true
	case 0x06:
		if len(n.indices) == 0 && len(n.negIdx) == 0 && n.wild == nil {
			return true
		}
		if len(val) < 5 {
			return false
		}
		size := int(binary.LittleEndian.Uint32(val[1:5]))
		if size > len(val)-5 {
			return false
		}
		body := val[5 : 5+size]
		if len(n.negIdx) > 0 {
			return s.scanVariantArrayBuffered(body, n, depth)
		}
		maxPos := -1
		if len(n.indices) > 0 {
			maxPos = n.indices[len(n.indices)-1].index
		}
		idxPos := 0
		for elem := 0; len(body) > 0; elem++ {
			next, ok := skipVariantValue(body)
			if !ok {
				return false
			}
			elemSlice := body[:len(body)-len(next)]
			if idxPos < len(n.indices) && n.indices[idxPos].index == elem {
				if !s.scanVariantNode(elemSlice, n.indices[idxPos].node, depth+1) {
					return false
				}
				idxPos++
			}
			if n.wild != nil {
				if !s.scanVariantNode(elemSlice, n.wild, depth+1) {
					return false
				}
			}
			body = next
			if n.wild == nil && elem >= maxPos {
				break
			}
		}

		return true
	}

	return true
}

func (s *jsonScratch) scanVariantObjectCollected(body []byte, n *jsonTrieNode, depth int) bool {
	base := len(s.varFields)
	defer func() { s.varFields = s.varFields[:base] }()
	for len(body) > 0 {
		u, kn := binary.Uvarint(body)
		if kn <= 0 || u > uint64(len(body)-kn) {
			return false
		}
		key := body[kn : kn+int(u)]
		vStart := body[kn+int(u):]
		next, ok := skipVariantValue(vStart)
		if !ok {
			return false
		}
		s.varFields = append(s.varFields, variantObjField{key: key, val: vStart[:len(vStart)-len(next)]})
		body = next
	}
	fields := s.dedupSortedVariantFields(base)
	for i := range fields {
		if child := n.lookupKey(fields[i].key); child != nil {
			if !s.scanVariantNode(fields[i].val, child, depth+1) {
				return false
			}
		}
		if n.wild != nil {
			if !s.scanVariantNode(fields[i].val, n.wild, depth+1) {
				return false
			}
		}
	}

	return true
}

func (s *jsonScratch) dedupSortedVariantFields(base int) []variantObjField {
	fields := s.varFields[base:]
	if len(fields) <= 1 {
		return fields
	}
	if len(fields) <= 16 {
		for i := 1; i < len(fields); i++ {
			cur := fields[i]
			j := i - 1
			for j >= 0 && bytes.Compare(fields[j].key, cur.key) > 0 {
				fields[j+1] = fields[j]
				j--
			}
			fields[j+1] = cur
		}
	} else {
		slices.SortStableFunc(fields, func(a, b variantObjField) int {
			return bytes.Compare(a.key, b.key)
		})
	}
	w := 0
	for i := 0; i < len(fields); i++ {
		if i+1 < len(fields) && bytes.Equal(fields[i].key, fields[i+1].key) {
			continue
		}
		fields[w] = fields[i]
		w++
	}
	s.varFields = s.varFields[:base+w]

	return s.varFields[base : base+w]
}

func (s *jsonScratch) scanVariantArrayBuffered(body []byte, n *jsonTrieNode, depth int) bool {
	base := len(s.varSpans)
	defer func() { s.varSpans = s.varSpans[:base] }()
	for len(body) > 0 {
		next, ok := skipVariantValue(body)
		if !ok {
			return false
		}
		s.varSpans = append(s.varSpans, body[:len(body)-len(next)])
		body = next
	}
	spans := s.varSpans[base:]
	arrLen := len(spans)
	for _, e := range n.indices {
		if e.index >= 0 && e.index < arrLen {
			if !s.scanVariantNode(spans[e.index], e.node, depth+1) {
				return false
			}
		}
	}
	for _, e := range n.negIdx {
		idx := arrLen + e.index
		if idx >= 0 && idx < arrLen {
			if !s.scanVariantNode(spans[idx], e.node, depth+1) {
				return false
			}
		}
	}
	if n.wild != nil {
		for i := range spans {
			if !s.scanVariantNode(spans[i], n.wild, depth+1) {
				return false
			}
		}
	}

	return true
}

func (s *jsonScratch) captureVariantValue(val []byte, targets []jsonTarget) bool {
	tag := val[0]
	var jsonOff, jsonLen int
	var jsonReady bool
	var varOff, varLen int
	var varReady bool

	ensureJSON := func() bool {
		if jsonReady {
			return true
		}
		off := len(s.valBuf)
		var ok bool
		s.valBuf, ok = s.appendCanonicalJSONFromVariant(s.valBuf, val, 0)
		if !ok {
			return false
		}
		jsonOff, jsonLen, jsonReady = off, len(s.valBuf)-off, true

		return true
	}

	switch tag {
	case 0x00:
		for _, tgt := range targets {
			if tgt.asJSON {
				if !ensureJSON() {
					return false
				}
				s.recordJSONTarget(tgt, jsonOff, jsonLen)
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindNull}
			}
		}

		return true
	case 0x01, 0x02:
		b := tag == 0x02
		for _, tgt := range targets {
			if tgt.asJSON {
				if !ensureJSON() {
					return false
				}
				s.recordJSONTarget(tgt, jsonOff, jsonLen)
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindBool, b: b}
			}
		}

		return true
	case 0x03:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 {
			return false
		}
		v := int64(u>>1) ^ -int64(u&1)
		for _, tgt := range targets {
			if tgt.asJSON {
				if !ensureJSON() {
					return false
				}
				s.recordJSONTarget(tgt, jsonOff, jsonLen)
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindInt, i: v}
			}
		}

		return true
	case 0x04:
		if len(val) < 9 {
			return false
		}
		f := math.Float64frombits(binary.LittleEndian.Uint64(val[1:9]))
		for _, tgt := range targets {
			if tgt.asJSON {
				if !ensureJSON() {
					return false
				}
				s.recordJSONTarget(tgt, jsonOff, jsonLen)
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindFloat, f: f}
			}
		}

		return true
	case 0x05:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 || u > uint64(len(val)-1-n) {
			return false
		}
		raw := val[1+n : 1+n+int(u)]
		for _, tgt := range targets {
			if tgt.asJSON {
				if !ensureJSON() {
					return false
				}
				s.recordJSONTarget(tgt, jsonOff, jsonLen)
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindString, raw: raw}
			}
		}

		return true
	case 0x08:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 || u > uint64(len(val)-1-n) {
			return false
		}
		raw := val[1+n : 1+n+int(u)]
		ns := unsafe.String(unsafe.SliceData(raw), len(raw))
		i64, err := strconv.ParseInt(ns, 10, 64)
		isInt := err == nil
		var f float64
		if !isInt {
			f, _ = strconv.ParseFloat(ns, 64)
		}
		for _, tgt := range targets {
			if tgt.asJSON {
				if !ensureJSON() {
					return false
				}
				s.recordJSONTarget(tgt, jsonOff, jsonLen)
			} else if isInt {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindInt, i: i64}
			} else {
				s.single[tgt.slot] = jsonCaptured{kind: vec.KindFloat, f: f}
			}
		}

		return true
	case 0x06, 0x07:
		for _, tgt := range targets {
			if tgt.asVariant {
				if !varReady {
					off := len(s.valBuf)
					var ok bool
					s.valBuf, ok = s.appendCanonicalVariantFromVariant(s.valBuf, val, 0)
					if !ok {
						return false
					}
					varOff, varLen, varReady = off, len(s.valBuf)-off, true
				}
				s.single[tgt.slot] = jsonCaptured{
					kind:        vec.KindVariant,
					scratchOff:  varOff,
					scratchLen:  varLen,
					fromScratch: true,
				}
			} else {
				if !ensureJSON() {
					return false
				}
				if tgt.kind == targetCollect {
					s.collectors[tgt.slot] = append(s.collectors[tgt.slot], byteSpan{start: jsonOff, end: jsonOff + jsonLen})
				} else {
					s.single[tgt.slot] = jsonCaptured{
						kind:        vec.KindString,
						scratchOff:  jsonOff,
						scratchLen:  jsonLen,
						fromScratch: true,
					}
				}
			}
		}

		return true
	}

	return false
}

func (s *jsonScratch) appendCanonicalJSONFromVariant(dst, val []byte, depth int) ([]byte, bool) {
	if len(val) == 0 || depth > maxJSONDepth {
		return dst, false
	}
	switch val[0] {
	case 0x00:
		return append(dst, "null"...), true
	case 0x01:
		return append(dst, "false"...), true
	case 0x02:
		return append(dst, "true"...), true
	case 0x03:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 {
			return dst, false
		}

		return strconv.AppendInt(dst, int64(u>>1)^-int64(u&1), 10), true
	case 0x04:
		if len(val) < 9 {
			return dst, false
		}

		return variant.AppendJSONFloat(dst, math.Float64frombits(binary.LittleEndian.Uint64(val[1:9]))), true
	case 0x05:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 || u > uint64(len(val)-1-n) {
			return dst, false
		}

		return variant.AppendJSONString(dst, val[1+n:1+n+int(u)]), true
	case 0x08:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 || u > uint64(len(val)-1-n) {
			return dst, false
		}

		return append(dst, val[1+n:1+n+int(u)]...), true
	case 0x06:
		if len(val) < 5 {
			return dst, false
		}
		size := int(binary.LittleEndian.Uint32(val[1:5]))
		if size > len(val)-5 {
			return dst, false
		}
		body := val[5 : 5+size]
		dst = append(dst, '[')
		for i := 0; len(body) > 0; i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			next, ok := skipVariantValue(body)
			if !ok {
				return dst, false
			}
			if dst, ok = s.appendCanonicalJSONFromVariant(dst, body[:len(body)-len(next)], depth+1); !ok {
				return dst, false
			}
			body = next
		}

		return append(dst, ']'), true
	case 0x07:
		if len(val) < 5 {
			return dst, false
		}
		size := int(binary.LittleEndian.Uint32(val[1:5]))
		if size > len(val)-5 {
			return dst, false
		}
		body := val[5 : 5+size]
		base := len(s.varFields)
		defer func() { s.varFields = s.varFields[:base] }()
		for len(body) > 0 {
			u, kn := binary.Uvarint(body)
			if kn <= 0 || u > uint64(len(body)-kn) {
				return dst, false
			}
			key := body[kn : kn+int(u)]
			vStart := body[kn+int(u):]
			next, ok := skipVariantValue(vStart)
			if !ok {
				return dst, false
			}
			s.varFields = append(s.varFields, variantObjField{key: key, val: vStart[:len(vStart)-len(next)]})
			body = next
		}
		fields := s.dedupSortedVariantFields(base)
		dst = append(dst, '{')
		for i := range fields {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = variant.AppendJSONString(dst, fields[i].key)
			dst = append(dst, ':')
			var ok bool
			if dst, ok = s.appendCanonicalJSONFromVariant(dst, fields[i].val, depth+1); !ok {
				return dst, false
			}
		}

		return append(dst, '}'), true
	}

	return dst, false
}

func (s *jsonScratch) appendCanonicalVariantFromVariant(dst, val []byte, depth int) ([]byte, bool) {
	if len(val) == 0 || depth > maxJSONDepth {
		return dst, false
	}
	switch val[0] {
	case 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x08:
		next, ok := skipVariantValue(val)
		if !ok {
			return dst, false
		}

		return append(dst, val[:len(val)-len(next)]...), true
	case 0x06:
		if len(val) < 5 {
			return dst, false
		}
		size := int(binary.LittleEndian.Uint32(val[1:5]))
		if size > len(val)-5 {
			return dst, false
		}
		body := val[5 : 5+size]
		dst, mark := variant.BeginArray(dst)
		for len(body) > 0 {
			next, ok := skipVariantValue(body)
			if !ok {
				return dst, false
			}
			if dst, ok = s.appendCanonicalVariantFromVariant(dst, body[:len(body)-len(next)], depth+1); !ok {
				return dst, false
			}
			body = next
		}

		return variant.End(dst, mark), true
	case 0x07:
		if len(val) < 5 {
			return dst, false
		}
		size := int(binary.LittleEndian.Uint32(val[1:5]))
		if size > len(val)-5 {
			return dst, false
		}
		body := val[5 : 5+size]
		base := len(s.varFields)
		defer func() { s.varFields = s.varFields[:base] }()
		for len(body) > 0 {
			u, kn := binary.Uvarint(body)
			if kn <= 0 || u > uint64(len(body)-kn) {
				return dst, false
			}
			key := body[kn : kn+int(u)]
			vStart := body[kn+int(u):]
			next, ok := skipVariantValue(vStart)
			if !ok {
				return dst, false
			}
			s.varFields = append(s.varFields, variantObjField{key: key, val: vStart[:len(vStart)-len(next)]})
			body = next
		}
		fields := s.dedupSortedVariantFields(base)
		dst, mark := variant.BeginObject(dst)
		for i := range fields {
			dst = variant.AppendKey(dst, fields[i].key)
			var ok bool
			if dst, ok = s.appendCanonicalVariantFromVariant(dst, fields[i].val, depth+1); !ok {
				return dst, false
			}
		}

		return variant.End(dst, mark), true
	}

	return dst, false
}

// scanVariantRestPath extracts targetPath (+ optional tail steps) from a
// shredded _rest variant object whose keys are flattened dotted ancestor paths
// (e.g., "commit.operation", "commit.a", or "commit").
func (s *jsonScratch) scanVariantRestPath(rest []byte, targetPath string, tail []JSONPathStep, asVariant bool) (Value, bool) {
	s.valBuf = s.valBuf[:0]
	if len(rest) < 5 || rest[0] != 0x07 {
		return Value{}, false
	}
	size := int(binary.LittleEndian.Uint32(rest[1:5]))
	if size > len(rest)-5 {
		return Value{}, false
	}
	body := rest[5 : 5+size]
	var matched []byte
	var remPath string
	hasChildren := false
	for len(body) > 0 {
		u, kn := binary.Uvarint(body)
		if kn <= 0 || u > uint64(len(body)-kn) {
			return Value{}, false
		}
		key := body[kn : kn+int(u)]
		vStart := body[kn+int(u):]
		next, ok := skipVariantValue(vStart)
		if !ok {
			return Value{}, false
		}
		vSlice := vStart[:len(vStart)-len(next)]
		if len(key) == len(targetPath) && string(key) == targetPath {
			matched, remPath = vSlice, ""
		} else if len(targetPath) > len(key) && targetPath[len(key)] == '.' && string(key) == targetPath[:len(key)] {
			matched, remPath = vSlice, targetPath[len(key)+1:]
		} else if len(key) > len(targetPath) && key[len(targetPath)] == '.' && string(key[:len(targetPath)]) == targetPath {
			hasChildren = true
		}
		body = next
	}
	var cur []byte
	if hasChildren {
		var ok bool
		cur, ok = s.buildRestSubobject(rest[5:5+size], targetPath, matched, remPath)
		if !ok {
			return Value{}, false
		}
	} else {
		if matched == nil {
			return Value{}, false
		}
		// Walk any remaining dotted key segments inside matched.
		cur = matched
		for remPath != "" {
			var seg string
			if dot := strings.IndexByte(remPath, '.'); dot >= 0 {
				seg, remPath = remPath[:dot], remPath[dot+1:]
			} else {
				seg, remPath = remPath, ""
			}
			var ok bool
			cur, ok = variantObjectLookup(cur, seg)
			if !ok {
				return Value{}, false
			}
		}
	}
	// Walk optional tail steps (e.g. array indices).
	for _, st := range tail {
		var ok bool
		switch {
		case st.IsKey:
			cur, ok = variantObjectLookup(cur, st.Key)
		case !st.All:
			cur, ok = s.variantArrayLookup(cur, st.Index)
		default:
			return Value{}, false
		}
		if !ok {
			return Value{}, false
		}
	}

	return s.decodeVariantScalarOrJSON(cur, asVariant)
}

// buildRestSubobject reconstructs a variant object at targetPath from flattened
// targetPath.* entries (and any matched object at targetPath) in a _rest body.
func (s *jsonScratch) buildRestSubobject(body []byte, targetPath string, matched []byte, remPath string) ([]byte, bool) {
	type node struct {
		raw      []byte
		children map[string]*node
	}
	root := &node{children: map[string]*node{}}
	insert := func(rel string, raw []byte) {
		cur := root
		for {
			dot := strings.IndexByte(rel, '.')
			if dot < 0 {
				cur.children[rel] = &node{raw: raw}

				return
			}
			head := rel[:dot]
			rel = rel[dot+1:]
			next := cur.children[head]
			if next == nil || next.children == nil {
				next = &node{children: map[string]*node{}}
				cur.children[head] = next
			}
			cur = next
		}
	}
	if matched != nil && remPath == "" && len(matched) >= 5 && matched[0] == 0x07 {
		msize := int(binary.LittleEndian.Uint32(matched[1:5]))
		if msize <= len(matched)-5 {
			mb := matched[5 : 5+msize]
			for len(mb) > 0 {
				u, kn := binary.Uvarint(mb)
				if kn <= 0 || u > uint64(len(mb)-kn) {
					break
				}
				mk := string(mb[kn : kn+int(u)])
				vs := mb[kn+int(u):]
				next, ok := skipVariantValue(vs)
				if !ok {
					break
				}
				root.children[mk] = &node{raw: vs[:len(vs)-len(next)]}
				mb = next
			}
		}
	}
	for len(body) > 0 {
		u, kn := binary.Uvarint(body)
		if kn <= 0 || u > uint64(len(body)-kn) {
			return nil, false
		}
		key := body[kn : kn+int(u)]
		vStart := body[kn+int(u):]
		next, ok := skipVariantValue(vStart)
		if !ok {
			return nil, false
		}
		if len(key) > len(targetPath) && key[len(targetPath)] == '.' && string(key[:len(targetPath)]) == targetPath {
			insert(string(key[len(targetPath)+1:]), vStart[:len(vStart)-len(next)])
		}
		body = next
	}
	if len(root.children) == 0 {
		return nil, false
	}
	var encode func(dst []byte, n *node) []byte
	encode = func(dst []byte, n *node) []byte {
		if n.children == nil {
			return append(dst, n.raw...)
		}
		keys := make([]string, 0, len(n.children))
		for k := range n.children {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		var mark int
		dst, mark = variant.BeginObject(dst)
		for _, k := range keys {
			dst = variant.AppendKey(dst, []byte(k))
			dst = encode(dst, n.children[k])
		}

		return variant.End(dst, mark)
	}
	s.outBuf = encode(s.outBuf[:0], root)

	return s.outBuf, true
}

func variantObjectLookup(val []byte, want string) ([]byte, bool) {
	if len(val) < 5 || val[0] != 0x07 {
		return nil, false
	}
	size := int(binary.LittleEndian.Uint32(val[1:5]))
	if size > len(val)-5 {
		return nil, false
	}
	body := val[5 : 5+size]
	var found []byte
	for len(body) > 0 {
		u, kn := binary.Uvarint(body)
		if kn <= 0 || u > uint64(len(body)-kn) {
			return nil, false
		}
		key := body[kn : kn+int(u)]
		vStart := body[kn+int(u):]
		next, ok := skipVariantValue(vStart)
		if !ok {
			return nil, false
		}
		if len(key) == len(want) && string(key) == want {
			found = vStart[:len(vStart)-len(next)]
		}
		body = next
	}

	return found, found != nil
}

func (s *jsonScratch) variantArrayLookup(val []byte, index int) ([]byte, bool) {
	if len(val) < 5 || val[0] != 0x06 {
		return nil, false
	}
	size := int(binary.LittleEndian.Uint32(val[1:5]))
	if size > len(val)-5 {
		return nil, false
	}
	body := val[5 : 5+size]
	if index >= 0 {
		for elem := 0; len(body) > 0; elem++ {
			next, ok := skipVariantValue(body)
			if !ok {
				return nil, false
			}
			if elem == index {
				return body[:len(body)-len(next)], true
			}
			body = next
		}

		return nil, false
	}
	base := len(s.varSpans)
	defer func() { s.varSpans = s.varSpans[:base] }()
	for len(body) > 0 {
		next, ok := skipVariantValue(body)
		if !ok {
			return nil, false
		}
		s.varSpans = append(s.varSpans, body[:len(body)-len(next)])
		body = next
	}
	spans := s.varSpans[base:]
	i := len(spans) + index
	if i < 0 || i >= len(spans) {
		return nil, false
	}

	return spans[i], true
}

func (s *jsonScratch) decodeVariantScalarOrJSON(val []byte, asVariant bool) (Value, bool) {
	if len(val) == 0 {
		return Value{}, false
	}
	switch val[0] {
	case 0x00:
		return Value{Kind: vec.KindNull}, true
	case 0x01:
		return Value{Kind: vec.KindBool, Bool: false}, true
	case 0x02:
		return Value{Kind: vec.KindBool, Bool: true}, true
	case 0x03:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 {
			return Value{}, false
		}

		return Value{Kind: vec.KindInt, Int: int64(u>>1) ^ -int64(u&1)}, true
	case 0x04:
		if len(val) < 9 {
			return Value{}, false
		}

		return Value{Kind: vec.KindFloat, Float: math.Float64frombits(binary.LittleEndian.Uint64(val[1:9]))}, true
	case 0x05:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 || u > uint64(len(val)-1-n) {
			return Value{}, false
		}

		return Value{Kind: vec.KindString, Bytes: val[1+n : 1+n+int(u)]}, true
	case 0x08:
		u, n := binary.Uvarint(val[1:])
		if n <= 0 || u > uint64(len(val)-1-n) {
			return Value{}, false
		}
		raw := val[1+n : 1+n+int(u)]
		ns := unsafe.String(unsafe.SliceData(raw), len(raw))
		if i64, err := strconv.ParseInt(ns, 10, 64); err == nil {
			return Value{Kind: vec.KindInt, Int: i64}, true
		}
		f, _ := strconv.ParseFloat(ns, 64)

		return Value{Kind: vec.KindFloat, Float: f}, true
	case 0x06, 0x07:
		off := len(s.valBuf)
		var ok bool
		if asVariant {
			s.valBuf, ok = s.appendCanonicalVariantFromVariant(s.valBuf, val, 0)
			if !ok {
				return Value{}, false
			}

			return Value{Kind: vec.KindVariant, Bytes: s.valBuf[off:]}, true
		}
		s.valBuf, ok = s.appendCanonicalJSONFromVariant(s.valBuf, val, 0)
		if !ok {
			return Value{}, false
		}

		return Value{Kind: vec.KindString, Bytes: s.valBuf[off:]}, true
	}

	return Value{}, false
}

type dynJSONCacheEntry struct {
	spec *JSONSpec
	trie *jsonTrie
}

// JSONEvaluator evaluates single-spec or dynamic-path json_extract calls with
// reusable scratch buffers (used by irfunc, RowExpr, postEval, and evalConst).
type JSONEvaluator struct {
	scratch  jsonScratch
	spec     *JSONSpec
	trie     *jsonTrie
	dynCache map[string]dynJSONCacheEntry
	dynKey   []byte
}

// EvalSpec evaluates a compiled JSONSpec against arg, appending any generated
// bytes into buf.
func (ev *JSONEvaluator) EvalSpec(spec *JSONSpec, arg Value, buf []byte) (Value, []byte) {
	miss := func() Value {
		if spec != nil && spec.AsVariant {
			return Value{}
		}

		return Value{Kind: vec.KindNull}
	}
	if spec == nil || spec.Invalid || arg.IsNull() {
		return miss(), buf
	}
	if ev.spec != spec || ev.trie == nil {
		ev.spec = spec
		ev.trie = compileJSONTrie([]*JSONSpec{spec})
	}
	var vals []Value
	var ok bool
	switch arg.Kind {
	case vec.KindString:
		vals, ok = ev.scratch.scanJSONPaths(arg.Bytes, ev.trie)
	case vec.KindVariant:
		vals, ok = ev.scratch.scanVariantPaths(arg.Bytes, ev.trie)
	default:
		return miss(), buf
	}
	if !ok || len(vals) == 0 {
		return miss(), buf
	}
	v := vals[0]
	if v.Kind == KindAny {
		return miss(), buf
	}
	if v.Kind == vec.KindString || v.Kind == vec.KindVariant {
		start := len(buf)
		buf = append(buf, v.Bytes...)
		v.Bytes = buf[start:]
	}

	return v, buf
}

// EvalDynamic evaluates json_extract for dynamic path strings parsed at
// runtime without allocating Go maps, caching up to 16 recent path tuples.
func (ev *JSONEvaluator) EvalDynamic(arg Value, paths []string, buf []byte) (Value, []byte) {
	if arg.IsNull() {
		return Value{Kind: vec.KindNull}, buf
	}
	ev.dynKey = ev.dynKey[:0]
	for _, p := range paths {
		ev.dynKey = binary.AppendUvarint(ev.dynKey, uint64(len(p)))
		ev.dynKey = append(ev.dynKey, p...)
	}
	entry, ok := ev.dynCache[string(ev.dynKey)]
	if !ok {
		if ev.dynCache == nil {
			ev.dynCache = make(map[string]dynJSONCacheEntry, 4)
		} else if len(ev.dynCache) >= 16 {
			clear(ev.dynCache)
		}
		spec := CompileJSONSpec(paths, false)
		var trie *jsonTrie
		if !spec.Invalid {
			trie = compileJSONTrie([]*JSONSpec{spec})
		}
		entry = dynJSONCacheEntry{spec: spec, trie: trie}
		ev.dynCache[string(ev.dynKey)] = entry
	}
	if entry.spec.Invalid {
		return Value{Kind: vec.KindNull}, buf
	}
	ev.spec, ev.trie = entry.spec, entry.trie

	return ev.EvalSpec(entry.spec, arg, buf)
}

// evalJSONExtractValue evaluates a single OpJSONExtract node for one scalar value.
func evalJSONExtractValue(spec *JSONSpec, arg Value, buf []byte) (Value, []byte) {
	var ev JSONEvaluator

	return ev.EvalSpec(spec, arg, buf)
}
