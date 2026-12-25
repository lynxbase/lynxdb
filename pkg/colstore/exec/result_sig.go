package exec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const resultSigVersion byte = 1

// maxCanonicalInBytes caps the serialized size of an OpIn set included in a
// query signature to keep signature construction bounded.
const maxCanonicalInBytes = 64 << 10

// resultReusePlan describes whether a compiled query is eligible for partial
// aggregate reuse, its canonical query signature, and the top-level inclusive
// [_time] bounds stripped from scan.Filter.
type resultReuseSig struct {
	sigLo uint64
	sigHi uint64
	minT  int64
	maxT  int64
}

// isCacheableAgg reports whether q.agg uses only algebraically associative,
// order-independent, compactly mergeable aggregate states.
func isCacheableAgg(q *query) bool {
	if q == nil || q.agg == nil || q.agg.chartDrop || q.least != nil || q.ordered != nil || q.dedup != nil || q.stream != nil {
		return false
	}
	if q.snap != nil && q.snap.HasKeyFilter() {
		return false
	}
	ap := q.agg
	if ap.distinct > 0 || ap.picks {
		return false
	}
	for _, w := range ap.words {
		switch w.op {
		case wordRows, wordCount, wordCountInt, wordCountFloat,
			wordSumInt, wordSumIntHi, wordMinInt, wordMaxInt,
			wordSumFloat, wordMinFloat, wordMaxFloat,
			wordVarN, wordVarMean, wordVarM2,
			wordState, wordZeros:
		default:
			return false
		}
	}
	for _, st := range ap.states {
		switch st.op {
		case stateMinBytes, stateMaxBytes, stateHLL, stateSketchPos, stateSketchNeg:
		default:
			return false
		}
	}
	return true
}

// splitTimeBounds extracts top-level pure _time comparison conjuncts from
// filter into an inclusive [minT, maxT] range and returns all remaining
// conjuncts. For any immutable block with lo >= minT && hi <= maxT, every
// stripped time conjunct is tautologically true on every row of the block.
func splitTimeBounds(filter *Expr) (minT, maxT int64, residual []*Expr) {
	minT, maxT = math.MinInt64, math.MaxInt64
	if filter == nil {
		return minT, maxT, nil
	}
	for _, c := range conjuncts(filter, nil) {
		switch c.Op {
		case OpEq, OpLt, OpLe, OpGt, OpGe:
			col, lit, op, ok := columnLiteral(c)
			if ok && lit.Kind == vec.KindInt && col.Path == part.TimePath &&
				(col.Kind == vec.KindInt || col.Kind == KindAny) {
				lo, hi := timeBound(op, lit.Int)
				minT, maxT = max(minT, lo), min(maxT, hi)
				continue
			}
		}
		residual = append(residual, c)
	}
	return minT, maxT, residual
}

// buildResultSig computes the canonical 128-bit query signature for partial
// aggregate reuse. Two queries produce the same signature only when they
// evaluate identical residual row filters, hidden-field exclusions, group key
// encodings, and partial aggregate state layouts under the same access scope.
func buildResultSig(q *query, scan *Scan, scope [32]byte) (resultReuseSig, bool) {
	if !isCacheableAgg(q) || scan == nil {
		return resultReuseSig{}, false
	}
	minT, maxT, residual := splitTimeBounds(scan.Filter)
	if minT > maxT {
		// Unsatisfiable time range: every block is skipped by time anyway.
		return resultReuseSig{}, false
	}

	var buf [512]byte
	dst := buf[:0]
	dst = append(dst, resultSigVersion)
	dst = append(dst, scope[:]...)

	// Hidden fields (access-scope column exclusions).
	dst = binary.AppendUvarint(dst, uint64(len(scan.Hidden)))
	for _, h := range scan.Hidden {
		dst = binary.AppendUvarint(dst, uint64(len(h)))
		dst = append(dst, h...)
	}

	// Residual filter conjuncts, canonically sorted and deduplicated so
	// conjunct order does not defeat reuse.
	if len(residual) > 0 {
		encoded := make([][]byte, 0, len(residual))
		for _, c := range residual {
			enc, ok := appendCanonicalExpr(nil, c)
			if !ok {
				return resultReuseSig{}, false
			}
			encoded = append(encoded, enc)
		}
		slices.SortFunc(encoded, bytes.Compare)
		encoded = slices.CompactFunc(encoded, bytes.Equal)
		dst = binary.AppendUvarint(dst, uint64(len(encoded)))
		for _, enc := range encoded {
			dst = binary.AppendUvarint(dst, uint64(len(enc)))
			dst = append(dst, enc...)
		}
	} else {
		dst = append(dst, 0)
	}

	// Chart options that affect pre-merge aggregation (null series dropping
	// and rawFloat key tagging on the series key).
	ap := q.agg
	if ap.chart != nil {
		dst = append(dst, 1, byte(btoi(ap.chart.UseNull)))
		dst = binary.AppendUvarint(dst, uint64(ap.chart.SeriesKey))
	} else {
		dst = append(dst, 0)
	}

	// Variable group key expressions (compiled sexprs).
	dst = binary.AppendUvarint(dst, uint64(len(ap.keys)))
	for _, k := range ap.keys {
		var ok bool
		if dst, ok = appendCanonicalSExpr(dst, q, k); !ok {
			return resultReuseSig{}, false
		}
	}

	// Aggregate arguments and their narrowed kinds.
	dst = binary.AppendUvarint(dst, uint64(len(ap.args)))
	for i := range ap.args {
		arg := &ap.args[i]
		dst = append(dst, arg.kinds, arg.stateKinds)
		var ok bool
		if dst, ok = appendCanonicalSExpr(dst, q, arg.expr); !ok {
			return resultReuseSig{}, false
		}
	}

	// Exact partial state layout (words and variable-size states).
	dst = binary.AppendVarint(dst, int64(ap.rows))
	dst = binary.AppendUvarint(dst, uint64(len(ap.words)))
	for _, w := range ap.words {
		dst = append(dst, byte(w.op))
		dst = binary.AppendVarint(dst, int64(w.arg))
		dst = binary.AppendVarint(dst, int64(w.by))
	}
	dst = binary.AppendUvarint(dst, uint64(len(ap.states)))
	for _, st := range ap.states {
		dst = append(dst, byte(st.op))
		dst = binary.AppendVarint(dst, int64(st.word))
		dst = binary.AppendVarint(dst, int64(st.arg))
	}

	sum := sha256.Sum256(dst)
	return resultReuseSig{
		sigLo: binary.LittleEndian.Uint64(sum[0:8]),
		sigHi: binary.LittleEndian.Uint64(sum[8:16]),
		minT:  minT,
		maxT:  maxT,
	}, true
}

func appendCanonicalExpr(dst []byte, e *Expr) ([]byte, bool) {
	if e == nil {
		return append(dst, 0), true
	}
	switch e.Op {
	case OpInSet, OpTotal, opPlace, opShredJSON, OpLookup:
		return dst, false
	case OpFunc:
		if e.Name == "" {
			return dst, false
		}
	}
	var flags byte
	if e.Value.Bool {
		flags |= 1
	}
	if e.Not {
		flags |= 2
	}
	if e.Strict {
		flags |= 4
	}
	dst = append(dst, byte(e.Op), byte(e.Kind), byte(e.Value.Kind), flags)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(e.Value.Int))
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(e.Value.Float))
	dst = binary.AppendUvarint(dst, uint64(len(e.Path)))
	dst = append(dst, e.Path...)
	dst = binary.AppendUvarint(dst, uint64(len(e.Value.Bytes)))
	dst = append(dst, e.Value.Bytes...)
	dst = e.Pattern.AppendKey(dst)

	switch e.Op {
	case OpFunc:
		dst = binary.AppendUvarint(dst, uint64(len(e.Name)))
		dst = append(dst, e.Name...)
	case OpIn:
		size := 0
		for v := range e.Set {
			size += len(v)
			if size > maxCanonicalInBytes {
				return dst, false
			}
		}
		dst = binary.AppendUvarint(dst, uint64(len(e.Set)))
		for _, v := range slices.Sorted(maps.Keys(e.Set)) {
			dst = binary.AppendUvarint(dst, uint64(len(v)))
			dst = append(dst, v...)
		}
	case OpInNum:
		if e.Nums == nil {
			return dst, false
		}
		var ok bool
		if dst, ok = e.Nums.appendKey(dst); !ok {
			return dst, false
		}
	case OpExtract:
		if e.Regex == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(e.EmptyOnMiss)), byte(btoi(e.IRText)))
		dst = binary.AppendVarint(dst, int64(e.Group))
		dst = binary.AppendUvarint(dst, uint64(len(e.Regex.Pattern)))
		dst = append(dst, e.Regex.Pattern...)
	case OpRegexpReplace:
		if e.Replace == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(e.Replace.FirstOnly)))
		dst = binary.AppendUvarint(dst, uint64(len(e.Replace.Pattern)))
		dst = append(dst, e.Replace.Pattern...)
		tmpl := e.Replace.Template
		if tmpl == "" && e.Replace.Replacer != nil {
			tmpl = e.Replace.Replacer.Template()
		}
		dst = binary.AppendUvarint(dst, uint64(len(tmpl)))
		dst = append(dst, tmpl...)
	case OpJSONExtract:
		if e.JSON == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(e.JSON.AsVariant)), byte(btoi(e.JSON.Invalid)))
		dst = binary.AppendUvarint(dst, uint64(len(e.JSON.Key)))
		dst = append(dst, e.JSON.Key...)
	}

	dst = binary.AppendUvarint(dst, uint64(len(e.Args)))
	for _, a := range e.Args {
		var ok bool
		if dst, ok = appendCanonicalExpr(dst, a); !ok {
			return dst, false
		}
	}
	return dst, true
}

func appendCanonicalSExpr(dst []byte, q *query, s *sexpr) ([]byte, bool) {
	if s == nil {
		return append(dst, 0), true
	}
	switch s.op {
	case OpInSet, OpTotal, opPlace, OpLookup:
		return dst, false
	case OpFunc:
		if s.name == "" {
			return dst, false
		}
	}
	var flags byte
	if s.lit.Bool {
		flags |= 1
	}
	if s.strict {
		flags |= 2
	}
	if len(s.members) > 0 {
		flags |= 4
	}
	dst = append(dst, byte(s.op), byte(s.kind), byte(s.kinds), byte(s.lit.Kind), flags)
	if s.path >= 0 && s.path < len(q.paths) {
		p := q.paths[s.path]
		dst = binary.AppendUvarint(dst, uint64(len(p)))
		dst = append(dst, p...)
	} else {
		dst = append(dst, 0)
	}
	dst = binary.LittleEndian.AppendUint64(dst, uint64(s.lit.Int))
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(s.lit.Float))
	dst = binary.AppendUvarint(dst, uint64(len(s.lit.Bytes)))
	dst = append(dst, s.lit.Bytes...)
	dst = s.pat.AppendKey(dst)

	switch s.op {
	case OpFunc:
		dst = binary.AppendUvarint(dst, uint64(len(s.name)))
		dst = append(dst, s.name...)
	case OpExtract:
		if s.regex == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(s.emptyOnMiss)), byte(btoi(s.irText)))
		dst = binary.AppendVarint(dst, int64(s.group))
		dst = binary.AppendUvarint(dst, uint64(len(s.regex.Pattern)))
		dst = append(dst, s.regex.Pattern...)
	case OpRegexpReplace:
		if s.replace == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(s.replace.FirstOnly)))
		dst = binary.AppendUvarint(dst, uint64(len(s.replace.Pattern)))
		dst = append(dst, s.replace.Pattern...)
		tmpl := s.replace.Template
		if tmpl == "" && s.replacer != nil {
			tmpl = s.replacer.Template()
		}
		dst = binary.AppendUvarint(dst, uint64(len(tmpl)))
		dst = append(dst, tmpl...)
	case OpJSONExtract:
		if s.json == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(s.json.AsVariant)), byte(btoi(s.json.Invalid)))
		dst = binary.AppendUvarint(dst, uint64(len(s.json.Key)))
		dst = append(dst, s.json.Key...)
	case opShredJSON:
		if s.shred == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(s.shred.asVariant)))
		dst = binary.AppendUvarint(dst, uint64(len(s.shred.targetKey)))
		dst = append(dst, s.shred.targetKey...)
		if s.json != nil {
			dst = binary.AppendUvarint(dst, uint64(len(s.json.Key)))
			dst = append(dst, s.json.Key...)
		} else {
			dst = append(dst, 0)
		}
	}

	dst = binary.AppendUvarint(dst, uint64(len(s.args)))
	for _, a := range s.args {
		var ok bool
		if dst, ok = appendCanonicalSExpr(dst, q, a); !ok {
			return dst, false
		}
	}
	return dst, true
}
