package irplan

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type lambdaOp uint8

const (
	lambdaForall lambdaOp = iota + 1
	lambdaExists
	lambdaFilter
	lambdaTransform1
	lambdaTransform2
	lambdaReduce
	lambdaCount
	lambdaFirst
	lambdaFirstIndex
	lambdaSortByAsc
	lambdaSortByDesc
)

// Preallocated 2-byte slot identifiers eliminate string comparisons and linear
// scans in (*lambdas).Field: [0, idx] addresses bound lambda parameters and
// [1, idx] addresses captured outer columns.
var (
	paramSlotPaths = [2]string{"\x00\x00", "\x00\x01"}
	outerSlotPaths = func() [256]string {
		var out [256]string
		var raw [512]byte
		for i := range out {
			raw[i*2] = 1
			raw[i*2+1] = byte(i)
		}
		s := string(raw[:])
		for i := range out {
			out[i] = s[i*2 : i*2+2]
		}
		return out
	}()
)

func hasVolatile(e ir.Expr) bool {
	vol := false
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if call, ok := x.(*ir.Call); ok && call.Func != nil && call.Func.Volatile {
			vol = true
			return false
		}
		return !vol
	})
	return vol
}

// lambdaCall translates a call of a higher-order array function: forall,
// exists, filter, transform, reduce, array_count, array_first,
// array_first_index, and array_sort_by. Non-lambda arguments come first in
// exec.Call.Args, followed by any outer columns captured by the lambda bodies.
func (t *translator) lambdaCall(c *ir.Call) (*exec.Expr, error) {
	name := c.Func.Name
	callArgs := c.Args
	sortDesc := false
	if name == "array_sort_by" && len(callArgs) == 3 {
		lit, ok := callArgs[2].(*ir.Literal)
		if !ok {
			return nil, fmt.Errorf("irplan: %s: desc must be a boolean constant", c)
		}
		b, isBool := lit.V.(bool)
		if !isBool {
			return nil, fmt.Errorf("irplan: %s: desc must be a boolean constant", c)
		}
		sortDesc = b
		callArgs = callArgs[:2]
	}

	var args []*exec.Expr
	var bodies []*exec.Expr
	var arities []int
	localParams := make(map[string]int, 4)

	var addedParams []*ir.LambdaParam
	defer func() {
		for _, p := range addedParams {
			delete(t.params, p)
		}
	}()

	for _, a := range callArgs {
		l, ok := a.(*ir.Lambda)
		if !ok {
			e, err := t.expr(a)
			if err != nil {
				return nil, err
			}
			args = append(args, e)
			continue
		}
		for i, p := range l.Params {
			marker := fmt.Sprintf("\x00param%d", len(t.params)+len(addedParams))
			t.params[p] = marker
			addedParams = append(addedParams, p)
			localParams[marker] = i
		}
		body, err := t.expr(l.Body)
		if err != nil {
			return nil, err
		}
		bodies = append(bodies, body)
		arities = append(arities, len(l.Params))
	}

	own := len(args)
	if len(bodies) == 0 || (name != "reduce" && own != 1) || (name == "reduce" && own != 2) {
		return nil, fmt.Errorf("irplan: %s takes an array and a lambda", c)
	}

	// Keep arrays extracted from JSON strings or outer variant objects in
	// binary variant form instead of serializing them to JSON text.
	if args[0].Op == exec.OpJSONExtract && args[0].JSON != nil && !args[0].JSON.AsVariant {
		if vSpec := args[0].JSON.WithVariant(); vSpec != args[0].JSON {
			cp := *args[0]
			cp.JSON = vSpec
			args[0] = &cp
		}
	}

	// Collect outer column references in first-use order.
	var outer []string
	var collectOuter func(e *exec.Expr)
	collectOuter = func(e *exec.Expr) {
		if e.Op == exec.OpColumn {
			if _, isParam := localParams[e.Path]; !isParam && !slices.Contains(outer, e.Path) {
				outer = append(outer, e.Path)
				args = append(args, e)
			}
		}
		for _, a := range e.Args {
			collectOuter(a)
		}
	}
	for _, b := range bodies {
		collectOuter(b)
	}

	// Copy-on-write rewrite of OpColumn paths inside lambda bodies to O(1)
	// slot identifiers, leaving shared t.env nodes and outer args intact.
	var bindSlots func(e *exec.Expr) *exec.Expr
	bindSlots = func(e *exec.Expr) *exec.Expr {
		if e.Op == exec.OpColumn {
			if pIdx, isParam := localParams[e.Path]; isParam && pIdx < len(paramSlotPaths) {
				cp := *e
				cp.Path = paramSlotPaths[pIdx]
				return &cp
			}
			if oIdx := slices.Index(outer, e.Path); oIdx >= 0 {
				cp := *e
				if oIdx < len(outerSlotPaths) {
					cp.Path = outerSlotPaths[oIdx]
				} else {
					cp.Path = string([]byte{2, byte(oIdx >> 8), byte(oIdx)})
				}
				return &cp
			}
			return e
		}
		var newArgs []*exec.Expr
		for i, a := range e.Args {
			na := bindSlots(a)
			if na != a && newArgs == nil {
				newArgs = make([]*exec.Expr, len(e.Args))
				copy(newArgs, e.Args[:i])
			}
			if newArgs != nil {
				newArgs[i] = na
			}
		}
		if newArgs == nil {
			return e
		}
		cp := *e
		cp.Args = newArgs
		return &cp
	}
	for i, b := range bodies {
		bodies[i] = bindSlots(b)
	}

	var op lambdaOp
	retKind := exec.KindAny
	switch name {
	case "forall":
		op, retKind = lambdaForall, vec.KindBool
	case "exists":
		op, retKind = lambdaExists, vec.KindBool
	case "filter":
		op, retKind = lambdaFilter, vec.KindVariant
	case "transform":
		retKind = vec.KindVariant
		if arities[0] >= 2 {
			op = lambdaTransform2
		} else {
			op = lambdaTransform1
		}
	case "reduce":
		op = lambdaReduce
	case "array_count":
		op, retKind = lambdaCount, vec.KindInt
	case "array_first":
		op = lambdaFirst
	case "array_first_index":
		op, retKind = lambdaFirstIndex, vec.KindInt
	case "array_sort_by":
		retKind = vec.KindVariant
		if sortDesc {
			op = lambdaSortByDesc
		} else {
			op = lambdaSortByAsc
		}
	default:
		return nil, fmt.Errorf("irplan: unsupported higher-order function %s", name)
	}

	call := exec.Call(func() exec.Func {
		l := &lambdas{
			body0:  exec.NewRowExpr(bodies[0]),
			arity0: arities[0],
		}
		if len(bodies) > 1 {
			l.body1 = exec.NewRowExpr(bodies[1])
		}
		return func(vals []exec.Value, buf []byte) (exec.Value, []byte) {
			l.vals = vals[own:]
			l.arity = l.arity0
			v, outBuf := l.eval(op, vals[:own], buf)
			l.vals = nil
			l.bound = [2]exec.Value{}
			return v, outBuf
		}
	}, args...)
	call.Kind = retKind
	// Every HOF returns NULL when its input array is NULL or absent. When the
	// array is the sole argument (no init or outer captured columns), marking
	// the call Strict enables bitmap skipping on sparse blocks.
	call.Strict = len(args) == 1
	if !hasVolatile(c) {
		call.Name = c.String()
	}

	return call, nil
}

type sortEntry struct {
	raw    []byte
	key    exec.Value
	keyOff uint32
	keyLen uint32
}

func cmpSortEntryAsc(a, b sortEntry) int  { return exec.Compare(a.key, b.key, false, false) }
func cmpSortEntryDesc(a, b sortEntry) int { return exec.Compare(a.key, b.key, true, false) }

// lambdas holds per-worker evaluation state for one higher-order call.
// Field is kept a pure frameless leaf method so every parameter and outer
// column read inside RowExpr executes without stack-split checks or spills.
type lambdas struct {
	body0  *exec.RowExpr
	body1  *exec.RowExpr
	vals   []exec.Value
	bound  [2]exec.Value
	arity0 int
	arity  int
	// accBuf ping-pongs string/variant accumulator bytes across reduce steps so
	// body0 never aliases its own previous output buffer.
	accBuf    [2][]byte
	sortItems []sortEntry
	sortArena []byte
}

func (l *lambdas) Field(path string) exec.Value {
	if len(path) == 2 {
		if path[0] == 0 {
			return l.bound[path[1]&1]
		}
		if i := int(path[1]); path[0] == 1 && i < len(l.vals) {
			return l.vals[i]
		}
	} else if len(path) == 3 && path[0] == 2 {
		if i := int(path[1])<<8 | int(path[2]); i < len(l.vals) {
			return l.vals[i]
		}
	}
	return exec.Value{}
}

func (l *lambdas) Values(fn func(exec.Value) bool) {
	for i := 0; i < l.arity; i++ {
		if !fn(l.bound[i]) {
			return
		}
	}
	for _, v := range l.vals {
		if !fn(v) {
			return
		}
	}
}

func truth(v exec.Value) (is, known bool) { return v.Bool, v.Kind == vec.KindBool }

// nextVariantElem decodes the next element from a variant array body without
// heap allocations; returned byte slices alias body. Single-byte varint tags
// and fixed-header containers decode inline without calling binary.Uvarint.
func nextVariantElem(body []byte) (v exec.Value, raw, rest []byte, ok bool) {
	switch body[0] {
	case 0x00: // null
		return exec.Value{Kind: vec.KindNull}, body[:1], body[1:], true
	case 0x01: // false
		return exec.Value{Kind: vec.KindBool}, body[:1], body[1:], true
	case 0x02: // true
		return exec.Value{Kind: vec.KindBool, Bool: true}, body[:1], body[1:], true
	case 0x03: // zigzag uvarint int64
		if len(body) >= 2 && body[1] < 0x80 {
			u := uint64(body[1])
			return exec.Value{Kind: vec.KindInt, Int: int64(u>>1) ^ -int64(u&1)}, body[:2], body[2:], true
		}
	case 0x04: // float64
		if len(body) >= 9 {
			f := math.Float64frombits(binary.LittleEndian.Uint64(body[1:9]))
			return exec.Value{Kind: vec.KindFloat, Float: f}, body[:9], body[9:], true
		}
		return exec.Value{}, nil, nil, false
	case 0x05: // string
		if len(body) >= 2 && body[1] < 0x80 {
			end := 2 + int(body[1])
			if end <= len(body) {
				return exec.Value{Kind: vec.KindString, Bytes: body[2:end]}, body[:end], body[end:], true
			}
			return exec.Value{}, nil, nil, false
		}
	case 0x06, 0x07: // nested array or object
		if len(body) >= 5 {
			end := 5 + int(binary.LittleEndian.Uint32(body[1:5]))
			if end >= 5 && end <= len(body) {
				return exec.Value{Kind: vec.KindVariant, Bytes: body[:end]}, body[:end], body[end:], true
			}
		}
		return exec.Value{}, nil, nil, false
	}
	return nextVariantElemSlow(body)
}

func nextVariantElemSlow(body []byte) (v exec.Value, raw, rest []byte, ok bool) {
	tag := body[0]
	kind, _, n, _, s, rest := variant.DecodeNext(body)
	if kind == variant.ElemInvalid {
		return exec.Value{}, nil, nil, false
	}
	raw = body[:len(body)-len(rest)]
	switch kind {
	case variant.ElemInt:
		return exec.Value{Kind: vec.KindInt, Int: n}, raw, rest, true
	case variant.ElemString:
		return exec.Value{Kind: vec.KindString, Bytes: s}, raw, rest, true
	case variant.ElemComplex:
		if tag == 0x08 {
			return decodeBigNumberElem(s), raw, rest, true
		}
		return exec.Value{Kind: vec.KindVariant, Bytes: s}, raw, rest, true
	default:
		return exec.Value{}, nil, nil, false
	}
}

//go:noinline
func decodeBigNumberElem(digits []byte) exec.Value {
	s := unsafe.String(unsafe.SliceData(digits), len(digits))
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return exec.Value{Kind: vec.KindInt, Int: n}
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return exec.Value{Kind: vec.KindFloat, Float: f}
	}
	return exec.Value{Kind: vec.KindString, Bytes: digits}
}

func appendVariantValue(buf []byte, e exec.Value) []byte {
	switch e.Kind {
	case vec.KindBool:
		return variant.AppendBool(buf, e.Bool)
	case vec.KindInt:
		return variant.AppendInt(buf, e.Int)
	case vec.KindFloat:
		return variant.AppendFloat(buf, e.Float)
	case vec.KindString:
		return variant.AppendString(buf, e.Bytes)
	case vec.KindVariant:
		return append(buf, e.Bytes...)
	default:
		return variant.AppendNull(buf)
	}
}

func (l *lambdas) eval(op lambdaOp, args []exec.Value, buf []byte) (exec.Value, []byte) {
	null := exec.Value{Kind: vec.KindNull}
	if args[0].Kind != vec.KindVariant {
		return null, buf
	}
	body, ok := variant.ArrayBody(args[0].Bytes)
	if !ok {
		return null, buf
	}
	body0 := l.body0

	switch op {
	case lambdaForall, lambdaExists:
		settles, unknown := op == lambdaExists, false
		for len(body) > 0 {
			e, _, rest, ok := nextVariantElem(body)
			if !ok {
				return null, buf
			}
			body = rest
			l.bound[0] = e
			switch is, known := truth(body0.Value(l)); {
			case !known:
				unknown = true
			case is == settles:
				return exec.Value{Kind: vec.KindBool, Bool: settles}, buf
			}
		}
		if unknown {
			return null, buf
		}
		return exec.Value{Kind: vec.KindBool, Bool: !settles}, buf

	case lambdaFilter:
		start := len(buf)
		buf, mark := variant.BeginArray(buf)
		for len(body) > 0 {
			e, raw, rest, ok := nextVariantElem(body)
			if !ok {
				return null, buf[:start]
			}
			body = rest
			l.bound[0] = e
			if is, known := truth(body0.Value(l)); known && is {
				buf = append(buf, raw...)
			}
		}
		buf = variant.End(buf, mark)
		return exec.Value{Kind: vec.KindVariant, Bytes: buf[start:]}, buf

	case lambdaTransform1:
		start := len(buf)
		buf, mark := variant.BeginArray(buf)
		for len(body) > 0 {
			e, _, rest, ok := nextVariantElem(body)
			if !ok {
				return null, buf[:start]
			}
			body = rest
			l.bound[0] = e
			buf = appendVariantValue(buf, body0.Value(l))
		}
		buf = variant.End(buf, mark)
		return exec.Value{Kind: vec.KindVariant, Bytes: buf[start:]}, buf

	case lambdaTransform2:
		start := len(buf)
		buf, mark := variant.BeginArray(buf)
		idx := int64(0)
		for len(body) > 0 {
			e, _, rest, ok := nextVariantElem(body)
			if !ok {
				return null, buf[:start]
			}
			body = rest
			l.bound[0] = e
			l.bound[1] = exec.Value{Kind: vec.KindInt, Int: idx}
			buf = appendVariantValue(buf, body0.Value(l))
			idx++
		}
		buf = variant.End(buf, mark)
		return exec.Value{Kind: vec.KindVariant, Bytes: buf[start:]}, buf

	case lambdaCount:
		var count int64
		for len(body) > 0 {
			e, _, rest, ok := nextVariantElem(body)
			if !ok {
				return null, buf
			}
			body = rest
			l.bound[0] = e
			if is, known := truth(body0.Value(l)); known && is {
				count++
			}
		}
		return exec.Value{Kind: vec.KindInt, Int: count}, buf

	case lambdaFirst:
		for len(body) > 0 {
			e, _, rest, ok := nextVariantElem(body)
			if !ok {
				return null, buf
			}
			body = rest
			l.bound[0] = e
			if is, known := truth(body0.Value(l)); known && is {
				if e.IsNull() {
					return null, buf
				}
				if e.Bytes != nil {
					start := len(buf)
					buf = append(buf, e.Bytes...)
					e.Bytes = buf[start:]
				}
				return e, buf
			}
		}
		return null, buf

	case lambdaFirstIndex:
		idx := int64(1)
		for len(body) > 0 {
			e, _, rest, ok := nextVariantElem(body)
			if !ok {
				return null, buf
			}
			body = rest
			l.bound[0] = e
			if is, known := truth(body0.Value(l)); known && is {
				return exec.Value{Kind: vec.KindInt, Int: idx}, buf
			}
			idx++
		}
		return exec.Value{Kind: vec.KindInt, Int: 0}, buf

	case lambdaSortByAsc, lambdaSortByDesc:
		if len(body) == 0 {
			start := len(buf)
			buf, mark := variant.BeginArray(buf)
			buf = variant.End(buf, mark)
			return exec.Value{Kind: vec.KindVariant, Bytes: buf[start:]}, buf
		}
		items := l.sortItems[:0]
		arena := l.sortArena[:0]
		for len(body) > 0 {
			e, raw, rest, ok := nextVariantElem(body)
			if !ok {
				clear(items)
				l.sortItems = items[:0]
				l.sortArena = arena[:0]
				return null, buf
			}
			body = rest
			l.bound[0] = e
			k := body0.Value(l)
			var off, length uint32
			if (k.Kind == vec.KindString || k.Kind == vec.KindVariant) && len(k.Bytes) > 0 {
				off = uint32(len(arena))
				length = uint32(len(k.Bytes))
				arena = append(arena, k.Bytes...)
				k.Bytes = nil
			}
			items = append(items, sortEntry{raw: raw, key: k, keyOff: off, keyLen: length})
		}
		l.sortArena = arena
		if len(arena) > 0 {
			for i := range items {
				if items[i].keyLen > 0 {
					items[i].key.Bytes = arena[items[i].keyOff : items[i].keyOff+items[i].keyLen]
				}
			}
		}
		if len(items) > 1 {
			if op == lambdaSortByDesc {
				slices.SortStableFunc(items, cmpSortEntryDesc)
			} else {
				slices.SortStableFunc(items, cmpSortEntryAsc)
			}
		}
		start := len(buf)
		buf, mark := variant.BeginArray(buf)
		for i := range items {
			buf = append(buf, items[i].raw...)
		}
		buf = variant.End(buf, mark)
		clear(items)
		l.sortItems = items[:0]
		return exec.Value{Kind: vec.KindVariant, Bytes: buf[start:]}, buf

	default: // lambdaReduce
		acc := args[1]
		step := 0
		for len(body) > 0 {
			e, _, rest, ok := nextVariantElem(body)
			if !ok {
				return null, buf
			}
			body = rest
			l.bound[0] = acc
			l.bound[1] = e
			next := body0.Value(l)
			if next.Bytes != nil {
				slot := step & 1
				b := append(l.accBuf[slot][:0], next.Bytes...)
				l.accBuf[slot] = b
				next.Bytes = b
				step++
			}
			acc = next
		}
		if l.body1 != nil {
			l.bound[0], l.arity = acc, 1
			acc = l.body1.Value(l)
		}
		if acc.IsNull() {
			return null, buf
		}
		if acc.Bytes != nil {
			start := len(buf)
			buf = append(buf, acc.Bytes...)
			acc.Bytes = buf[start:]
		}
		return acc, buf
	}
}
