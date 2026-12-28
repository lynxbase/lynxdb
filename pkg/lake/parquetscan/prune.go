package parquetscan

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/parquet-go/bloom"
	"github.com/lynxbase/parquet-go/deprecated"
	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ParseHivePartitions extracts key=value Hive partition directory segments
// from a local or S3 URI (e.g. s3://b/date=2026-12-01/service=auth/part.parquet).
// Only directory segments preceding the filename are inspected.
func ParseHivePartitions(rawURI string) map[string]string {
	path := rawURI
	if idx := strings.Index(path, "://"); idx >= 0 {
		rest := path[idx+3:]
		// For s3://bucket/key, skip bucket segment; for file:///abs/path, keep leading slash.
		if strings.HasPrefix(strings.ToLower(path), "s3://") {
			if slash := strings.IndexByte(rest, '/'); slash >= 0 {
				path = rest[slash+1:]
			} else {
				return nil
			}
		} else {
			path = rest
		}
	}
	if q := strings.IndexAny(path, "?#"); q >= 0 {
		path = path[:q]
	}
	// Strip filename so only directory segments contribute partition keys.
	lastSlash := strings.LastIndexByte(path, '/')
	if lastSlash <= 0 {
		return nil
	}
	dirPath := path[:lastSlash]
	var parts map[string]string
	for _, seg := range strings.Split(dirPath, "/") {
		eq := strings.IndexByte(seg, '=')
		if eq <= 0 || eq >= len(seg)-1 {
			continue
		}
		k := seg[:eq]
		v := seg[eq+1:]
		if dec, err := url.PathUnescape(v); err == nil {
			v = dec
		}
		if parts == nil {
			parts = make(map[string]string, 4)
		}
		parts[k] = v
	}

	return parts
}

// predOp identifies a pushable leaf predicate for Level 0/1/2 pruning.
type predOp uint8

const (
	pAnd predOp = iota
	pOr
	pEq
	pNe
	pLt
	pLe
	pGt
	pGe
	pIn
	pIsNull
	pIsNotNull
)

// predNode is a normalized, immutable pruning tree extracted from exec.Expr
// and/or ir.Expr hints. Unknown/complex expressions evaluate conservatively to
// "cannot prune" (false).
type predNode struct {
	op   predOp
	path string
	lit  exec.Value
	set  []exec.Value // for pIn (capped at maxBloomSetSize for Bloom checks)
	nums *exec.NumberSet
	vset *exec.ValueSet
	args []*predNode
}

// buildPredTree extracts a conservative pruning tree from an exec.Expr filter
// and optional ir.Expr prune hints.
func buildPredTree(execFilter *exec.Expr, irPrune []ir.Expr) *predNode {
	var conjuncts []*predNode
	if execFilter != nil {
		if n := predFromExec(execFilter); n != nil {
			conjuncts = append(conjuncts, n)
		}
	}
	for _, e := range irPrune {
		if n := predFromIR(e); n != nil {
			conjuncts = append(conjuncts, n)
		}
	}
	if len(conjuncts) == 0 {
		return nil
	}
	if len(conjuncts) == 1 {
		return conjuncts[0]
	}

	return &predNode{op: pAnd, args: conjuncts}
}

func predFromExec(e *exec.Expr) *predNode {
	if e == nil {
		return nil
	}
	switch e.Op {
	case exec.OpAnd:
		var args []*predNode
		for _, a := range e.Args {
			if sub := predFromExec(a); sub != nil {
				args = append(args, sub)
			}
		}
		if len(args) == 0 {
			return nil
		}
		if len(args) == 1 {
			return args[0]
		}

		return &predNode{op: pAnd, args: args}
	case exec.OpOr:
		var args []*predNode
		for _, a := range e.Args {
			sub := predFromExec(a)
			if sub == nil {
				// An unknown OR branch means the whole OR cannot prune.
				return nil
			}
			args = append(args, sub)
		}
		if len(args) == 0 {
			return nil
		}

		return &predNode{op: pOr, args: args}
	case exec.OpNot:
		if len(e.Args) == 1 {
			return negatePred(e.Args[0])
		}
	case exec.OpEq, exec.OpNe, exec.OpLt, exec.OpLe, exec.OpGt, exec.OpGe:
		if len(e.Args) != 2 {
			return nil
		}
		col, lit, flipped := extractColLitExec(e.Args[0], e.Args[1])
		if col == "" || lit.IsNull() {
			return nil
		}
		op := mapExecCmpOp(e.Op, flipped)

		return &predNode{op: op, path: col, lit: lit}
	case exec.OpIn:
		if len(e.Args) == 1 && e.Args[0].Op == exec.OpColumn && len(e.Set) > 0 {
			vals := make([]exec.Value, 0, len(e.Set))
			for s := range e.Set {
				vals = append(vals, exec.Value{Kind: vec.KindString, Bytes: []byte(s)})
			}

			return &predNode{op: pIn, path: e.Args[0].Path, set: vals}
		}
	case exec.OpInNum:
		if len(e.Args) == 1 && e.Args[0].Op == exec.OpColumn && e.Nums != nil && !e.Nums.Empty() {
			vals, _ := e.Nums.Values(maxBloomSetValues)

			return &predNode{op: pIn, path: e.Args[0].Path, set: vals, nums: e.Nums}
		}
	case exec.OpInSet:
		if len(e.Args) == 1 && e.Args[0].Op == exec.OpColumn && e.ValueSet != nil && !e.Not {
			return &predNode{op: pIn, path: e.Args[0].Path, vset: e.ValueSet}
		}
	case exec.OpIsNull, exec.OpIsMissing:
		if len(e.Args) == 1 && e.Args[0].Op == exec.OpColumn {
			return &predNode{op: pIsNull, path: e.Args[0].Path}
		}
	}

	return nil
}

func negatePred(e *exec.Expr) *predNode {
	if e == nil {
		return nil
	}
	switch e.Op {
	case exec.OpIsNull, exec.OpIsMissing:
		if len(e.Args) == 1 && e.Args[0].Op == exec.OpColumn {
			return &predNode{op: pIsNotNull, path: e.Args[0].Path}
		}
	case exec.OpEq, exec.OpNe, exec.OpLt, exec.OpLe, exec.OpGt, exec.OpGe:
		// Note: SQL NOT (col = x) is false on NULL, so negating a comparison still
		// requires the column not to be all-null, which matches pNe/pGe/etc.
		if len(e.Args) == 2 {
			col, lit, flipped := extractColLitExec(e.Args[0], e.Args[1])
			if col != "" && !lit.IsNull() {
				op := invertPredOp(mapExecCmpOp(e.Op, flipped))

				return &predNode{op: op, path: col, lit: lit}
			}
		}
	}

	return nil
}

func extractColLitExec(a, b *exec.Expr) (string, exec.Value, bool) {
	if a.Op == exec.OpColumn && b.Op == exec.OpLiteral {
		return a.Path, b.Value, false
	}
	if b.Op == exec.OpColumn && a.Op == exec.OpLiteral {
		return b.Path, a.Value, true
	}

	return "", exec.Value{}, false
}

func mapExecCmpOp(op exec.Op, flipped bool) predOp {
	switch op {
	case exec.OpEq:
		return pEq
	case exec.OpNe:
		return pNe
	case exec.OpLt:
		if flipped {
			return pGt
		}

		return pLt
	case exec.OpLe:
		if flipped {
			return pGe
		}

		return pLe
	case exec.OpGt:
		if flipped {
			return pLt
		}

		return pGt
	default: // OpGe
		if flipped {
			return pLe
		}

		return pGe
	}
}

func invertPredOp(op predOp) predOp {
	switch op {
	case pEq:
		return pNe
	case pNe:
		return pEq
	case pLt:
		return pGe
	case pLe:
		return pGt
	case pGt:
		return pLe
	case pGe:
		return pLt
	default:
		return op
	}
}

func predFromIR(e ir.Expr) *predNode {
	switch x := e.(type) {
	case *ir.Binary:
		switch x.Op {
		case ir.OpAnd:
			l, r := predFromIR(x.L), predFromIR(x.R)
			if l != nil && r != nil {
				return &predNode{op: pAnd, args: []*predNode{l, r}}
			}
			if l != nil {
				return l
			}

			return r
		case ir.OpOr:
			l, r := predFromIR(x.L), predFromIR(x.R)
			if l != nil && r != nil {
				return &predNode{op: pOr, args: []*predNode{l, r}}
			}

			return nil
		case ir.OpEq, ir.OpNe, ir.OpLt, ir.OpLe, ir.OpGt, ir.OpGe:
			col, lit, flipped := extractColLitIR(x.L, x.R)
			if col == "" || lit.IsNull() {
				return nil
			}
			var op predOp
			switch x.Op {
			case ir.OpEq:
				op = pEq
			case ir.OpNe:
				op = pNe
			case ir.OpLt:
				op = pLt
				if flipped {
					op = pGt
				}
			case ir.OpLe:
				op = pLe
				if flipped {
					op = pGe
				}
			case ir.OpGt:
				op = pGt
				if flipped {
					op = pLt
				}
			case ir.OpGe:
				op = pGe
				if flipped {
					op = pLe
				}
			}

			return &predNode{op: op, path: col, lit: lit}
		}
	case *ir.InList:
		if fr, ok := x.X.(*ir.FieldRef); ok && !x.Not && len(x.List) > 0 {
			vals := make([]exec.Value, 0, len(x.List))
			for _, ve := range x.List {
				if v, ok := irLiteralValue(ve); ok && !v.IsNull() {
					vals = append(vals, v)
				} else {
					return nil
				}
			}

			return &predNode{op: pIn, path: fr.Name, set: vals}
		}
	}

	return nil
}

func extractColLitIR(a, b ir.Expr) (string, exec.Value, bool) {
	if fr, ok := a.(*ir.FieldRef); ok {
		if v, vok := irLiteralValue(b); vok {
			return fr.Name, v, false
		}
	}
	if fr, ok := b.(*ir.FieldRef); ok {
		if v, vok := irLiteralValue(a); vok {
			return fr.Name, v, true
		}
	}

	return "", exec.Value{}, false
}

func irLiteralValue(e ir.Expr) (exec.Value, bool) {
	lit, ok := e.(*ir.Literal)
	if !ok {
		return exec.Value{}, false
	}
	switch v := lit.V.(type) {
	case string:
		return exec.Value{Kind: vec.KindString, Bytes: []byte(v)}, true
	case int64:
		return exec.Value{Kind: vec.KindInt, Int: v}, true
	case float64:
		return exec.Value{Kind: vec.KindFloat, Float: v}, true
	case bool:
		return exec.Value{Kind: vec.KindBool, Bool: v}, true
	case time.Time:
		return exec.Value{Kind: vec.KindInt, Int: v.UnixNano()}, true
	default:
		return exec.Value{}, false
	}
}

// --- Level 0: Hive Partition Pruning ---

// PruneHive returns true if the file with Hive partition key-values parts is
// guaranteed to produce zero matching rows under tree.
func PruneHive(parts map[string]string, tree *predNode) bool {
	if len(parts) == 0 || tree == nil {
		return false
	}

	return pruneHiveNode(parts, tree)
}

func pruneHiveNode(parts map[string]string, n *predNode) bool {
	if n == nil {
		return false
	}
	switch n.op {
	case pAnd:
		for _, a := range n.args {
			if pruneHiveNode(parts, a) {
				return true
			}
		}

		return false
	case pOr:
		if len(n.args) == 0 {
			return false
		}
		for _, a := range n.args {
			if !pruneHiveNode(parts, a) {
				return false
			}
		}

		return true
	}
	val, ok := parts[n.path]
	if !ok {
		return false
	}
	switch n.op {
	case pIsNull:
		return true // Hive partition values present in path are non-null strings
	case pIsNotNull:
		return false
	case pIn:
		if n.vset != nil {
			return !n.vset.ContainsBytes([]byte(val))
		}
		for _, item := range n.set {
			if hiveMatchEq(val, item) {
				return false
			}
		}

		return true
	default:
		c, valid := hiveCompare(val, n.lit)
		if !valid {
			return false
		}
		switch n.op {
		case pEq:
			return c != 0
		case pNe:
			return c == 0
		case pLt:
			return c >= 0
		case pLe:
			return c > 0
		case pGt:
			return c <= 0
		case pGe:
			return c < 0
		}
	}

	return false
}

func hiveMatchEq(partVal string, lit exec.Value) bool {
	c, ok := hiveCompare(partVal, lit)

	return ok && c == 0
}

func hiveCompare(partVal string, lit exec.Value) (int, bool) {
	switch lit.Kind {
	case vec.KindString:
		return strings.Compare(partVal, string(lit.Bytes)), true
	case vec.KindInt:
		iv, err := strconv.ParseInt(partVal, 10, 64)
		if err != nil {
			return 0, false
		}

		return cmp.Compare(iv, lit.Int), true
	case vec.KindFloat:
		fv, err := strconv.ParseFloat(partVal, 64)
		if err != nil || math.IsNaN(fv) || math.IsNaN(lit.Float) {
			return 0, false
		}

		return cmp.Compare(fv, lit.Float), true
	case vec.KindBool:
		bv, err := strconv.ParseBool(partVal)
		if err != nil {
			return 0, false
		}
		if bv == lit.Bool {
			return 0, true
		}
		if !bv {
			return -1, true
		}

		return 1, true
	default:
		return 0, false
	}
}

// --- Level 1: RowGroup Min/Max/NullCount Statistics Pruning ---

// pruneRowGroupStats returns true if RowGroup rg is guaranteed to produce zero
// matching rows based on column chunk MinValue/MaxValue/NullCount statistics
// and optional _time bounds.
func pruneRowGroupStats(
	rg *format.RowGroup,
	schema *parquetpage.Schema,
	hasFieldIDs bool,
	dupNodes map[string][]*parquetpage.Node,
	icebergSchema *catalog.TableSchema,
	timeLeaf *parquetpage.Leaf,
	tree *predNode,
	minT, maxT int64,
	hasMinT, hasMaxT bool,
) bool {
	if rg == nil || rg.NumRows == 0 {
		return true
	}
	if (hasMinT || hasMaxT) && timeLeaf != nil && int(timeLeaf.ColIdx) < len(rg.Columns) {
		chunk := &rg.Columns[timeLeaf.ColIdx]
		st := &chunk.MetaData.Statistics
		if lo, hi, ok := statTimeBounds(st, timeLeaf); ok {
			if hasMinT && hi < minT {
				return true
			}
			if hasMaxT && lo > maxT {
				return true
			}
		}
	}
	if tree == nil {
		return false
	}

	return pruneRGNode(rg, schema, hasFieldIDs, dupNodes, icebergSchema, timeLeaf, tree)
}

func pruneRGNode(rg *format.RowGroup, schema *parquetpage.Schema, hasFieldIDs bool, dupNodes map[string][]*parquetpage.Node, icebergSchema *catalog.TableSchema, timeLeaf *parquetpage.Leaf, n *predNode) bool {
	if n == nil {
		return false
	}
	switch n.op {
	case pAnd:
		for _, a := range n.args {
			if pruneRGNode(rg, schema, hasFieldIDs, dupNodes, icebergSchema, timeLeaf, a) {
				return true
			}
		}

		return false
	case pOr:
		if len(n.args) == 0 {
			return false
		}
		for _, a := range n.args {
			if !pruneRGNode(rg, schema, hasFieldIDs, dupNodes, icebergSchema, timeLeaf, a) {
				return false
			}
		}

		return true
	}

	var leaf *parquetpage.Leaf
	isTimeCol := false
	if n.path == part.TimePath && timeLeaf != nil {
		leaf = timeLeaf
		isTimeCol = true
	} else {
		node, multi, iceField, absent := resolveLogicalNode(schema, hasFieldIDs, dupNodes, icebergSchema, n.path)
		if len(multi) > 1 {
			return false
		}
		if absent {
			if icebergSchema != nil {
				return pruneConstDefault(n, iceField)
			}

			return false
		}
		if node == nil || node.Shape != parquetpage.ShapeLeaf || node.Leaf == nil || node.Leaf.MaxRepLevel > 0 {
			return false
		}
		leaf = node.Leaf
	}
	if int(leaf.ColIdx) >= len(rg.Columns) {
		return false
	}
	st := &rg.Columns[leaf.ColIdx].MetaData.Statistics
	hasStats := len(st.MinValue) > 0 || len(st.MaxValue) > 0 || len(st.Min) > 0 || len(st.Max) > 0 || st.NullCount > 0 || st.DistinctCount > 0
	if n.op == pIsNull {
		return hasStats && st.NullCount == 0
	}
	if n.op == pIsNotNull {
		return st.NullCount >= rg.NumRows
	}
	// Every comparison / IN predicate is false on NULL.
	if st.NullCount >= rg.NumRows {
		return true
	}
	minBytes, maxBytes := statMinMaxBytes(st, leaf)
	if len(minBytes) == 0 || len(maxBytes) == 0 {
		return false
	}

	return pruneByRawBounds(n, leaf, isTimeCol, minBytes, maxBytes)
}

func statMinMaxBytes(st *format.Statistics, leaf *parquetpage.Leaf) (minB, maxB []byte) {
	if len(st.MinValue) > 0 && len(st.MaxValue) > 0 {
		return st.MinValue, st.MaxValue
	}
	// Legacy deprecated Min/Max fields are safe for signed integers and floats
	// (unsigned int and byte-array sort orders were undefined in Parquet v1).
	if len(st.Min) > 0 && len(st.Max) > 0 {
		switch leaf.Conv.Op {
		case parquetpage.OpInt32, parquetpage.OpInt64, parquetpage.OpFloat32, parquetpage.OpFloat64,
			parquetpage.OpBool, parquetpage.OpTimestamp, parquetpage.OpDate:
			return st.Min, st.Max
		}
	}

	return nil, nil
}

func statTimeBounds(st *format.Statistics, leaf *parquetpage.Leaf) (int64, int64, bool) {
	minB, maxB := statMinMaxBytes(st, leaf)
	if len(minB) == 0 || len(maxB) == 0 {
		return 0, 0, false
	}
	lo, ok1 := decodeRawAsTimeNanos(minB, leaf)
	hi, ok2 := decodeRawAsTimeNanos(maxB, leaf)
	if !ok1 || !ok2 {
		return 0, 0, false
	}
	if lo > hi {
		return 0, 0, false
	}

	return lo, hi, true
}

func decodeRawAsTimeNanos(raw []byte, leaf *parquetpage.Leaf) (int64, bool) {
	switch leaf.Conv.Op {
	case parquetpage.OpTimestamp:
		if len(raw) != 8 {
			return 0, false
		}
		v := int64(binary.LittleEndian.Uint64(raw))

		return parquetpage.ScaledNanos(v, leaf.Conv.Unit)
	case parquetpage.OpInt96:
		if len(raw) != 12 {
			return 0, false
		}
		var i96 deprecated.Int96
		i96[0] = binary.LittleEndian.Uint32(raw[0:4])
		i96[1] = binary.LittleEndian.Uint32(raw[4:8])
		i96[2] = binary.LittleEndian.Uint32(raw[8:12])

		return parquetpage.Int96Nanos(i96)
	case parquetpage.OpDate:
		if len(raw) != 4 {
			return 0, false
		}
		days := int64(int32(binary.LittleEndian.Uint32(raw)))

		return parquetpage.ScaledNanos(days, 86_400_000_000_000)
	case parquetpage.OpInt64:
		if len(raw) != 8 {
			return 0, false
		}
		v := int64(binary.LittleEndian.Uint64(raw))

		return shred.EpochNanosChecked(v)
	case parquetpage.OpInt32:
		if len(raw) != 4 {
			return 0, false
		}
		v := int64(int32(binary.LittleEndian.Uint32(raw)))

		return shred.EpochNanosChecked(v)
	default:
		return 0, false
	}
}

// pruneByRawBounds returns true if the inclusive [minBytes, maxBytes] range of
// a RowGroup or ColumnIndex page cannot possibly satisfy leaf predicate n.
func pruneByRawBounds(n *predNode, leaf *parquetpage.Leaf, isTimeCol bool, minB, maxB []byte) bool {
	if isTimeCol {
		lo, ok1 := decodeRawAsTimeNanos(minB, leaf)
		hi, ok2 := decodeRawAsTimeNanos(maxB, leaf)
		if !ok1 || !ok2 || lo > hi {
			return false
		}

		return pruneInt64Range(n, lo, hi)
	}

	switch leaf.Conv.Op {
	case parquetpage.OpInt32:
		if len(minB) != 4 || len(maxB) != 4 {
			return false
		}
		lo := int64(int32(binary.LittleEndian.Uint32(minB)))
		hi := int64(int32(binary.LittleEndian.Uint32(maxB)))

		return pruneInt64Range(n, lo, hi)
	case parquetpage.OpUint32:
		if len(minB) != 4 || len(maxB) != 4 {
			return false
		}
		lo := int64(binary.LittleEndian.Uint32(minB))
		hi := int64(binary.LittleEndian.Uint32(maxB))

		return pruneInt64Range(n, lo, hi)
	case parquetpage.OpInt64:
		if len(minB) != 8 || len(maxB) != 8 {
			return false
		}
		lo := int64(binary.LittleEndian.Uint64(minB))
		hi := int64(binary.LittleEndian.Uint64(maxB))

		return pruneInt64Range(n, lo, hi)
	case parquetpage.OpUint64:
		if len(minB) != 8 || len(maxB) != 8 {
			return false
		}
		lo := binary.LittleEndian.Uint64(minB)
		hi := binary.LittleEndian.Uint64(maxB)
		if lo <= math.MaxInt64 && hi <= math.MaxInt64 {
			return pruneInt64Range(n, int64(lo), int64(hi))
		}

		return false
	case parquetpage.OpFloat32:
		if len(minB) != 4 || len(maxB) != 4 {
			return false
		}
		lo := float64(math.Float32frombits(binary.LittleEndian.Uint32(minB)))
		hi := float64(math.Float32frombits(binary.LittleEndian.Uint32(maxB)))

		return pruneFloat64Range(n, lo, hi)
	case parquetpage.OpFloat64:
		if len(minB) != 8 || len(maxB) != 8 {
			return false
		}
		lo := math.Float64frombits(binary.LittleEndian.Uint64(minB))
		hi := math.Float64frombits(binary.LittleEndian.Uint64(maxB))

		return pruneFloat64Range(n, lo, hi)
	case parquetpage.OpBool:
		if len(minB) < 1 || len(maxB) < 1 {
			return false
		}
		lo, hi := int64(0), int64(0)
		if minB[0] != 0 {
			lo = 1
		}
		if maxB[0] != 0 {
			hi = 1
		}
		if n.lit.Kind == vec.KindBool {
			want := int64(0)
			if n.lit.Bool {
				want = 1
			}
			switch n.op {
			case pEq:
				return want < lo || want > hi
			case pNe:
				return lo == hi && lo == want
			}
		}

		return false
	case parquetpage.OpString, parquetpage.OpUTF8:
		return pruneBytesRange(n, minB, maxB)
	case parquetpage.OpUUID:
		if len(minB) != 16 || len(maxB) != 16 {
			return false
		}
		// UUID formatting preserves unsigned big-endian byte order!
		var loBuf, hiBuf [36]byte
		loS := parquetpage.AppendUUID(loBuf[:0], minB)
		hiS := parquetpage.AppendUUID(hiBuf[:0], maxB)

		return pruneBytesRange(n, loS, hiS)
	case parquetpage.OpHex:
		// Lowercase hex preserves unsigned byte order ONLY for equal-length values;
		// for FIXED_LEN_BYTE_ARRAY all values share TypeLength.
		if leaf.Conv.Physical == format.FixedLenByteArray && len(minB) == int(leaf.TypeLength) && len(maxB) == int(leaf.TypeLength) {
			loS := make([]byte, hex.EncodedLen(len(minB)))
			hiS := make([]byte, hex.EncodedLen(len(maxB)))
			hex.Encode(loS, minB)
			hex.Encode(hiS, maxB)

			return pruneBytesRange(n, loS, hiS)
		}

		return false
	case parquetpage.OpTimestamp:
		// Formatted as RFC3339 UTC strings in LynxDB — chronological order == lex order
		// for 4-digit positive years [0000..9999].
		lo, ok1 := decodeRawAsTimeNanos(minB, leaf)
		hi, ok2 := decodeRawAsTimeNanos(maxB, leaf)
		if !ok1 || !ok2 || lo > hi {
			return false
		}
		if n.lit.Kind == vec.KindInt {
			return pruneInt64Range(n, lo, hi)
		}
		if n.lit.Kind == vec.KindString {
			var loBuf, hiBuf [64]byte
			loStr := timestamp.AppendRFC3339(loBuf[:0], lo)
			hiStr := timestamp.AppendRFC3339(hiBuf[:0], hi)

			return pruneBytesRange(n, loStr, hiStr)
		}

		return false
	case parquetpage.OpDate:
		if len(minB) != 4 || len(maxB) != 4 {
			return false
		}
		loDays := int64(int32(binary.LittleEndian.Uint32(minB)))
		hiDays := int64(int32(binary.LittleEndian.Uint32(maxB)))
		if loDays > hiDays {
			return false
		}
		if n.lit.Kind == vec.KindString {
			loStr := []byte(time.Unix(loDays*86400, 0).UTC().Format("2006-01-02"))
			hiStr := []byte(time.Unix(hiDays*86400, 0).UTC().Format("2006-01-02"))

			return pruneBytesRange(n, loStr, hiStr)
		}

		return false
	}

	return false
}

func pruneInt64Range(n *predNode, lo, hi int64) bool {
	if lo > hi {
		return false
	}
	if n.op == pIn {
		if n.nums != nil {
			if nLo, nHi, ok := n.nums.IntBounds(); ok && !n.nums.HasFloats() {
				if hi < nLo || lo > nHi {
					return true
				}
				if lo == hi {
					return !n.nums.HasInt(lo)
				}
			} else if fLo, fHi, ok := n.nums.FloatBounds(); ok {
				if float64(hi) < fLo || float64(lo) > fHi {
					return true
				}
			}
		}
		if n.vset != nil {
			// ValueSet may carry int bounds.
			return false
		}
		for _, v := range n.set {
			if iv, ok := valueAsInt64(v); ok && iv >= lo && iv <= hi {
				return false
			}
			if v.Kind == vec.KindFloat {
				fv := v.Float
				if !math.IsNaN(fv) && fv >= float64(lo) && fv <= float64(hi) {
					return false
				}
			}
		}

		return len(n.set) > 0
	}
	if n.lit.Kind == vec.KindFloat {
		return pruneFloat64Range(n, float64(lo), float64(hi))
	}
	want, ok := valueAsInt64(n.lit)
	if !ok {
		return false
	}
	switch n.op {
	case pEq:
		return want < lo || want > hi
	case pNe:
		return lo == hi && lo == want
	case pLt:
		return lo >= want
	case pLe:
		return lo > want
	case pGt:
		return hi <= want
	case pGe:
		return hi < want
	}

	return false
}

func valueAsInt64(v exec.Value) (int64, bool) {
	switch v.Kind {
	case vec.KindInt:
		return v.Int, true
	case vec.KindString:
		iv, err := strconv.ParseInt(string(v.Bytes), 10, 64)
		if err == nil {
			return iv, true
		}

		return 0, false
	default:
		return 0, false
	}
}

func pruneFloat64Range(n *predNode, lo, hi float64) bool {
	if math.IsNaN(lo) || math.IsNaN(hi) || lo > hi {
		return false
	}
	if n.op == pIn {
		if n.nums != nil {
			if fLo, fHi, ok := n.nums.FloatBounds(); ok {
				if hi < fLo || lo > fHi {
					return true
				}
				if lo == hi {
					return !n.nums.HasFloat(lo)
				}
			}
		}
		if len(n.set) == 0 {
			return false
		}
		for _, v := range n.set {
			if fv, ok := valueAsFloat64(v); ok && !math.IsNaN(fv) && fv >= lo && fv <= hi {
				return false
			}
		}

		return true
	}
	want, ok := valueAsFloat64(n.lit)
	if !ok || math.IsNaN(want) {
		return false
	}
	switch n.op {
	case pEq:
		return want < lo || want > hi
	case pNe:
		return lo == hi && lo == want
	case pLt:
		return lo >= want
	case pLe:
		return lo > want
	case pGt:
		return hi <= want
	case pGe:
		return hi < want
	}

	return false
}

func valueAsFloat64(v exec.Value) (float64, bool) {
	switch v.Kind {
	case vec.KindFloat:
		return v.Float, true
	case vec.KindInt:
		return float64(v.Int), true
	case vec.KindString:
		fv, err := strconv.ParseFloat(string(v.Bytes), 64)
		if err == nil {
			return fv, true
		}

		return 0, false
	default:
		return 0, false
	}
}

func pruneBytesRange(n *predNode, lo, hi []byte) bool {
	if bytes.Compare(lo, hi) > 0 {
		return false
	}
	if n.op == pIn {
		if n.vset != nil {
			minK, maxK := n.vset.MinKey(), n.vset.MaxKey()
			if len(minK) > 0 && bytes.Compare(hi, minK) < 0 {
				return true
			}
			if len(maxK) > 0 && bytes.Compare(lo, maxK) > 0 {
				return true
			}

			return false
		}
		if len(n.set) == 0 {
			return false
		}
		for _, v := range n.set {
			if v.Kind != vec.KindString {
				return false
			}
			if bytes.Compare(v.Bytes, lo) >= 0 && bytes.Compare(v.Bytes, hi) <= 0 {
				return false
			}
		}

		return true
	}
	if n.lit.Kind != vec.KindString {
		return false
	}
	want := n.lit.Bytes
	switch n.op {
	case pEq:
		return bytes.Compare(want, lo) < 0 || bytes.Compare(want, hi) > 0
	case pNe:
		return bytes.Equal(lo, hi) && bytes.Equal(lo, want)
	case pLt:
		return bytes.Compare(lo, want) >= 0
	case pLe:
		return bytes.Compare(lo, want) > 0
	case pGt:
		return bytes.Compare(hi, want) <= 0
	case pGe:
		return bytes.Compare(hi, want) < 0
	}

	return false
}

// --- Level 1b: Coalesced XXH64 Split-Block Bloom Filter Pruning ---

const maxBloomSetValues = 64

type bloomTarget struct {
	leaf   *parquetpage.Leaf
	hashes []uint64
}

// collectBloomTargets extracts top-level AND equality / small-IN predicates
// whose columns can be tested against Parquet XXH64 split-block Bloom filters.
func collectBloomTargets(tree *predNode, schema *parquetpage.Schema, hasFieldIDs bool, dupNodes map[string][]*parquetpage.Node, icebergSchema *catalog.TableSchema) []bloomTarget {
	if tree == nil || schema == nil {
		return nil
	}
	var out []bloomTarget
	var walk func(n *predNode)
	walk = func(n *predNode) {
		if n == nil {
			return
		}
		if n.op == pAnd {
			for _, a := range n.args {
				walk(a)
			}

			return
		}
		if n.op != pEq && n.op != pIn {
			return
		}
		node, multi, _, absent := resolveLogicalNode(schema, hasFieldIDs, dupNodes, icebergSchema, n.path)
		if absent || len(multi) > 1 || node == nil || node.Shape != parquetpage.ShapeLeaf || node.Leaf == nil || node.Leaf.MaxRepLevel > 0 {
			return
		}
		leaf := node.Leaf
		var hashes []uint64
		switch n.op {
		case pEq:
			if h, ok := parquetBloomHash(n.lit, leaf); ok {
				hashes = []uint64{h}
			}
		case pIn:
			if n.vset != nil || len(n.set) == 0 || len(n.set) > maxBloomSetValues {
				return
			}
			hashes = make([]uint64, 0, len(n.set))
			for _, v := range n.set {
				h, ok := parquetBloomHash(v, leaf)
				if !ok {
					return
				}
				hashes = append(hashes, h)
			}
		}
		if len(hashes) > 0 {
			out = append(out, bloomTarget{leaf: leaf, hashes: hashes})
		}
	}
	walk(tree)

	return out
}

// parquetBloomHash computes the Parquet XXH64 hash matching the column's
// physical representation (Parquet spec: XXH64 over physical value bytes).
func parquetBloomHash(v exec.Value, leaf *parquetpage.Leaf) (uint64, bool) {
	var xxh bloom.XXH64
	switch leaf.Conv.Op {
	case parquetpage.OpString, parquetpage.OpUTF8:
		if v.Kind != vec.KindString {
			return 0, false
		}

		return xxh.Sum64(v.Bytes), true
	case parquetpage.OpUUID:
		if v.Kind != vec.KindString {
			return 0, false
		}
		raw, ok := parseUUIDBytes(v.Bytes)
		if !ok {
			return 0, false
		}

		return xxh.Sum64(raw[:]), true
	case parquetpage.OpHex:
		if v.Kind != vec.KindString {
			return 0, false
		}
		raw, err := hex.DecodeString(string(v.Bytes))
		if err != nil {
			return 0, false
		}
		if leaf.Conv.Physical == format.FixedLenByteArray && len(raw) != int(leaf.TypeLength) {
			return 0, false
		}

		return xxh.Sum64(raw), true
	case parquetpage.OpInt32:
		iv, ok := valueAsInt64(v)
		if !ok || iv < math.MinInt32 || iv > math.MaxInt32 {
			return 0, false
		}

		return xxh.Sum64Uint32(uint32(int32(iv))), true
	case parquetpage.OpUint32:
		iv, ok := valueAsInt64(v)
		if !ok || iv < 0 || iv > math.MaxUint32 {
			return 0, false
		}

		return xxh.Sum64Uint32(uint32(iv)), true
	case parquetpage.OpInt64:
		iv, ok := valueAsInt64(v)
		if !ok {
			return 0, false
		}

		return xxh.Sum64Uint64(uint64(iv)), true
	case parquetpage.OpUint64:
		iv, ok := valueAsInt64(v)
		if !ok || iv < 0 {
			return 0, false
		}

		return xxh.Sum64Uint64(uint64(iv)), true
	case parquetpage.OpFloat32:
		fv, ok := valueAsFloat64(v)
		if !ok {
			return 0, false
		}

		return xxh.Sum64Uint32(math.Float32bits(float32(fv))), true
	case parquetpage.OpFloat64:
		fv, ok := valueAsFloat64(v)
		if !ok {
			return 0, false
		}

		return xxh.Sum64Uint64(math.Float64bits(fv)), true
	}

	return 0, false
}

func parseUUIDBytes(b []byte) ([16]byte, bool) {
	var out [16]byte
	if len(b) == 36 && b[8] == '-' && b[13] == '-' && b[18] == '-' && b[23] == '-' {
		var hexBuf [32]byte
		copy(hexBuf[0:8], b[0:8])
		copy(hexBuf[8:12], b[9:13])
		copy(hexBuf[12:16], b[14:18])
		copy(hexBuf[16:20], b[19:23])
		copy(hexBuf[20:32], b[24:36])
		if _, err := hex.Decode(out[:], hexBuf[:]); err == nil {
			return out, true
		}
	} else if len(b) == 32 {
		if _, err := hex.Decode(out[:], b); err == nil {
			return out, true
		}
	}

	return out, false
}

// pruneRowGroupsBloom coalesces Bloom filter byte spans across all surviving
// row groups in one prefetch batch and prunes row groups whose XXH64
// split-block Bloom filters rule out all candidate values.
func pruneRowGroupsBloom(
	ctx context.Context,
	fh *openFileHandle,
	survivingRGs []int,
	targets []bloomTarget,
) ([]int, int, error) {
	if len(survivingRGs) == 0 || len(targets) == 0 {
		return survivingRGs, 0, nil
	}
	type bloomSpan struct {
		rgPos  int
		target int
		off    int64
		length int64
	}
	var spans []bloomSpan
	var prefetch []part.ByteRange
	fileSize := fh.meta.Size
	for pos, rgIdx := range survivingRGs {
		rg := &fh.meta.Meta.RowGroups[rgIdx]
		for ti, bt := range targets {
			if int(bt.leaf.ColIdx) >= len(rg.Columns) {
				continue
			}
			cm := &rg.Columns[bt.leaf.ColIdx].MetaData
			if cm.BloomFilterOffset <= 0 {
				continue
			}
			length := int64(cm.BloomFilterLength)
			if length <= 0 {
				// Parquet < 2.10 omits BloomFilterLength; probe up to 256 KiB bounded by EOF.
				length = min(int64(256<<10), fileSize-cm.BloomFilterOffset)
			}
			if length <= 0 || cm.BloomFilterOffset+length > fileSize {
				continue
			}
			spans = append(spans, bloomSpan{rgPos: pos, target: ti, off: cm.BloomFilterOffset, length: length})
			prefetch = append(prefetch, part.ByteRange{Off: cm.BloomFilterOffset, Len: length})
		}
	}
	if len(spans) == 0 {
		return survivingRGs, 0, nil
	}

	// Issue 1 coalesced prefetch batch for all Bloom filters across surviving row groups.
	prefetchClassRanges(ctx, fh.src, prefetch, objstore.ClassIndex)

	pruned := make([]bool, len(survivingRGs))
	for _, sp := range spans {
		if pruned[sp.rgPos] {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		var view part.SectionView
		var err error
		if tr, ok := fh.src.(*cache.TieredReader); ok {
			view, err = tr.PinSectionClass(ctx, sp.off, sp.length, objstore.ClassIndex)
		} else {
			view, err = fh.src.PinRange(ctx, sp.off, sp.length)
		}
		if err != nil {
			// Conservative: do not fail query on optional Bloom filter read glitch unless canceled.
			if ctx.Err() != nil {
				return nil, 0, ctx.Err()
			}

			continue
		}
		mayContain := checkSplitBlockBloomBytes(view.Data, targets[sp.target].hashes)
		view.Release()
		if !mayContain {
			pruned[sp.rgPos] = true
		}
	}

	out := survivingRGs[:0]
	prunedCount := 0
	for pos, rgIdx := range survivingRGs {
		if pruned[pos] {
			prunedCount++
		} else {
			out = append(out, rgIdx)
		}
	}

	return out, prunedCount, nil
}

// checkSplitBlockBloomBytes decodes the Thrift Compact BloomFilterHeader
// directly from raw with zero heap allocations and tests hashes against the
// XXH64 split-block filter bitset.
func checkSplitBlockBloomBytes(raw []byte, hashes []uint64) bool {
	if len(raw) < 4 {
		return true
	}
	numBytes, hdrLen, ok := parseBloomHeaderFast(raw)
	if !ok {
		// Conservative fallback to full thrift decoder for non-standard headers.
		br := bytes.NewReader(raw)
		proto := new(thrift.CompactProtocol)
		dec := thrift.NewDecoder(proto.NewReader(br))
		var hdr format.BloomFilterHeader
		if err := dec.Decode(&hdr); err != nil {
			return true
		}
		_, isSplitBlock := hdr.Algorithm.Value.(*format.SplitBlockAlgorithm)
		_, isXXH := hdr.Hash.Value.(*format.XxHash)
		_, isUncomp := hdr.Compression.Value.(*format.BloomFilterUncompressed)
		if !isSplitBlock || !isXXH || !isUncomp {
			return true
		}
		numBytes = int(hdr.NumBytes)
		hdrLen = len(raw) - br.Len()
	}
	if numBytes <= 0 || hdrLen+numBytes > len(raw) || numBytes%bloom.BlockSize != 0 {
		return true
	}
	filter := bloom.MakeSplitBlockFilter(raw[hdrLen : hdrLen+numBytes])
	for _, h := range hashes {
		if filter.Check(h) {
			return true
		}
	}

	return false
}

// parseBloomHeaderFast parses the standard Parquet Thrift Compact
// BloomFilterHeader (field 1: numBytes i32, field 2: SplitBlockAlgorithm,
// field 3: XxHash, field 4: Uncompressed) without heap allocations.
func parseBloomHeaderFast(b []byte) (numBytes int, hdrLen int, ok bool) {
	pos := 0
	var fieldID int16
	var hasSplitBlock, hasXXH, hasUncomp bool
	for pos < len(b) {
		tag := b[pos]
		pos++
		if tag == 0 {
			if numBytes > 0 && hasSplitBlock && hasXXH && hasUncomp {
				return numBytes, pos, true
			}

			return 0, 0, false
		}
		delta := int16(tag >> 4)
		ftype := tag & 0x0F
		if delta != 0 {
			fieldID += delta
		} else {
			u, n := binary.Uvarint(b[pos:])
			if n <= 0 {
				return 0, 0, false
			}
			pos += n
			fieldID = int16(int64(u>>1) ^ -int64(u&1))
		}
		switch fieldID {
		case 1: // numBytes (I32 = 5)
			if ftype != 5 {
				return 0, 0, false
			}
			u, n := binary.Uvarint(b[pos:])
			if n <= 0 {
				return 0, 0, false
			}
			pos += n
			numBytes = int(int32(u>>1) ^ -int32(u&1))
		case 2, 3, 4: // union struct (STRUCT = 12) holding empty field-1 struct
			if ftype != 12 {
				return 0, 0, false
			}
			// Union contains field 1 (delta=1, type=STRUCT=12 -> 0x1C), empty struct stop (0x00), union stop (0x00).
			if pos+3 > len(b) || b[pos] != 0x1C || b[pos+1] != 0x00 || b[pos+2] != 0x00 {
				return 0, 0, false
			}
			pos += 3
			switch fieldID {
			case 2:
				hasSplitBlock = true
			case 3:
				hasXXH = true
			case 4:
				hasUncomp = true
			}
		default:
			return 0, 0, false
		}
	}

	return 0, 0, false
}

// --- Level 2: ColumnIndex / OffsetIndex Page Pruning & Pure-Dict Check ---

// rowInterval represents an inclusive-exclusive [start, end) row range within
// a single Parquet RowGroup.
type rowInterval struct {
	start uint32
	end   uint32
}

// isPureDictChunk reports whether colMeta's EncodingStats prove every data page
// in the column chunk is dictionary-encoded and a dictionary page precedes the
// first data page.
func isPureDictChunk(cm *format.ColumnMetaData) bool {
	if cm == nil || cm.DictionaryPageOffset <= 0 || cm.DataPageOffset <= cm.DictionaryPageOffset {
		return false
	}
	if len(cm.EncodingStats) == 0 {
		return false
	}
	hasDictPage := false
	hasDictData := false
	for _, es := range cm.EncodingStats {
		switch es.PageType {
		case format.DictionaryPage:
			if es.Count > 0 {
				hasDictPage = true
			}
		case format.DataPage, format.DataPageV2:
			if es.Count <= 0 {
				continue
			}
			//nolint:staticcheck // Parquet v1 data pages use PLAIN_DICTIONARY.
			if es.Encoding == format.RLEDictionary || es.Encoding == format.PlainDictionary {
				hasDictData = true
			} else {
				// At least one data page fell back to non-dictionary encoding.
				return false
			}
		}
	}

	return hasDictPage && hasDictData
}

// prefetchPageIndexes coalesces ColumnIndex and OffsetIndex byte spans for the
// needed leaf columns across all surviving row groups into a single prefetch
// call and populates CachedFileMeta's page-index cache.
func prefetchPageIndexes(
	ctx context.Context,
	fh *openFileHandle,
	survivingRGs []int,
	neededLeaves []uint32,
) error {
	if len(survivingRGs) == 0 || len(neededLeaves) == 0 {
		return nil
	}
	type idxReq struct {
		rgIdx   uint32
		leafCol uint32
		colOff  int64
		colLen  int32
		offOff  int64
		offLen  int32
	}
	var reqs []idxReq
	var prefetch []part.ByteRange
	for _, rgIdx := range survivingRGs {
		rg := &fh.meta.Meta.RowGroups[rgIdx]
		for _, leafCol := range neededLeaves {
			if int(leafCol) >= len(rg.Columns) {
				continue
			}
			if existing, ok := fh.meta.getChunkIndex(uint32(rgIdx), leafCol); ok && existing.ColChecked && existing.OffChecked {
				continue
			}
			cc := &rg.Columns[leafCol]
			var r idxReq
			r.rgIdx = uint32(rgIdx)
			r.leafCol = leafCol
			hasAny := false
			if cc.ColumnIndexOffset > 0 && cc.ColumnIndexLength > 0 {
				r.colOff, r.colLen = cc.ColumnIndexOffset, cc.ColumnIndexLength
				prefetch = append(prefetch, part.ByteRange{Off: r.colOff, Len: int64(r.colLen)})
				hasAny = true
			}
			if cc.OffsetIndexOffset > 0 && cc.OffsetIndexLength > 0 {
				r.offOff, r.offLen = cc.OffsetIndexOffset, cc.OffsetIndexLength
				prefetch = append(prefetch, part.ByteRange{Off: r.offOff, Len: int64(r.offLen)})
				hasAny = true
			}
			if hasAny {
				reqs = append(reqs, r)
			} else {
				fh.meta.putChunkIndex(uint32(rgIdx), leafCol, &PageIndexEntry{
					ColChecked: true,
					OffChecked: true,
				})
			}
		}
	}
	if len(reqs) == 0 {
		return nil
	}

	// Coalesce all ColumnIndex + OffsetIndex reads into 1 prefetch batch.
	prefetchClassRanges(ctx, fh.src, prefetch, objstore.ClassIndex)

	proto := new(thrift.CompactProtocol)
	for _, r := range reqs {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry := &PageIndexEntry{ColChecked: true, OffChecked: true}
		if r.colOff > 0 && r.colLen > 0 {
			var view part.SectionView
			var err error
			if tr, ok := fh.src.(*cache.TieredReader); ok {
				view, err = tr.PinSectionClass(ctx, r.colOff, int64(r.colLen), objstore.ClassIndex)
			} else {
				view, err = fh.src.PinRange(ctx, r.colOff, int64(r.colLen))
			}
			if err != nil {
				return err
			}
			ci := new(format.ColumnIndex)
			if uErr := thrift.Unmarshal(proto, view.Data, ci); uErr == nil {
				entry.ColIndex = ci
			}
			view.Release()
		}
		if r.offOff > 0 && r.offLen > 0 {
			var view part.SectionView
			var err error
			if tr, ok := fh.src.(*cache.TieredReader); ok {
				view, err = tr.PinSectionClass(ctx, r.offOff, int64(r.offLen), objstore.ClassIndex)
			} else {
				view, err = fh.src.PinRange(ctx, r.offOff, int64(r.offLen))
			}
			if err != nil {
				return err
			}
			oi := new(format.OffsetIndex)
			if uErr := thrift.Unmarshal(proto, view.Data, oi); uErr == nil {
				entry.OffIndex = oi
			}
			view.Release()
		}
		fh.meta.putChunkIndex(r.rgIdx, r.leafCol, entry)
	}

	return nil
}

// pruneRowGroupPages evaluates ColumnIndex page min/max/null stats against
// tree and _time bounds, returning the sorted, merged surviving row intervals
// within rgIdx (and the number of pages pruned).
func pruneRowGroupPages(
	fh *openFileHandle,
	rgIdx int,
	timeLeaf *parquetpage.Leaf,
	icebergSchema *catalog.TableSchema,
	tree *predNode,
	minT, maxT int64,
	hasMinT, hasMaxT bool,
) ([]rowInterval, int) {
	rg := &fh.meta.Meta.RowGroups[rgIdx]
	numRows := uint32(rg.NumRows)
	if numRows == 0 {
		return nil, 0
	}
	surviving := []rowInterval{{start: 0, end: numRows}}
	pagesSkipped := 0

	// Apply _time bounds on timeLeaf's ColumnIndex if available.
	if (hasMinT || hasMaxT) && timeLeaf != nil {
		if ivs, skipped, ok := evalTimePageIndex(fh, uint32(rgIdx), timeLeaf, numRows, minT, maxT, hasMinT, hasMaxT); ok {
			pagesSkipped += skipped
			surviving = intersectRowIntervals(surviving, ivs)
			if len(surviving) == 0 {
				return nil, pagesSkipped
			}
		}
	}

	if tree == nil {
		return surviving, pagesSkipped
	}

	// Evaluate top-level AND conjuncts against ColumnIndex/OffsetIndex.
	var walkAnd func(n *predNode)
	walkAnd = func(n *predNode) {
		if n == nil || len(surviving) == 0 {
			return
		}
		if n.op == pAnd {
			for _, a := range n.args {
				walkAnd(a)
			}

			return
		}
		ivs, skipped, ok := evalPredPageIndex(fh, uint32(rgIdx), timeLeaf, icebergSchema, n, numRows)
		if !ok {
			return
		}
		pagesSkipped += skipped
		surviving = intersectRowIntervals(surviving, ivs)
	}
	walkAnd(tree)

	return surviving, pagesSkipped
}

func evalTimePageIndex(
	fh *openFileHandle,
	rgIdx uint32,
	timeLeaf *parquetpage.Leaf,
	numRows uint32,
	minT, maxT int64,
	hasMinT, hasMaxT bool,
) ([]rowInterval, int, bool) {
	entry, ok := fh.meta.getChunkIndex(rgIdx, timeLeaf.ColIdx)
	if !ok || entry.ColIndex == nil || entry.OffIndex == nil {
		return nil, 0, false
	}
	ci, oi := entry.ColIndex, entry.OffIndex
	nPages := len(oi.PageLocations)
	if nPages == 0 || len(ci.NullPages) != nPages || len(ci.MinValues) != nPages || len(ci.MaxValues) != nPages {
		return nil, 0, false
	}
	var out []rowInterval
	skipped := 0
	for p := 0; p < nPages; p++ {
		if ci.NullPages[p] {
			skipped++

			continue
		}
		lo, ok1 := decodeRawAsTimeNanos(ci.MinValues[p], timeLeaf)
		hi, ok2 := decodeRawAsTimeNanos(ci.MaxValues[p], timeLeaf)
		if ok1 && ok2 && lo <= hi {
			if (hasMinT && hi < minT) || (hasMaxT && lo > maxT) {
				skipped++

				continue
			}
		}
		out = appendPageRowInterval(out, oi, p, numRows)
	}

	return out, skipped, true
}

func evalPredPageIndex(
	fh *openFileHandle,
	rgIdx uint32,
	timeLeaf *parquetpage.Leaf,
	icebergSchema *catalog.TableSchema,
	n *predNode,
	numRows uint32,
) ([]rowInterval, int, bool) {
	if n.op == pOr {
		// Union surviving intervals across OR children if all children are indexable.
		var union []rowInterval
		for _, a := range n.args {
			sub, _, ok := evalPredPageIndex(fh, rgIdx, timeLeaf, icebergSchema, a, numRows)
			if !ok {
				return nil, 0, false
			}
			union = append(union, sub...)
		}

		return mergeRowIntervals(union), 0, true
	}
	var leaf *parquetpage.Leaf
	isTimeCol := false
	if n.path == part.TimePath && timeLeaf != nil {
		leaf = timeLeaf
		isTimeCol = true
	} else {
		node, multi, _, absent := resolveLogicalNode(fh.meta.Schema, fh.meta.HasFieldIDs, fh.meta.DupNodes, icebergSchema, n.path)
		if absent || len(multi) > 1 || node == nil || node.Shape != parquetpage.ShapeLeaf || node.Leaf == nil || node.Leaf.MaxRepLevel > 0 {
			return nil, 0, false
		}
		leaf = node.Leaf
	}
	entry, ok := fh.meta.getChunkIndex(rgIdx, leaf.ColIdx)
	if !ok || entry.ColIndex == nil || entry.OffIndex == nil {
		return nil, 0, false
	}
	ci, oi := entry.ColIndex, entry.OffIndex
	nPages := len(oi.PageLocations)
	if nPages == 0 || len(ci.NullPages) != nPages || len(ci.MinValues) != nPages || len(ci.MaxValues) != nPages {
		return nil, 0, false
	}
	hasNullCounts := len(ci.NullCounts) == nPages
	var out []rowInterval
	skipped := 0
	for p := 0; p < nPages; p++ {
		if n.op == pIsNull {
			if hasNullCounts && ci.NullCounts[p] == 0 {
				skipped++

				continue
			}
			out = appendPageRowInterval(out, oi, p, numRows)

			continue
		}
		if ci.NullPages[p] {
			skipped++

			continue
		}
		if n.op == pIsNotNull {
			out = appendPageRowInterval(out, oi, p, numRows)

			continue
		}
		if len(ci.MinValues[p]) > 0 && len(ci.MaxValues[p]) > 0 &&
			pruneByRawBounds(n, leaf, isTimeCol, ci.MinValues[p], ci.MaxValues[p]) {
			skipped++

			continue
		}
		out = appendPageRowInterval(out, oi, p, numRows)
	}

	return out, skipped, true
}

func appendPageRowInterval(out []rowInterval, oi *format.OffsetIndex, p int, numRows uint32) []rowInterval {
	start := uint32(oi.PageLocations[p].FirstRowIndex)
	end := numRows
	if p+1 < len(oi.PageLocations) {
		end = uint32(oi.PageLocations[p+1].FirstRowIndex)
	}
	if start >= end {
		return out
	}
	if len(out) > 0 && out[len(out)-1].end == start {
		out[len(out)-1].end = end

		return out
	}

	return append(out, rowInterval{start: start, end: end})
}

func intersectRowIntervals(a, b []rowInterval) []rowInterval {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	var out []rowInterval
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		lo := max(a[i].start, b[j].start)
		hi := min(a[i].end, b[j].end)
		if lo < hi {
			out = append(out, rowInterval{start: lo, end: hi})
		}
		if a[i].end < b[j].end {
			i++
		} else {
			j++
		}
	}

	return out
}

func mergeRowIntervals(ivs []rowInterval) []rowInterval {
	if len(ivs) <= 1 {
		return ivs
	}
	slices.SortFunc(ivs, func(a, b rowInterval) int {
		if c := cmp.Compare(a.start, b.start); c != 0 {
			return c
		}

		return cmp.Compare(a.end, b.end)
	})
	out := ivs[:1]
	for _, cur := range ivs[1:] {
		last := &out[len(out)-1]
		if cur.start <= last.end {
			if cur.end > last.end {
				last.end = cur.end
			}
		} else {
			out = append(out, cur)
		}
	}

	return out
}
