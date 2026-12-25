package catalog

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
)

type pruneOp uint8

const (
	prAnd pruneOp = iota
	prOr
	prEq
	prNe
	prLt
	prLe
	prGt
	prGe
	prIn
	prIsNull
	prIsNotNull
)

type pruneLitKind uint8

const (
	litNull pruneLitKind = iota
	litBool
	litInt
	litFloat
	litString
	litTime // Unix nanoseconds
)

type pruneLit struct {
	kind pruneLitKind
	b    bool
	i    int64
	f    float64
	s    string
}

// PruneExpr is a normalized predicate tree built from ir.Expr and _time bounds
// for two-tier Iceberg manifest-list (partition summary) and data-file
// (partition value + column lower/upper bounds + null counts) pruning.
type PruneExpr struct {
	op   pruneOp
	col  string
	lit  pruneLit
	set  []pruneLit
	args []*PruneExpr
}

// BuildPruneExpr translates query ir.Expr predicates and optional _time bounds
// into a conservative Iceberg PruneExpr. Untranslatable predicates (regex,
// substring, UDFs) are omitted so pruning never produces false negatives.
func BuildPruneExpr(snap *TableSnapshot, opts LoadOptions) *PruneExpr {
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}
	var conjuncts []*PruneExpr
	for _, e := range opts.Predicate {
		if n := pruneFromIR(e, now); n != nil {
			conjuncts = append(conjuncts, n)
		}
	}

	// Map _time bounds onto the table's resolved timestamp column if present.
	if opts.HasMinTime || opts.HasMaxTime {
		if timeCol := resolveIcebergTimeColumn(snap, opts.TimeFields); timeCol != "" {
			if opts.HasMinTime {
				conjuncts = append(conjuncts, &PruneExpr{
					op:  prGe,
					col: timeCol,
					lit: pruneLit{kind: litTime, i: opts.MinTime},
				})
			}
			if opts.HasMaxTime {
				conjuncts = append(conjuncts, &PruneExpr{
					op:  prLe,
					col: timeCol,
					lit: pruneLit{kind: litTime, i: opts.MaxTime},
				})
			}
		}
	}

	if len(conjuncts) == 0 {
		return nil
	}
	if len(conjuncts) == 1 {
		return conjuncts[0]
	}

	return &PruneExpr{op: prAnd, args: conjuncts}
}

func resolveIcebergTimeColumn(snap *TableSnapshot, timeFields []string) string {
	if snap == nil || snap.Schema == nil {
		return ""
	}
	candidates := timeFields
	if len(candidates) == 0 {
		candidates = []string{
			part.TimePath,
			"Timestamp",
			"timestamp",
			"time",
			"TimeUnixNano",
			"observed_time_unix_nano",
			"eventTime",
			"event_time",
		}
	}
	for _, name := range candidates {
		if _, ok := snap.Schema.ByPath[name]; ok {
			return name
		}
	}
	for _, f := range snap.Schema.Fields {
		switch f.Type {
		case "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns", "date":
			return f.Path
		}
	}

	return ""
}

func pruneFromIR(e ir.Expr, now time.Time) *PruneExpr {
	if e == nil {
		return nil
	}
	switch x := e.(type) {
	case *ir.Binary:
		switch x.Op {
		case ir.OpAnd:
			l, r := pruneFromIR(x.L, now), pruneFromIR(x.R, now)
			if l != nil && r != nil {
				return &PruneExpr{op: prAnd, args: []*PruneExpr{l, r}}
			}
			if l != nil {
				return l
			}

			return r
		case ir.OpOr:
			l, r := pruneFromIR(x.L, now), pruneFromIR(x.R, now)
			if l != nil && r != nil {
				return &PruneExpr{op: prOr, args: []*PruneExpr{l, r}}
			}

			return nil
		case ir.OpEq, ir.OpNe, ir.OpLt, ir.OpLe, ir.OpGt, ir.OpGe:
			col, lit, flipped := extractColLit(x.L, x.R, now)
			if col == "" || lit.kind == litNull {
				return nil
			}
			op := mapIRBinaryOp(x.Op, flipped)

			return &PruneExpr{op: op, col: col, lit: lit}
		}
	case *ir.Unary:
		if x.Op == ir.OpNot {
			return negatePruneIR(x.X, now)
		}
	case *ir.InList:
		if fr, ok := x.X.(*ir.FieldRef); ok && !x.Not && len(x.List) > 0 {
			vals := make([]pruneLit, 0, len(x.List))
			for _, ve := range x.List {
				lit, lok := irToPruneLit(ve, now)
				if !lok || lit.kind == litNull {
					return nil
				}
				vals = append(vals, lit)
			}

			return &PruneExpr{op: prIn, col: fr.Name, set: vals}
		}
	case *ir.Call:
		if x.Func == nil || len(x.Args) != 1 {
			return nil
		}
		fr, ok := x.Args[0].(*ir.FieldRef)
		if !ok {
			return nil
		}
		switch strings.ToLower(x.Func.Name) {
		case "isnull":
			return &PruneExpr{op: prIsNull, col: fr.Name}
		case "isnotnull":
			return &PruneExpr{op: prIsNotNull, col: fr.Name}
		}
	}

	return nil
}

func negatePruneIR(e ir.Expr, now time.Time) *PruneExpr {
	switch x := e.(type) {
	case *ir.Call:
		if x.Func != nil && len(x.Args) == 1 {
			if fr, ok := x.Args[0].(*ir.FieldRef); ok {
				switch strings.ToLower(x.Func.Name) {
				case "isnull":
					return &PruneExpr{op: prIsNotNull, col: fr.Name}
				case "isnotnull":
					return &PruneExpr{op: prIsNull, col: fr.Name}
				}
			}
		}
	case *ir.Binary:
		if x.Op.IsComparison() {
			col, lit, flipped := extractColLit(x.L, x.R, now)
			if col != "" && lit.kind != litNull {
				return &PruneExpr{op: invertPruneOp(mapIRBinaryOp(x.Op, flipped)), col: col, lit: lit}
			}
		}
	}

	return nil
}

func extractColLit(a, b ir.Expr, now time.Time) (string, pruneLit, bool) {
	if fr, ok := a.(*ir.FieldRef); ok {
		if lit, lok := irToPruneLit(b, now); lok {
			return fr.Name, lit, false
		}
	}
	if fr, ok := b.(*ir.FieldRef); ok {
		if lit, lok := irToPruneLit(a, now); lok {
			return fr.Name, lit, true
		}
	}

	return "", pruneLit{}, false
}

func irToPruneLit(e ir.Expr, now time.Time) (pruneLit, bool) {
	switch x := e.(type) {
	case *ir.Literal:
		switch v := x.V.(type) {
		case bool:
			return pruneLit{kind: litBool, b: v}, true
		case int64:
			return pruneLit{kind: litInt, i: v}, true
		case float64:
			return pruneLit{kind: litFloat, f: v}, true
		case string:
			return pruneLit{kind: litString, s: v}, true
		case time.Time:
			return pruneLit{kind: litTime, i: v.UTC().UnixNano()}, true
		default:
			return pruneLit{kind: litNull}, false
		}
	case *ir.RelativeTime:
		if x.Bound == nil {
			return pruneLit{kind: litNull}, false
		}
		tm := x.Bound.Resolve(now)

		return pruneLit{kind: litTime, i: tm.UTC().UnixNano()}, true
	default:
		return pruneLit{}, false
	}
}

func mapIRBinaryOp(op ir.BinaryOp, flipped bool) pruneOp {
	switch op {
	case ir.OpEq:
		return prEq
	case ir.OpNe:
		return prNe
	case ir.OpLt:
		if flipped {
			return prGt
		}

		return prLt
	case ir.OpLe:
		if flipped {
			return prGe
		}

		return prLe
	case ir.OpGt:
		if flipped {
			return prLt
		}

		return prGt
	default: // OpGe
		if flipped {
			return prLe
		}

		return prGe
	}
}

func invertPruneOp(op pruneOp) pruneOp {
	switch op {
	case prEq:
		return prNe
	case prNe:
		return prEq
	case prLt:
		return prGe
	case prLe:
		return prGt
	case prGt:
		return prLe
	case prGe:
		return prLt
	default:
		return op
	}
}

// --- Iceberg Spec Appendix B: Murmur3-32 x86 Hash & Partition Transforms ---

// Murmur3Hash32 computes the 32-bit x86 MurmurHash3 (seed 0) specified by
// Apache Iceberg Spec Appendix B for bucket[N] partition transforms.
func Murmur3Hash32(data []byte) int32 {
	const (
		c1 uint32 = 0xcc9e2d51
		c2 uint32 = 0x1b873593
	)
	var h1 uint32
	n := len(data)
	nblocks := n / 4
	for i := range nblocks {
		k1 := binary.LittleEndian.Uint32(data[i*4:])
		k1 *= c1
		k1 = bits.RotateLeft32(k1, 15)
		k1 *= c2
		h1 ^= k1
		h1 = bits.RotateLeft32(h1, 13)
		h1 = h1*5 + 0xe6546b64
	}
	tail := data[nblocks*4:]
	var k1 uint32
	switch len(tail) {
	case 3:
		k1 ^= uint32(tail[2]) << 16
		fallthrough
	case 2:
		k1 ^= uint32(tail[1]) << 8
		fallthrough
	case 1:
		k1 ^= uint32(tail[0])
		k1 *= c1
		k1 = bits.RotateLeft32(k1, 15)
		k1 *= c2
		h1 ^= k1
	}
	h1 ^= uint32(n)
	h1 ^= h1 >> 16
	h1 *= 0x85ebca6b
	h1 ^= h1 >> 13
	h1 *= 0xc2b2ae35
	h1 ^= h1 >> 16

	return int32(h1)
}

// iceVal represents a decoded Iceberg scalar value used for partition transform
// evaluation and lower_bounds/upper_bounds comparisons.
type iceValKind uint8

const (
	ivNone iceValKind = iota
	ivBool
	ivInt // int, long, date (days), time (micros), timestamp (micros), timestamp_ns (nanos)
	ivFloat
	ivString
	ivBytes // binary, fixed, uuid
	ivDecimal
)

type iceVal struct {
	kind  iceValKind
	b     bool
	i     int64
	f     float64
	s     string
	raw   []byte
	dec   *big.Int // unscaled decimal value
	scale int32
}

func compareIceVal(a, b iceVal) (int, bool) {
	if a.kind == ivNone || b.kind == ivNone {
		return 0, false
	}
	if a.kind == b.kind {
		switch a.kind {
		case ivBool:
			switch {
			case a.b == b.b:
				return 0, true
			case !a.b && b.b:
				return -1, true
			default:
				return 1, true
			}
		case ivInt:
			switch {
			case a.i < b.i:
				return -1, true
			case a.i > b.i:
				return 1, true
			default:
				return 0, true
			}
		case ivFloat:
			if math.IsNaN(a.f) || math.IsNaN(b.f) {
				return 0, false
			}
			switch {
			case a.f < b.f:
				return -1, true
			case a.f > b.f:
				return 1, true
			default:
				return 0, true
			}
		case ivString:
			return strings.Compare(a.s, b.s), true
		case ivBytes:
			return bytes.Compare(a.raw, b.raw), true
		case ivDecimal:
			if a.dec == nil || b.dec == nil || a.scale != b.scale {
				return 0, false
			}

			return a.dec.Cmp(b.dec), true
		}
	}
	// Cross-numeric comparison (int vs float).
	if a.kind == ivInt && b.kind == ivFloat {
		if math.IsNaN(b.f) {
			return 0, false
		}
		af := float64(a.i)
		switch {
		case af < b.f:
			return -1, true
		case af > b.f:
			return 1, true
		default:
			return 0, true
		}
	}
	if a.kind == ivFloat && b.kind == ivInt {
		if math.IsNaN(a.f) {
			return 0, false
		}
		bf := float64(b.i)
		switch {
		case a.f < bf:
			return -1, true
		case a.f > bf:
			return 1, true
		default:
			return 0, true
		}
	}

	return 0, false
}

// decodeIcebergBinary decodes Iceberg Spec Appendix D single-value binary
// serialization (used in lower_bounds, upper_bounds, and field_summary bounds).
// fieldType must already be normalized lowercase (as produced by parseTableSchema).
func decodeIcebergBinary(b []byte, fieldType string, decScale int32) (iceVal, bool) {
	if b == nil {
		return iceVal{}, false
	}
	switch {
	case fieldType == "boolean":
		if len(b) < 1 {
			return iceVal{}, false
		}

		return iceVal{kind: ivBool, b: b[0] != 0}, true
	case fieldType == "int" || fieldType == "date":
		if len(b) < 4 {
			return iceVal{}, false
		}

		return iceVal{kind: ivInt, i: int64(int32(binary.LittleEndian.Uint32(b[:4])))}, true
	case fieldType == "long" || fieldType == "time" || fieldType == "timestamp" || fieldType == "timestamptz" || fieldType == "timestamp_ns" || fieldType == "timestamptz_ns":
		if len(b) < 8 {
			return iceVal{}, false
		}

		return iceVal{kind: ivInt, i: int64(binary.LittleEndian.Uint64(b[:8]))}, true
	case fieldType == "float":
		if len(b) < 4 {
			return iceVal{}, false
		}

		return iceVal{kind: ivFloat, f: float64(math.Float32frombits(binary.LittleEndian.Uint32(b[:4])))}, true
	case fieldType == "double":
		if len(b) < 8 {
			return iceVal{}, false
		}

		return iceVal{kind: ivFloat, f: math.Float64frombits(binary.LittleEndian.Uint64(b[:8]))}, true
	case fieldType == "string":
		return iceVal{kind: ivString, s: string(b)}, true
	case fieldType == "binary" || fieldType == "uuid" || strings.HasPrefix(fieldType, "fixed["):
		return iceVal{kind: ivBytes, raw: b}, true
	case strings.HasPrefix(fieldType, "decimal("):
		var bi big.Int
		small, fits := parquetpage.TwosComplement(b, &bi)
		if fits {
			bi.SetInt64(small)
		}

		return iceVal{kind: ivDecimal, dec: &bi, scale: decScale}, true
	default:
		return iceVal{}, false
	}
}

// partitionResultType returns the Iceberg result type of applying pf's
// transform to a source column of type srcType.
func partitionResultType(pf PartitionField, srcType string) string {
	switch pf.Kind {
	case TransformIdentity, TransformTruncate:
		return srcType
	case TransformYear, TransformMonth, TransformDay, TransformHour, TransformBucket:
		return "int"
	default:
		return ""
	}
}

// literalToSourceVal converts a query pruneLit into an iceVal in the domain of
// Iceberg column sf.
func literalToSourceVal(lit pruneLit, sf *SchemaField) (iceVal, bool) {
	if sf == nil || lit.kind == litNull {
		return iceVal{}, false
	}
	t := sf.Type
	switch {
	case t == "boolean":
		if lit.kind == litBool {
			return iceVal{kind: ivBool, b: lit.b}, true
		}
	case t == "int" || t == "long":
		switch lit.kind {
		case litInt:
			return iceVal{kind: ivInt, i: lit.i}, true
		case litFloat:
			if math.Trunc(lit.f) == lit.f && !math.IsNaN(lit.f) && !math.IsInf(lit.f, 0) {
				return iceVal{kind: ivInt, i: int64(lit.f)}, true
			}

			return iceVal{kind: ivFloat, f: lit.f}, true
		case litString:
			if v, err := strconv.ParseInt(lit.s, 10, 64); err == nil {
				return iceVal{kind: ivInt, i: v}, true
			}
		}
	case t == "float" || t == "double":
		switch lit.kind {
		case litFloat:
			return iceVal{kind: ivFloat, f: lit.f}, true
		case litInt:
			return iceVal{kind: ivFloat, f: float64(lit.i)}, true
		case litString:
			if v, err := strconv.ParseFloat(lit.s, 64); err == nil {
				return iceVal{kind: ivFloat, f: v}, true
			}
		}
	case t == "string":
		if lit.kind == litString {
			return iceVal{kind: ivString, s: lit.s}, true
		}
	case t == "uuid":
		if lit.kind == litString {
			cleaned := strings.ReplaceAll(lit.s, "-", "")
			if len(cleaned) == 32 {
				if b, err := hex.DecodeString(cleaned); err == nil && len(b) == 16 {
					return iceVal{kind: ivBytes, raw: b}, true
				}
			}
		}
	case t == "binary" || strings.HasPrefix(t, "fixed["):
		if lit.kind == litString {
			if b, err := hex.DecodeString(lit.s); err == nil {
				return iceVal{kind: ivBytes, raw: b}, true
			}

			return iceVal{kind: ivBytes, raw: []byte(lit.s)}, true
		}
	case t == "date":
		switch lit.kind {
		case litInt:
			return iceVal{kind: ivInt, i: lit.i}, true
		case litTime:
			days, _ := parquetpage.FloorDiv(lit.i, 86400e9)

			return iceVal{kind: ivInt, i: days}, true
		case litString:
			if tm, err := time.Parse("2006-01-02", lit.s); err == nil {
				days, _ := parquetpage.FloorDiv(tm.UTC().Unix(), 86400)

				return iceVal{kind: ivInt, i: days}, true
			}
			if tm, err := parseIcebergTimestampJSON(lit.s); err == nil {
				days, _ := parquetpage.FloorDiv(tm.UTC().Unix(), 86400)

				return iceVal{kind: ivInt, i: days}, true
			}
		}
	case t == "timestamp" || t == "timestamptz":
		switch lit.kind {
		case litTime:
			us, _ := parquetpage.FloorDiv(lit.i, 1e3)

			return iceVal{kind: ivInt, i: us}, true
		case litInt:
			// Distinguish nanoseconds vs microseconds when literal is integer?
			// Treat raw integer literal as microseconds in Iceberg timestamp domain.
			return iceVal{kind: ivInt, i: lit.i}, true
		case litString:
			if tm, err := parseIcebergTimestampJSON(lit.s); err == nil {
				us, _ := parquetpage.FloorDiv(tm.UTC().UnixNano(), 1e3)

				return iceVal{kind: ivInt, i: us}, true
			}
		}
	case t == "timestamp_ns" || t == "timestamptz_ns":
		switch lit.kind {
		case litTime, litInt:
			return iceVal{kind: ivInt, i: lit.i}, true
		case litString:
			if tm, err := parseIcebergTimestampJSON(lit.s); err == nil {
				return iceVal{kind: ivInt, i: tm.UTC().UnixNano()}, true
			}
		}
	case strings.HasPrefix(t, "decimal("):
		if bi, ok := parseDecimalLiteral(lit, sf.DecimalScale); ok {
			return iceVal{kind: ivDecimal, dec: bi, scale: sf.DecimalScale}, true
		}
	}

	return iceVal{}, false
}

func parseDecimalLiteral(lit pruneLit, scale int32) (*big.Int, bool) {
	var s string
	switch lit.kind {
	case litInt:
		s = strconv.FormatInt(lit.i, 10)
	case litFloat:
		if math.IsNaN(lit.f) || math.IsInf(lit.f, 0) {
			return nil, false
		}
		s = strconv.FormatFloat(lit.f, 'f', -1, 64)
	case litString:
		s = strings.TrimSpace(lit.s)
	default:
		return nil, false
	}
	if s == "" {
		return nil, false
	}
	neg := false
	if s[0] == '-' {
		neg = true
		s = s[1:]
	} else if s[0] == '+' {
		s = s[1:]
	}
	intPart, fracPart, _ := strings.Cut(s, ".")
	if intPart == "" {
		intPart = "0"
	}
	if len(fracPart) > int(scale) {
		return nil, false
	}
	for len(fracPart) < int(scale) {
		fracPart += "0"
	}
	bi, ok := new(big.Int).SetString(intPart+fracPart, 10)
	if !ok {
		return nil, false
	}
	if neg {
		bi.Neg(bi)
	}

	return bi, true
}

// ApplyPartitionTransform computes Iceberg partition transform pf on a source
// iceVal of normalized lowercase Iceberg type srcType.
func ApplyPartitionTransform(pf PartitionField, srcType string, v iceVal) (iceVal, bool) {
	if v.kind == ivNone {
		return iceVal{}, false
	}
	t := srcType
	switch pf.Kind {
	case TransformIdentity:
		return v, true
	case TransformVoid:
		return iceVal{}, false
	case TransformYear:
		tm, ok := iceValToTime(t, v)
		if !ok {
			return iceVal{}, false
		}

		return iceVal{kind: ivInt, i: int64(tm.UTC().Year() - 1970)}, true
	case TransformMonth:
		tm, ok := iceValToTime(t, v)
		if !ok {
			return iceVal{}, false
		}
		u := tm.UTC()

		return iceVal{kind: ivInt, i: int64((u.Year()-1970)*12 + int(u.Month()) - 1)}, true
	case TransformDay:
		switch t {
		case "date":
			if v.kind == ivInt {
				return v, true
			}
		case "timestamp", "timestamptz":
			if v.kind == ivInt {
				days, _ := parquetpage.FloorDiv(v.i, 86400e6)

				return iceVal{kind: ivInt, i: days}, true
			}
		case "timestamp_ns", "timestamptz_ns":
			if v.kind == ivInt {
				days, _ := parquetpage.FloorDiv(v.i, 86400e9)

				return iceVal{kind: ivInt, i: days}, true
			}
		}

		return iceVal{}, false
	case TransformHour:
		switch t {
		case "timestamp", "timestamptz":
			if v.kind == ivInt {
				hrs, _ := parquetpage.FloorDiv(v.i, 3600e6)

				return iceVal{kind: ivInt, i: hrs}, true
			}
		case "timestamp_ns", "timestamptz_ns":
			if v.kind == ivInt {
				hrs, _ := parquetpage.FloorDiv(v.i, 3600e9)

				return iceVal{kind: ivInt, i: hrs}, true
			}
		}

		return iceVal{}, false
	case TransformBucket:
		if pf.Arg <= 0 {
			return iceVal{}, false
		}
		hashBytes, ok := encodeForBucketHash(t, v)
		if !ok {
			return iceVal{}, false
		}
		h := Murmur3Hash32(hashBytes)
		b := (h & 0x7FFFFFFF) % int32(pf.Arg)

		return iceVal{kind: ivInt, i: int64(b)}, true
	case TransformTruncate:
		if pf.Arg <= 0 {
			return iceVal{}, false
		}
		w := int64(pf.Arg)
		switch {
		case (t == "int" || t == "long") && v.kind == ivInt:
			rem := ((v.i % w) + w) % w

			return iceVal{kind: ivInt, i: v.i - rem}, true
		case t == "string" && v.kind == ivString:
			return iceVal{kind: ivString, s: truncateUTF8Runes(v.s, pf.Arg)}, true
		case t == "binary" && v.kind == ivBytes:
			if len(v.raw) <= pf.Arg {
				return v, true
			}

			return iceVal{kind: ivBytes, raw: v.raw[:pf.Arg]}, true
		case strings.HasPrefix(t, "decimal(") && v.kind == ivDecimal && v.dec != nil:
			bw := big.NewInt(w)
			rem := new(big.Int).Mod(v.dec, bw)
			if rem.Sign() < 0 {
				rem.Add(rem, bw)
			}
			trunc := new(big.Int).Sub(v.dec, rem)

			return iceVal{kind: ivDecimal, dec: trunc, scale: v.scale}, true
		}

		return iceVal{}, false
	default:
		return iceVal{}, false
	}
}

func iceValToTime(srcType string, v iceVal) (time.Time, bool) {
	if v.kind != ivInt {
		return time.Time{}, false
	}
	switch srcType {
	case "date":
		return time.Unix(v.i*86400, 0).UTC(), true
	case "timestamp", "timestamptz":
		secs, us := parquetpage.FloorDiv(v.i, 1e6)

		return time.Unix(secs, us*1e3).UTC(), true
	case "timestamp_ns", "timestamptz_ns":
		secs, ns := parquetpage.FloorDiv(v.i, 1e9)

		return time.Unix(secs, ns).UTC(), true
	default:
		return time.Time{}, false
	}
}

func encodeForBucketHash(srcType string, v iceVal) ([]byte, bool) {
	switch {
	case (srcType == "int" || srcType == "long" || srcType == "date" ||
		srcType == "time" || srcType == "timestamp" || srcType == "timestamptz" ||
		srcType == "timestamp_ns" || srcType == "timestamptz_ns") && v.kind == ivInt:
		// Iceberg Appendix B: int and date are widened to 64-bit little-endian long before hashing.
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v.i))

		return buf[:], true
	case srcType == "string" && v.kind == ivString:
		return []byte(v.s), true
	case (srcType == "binary" || srcType == "uuid" || strings.HasPrefix(srcType, "fixed[")) && v.kind == ivBytes:
		return v.raw, true
	case strings.HasPrefix(srcType, "decimal(") && v.kind == ivDecimal && v.dec != nil:
		return bigIntToMinimalTwosComplement(v.dec), true
	default:
		return nil, false
	}
}

func bigIntToMinimalTwosComplement(x *big.Int) []byte {
	if x.Sign() == 0 {
		return []byte{0}
	}
	if x.Sign() > 0 {
		b := x.Bytes()
		if b[0]&0x80 != 0 {
			out := make([]byte, len(b)+1)
			copy(out[1:], b)

			return out
		}

		return b
	}
	// Negative: compute 2^(8*k) + x with minimal byte width k so top bit is 1.
	abs := new(big.Int).Neg(x)
	k := len(abs.Bytes())
	// Check if x == -2^(8*k-1) fits in k bytes, else k+1.
	limit := new(big.Int).Lsh(big.NewInt(1), uint(8*k-1))
	if abs.Cmp(limit) > 0 {
		k++
	}
	twoPow := new(big.Int).Lsh(big.NewInt(1), uint(8*k))
	twos := new(big.Int).Add(twoPow, x)
	raw := twos.Bytes()
	if len(raw) == k {
		return raw
	}
	out := make([]byte, k)
	copy(out[k-len(raw):], raw)

	return out
}

func truncateUTF8Runes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	if len(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}

	return s
}

// --- Tier 1: Manifest List Partition Summary Pruning ---

type fieldSummary struct {
	ContainsNull bool
	ContainsNaN  bool
	HasNaN       bool
	LowerBound   []byte
	UpperBound   []byte
}

// pruneManifestListEntry returns true if the manifest with partition spec spec
// and partition field summaries summaries is guaranteed to hold zero rows
// matching expr.
func pruneManifestListEntry(expr *PruneExpr, schema *TableSchema, spec PartitionSpec, summaries []fieldSummary) bool {
	if expr == nil || schema == nil || len(spec.Fields) == 0 || len(summaries) == 0 {
		return false
	}

	return evalTier1Expr(expr, schema, spec, summaries)
}

func evalTier1Expr(e *PruneExpr, schema *TableSchema, spec PartitionSpec, summaries []fieldSummary) bool {
	if e == nil {
		return false
	}
	switch e.op {
	case prAnd:
		for _, a := range e.args {
			if evalTier1Expr(a, schema, spec, summaries) {
				return true
			}
		}

		return false
	case prOr:
		if len(e.args) == 0 {
			return false
		}
		for _, a := range e.args {
			if !evalTier1Expr(a, schema, spec, summaries) {
				return false
			}
		}

		return true
	}

	sf := schema.ByPath[e.col]
	if sf == nil {
		return false
	}
	for i, pf := range spec.Fields {
		if pf.SourceID != sf.ID || i >= len(summaries) {
			continue
		}
		if pruneFieldSummary(e, sf, pf, summaries[i]) {
			return true
		}
	}

	return false
}

func pruneFieldSummary(e *PruneExpr, sf *SchemaField, pf PartitionField, sum fieldSummary) bool {
	if pf.Kind == TransformVoid || pf.Kind == TransformUnknown {
		return false
	}
	allNull := sum.ContainsNull && sum.LowerBound == nil && sum.UpperBound == nil
	switch e.op {
	case prIsNull:
		return !sum.ContainsNull
	case prIsNotNull:
		return allNull
	}
	if allNull {
		// Comparisons (=, !=, <, <=, >, >=, IN) evaluate false on NULL.
		return true
	}

	partType := partitionResultType(pf, sf.Type)
	lb, hasLB := decodeIcebergBinary(sum.LowerBound, partType, sf.DecimalScale)
	ub, hasUB := decodeIcebergBinary(sum.UpperBound, partType, sf.DecimalScale)
	if !hasLB && !hasUB {
		return false
	}

	if e.op == prIn {
		if len(e.set) == 0 {
			return true
		}
		for _, item := range e.set {
			sv, ok := literalToSourceVal(item, sf)
			if !ok {
				return false
			}
			tv, ok := ApplyPartitionTransform(pf, sf.Type, sv)
			if !ok {
				return false
			}
			if !valOutsideBounds(tv, lb, hasLB, ub, hasUB) {
				return false // at least one IN element might match
			}
		}

		return true
	}

	sv, ok := literalToSourceVal(e.lit, sf)
	if !ok {
		return false
	}
	tv, ok := ApplyPartitionTransform(pf, sf.Type, sv)
	if !ok {
		return false
	}

	switch pf.Kind {
	case TransformIdentity:
		return pruneIdentityBounds(e.op, tv, lb, hasLB, ub, hasUB, sum.ContainsNull, sum.ContainsNaN)
	case TransformBucket:
		if e.op == prEq {
			return valOutsideBounds(tv, lb, hasLB, ub, hasUB)
		}

		return false
	case TransformYear, TransformMonth, TransformDay, TransformHour, TransformTruncate:
		// Monotonic (order-preserving) transforms: strict inequalities project
		// inclusively (col < x => T(col) <= T(x), col > x => T(col) >= T(x)).
		switch e.op {
		case prEq:
			return valOutsideBounds(tv, lb, hasLB, ub, hasUB)
		case prLt, prLe:
			if hasLB {
				if c, ok := compareIceVal(lb, tv); ok && c > 0 {
					return true
				}
			}
		case prGt, prGe:
			if hasUB {
				if c, ok := compareIceVal(ub, tv); ok && c < 0 {
					return true
				}
			}
		}

		return false
	default:
		return false
	}
}

func valOutsideBounds(v, lb iceVal, hasLB bool, ub iceVal, hasUB bool) bool {
	if hasLB {
		if c, ok := compareIceVal(v, lb); ok && c < 0 {
			return true
		}
	}
	if hasUB {
		if c, ok := compareIceVal(v, ub); ok && c > 0 {
			return true
		}
	}

	return false
}

func pruneIdentityBounds(op pruneOp, v, lb iceVal, hasLB bool, ub iceVal, hasUB bool, hasNull, hasNaN bool) bool {
	switch op {
	case prEq:
		return valOutsideBounds(v, lb, hasLB, ub, hasUB)
	case prNe:
		if hasLB && hasUB && !hasNull && !hasNaN {
			c1, ok1 := compareIceVal(lb, v)
			c2, ok2 := compareIceVal(ub, v)
			if ok1 && ok2 && c1 == 0 && c2 == 0 {
				return true
			}
		}

		return false
	case prLt:
		if hasLB {
			if c, ok := compareIceVal(lb, v); ok && c >= 0 {
				return true
			}
		}
	case prLe:
		if hasLB {
			if c, ok := compareIceVal(lb, v); ok && c > 0 {
				return true
			}
		}
	case prGt:
		if hasUB {
			if c, ok := compareIceVal(ub, v); ok && c <= 0 {
				return true
			}
		}
	case prGe:
		if hasUB {
			if c, ok := compareIceVal(ub, v); ok && c < 0 {
				return true
			}
		}
	}

	return false
}

// --- Tier 2: Data-File Partition Value & Column-Bounds Pruning ---

func pruneDataFileEntry(expr *PruneExpr, schema *TableSchema, spec PartitionSpec, entry *manifestDataEntry) bool {
	if expr == nil || schema == nil || entry == nil {
		return false
	}

	return evalTier2Expr(expr, schema, spec, entry)
}

func evalTier2Expr(e *PruneExpr, schema *TableSchema, spec PartitionSpec, entry *manifestDataEntry) bool {
	if e == nil {
		return false
	}
	switch e.op {
	case prAnd:
		for _, a := range e.args {
			if evalTier2Expr(a, schema, spec, entry) {
				return true
			}
		}

		return false
	case prOr:
		if len(e.args) == 0 {
			return false
		}
		for _, a := range e.args {
			if !evalTier2Expr(a, schema, spec, entry) {
				return false
			}
		}

		return true
	}

	sf := schema.ByPath[e.col]
	if sf == nil {
		return false
	}

	// 1. Check concrete data_file.partition tuple (exact per-file partition values).
	if len(entry.partitionByName) > 0 && len(spec.Fields) > 0 {
		for _, pf := range spec.Fields {
			if pf.SourceID != sf.ID {
				continue
			}
			pv, exists := entry.partitionByName[pf.Name]
			if !exists {
				continue
			}
			if pruneConcretePartitionVal(e, sf, pf, pv) {
				return true
			}
		}
	}

	// 2. Check per-file column metrics (lower_bounds, upper_bounds, value_counts,
	// null_value_counts, nan_value_counts, record_count).
	return pruneColumnMetrics(e, sf, entry)
}

func pruneConcretePartitionVal(e *PruneExpr, sf *SchemaField, pf PartitionField, rawVal any) bool {
	if pf.Kind == TransformVoid || pf.Kind == TransformUnknown {
		return false
	}
	if rawVal == nil {
		switch e.op {
		case prIsNull:
			return false
		default:
			return true
		}
	}
	switch e.op {
	case prIsNull:
		return true
	case prIsNotNull:
		return false
	}

	partType := partitionResultType(pf, sf.Type)
	pv, ok := avroAnyToIceVal(rawVal, partType, sf.DecimalScale)
	if !ok {
		return false
	}
	if e.op == prIn {
		if len(e.set) == 0 {
			return true
		}
		for _, item := range e.set {
			sv, ok := literalToSourceVal(item, sf)
			if !ok {
				return false
			}
			tv, ok := ApplyPartitionTransform(pf, sf.Type, sv)
			if !ok {
				return false
			}
			if c, ok := compareIceVal(pv, tv); ok && c == 0 {
				return false
			}
		}

		return true
	}

	sv, ok := literalToSourceVal(e.lit, sf)
	if !ok {
		return false
	}
	tv, ok := ApplyPartitionTransform(pf, sf.Type, sv)
	if !ok {
		return false
	}
	c, ok := compareIceVal(pv, tv)
	if !ok {
		return false
	}

	switch pf.Kind {
	case TransformIdentity:
		switch e.op {
		case prEq:
			return c != 0
		case prNe:
			return c == 0
		case prLt:
			return c >= 0
		case prLe:
			return c > 0
		case prGt:
			return c <= 0
		case prGe:
			return c < 0
		}
	case TransformBucket:
		if e.op == prEq {
			return c != 0
		}
	case TransformYear, TransformMonth, TransformDay, TransformHour, TransformTruncate:
		switch e.op {
		case prEq:
			return c != 0
		case prLt, prLe:
			return c > 0
		case prGt, prGe:
			return c < 0
		}
	}

	return false
}

func avroAnyToIceVal(v any, fieldType string, decScale int32) (iceVal, bool) {
	switch x := v.(type) {
	case bool:
		return iceVal{kind: ivBool, b: x}, true
	case int:
		return iceVal{kind: ivInt, i: int64(x)}, true
	case int32:
		return iceVal{kind: ivInt, i: int64(x)}, true
	case int64:
		return iceVal{kind: ivInt, i: x}, true
	case float32:
		return iceVal{kind: ivFloat, f: float64(x)}, true
	case float64:
		return iceVal{kind: ivFloat, f: x}, true
	case string:
		return iceVal{kind: ivString, s: x}, true
	case []byte:
		if strings.HasPrefix(strings.ToLower(fieldType), "decimal(") {
			var bi big.Int
			small, fits := parquetpage.TwosComplement(x, &bi)
			if fits {
				bi.SetInt64(small)
			}

			return iceVal{kind: ivDecimal, dec: &bi, scale: decScale}, true
		}

		return iceVal{kind: ivBytes, raw: x}, true
	default:
		return iceVal{}, false
	}
}

func pruneColumnMetrics(e *PruneExpr, sf *SchemaField, entry *manifestDataEntry) bool {
	fid := sf.ID
	nullCount, hasNullCount := entry.nullValueCounts[fid]
	valCount, hasValCount := entry.valueCounts[fid]
	nanCount, hasNaNCount := entry.nanValueCounts[fid]
	recCount := entry.recordCount

	totalCount := recCount
	if hasValCount && valCount > 0 {
		totalCount = valCount
	}
	allNull := hasNullCount && totalCount > 0 && nullCount >= totalCount
	noNulls := hasNullCount && nullCount == 0
	hasNaN := hasNaNCount && nanCount > 0

	switch e.op {
	case prIsNull:
		return noNulls
	case prIsNotNull:
		return allNull
	}
	if allNull {
		return true
	}

	lbRaw, hasLBRaw := entry.lowerBounds[fid]
	ubRaw, hasUBRaw := entry.upperBounds[fid]
	if !hasLBRaw && !hasUBRaw {
		return false
	}
	lb, hasLB := decodeIcebergBinary(lbRaw, sf.Type, sf.DecimalScale)
	ub, hasUB := decodeIcebergBinary(ubRaw, sf.Type, sf.DecimalScale)
	if !hasLB && !hasUB {
		return false
	}

	if e.op == prIn {
		if len(e.set) == 0 {
			return true
		}
		for _, item := range e.set {
			sv, ok := literalToSourceVal(item, sf)
			if !ok {
				return false
			}
			if !valOutsideBounds(sv, lb, hasLB, ub, hasUB) {
				return false
			}
		}

		return true
	}

	sv, ok := literalToSourceVal(e.lit, sf)
	if !ok {
		return false
	}

	return pruneIdentityBounds(e.op, sv, lb, hasLB, ub, hasUB, !noNulls, hasNaN)
}
