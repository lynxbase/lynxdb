package parquet

import (
	"slices"
	"sort"
	"time"

	"github.com/cespare/xxhash/v2"
	pq "github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ColumnType identifies the Parquet physical/logical representation of an
// exported column.
type ColumnType uint8

const (
	ColString ColumnType = iota
	ColBool
	ColInt64
	ColDouble
	ColTimestamp
	// ColList is an optional Parquet LIST of optional scalar elements.
	ColList
	// ColText is a STRING column holding mixed scalar types, objects, or
	// heterogeneous arrays serialized as text/JSON.
	ColText
)

// ColumnSpec describes one locked Parquet column.
type ColumnSpec struct {
	Name    string
	Index   int
	Type    ColumnType
	Elem    ColumnType // element type when Type == ColList
	UseDict bool       // enable RLEDictionary encoding (low-cardinality strings)
}

// LockedSchema is an immutable Parquet schema derived from an ir.Schema and
// optional first columnar batch.
type LockedSchema struct {
	Schema       *pq.Schema
	Columns      []ColumnSpec
	StringFields []string
	IndexByName  map[string]int
}

// orderedGroup preserves exact column order in Parquet FileMetaData because
// parquet.Group.Fields() sorts fields lexicographically by name.
type orderedGroup struct {
	pq.Group
	fields []pq.Field
}

func (g orderedGroup) Fields() []pq.Field { return g.fields }

// priorityColumns matches LynxDB's canonical CSV/Parquet open-schema column order.
var priorityColumns = []string{"_time", "_raw", "host", "source", "sourcetype"}

// LockSchema constructs a deterministic Parquet schema.
//
// When irSchema is closed and every column has a concrete type, the schema is
// locked before row 0 in irSchema.Columns order. When irSchema is open or has
// untyped (ir.KindAny) columns, types are resolved directly from firstBatch
// without boxing values into Go maps.
func LockSchema(irSchema ir.Schema, firstBatch *exec.Result, useDict bool) *LockedSchema {
	var names []string
	irTypes := make(map[string]ir.Kind, len(irSchema.Columns))
	for _, col := range irSchema.Columns {
		irTypes[col.Name] = col.Type.Kind
	}

	batchByName := make(map[string]*exec.Column)
	if firstBatch != nil {
		for i := range firstBatch.Columns {
			c := &firstBatch.Columns[i]
			batchByName[c.Name] = c
		}
	}

	if !irSchema.Open && len(irSchema.Columns) > 0 {
		names = make([]string, len(irSchema.Columns))
		for i, col := range irSchema.Columns {
			names[i] = col.Name
		}
	} else {
		seen := make(map[string]struct{}, len(batchByName)+len(irSchema.Columns))
		if firstBatch != nil {
			for i := range firstBatch.Columns {
				seen[firstBatch.Columns[i].Name] = struct{}{}
			}
		} else {
			for _, col := range irSchema.Columns {
				seen[col.Name] = struct{}{}
			}
		}
		for _, p := range priorityColumns {
			if _, ok := seen[p]; ok {
				names = append(names, p)
				delete(seen, p)
			}
		}
		rest := make([]string, 0, len(seen))
		for name := range seen {
			rest = append(rest, name)
		}
		sort.Strings(rest)
		names = append(names, rest...)
	}

	if len(names) == 0 {
		// Parquet requires at least one column so readers can open empty files.
		names = []string{ir.TimeColumn}
		irTypes[ir.TimeColumn] = ir.KindTimestamp
	}

	cols := make([]ColumnSpec, len(names))
	for i, name := range names {
		cols[i] = resolveColumnSpec(name, i, irTypes[name], batchByName[name], firstBatch, useDict)
	}
	return buildLockedSchema(cols)
}

// The first batch determines dictionary use only. The resolved schema
// already accounts for other parts, including incompatible physical kinds.
func streamColumns(schema ir.Schema, batch *exec.Result) []ColumnSpec {
	if len(schema.Columns) == 0 {
		return []ColumnSpec{{Name: ir.TimeColumn, Type: ColTimestamp}}
	}
	specs := make([]ColumnSpec, len(schema.Columns))
	for i, col := range schema.Columns {
		specs[i] = resolveColumnSpec(col.Name, i, col.Type.Kind, nil, nil, false)
	}
	if batch != nil && batch.Rows > 0 {
		byName := make(map[string]int, len(specs))
		for i, spec := range specs {
			byName[spec.Name] = i
		}
		for j := range batch.Columns {
			c := &batch.Columns[j]
			if i, ok := byName[c.Name]; ok && specs[i].Type == ColString && c.Kind == vec.KindString {
				specs[i].UseDict = isLowCardinalityExecString(c, batch.Rows)
			}
		}
	}
	return specs
}

// LockVecSchema locks a Parquet schema directly from raw vec.Column slices.
func LockVecSchema(names []string, cols []vec.Column, useDict bool) *LockedSchema {
	if len(names) == 0 {
		return buildLockedSchema([]ColumnSpec{{Name: ir.TimeColumn, Index: 0, Type: ColTimestamp}})
	}
	specs := make([]ColumnSpec, len(names))
	for i, name := range names {
		specs[i] = resolveVecColumnSpec(name, i, &cols[i], useDict)
	}
	return buildLockedSchema(specs)
}

func buildLockedSchema(cols []ColumnSpec) *LockedSchema {
	group := make(pq.Group, len(cols))
	pos := make(map[string]int, len(cols))
	var stringFields []string
	for i := range cols {
		cols[i].Index = i
		group[cols[i].Name] = columnNode(cols[i])
		pos[cols[i].Name] = i
		if cols[i].Type == ColText {
			stringFields = append(stringFields, cols[i].Name)
		}
	}
	fields := make([]pq.Field, len(cols))
	for _, f := range group.Fields() {
		fields[pos[f.Name()]] = f
	}
	schema := pq.NewSchema("results", orderedGroup{Group: group, fields: fields})
	return &LockedSchema{
		Schema:       schema,
		Columns:      cols,
		StringFields: stringFields,
		IndexByName:  pos,
	}
}

// WidenColumn returns a new LockedSchema with colIdx widened to ColText
// (string/JSON fallback) so schema drift in later shards never fails export.
func (s *LockedSchema) WidenColumn(colIdx int) *LockedSchema {
	cols := slices.Clone(s.Columns)
	cols[colIdx].Type = ColText
	cols[colIdx].Elem = ColString
	cols[colIdx].UseDict = false
	return buildLockedSchema(cols)
}

// CanLockBeforeRows reports whether irSchema is closed with concrete scalar
// types for every column and therefore requires no batch inspection.
// String columns defer locking until the first non-empty batch so adaptive
// dictionary cardinality sampling can avoid dict-hashing unique columns like
// trace_id or _raw.
func CanLockBeforeRows(irSchema ir.Schema) bool {
	if irSchema.Open || len(irSchema.Columns) == 0 {
		return false
	}
	for _, c := range irSchema.Columns {
		switch c.Type.Kind {
		case ir.KindBool, ir.KindInt, ir.KindFloat, ir.KindTimestamp, ir.KindDuration:
		default:
			return false
		}
	}
	return true
}

func resolveColumnSpec(name string, idx int, irKind ir.Kind, col *exec.Column, batch *exec.Result, useDict bool) ColumnSpec {
	spec := ColumnSpec{Name: name, Index: idx}
	// If we have a real batch column, inspect its actual columnar representation
	// first whenever irKind is untyped, array, or potentially mixed.
	if col != nil && batch != nil && batch.Rows > 0 {
		if inferred, ok := inferFromExecColumn(name, col, batch.Rows, irKind); ok {
			spec.Type = inferred.Type
			spec.Elem = inferred.Elem
			if useDict && spec.Type == ColString && col.Kind == vec.KindString {
				spec.UseDict = isLowCardinalityExecString(col, batch.Rows)
			}
			return spec
		}
	}
	switch irKind {
	case ir.KindBool:
		spec.Type = ColBool
	case ir.KindInt, ir.KindDuration:
		if name == ir.TimeColumn {
			spec.Type = ColTimestamp
		} else {
			spec.Type = ColInt64
		}
	case ir.KindFloat:
		spec.Type = ColDouble
	case ir.KindTimestamp:
		spec.Type = ColTimestamp
	case ir.KindObject:
		spec.Type = ColText
	case ir.KindString:
		spec.Type = ColString
	default:
		if name == ir.TimeColumn {
			spec.Type = ColTimestamp
		} else {
			spec.Type = ColString
		}
	}
	return spec
}

func inferFromExecColumn(name string, col *exec.Column, rows int, irKind ir.Kind) (ColumnSpec, bool) {
	switch col.Kind {
	case vec.KindNull:
		if name == ir.TimeColumn || irKind == ir.KindTimestamp {
			return ColumnSpec{Type: ColTimestamp}, true
		}
		return ColumnSpec{Type: ColString}, true
	case vec.KindBool:
		return ColumnSpec{Type: ColBool}, true
	case vec.KindInt:
		if name == ir.TimeColumn || irKind == ir.KindTimestamp {
			return ColumnSpec{Type: ColTimestamp}, true
		}
		return ColumnSpec{Type: ColInt64}, true
	case vec.KindFloat:
		return ColumnSpec{Type: ColDouble}, true
	case vec.KindString:
		if name == ir.TimeColumn && allStringsRFC3339(col, rows) {
			return ColumnSpec{Type: ColTimestamp}, true
		}
		return ColumnSpec{Type: ColString}, true
	case vec.KindVariant:
		return inferVariantColumn(col, rows), true
	case exec.KindAny:
		// Mixed per-row kinds stored in col.Kinds.
		return inferMixedColumn(name, col, rows, irKind), true
	default:
		return ColumnSpec{}, false
	}
}

func resolveVecColumnSpec(name string, idx int, col *vec.Column, useDict bool) ColumnSpec {
	spec := ColumnSpec{Name: name, Index: idx}
	switch col.Kind {
	case vec.KindBool:
		spec.Type = ColBool
	case vec.KindInt:
		if name == ir.TimeColumn {
			spec.Type = ColTimestamp
		} else {
			spec.Type = ColInt64
		}
	case vec.KindFloat:
		spec.Type = ColDouble
	case vec.KindString:
		spec.Type = ColString
		if useDict {
			spec.UseDict = col.Layout == vec.Dict || col.Layout == vec.Const
		}
	case vec.KindVariant:
		spec.Type = ColText
	default:
		if name == ir.TimeColumn {
			spec.Type = ColTimestamp
		} else {
			spec.Type = ColString
		}
	}
	return spec
}

// isLowCardinalityExecString samples up to 256 non-null rows from col using a
// stack-allocated open-addressed xxHash64 set (zero heap allocations) and
// returns true when distinct values are < 50% of sampled rows. High-cardinality
// columns (trace_id, _raw, body) skip RLE dictionary hashing and compress
// directly via PLAIN + Zstd, saving both CPU and disk bytes.
func isLowCardinalityExecString(col *exec.Column, rows int) bool {
	const (
		maxSamples = 256
		tableSize  = 512 // power of two, >= 2*maxSamples
		tableMask  = tableSize - 1
	)
	var (
		slots    [tableSize]uint64
		occupied [tableSize]bool
		sampled  int
		distinct int
	)
	valid := col.Valid()
	step := 1
	if rows > maxSamples*4 {
		step = rows / maxSamples
	}
	for i := 0; i < rows && sampled < maxSamples; i += step {
		if valid != nil && !valid.Get(i) {
			continue
		}
		h := xxhash.Sum64(col.Bytes(i))
		sampled++
		pos := int(h) & tableMask
		for {
			if !occupied[pos] {
				occupied[pos] = true
				slots[pos] = h
				distinct++
				break
			}
			if slots[pos] == h {
				break
			}
			pos = (pos + 1) & tableMask
		}
	}
	if sampled < 16 {
		return false
	}
	return distinct*2 < sampled
}

const (
	maskBool uint8 = 1 << iota
	maskInt
	maskFloat
	maskString
	maskVariant
)

func inferMixedColumn(name string, col *exec.Column, rows int, irKind ir.Kind) ColumnSpec {
	var mask uint8
	kinds := col.Kinds
	limit := min(rows, len(kinds))
	for i := range limit {
		switch kinds[i] {
		case vec.KindBool:
			mask |= maskBool
		case vec.KindInt:
			mask |= maskInt
		case vec.KindFloat:
			mask |= maskFloat
		case vec.KindString:
			mask |= maskString
		case vec.KindVariant:
			mask |= maskVariant
		}
	}
	switch mask {
	case 0:
		if name == ir.TimeColumn || irKind == ir.KindTimestamp {
			return ColumnSpec{Type: ColTimestamp}
		}
		return ColumnSpec{Type: ColString}
	case maskBool:
		return ColumnSpec{Type: ColBool}
	case maskInt:
		if name == ir.TimeColumn || irKind == ir.KindTimestamp {
			return ColumnSpec{Type: ColTimestamp}
		}
		return ColumnSpec{Type: ColInt64}
	case maskFloat, maskInt | maskFloat:
		return ColumnSpec{Type: ColDouble}
	case maskString:
		if name == ir.TimeColumn && allStringsRFC3339(col, rows) {
			return ColumnSpec{Type: ColTimestamp}
		}
		return ColumnSpec{Type: ColString}
	case maskVariant:
		return inferVariantColumn(col, rows)
	default:
		return ColumnSpec{Type: ColText}
	}
}

func inferVariantColumn(col *exec.Column, rows int) ColumnSpec {
	valid := col.Valid()
	hasArray := false
	var elemMask uint8
	for i := range rows {
		if valid != nil && !valid.Get(i) {
			continue
		}
		if col.Kind == exec.KindAny && (i >= len(col.Kinds) || col.Kinds[i] != vec.KindVariant) {
			continue
		}
		raw := col.Bytes(i)
		if len(raw) == 0 {
			continue
		}
		body, ok := variant.ArrayBody(raw)
		if !ok {
			return ColumnSpec{Type: ColText}
		}
		hasArray = true
		for len(body) > 0 {
			k, _, _, _, _, rest := variant.DecodeNext(body)
			switch k {
			case variant.ElemNull:
			case variant.ElemBool:
				elemMask |= maskBool
			case variant.ElemInt:
				elemMask |= maskInt
			case variant.ElemFloat:
				elemMask |= maskFloat
			case variant.ElemString:
				elemMask |= maskString
			default:
				return ColumnSpec{Type: ColText}
			}
			body = rest
		}
	}
	if !hasArray {
		return ColumnSpec{Type: ColText}
	}
	switch elemMask {
	case 0, maskString:
		return ColumnSpec{Type: ColList, Elem: ColString}
	case maskBool:
		return ColumnSpec{Type: ColList, Elem: ColBool}
	case maskInt:
		return ColumnSpec{Type: ColList, Elem: ColInt64}
	case maskFloat, maskInt | maskFloat:
		return ColumnSpec{Type: ColList, Elem: ColDouble}
	default:
		return ColumnSpec{Type: ColText}
	}
}

func allStringsRFC3339(col *exec.Column, rows int) bool {
	valid := col.Valid()
	seen := false
	for i := range rows {
		if valid != nil && !valid.Get(i) {
			continue
		}
		if col.Kind == exec.KindAny && (i >= len(col.Kinds) || col.Kinds[i] != vec.KindString) {
			continue
		}
		s := string(col.Bytes(i))
		if _, err := time.Parse(time.RFC3339, s); err != nil {
			return false
		}
		seen = true
	}
	return seen
}

func columnNode(spec ColumnSpec) pq.Node {
	if spec.Type == ColList {
		return pq.Optional(pq.List(pq.Optional(leafNode(spec.Elem, false))))
	}
	return pq.Optional(leafNode(spec.Type, spec.UseDict))
}

func leafNode(t ColumnType, useDict bool) pq.Node {
	switch t {
	case ColBool:
		return pq.Leaf(pq.BooleanType)
	case ColInt64:
		return pq.Leaf(pq.Int64Type)
	case ColDouble:
		return pq.Leaf(pq.DoubleType)
	case ColTimestamp:
		return pq.Timestamp(pq.Nanosecond)
	default:
		if useDict {
			return pq.Encoded(pq.String(), &pq.RLEDictionary)
		}
		return pq.String()
	}
}
