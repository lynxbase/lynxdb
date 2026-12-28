package parquetscan

import (
	"encoding/binary"
	"math"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// chunkDictID computes a stable, non-zero 64-bit identifier for a single
// (fileID, rowGroup, leafCol) Parquet column chunk dictionary. Used by
// pkg/colstore/exec for unsorted dictionary verdict LUT caching and
// per-row-group dense code aggregation.
func makeChunkDictID(fileID uint64, rgIdx, leafCol uint32) uint64 {
	// SplitMix64-style mixing of fileID, rgIdx, and leafCol.
	x := fileID ^ (uint64(rgIdx)<<32 | uint64(leafCol))
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	if x == 0 {
		return 1
	}

	return x
}

// makeRowGroupID computes a stable non-zero identifier for (fileID, rgIdx).
func makeRowGroupID(fileID uint64, rgIdx uint32) uint64 {
	return makeChunkDictID(fileID, rgIdx, 0xFFFFFFFF)
}

// makeConstStringColumn populates dst as a zero-read vec.Const string column
// of rows entries (used for Hive partition columns).
func makeConstStringColumn(dst *vec.Column, val string, rows int) {
	if dst.Layout == vec.Dict {
		dst.Data = nil
		dst.Offsets = nil
	}
	dst.Kind = vec.KindString
	dst.Layout = vec.Const
	dst.Rows = rows
	dst.Valid = nil
	dst.Ints = dst.Ints[:0]
	dst.Floats = dst.Floats[:0]
	dst.Bools = dst.Bools[:0]
	dst.Codes8 = dst.Codes8[:0]
	dst.Codes16 = dst.Codes16[:0]
	dst.Data = append(dst.Data[:0], val...)
	if cap(dst.Offsets) < 2 {
		dst.Offsets = make([]uint32, 2)
	} else {
		dst.Offsets = dst.Offsets[:2]
	}
	dst.Offsets[0] = 0
	dst.Offsets[1] = uint32(len(val))
}

// compactColumn gathers surviving rows listed in ascending idx from src into
// dst. For vec.Dict columns it gathers only Codes8/Codes16 while aliasing the
// dictionary's (Data, Offsets) buffer with zero string copies. For vec.Const
// columns it simply updates Rows and compacts Valid if present.
func compactColumn(dst, src *vec.Column, idx []uint32) {
	n := len(idx)
	if src == nil || src.Kind == 0 || src.Rows == 0 {
		*dst = vec.Column{}

		return
	}
	if n == 0 {
		if dst.Layout == vec.Dict {
			dst.Data = nil
			dst.Offsets = nil
		}
		*dst = vec.Column{Kind: src.Kind, Layout: vec.Flat, Rows: 0}

		return
	}

	// Prepare Valid bitmap if src is nullable.
	var valid vec.Bitmap
	if src.Valid != nil {
		words := vec.BitmapWords(n)
		if cap(dst.Valid) < words {
			valid = make(vec.Bitmap, words)
		} else {
			valid = dst.Valid[:words]
			clear(valid)
		}
		anyNull := false
		for j, r := range idx {
			if src.Valid.Get(int(r)) {
				valid.Set(j)
			} else {
				anyNull = true
			}
		}
		if !anyNull {
			valid = nil
		}
	}

	switch src.Layout {
	case vec.Const:
		if dst.Layout == vec.Dict {
			dst.Data = nil
			dst.Offsets = nil
		}
		dst.Kind = src.Kind
		dst.Layout = vec.Const
		dst.Rows = n
		dst.Valid = valid
		dst.Codes8 = dst.Codes8[:0]
		dst.Codes16 = dst.Codes16[:0]
		switch src.Kind {
		case vec.KindInt:
			dst.Ints = append(dst.Ints[:0], src.Ints[0])
		case vec.KindFloat:
			dst.Floats = append(dst.Floats[:0], src.Floats[0])
		case vec.KindBool:
			dst.Bools = append(dst.Bools[:0], src.Bools...)
		case vec.KindString, vec.KindVariant:
			dst.Data = append(dst.Data[:0], src.Data...)
			dst.Offsets = append(dst.Offsets[:0], src.Offsets[:2]...)
		}

		return

	case vec.Dict:
		// Zero-copy dictionary compaction: alias immutable (Data, Offsets) and
		// gather only the 1-byte or 2-byte codes.
		dst.Kind = src.Kind
		dst.Layout = vec.Dict
		dst.Rows = n
		dst.Valid = valid
		dst.Data = src.Data
		dst.Offsets = src.Offsets
		if len(src.Codes8) != 0 {
			if cap(dst.Codes8) < n {
				dst.Codes8 = make([]uint8, n)
			} else {
				dst.Codes8 = dst.Codes8[:n]
			}
			dst.Codes16 = dst.Codes16[:0]
			srcCodes := src.Codes8
			dstCodes := dst.Codes8
			for j, r := range idx {
				dstCodes[j] = srcCodes[r]
			}
		} else {
			if cap(dst.Codes16) < n {
				dst.Codes16 = make([]uint16, n)
			} else {
				dst.Codes16 = dst.Codes16[:n]
			}
			dst.Codes8 = dst.Codes8[:0]
			srcCodes := src.Codes16
			dstCodes := dst.Codes16
			for j, r := range idx {
				dstCodes[j] = srcCodes[r]
			}
		}

		return
	}

	// vec.Flat compaction.
	if dst.Layout == vec.Dict {
		dst.Data = nil
		dst.Offsets = nil
	}
	dst.Kind = src.Kind
	dst.Layout = vec.Flat
	dst.Rows = n
	dst.Valid = valid
	dst.Codes8 = dst.Codes8[:0]
	dst.Codes16 = dst.Codes16[:0]

	switch src.Kind {
	case vec.KindInt:
		if cap(dst.Ints) < n {
			dst.Ints = make([]int64, n)
		} else {
			dst.Ints = dst.Ints[:n]
		}
		for j, r := range idx {
			dst.Ints[j] = src.Ints[r]
		}
	case vec.KindFloat:
		if cap(dst.Floats) < n {
			dst.Floats = make([]float64, n)
		} else {
			dst.Floats = dst.Floats[:n]
		}
		for j, r := range idx {
			dst.Floats[j] = src.Floats[r]
		}
	case vec.KindBool:
		words := vec.BitmapWords(n)
		if cap(dst.Bools) < words {
			dst.Bools = make(vec.Bitmap, words)
		} else {
			dst.Bools = dst.Bools[:words]
			clear(dst.Bools)
		}
		for j, r := range idx {
			if src.Bools.Get(int(r)) {
				dst.Bools.Set(j)
			}
		}
	case vec.KindString, vec.KindVariant:
		if cap(dst.Offsets) < n+1 {
			dst.Offsets = make([]uint32, 1, n+1)
		} else {
			dst.Offsets = dst.Offsets[:1]
		}
		dst.Offsets[0] = 0
		dst.Data = dst.Data[:0]
		for _, r := range idx {
			if src.IsValid(int(r)) {
				dst.Data = append(dst.Data, src.Data[src.Offsets[r]:src.Offsets[r+1]]...)
			}
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}
	}
}

// buildTimesFromColumn converts a decoded time-source column into unix
// nanoseconds matching pkg/ingest/parquet/read.go (convertTimes / rowTimes).
func buildTimesFromColumn(dst []int64, col *vec.Column, leaf *parquetpage.Leaf, rows int) []int64 {
	if cap(dst) < rows {
		dst = make([]int64, rows)
	} else {
		dst = dst[:rows]
	}
	if col == nil || col.Rows == 0 {
		clear(dst)

		return dst
	}
	// Fast path: parquetpage already decoded timestamp/date directly into KindInt nanos.
	if col.Kind == vec.KindInt && leaf != nil && (leaf.Conv.IsTime() || leaf.Conv.Op == parquetpage.OpDate) {
		if col.Valid == nil {
			if col.Layout == vec.Const {
				v := col.Ints[0]
				for i := range dst {
					dst[i] = v
				}
			} else {
				copy(dst, col.Ints[:rows])
			}

			return dst
		}
		for i := 0; i < rows; i++ {
			if col.IsValid(i) {
				dst[i] = col.Int(i)
			} else {
				dst[i] = 0
			}
		}

		return dst
	}
	// Non-timestamp time columns: apply shred.EpochNanos / EpochFloat / ParseTime.
	switch col.Kind {
	case vec.KindInt:
		for i := 0; i < rows; i++ {
			if col.IsValid(i) {
				if ns, ok := shred.EpochNanosChecked(col.Int(i)); ok {
					dst[i] = ns
					continue
				}
			}
			dst[i] = 0
		}
	case vec.KindFloat:
		for i := 0; i < rows; i++ {
			if col.IsValid(i) {
				if ns, ok := shred.EpochFloat(col.Float(i)); ok {
					dst[i] = ns

					continue
				}
			}
			dst[i] = 0
		}
	case vec.KindString:
		for i := 0; i < rows; i++ {
			if col.IsValid(i) {
				if ns, ok := shred.ParseTime(col.Bytes(i)); ok {
					dst[i] = ns

					continue
				}
			}
			dst[i] = 0
		}
	default:
		clear(dst)
	}

	return dst
}

// resolveTimeLeaf selects the Parquet leaf used to derive _time, matching
// pkg/ingest/parquet/read.go (prepare).
func resolveTimeLeaf(schema *parquetpage.Schema, timeFields []string) *parquetpage.Leaf {
	if schema == nil {
		return nil
	}
	simple := make(map[string]*parquetpage.Leaf, schema.NumLeaves())
	var firstTime *parquetpage.Leaf
	for _, src := range schema.Sources() {
		if src.Shape == parquetpage.ShapeLeaf && src.Leaf != nil && src.Leaf.MaxRepLevel == 0 {
			simple[src.Path] = src.Leaf
			if firstTime == nil && src.Leaf.Conv.IsTime() {
				firstTime = src.Leaf
			}
		}
	}
	for _, name := range timeFields {
		if lf := simple[name]; lf != nil {
			return lf
		}
	}
	if lf := simple["_time"]; lf != nil {
		return lf
	}

	return firstTime
}

// findMapSubkey checks whether path matches `<mapPath>.<subKey>` for any
// top-level ShapeMap node in schema, enabling queries over shredded map paths
// (e.g. `attributes.service.name`) to match pkg/ingest/parquet's putMap output.
func findMapSubkey(schema *parquetpage.Schema, path string) (*parquetpage.Node, string, bool) {
	if schema == nil || !strings.ContainsRune(path, '.') {
		return nil, "", false
	}
	for _, src := range schema.Sources() {
		if src.Shape != parquetpage.ShapeMap {
			continue
		}
		if len(path) > len(src.Path)+1 && path[len(src.Path)] == '.' && path[:len(src.Path)] == src.Path {
			return src, path[len(src.Path)+1:], true
		}
	}

	return nil, "", false
}

// Variant tag constants matching pkg/colstore/variant/variant.go.
const (
	varTagNull   = 0x00
	varTagFalse  = 0x01
	varTagTrue   = 0x02
	varTagInt    = 0x03
	varTagFloat  = 0x04
	varTagString = 0x05
	varTagArray  = 0x06
	varTagObject = 0x07
	varTagNumber = 0x08
)

// extractMapSubkeyColumn extracts key from a decoded ShapeMap KindVariant
// column into a typed vec.Column (KindString/KindInt/KindFloat/KindBool/KindVariant).
func extractMapSubkeyColumn(dst *vec.Column, mapCol *vec.Column, key string) {
	if dst.Layout == vec.Dict {
		dst.Data = nil
		dst.Offsets = nil
	}
	if mapCol == nil || mapCol.Rows == 0 || mapCol.Kind != vec.KindVariant {
		*dst = vec.Column{}

		return
	}
	n := mapCol.Rows
	keyBytes := []byte(key)

	// Pass 1: inspect first present value to determine output kind.
	var foundKind vec.Kind
	for i := 0; i < n; i++ {
		if !mapCol.IsValid(i) {
			continue
		}
		if raw, ok := lookupVariantObjectKey(mapCol.Bytes(i), keyBytes); ok && len(raw) > 0 && raw[0] != varTagNull {
			k := variantRawKind(raw[0])
			if foundKind == 0 {
				foundKind = k
			} else if foundKind != k {
				foundKind = vec.KindVariant

				break
			}
		}
	}
	if foundKind == 0 {
		*dst = vec.Column{}

		return
	}

	dst.Kind = foundKind
	dst.Layout = vec.Flat
	dst.Rows = n
	dst.Codes8 = dst.Codes8[:0]
	dst.Codes16 = dst.Codes16[:0]
	valid := dst.UseValid(n)
	clear(valid)
	anyNull := false

	switch foundKind {
	case vec.KindString:
		dst.Data = dst.Data[:0]
		if cap(dst.Offsets) < n+1 {
			dst.Offsets = make([]uint32, 1, n+1)
		} else {
			dst.Offsets = dst.Offsets[:1]
		}
		dst.Offsets[0] = 0
		for i := 0; i < n; i++ {
			if mapCol.IsValid(i) {
				if raw, ok := lookupVariantObjectKey(mapCol.Bytes(i), keyBytes); ok && len(raw) > 0 && raw[0] == varTagString {
					if s, sok := decodeVariantString(raw); sok {
						dst.Data = append(dst.Data, s...)
						valid.Set(i)
						dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))

						continue
					}
				}
			}
			anyNull = true
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}
	case vec.KindInt:
		if cap(dst.Ints) < n {
			dst.Ints = make([]int64, n)
		} else {
			dst.Ints = dst.Ints[:n]
			clear(dst.Ints)
		}
		for i := 0; i < n; i++ {
			if mapCol.IsValid(i) {
				if raw, ok := lookupVariantObjectKey(mapCol.Bytes(i), keyBytes); ok && len(raw) > 0 && raw[0] == varTagInt {
					if iv, iok := decodeVariantInt(raw); iok {
						dst.Ints[i] = iv
						valid.Set(i)

						continue
					}
				}
			}
			anyNull = true
		}
	case vec.KindFloat:
		if cap(dst.Floats) < n {
			dst.Floats = make([]float64, n)
		} else {
			dst.Floats = dst.Floats[:n]
			clear(dst.Floats)
		}
		for i := 0; i < n; i++ {
			if mapCol.IsValid(i) {
				if raw, ok := lookupVariantObjectKey(mapCol.Bytes(i), keyBytes); ok && len(raw) > 0 && raw[0] == varTagFloat {
					if fv, fok := decodeVariantFloat(raw); fok {
						dst.Floats[i] = fv
						valid.Set(i)

						continue
					}
				}
			}
			anyNull = true
		}
	case vec.KindBool:
		words := vec.BitmapWords(n)
		if cap(dst.Bools) < words {
			dst.Bools = make(vec.Bitmap, words)
		} else {
			dst.Bools = dst.Bools[:words]
			clear(dst.Bools)
		}
		for i := 0; i < n; i++ {
			if mapCol.IsValid(i) {
				if raw, ok := lookupVariantObjectKey(mapCol.Bytes(i), keyBytes); ok && len(raw) > 0 && (raw[0] == varTagTrue || raw[0] == varTagFalse) {
					if raw[0] == varTagTrue {
						dst.Bools.Set(i)
					}
					valid.Set(i)

					continue
				}
			}
			anyNull = true
		}
	default:
		dst.Data = dst.Data[:0]
		if cap(dst.Offsets) < n+1 {
			dst.Offsets = make([]uint32, 1, n+1)
		} else {
			dst.Offsets = dst.Offsets[:1]
		}
		dst.Offsets[0] = 0
		for i := 0; i < n; i++ {
			if mapCol.IsValid(i) {
				if raw, ok := lookupVariantObjectKey(mapCol.Bytes(i), keyBytes); ok && len(raw) > 0 && raw[0] != varTagNull {
					dst.Data = append(dst.Data, raw...)
					valid.Set(i)
					dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))

					continue
				}
			}
			anyNull = true
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}
	}
	if !anyNull {
		dst.Valid = nil
	}
}

func variantRawKind(tag byte) vec.Kind {
	switch tag {
	case varTagFalse, varTagTrue:
		return vec.KindBool
	case varTagInt:
		return vec.KindInt
	case varTagFloat:
		return vec.KindFloat
	case varTagString:
		return vec.KindString
	default:
		return vec.KindVariant
	}
}

func lookupVariantObjectKey(obj, wantKey []byte) ([]byte, bool) {
	if len(obj) < 5 || obj[0] != varTagObject {
		return nil, false
	}
	bodyLen := int(binary.LittleEndian.Uint32(obj[1:5]))
	end := 5 + bodyLen
	if end > len(obj) {
		return nil, false
	}
	pos := 5
	var found []byte
	var matched bool
	for pos < end {
		kLen, n := binary.Uvarint(obj[pos:end])
		if n <= 0 || pos+n+int(kLen) > end {
			return nil, false
		}
		kStart := pos + n
		kEnd := kStart + int(kLen)
		vStart := kEnd
		vEnd, ok := skipVariantValue(obj, vStart, end)
		if !ok {
			return nil, false
		}
		if len(wantKey) == int(kLen) && string(obj[kStart:kEnd]) == string(wantKey) {
			found = obj[vStart:vEnd]
			matched = true
		}
		pos = vEnd
	}

	return found, matched
}

func skipVariantValue(b []byte, pos, end int) (int, bool) {
	if pos >= end {
		return 0, false
	}
	switch b[pos] {
	case varTagNull, varTagFalse, varTagTrue:
		return pos + 1, true
	case varTagInt:
		_, n := binary.Uvarint(b[pos+1 : end])
		if n <= 0 {
			return 0, false
		}

		return pos + 1 + n, true
	case varTagFloat:
		if pos+9 > end {
			return 0, false
		}

		return pos + 9, true
	case varTagString, varTagNumber:
		sLen, n := binary.Uvarint(b[pos+1 : end])
		if n <= 0 || pos+1+n+int(sLen) > end {
			return 0, false
		}

		return pos + 1 + n + int(sLen), true
	case varTagArray, varTagObject:
		if pos+5 > end {
			return 0, false
		}
		bodyLen := int(binary.LittleEndian.Uint32(b[pos+1 : pos+5]))
		if pos+5+bodyLen > end {
			return 0, false
		}

		return pos + 5 + bodyLen, true
	default:
		return 0, false
	}
}

func decodeVariantString(raw []byte) ([]byte, bool) {
	sLen, n := binary.Uvarint(raw[1:])
	if n <= 0 || 1+n+int(sLen) > len(raw) {
		return nil, false
	}

	return raw[1+n : 1+n+int(sLen)], true
}

func decodeVariantInt(raw []byte) (int64, bool) {
	u, n := binary.Uvarint(raw[1:])
	if n <= 0 {
		return 0, false
	}

	return int64(u>>1) ^ -int64(u&1), true
}

func decodeVariantFloat(raw []byte) (float64, bool) {
	if len(raw) < 9 {
		return 0, false
	}

	return math.Float64frombits(binary.LittleEndian.Uint64(raw[1:9])), true
}

// computeDupNodes detects Parquet schemas where two or more top-level logical
// sources resolve to the same dotted path (for example, a literal top-level
// column "host.name" alongside a struct field host.name). Returns nil for the
// common case where every source path is unique.
func computeDupNodes(schema *parquetpage.Schema) map[string][]*parquetpage.Node {
	if schema == nil {
		return nil
	}
	sources := schema.Sources()
	if len(sources) <= 1 {
		return nil
	}
	seen := make(map[string]*parquetpage.Node, len(sources))
	var dups map[string][]*parquetpage.Node
	for _, src := range sources {
		if src.Path == "" {
			continue
		}
		if prev, exists := seen[src.Path]; exists {
			if dups == nil {
				dups = make(map[string][]*parquetpage.Node, 2)
			}
			if len(dups[src.Path]) == 0 {
				dups[src.Path] = []*parquetpage.Node{prev, src}
			} else {
				dups[src.Path] = append(dups[src.Path], src)
			}
		} else {
			seen[src.Path] = src
		}
	}

	return dups
}

// normalizeShreddedMapColumn aligns a decoded Parquet MAP KindVariant column
// with pkg/ingest/parquet's putMap semantics: empty maps and maps whose values
// are all null emit no shredded fields and therefore test as null/absent.
func normalizeShreddedMapColumn(col *vec.Column) {
	if col == nil || col.Kind != vec.KindVariant || col.Rows == 0 || col.Layout != vec.Flat {
		return
	}
	for r := 0; r < col.Rows; r++ {
		if !col.IsValid(r) {
			continue
		}
		raw := col.Data[col.Offsets[r]:col.Offsets[r+1]]
		if variantObjectHasNonNull(raw) {
			continue
		}
		if col.Valid == nil {
			col.Valid = make(vec.Bitmap, vec.BitmapWords(col.Rows))
			for i := 0; i < col.Rows; i++ {
				col.Valid.Set(i)
			}
		}
		col.Valid[r>>6] &^= 1 << (uint(r) & 63)
	}
}

func variantObjectHasNonNull(obj []byte) bool {
	if len(obj) < 5 || obj[0] != varTagObject {
		return false
	}
	bodyLen := int(binary.LittleEndian.Uint32(obj[1:5]))
	end := 5 + bodyLen
	if bodyLen == 0 || end > len(obj) {
		return false
	}
	pos := 5
	for pos < end {
		kLen, n := binary.Uvarint(obj[pos:end])
		if n <= 0 || pos+n+int(kLen) > end {
			return false
		}
		vStart := pos + n + int(kLen)
		vEnd, ok := skipVariantValue(obj, vStart, end)
		if !ok {
			return false
		}
		if vStart < vEnd && obj[vStart] != varTagNull {
			return true
		}
		pos = vEnd
	}

	return false
}

// mergeDuplicatePathColumns merges values from multiple Parquet sources sharing
// one dotted path into dst in schema order. Rows with two or more non-null
// values become binary variant arrays matching pkg/colstore/shred.
func mergeDuplicatePathColumns(dst *vec.Column, srcs []vec.Column, nRows int) {
	if dst.Layout == vec.Dict {
		dst.Data = nil
		dst.Offsets = nil
	}
	*dst = vec.Column{}
	if nRows == 0 || len(srcs) == 0 {
		return
	}
	anyValid := false
	multiRow := false
	var singleKind vec.Kind
	mixedKind := false
	for r := 0; r < nRows; r++ {
		cnt := 0
		for i := range srcs {
			if srcs[i].Rows > r && srcs[i].IsValid(r) {
				cnt++
				anyValid = true
				if singleKind == 0 {
					singleKind = srcs[i].Kind
				} else if singleKind != srcs[i].Kind {
					mixedKind = true
				}
			}
		}
		if cnt > 1 {
			multiRow = true
		}
	}
	if !anyValid {
		return
	}
	if !multiRow && !mixedKind && singleKind == vec.KindString {
		dst.Kind = vec.KindString
		dst.Layout = vec.Flat
		dst.Rows = nRows
		dst.Offsets = make([]uint32, 1, nRows+1)
		var valid vec.Bitmap
		for r := 0; r < nRows; r++ {
			found := false
			for i := range srcs {
				if srcs[i].Rows > r && srcs[i].IsValid(r) {
					dst.Data = append(dst.Data, readColBytes(&srcs[i], r)...)
					found = true

					break
				}
			}
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
			if !found {
				if valid == nil {
					valid = make(vec.Bitmap, vec.BitmapWords(nRows))
					for j := 0; j < r; j++ {
						valid.Set(j)
					}
				}
			} else if valid != nil {
				valid.Set(r)
			}
		}
		dst.Valid = valid

		return
	}

	// Emit KindVariant: single values encode directly as binary variant scalars,
	// rows with multiple values encode as binary variant arrays in schema order.
	dst.Kind = vec.KindVariant
	dst.Layout = vec.Flat
	dst.Rows = nRows
	dst.Offsets = make([]uint32, 1, nRows+1)
	var valid vec.Bitmap
	for r := 0; r < nRows; r++ {
		cnt := 0
		firstIdx := -1
		for i := range srcs {
			if srcs[i].Rows > r && srcs[i].IsValid(r) {
				if firstIdx < 0 {
					firstIdx = i
				}
				cnt++
			}
		}
		switch cnt {
		case 0:
			if valid == nil {
				valid = make(vec.Bitmap, vec.BitmapWords(nRows))
				for j := 0; j < r; j++ {
					valid.Set(j)
				}
			}
		case 1:
			dst.Data = appendColValueAsVariant(dst.Data, &srcs[firstIdx], r)
			if valid != nil {
				valid.Set(r)
			}
		default:
			var mark int
			dst.Data, mark = variant.BeginArray(dst.Data)
			for i := range srcs {
				if srcs[i].Rows > r && srcs[i].IsValid(r) {
					dst.Data = appendColValueAsVariant(dst.Data, &srcs[i], r)
				}
			}
			dst.Data = variant.End(dst.Data, mark)
			if valid != nil {
				valid.Set(r)
			}
		}
		dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
	}
	dst.Valid = valid
}

func readColBytes(c *vec.Column, r int) []byte {
	switch c.Layout {
	case vec.Dict:
		var code int
		if len(c.Codes8) > r {
			code = int(c.Codes8[r])
		} else if len(c.Codes16) > r {
			code = int(c.Codes16[r])
		}

		return c.Data[c.Offsets[code]:c.Offsets[code+1]]
	case vec.Const:
		return c.Data[c.Offsets[0]:c.Offsets[1]]
	default:
		return c.Data[c.Offsets[r]:c.Offsets[r+1]]
	}
}

func appendColValueAsVariant(dst []byte, c *vec.Column, r int) []byte {
	switch c.Kind {
	case vec.KindInt:
		if c.Layout == vec.Const {
			return variant.AppendInt(dst, c.Ints[0])
		}

		return variant.AppendInt(dst, c.Ints[r])
	case vec.KindFloat:
		if c.Layout == vec.Const {
			return variant.AppendFloat(dst, c.Floats[0])
		}

		return variant.AppendFloat(dst, c.Floats[r])
	case vec.KindBool:
		if c.Layout == vec.Const {
			return variant.AppendBool(dst, c.Bools.Get(0))
		}

		return variant.AppendBool(dst, c.Bools.Get(r))
	case vec.KindString:
		return variant.AppendString(dst, readColBytes(c, r))
	case vec.KindVariant:
		return append(dst, readColBytes(c, r)...)
	default:
		return variant.AppendNull(dst)
	}
}
