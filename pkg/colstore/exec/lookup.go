package exec

import (
	"context"
	"errors"
	"math"
	"math/bits"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// LookupMatchCol is the virtual LookupTable column index that returns true on
// matched keys and null on unmatched keys.
const LookupMatchCol = -1

// ErrLookupTooLarge reports that a lookup build exceeded its configured row cap.
var ErrLookupTooLarge = errors.New("exec: lookup table exceeds maximum rows")

// ErrLookupDuplicateKey reports that a lookup build with unique-key enforcement
// encountered a duplicate non-null join key.
var ErrLookupDuplicateKey = errors.New("exec: lookup table has duplicate join key")

var nextLookupID atomic.Uint64

type lookupKeyMode uint8

const (
	lookupKeyEmpty lookupKeyMode = iota
	lookupKeyString
	lookupKeyInt
	lookupKeyEncoded
)

// LookupTable is an immutable, compact open-addressed hash table mapping
// single- or multi-column join keys to dense columnar output values.
// Backing slices contain no Go pointers and are charged to acct until Close.
type LookupTable struct {
	// KeyKind is the single-key vec.Kind when all keys share one kind, or
	// KindAny for multi-key or mixed-kind tables.
	KeyKind    vec.Kind
	ValueKinds []vec.Kind
	Entries    int

	id        uint64
	numKeys   int
	keyMode   lookupKeyMode
	matchNull bool
	nullRow   int32    // dense row index for NULL single-key partition when matchNull is set; -1 if none
	tags      []uint8  // (hash>>56)|1; 0 means empty slot
	slots     []uint32 // dense row index 0..Entries-1

	intKeys []int64  // populated when keyMode == lookupKeyInt
	keyOffs []uint32 // populated when keyMode == lookupKeyString or lookupKeyEncoded
	keyData []byte

	cols []lookupCol

	acct mem.Account
}

type lookupCol struct {
	kind         vec.Kind // single non-null kind, KindNull if all null, or KindAny if mixed
	kindsMask    uint8
	valid        vec.Bitmap // nil when every entry 0..Entries-1 is non-null
	explicitNull vec.Bitmap // non-nil only when at least one row holds explicit JSON null

	ints   []int64
	floats []float64
	bools  vec.Bitmap

	// Deduplicated dictionary for single-kind KindString columns (<= 65536 unique).
	dictValid  bool
	dictLen    int
	dictOffs   []uint32
	dictData   []byte
	rowCodes8  []uint8
	rowCodes16 []uint16

	// Flat byte storage for KindVariant, >65536 unique strings, or mixed-kind bytes.
	offs []uint32
	data []byte

	// Mixed-kind indirection when kind == KindAny.
	rowKinds []vec.Kind
	rowSlots []uint32
}

// Len returns the number of unique non-null keys in t.
func (t *LookupTable) Len() int {
	if t == nil {
		return 0
	}

	return t.Entries
}

// Release frees memory accounted to t's mem.Account.
func (t *LookupTable) Release() {
	if t == nil {
		return
	}
	t.acct.ReleaseAll()
	t.tags = nil
	t.slots = nil
	t.intKeys = nil
	t.keyOffs = nil
	t.keyData = nil
	t.cols = nil
	t.Entries = 0
}

// Close is an alias for Release.
func (t *LookupTable) Close() { t.Release() }

// NumCols returns the number of payload columns stored in t.
func (t *LookupTable) NumCols() int {
	if t == nil {
		return 0
	}

	return len(t.cols)
}

// NumKeys returns the number of join keys indexed by t.
func (t *LookupTable) NumKeys() int {
	if t == nil {
		return 0
	}

	return t.numKeys
}

// MatchNullKeys reports whether NULL keys group together and match entries
// built with a NULL key (used by partitioned window lookups such as eventstats).
func (t *LookupTable) MatchNullKeys() bool {
	return t != nil && t.matchNull
}

// HeldBytes returns the exact byte size charged for t's backing storage.
func (t *LookupTable) HeldBytes() int64 {
	if t == nil {
		return 0
	}

	return t.heldBytes()
}

func (t *LookupTable) heldBytes() int64 {
	n := int64(cap(t.tags)) +
		int64(cap(t.slots))*4 +
		int64(cap(t.intKeys))*8 +
		int64(cap(t.keyOffs))*4 +
		int64(cap(t.keyData))
	for i := range t.cols {
		c := &t.cols[i]
		n += int64(cap(c.valid))*8 +
			int64(cap(c.explicitNull))*8 +
			int64(cap(c.ints))*8 +
			int64(cap(c.floats))*8 +
			int64(cap(c.bools))*8 +
			int64(cap(c.dictOffs))*4 +
			int64(cap(c.dictData)) +
			int64(cap(c.rowCodes8)) +
			int64(cap(c.rowCodes16))*2 +
			int64(cap(c.offs))*4 +
			int64(cap(c.data)) +
			int64(cap(c.rowKinds)) +
			int64(cap(c.rowSlots))*4
	}

	return n
}

// ColKinds returns the bitmask of non-null vec.Kinds that column col can produce.
func (t *LookupTable) ColKinds(col int) uint8 {
	if t == nil || t.Entries == 0 {
		return 0
	}
	if col == LookupMatchCol {
		return kindBit(vec.KindBool)
	}
	if col < 0 || col >= len(t.cols) {
		return 0
	}

	return t.cols[col].kindsMask
}

// ColAlwaysPresent reports whether every entry in t holds a present value
// (including explicit JSON null, excluding absent) at column col.
func (t *LookupTable) ColAlwaysPresent(col int) bool {
	if t == nil || t.Entries == 0 || col < 0 || col >= len(t.cols) {
		return false
	}
	c := &t.cols[col]
	if c.kind == vec.KindNull {
		return c.explicitNull != nil && c.explicitNull.Count() == t.Entries
	}
	if c.valid == nil {
		return true
	}
	if c.explicitNull == nil {
		return false
	}
	present := 0
	for i := range c.valid {
		present += bits.OnesCount64(c.valid[i] | c.explicitNull[i])
	}

	return present == t.Entries
}

// probeString returns the row index matching b when t.keyMode == lookupKeyString,
// or -1 on miss.
func (t *LookupTable) probeString(b []byte) int {
	tags := t.tags
	slots := t.slots
	if len(tags) == 0 || len(slots) < len(tags) {
		return -1
	}
	mask := len(tags) - 1
	h := vec.Hash(b)
	tag := uint8(h>>56) | 1
	offs := t.keyOffs
	data := t.keyData
	for i := int(h) & mask; ; i = (i + 1) & mask {
		tg := tags[i]
		if tg == 0 {
			return -1
		}
		if tg == tag {
			row := slots[i]
			if string(data[offs[row]:offs[row+1]]) == string(b) {
				return int(row)
			}
		}
	}
}

// probeInt returns the row index matching v when t.keyMode == lookupKeyInt,
// or -1 on miss.
func (t *LookupTable) probeInt(v int64) int {
	tags := t.tags
	slots := t.slots
	if len(tags) == 0 || len(slots) < len(tags) {
		return -1
	}
	mask := len(tags) - 1
	h := vec.Mix64(uint64(v))
	tag := uint8(h>>56) | 1
	keys := t.intKeys
	for i := int(h) & mask; ; i = (i + 1) & mask {
		tg := tags[i]
		if tg == 0 {
			return -1
		}
		if tg == tag {
			row := slots[i]
			if keys[row] == v {
				return int(row)
			}
		}
	}
}

// probeEncoded returns the row index matching canonical AppendKey bytes when
// t.keyMode == lookupKeyEncoded, or -1 on miss.
func (t *LookupTable) probeEncoded(key []byte) int {
	tags := t.tags
	slots := t.slots
	if len(tags) == 0 || len(slots) < len(tags) {
		return -1
	}
	mask := len(tags) - 1
	h := vec.Hash(key)
	tag := uint8(h>>56) | 1
	offs := t.keyOffs
	data := t.keyData
	for i := int(h) & mask; ; i = (i + 1) & mask {
		tg := tags[i]
		if tg == 0 {
			return -1
		}
		if tg == tag {
			row := slots[i]
			if string(data[offs[row]:offs[row+1]]) == string(key) {
				return int(row)
			}
		}
	}
}

func (c *lookupCol) valueAt(row int) Value {
	if c.valid != nil && !c.valid.Get(row) {
		return Value{Kind: vec.KindNull}
	}
	switch c.kind {
	case vec.KindNull:
		return Value{Kind: vec.KindNull}
	case vec.KindBool:
		return Value{Kind: vec.KindBool, Bool: c.bools.Get(row)}
	case vec.KindInt:
		return Value{Kind: vec.KindInt, Int: c.ints[row]}
	case vec.KindFloat:
		return Value{Kind: vec.KindFloat, Float: c.floats[row]}
	case vec.KindString:
		if c.dictValid {
			var code int
			if len(c.rowCodes8) != 0 {
				code = int(c.rowCodes8[row])
			} else {
				code = int(c.rowCodes16[row])
			}

			return Value{Kind: vec.KindString, Bytes: c.dictData[c.dictOffs[code]:c.dictOffs[code+1]]}
		}

		return Value{Kind: vec.KindString, Bytes: c.data[c.offs[row]:c.offs[row+1]]}
	case vec.KindVariant:
		return Value{Kind: vec.KindVariant, Bytes: c.data[c.offs[row]:c.offs[row+1]]}
	case KindAny:
		k := c.rowKinds[row]
		slot := int(c.rowSlots[row])
		switch k {
		case vec.KindBool:
			return Value{Kind: vec.KindBool, Bool: c.bools.Get(slot)}
		case vec.KindInt:
			return Value{Kind: vec.KindInt, Int: c.ints[slot]}
		case vec.KindFloat:
			return Value{Kind: vec.KindFloat, Float: c.floats[slot]}
		case vec.KindString, vec.KindVariant:
			return Value{Kind: k, Bytes: c.data[c.offs[slot]:c.offs[slot+1]]}
		}
	}

	return Value{Kind: vec.KindNull}
}

func (c *lookupCol) valueAtField(row int, field bool) Value {
	if c.valid != nil && !c.valid.Get(row) {
		if field {
			if c.explicitNull != nil && c.explicitNull.Get(row) {
				return Value{Kind: vec.KindNull}
			}

			return Value{}
		}

		return Value{Kind: vec.KindNull}
	}
	if c.kind == vec.KindNull {
		if field {
			if c.explicitNull != nil && c.explicitNull.Get(row) {
				return Value{Kind: vec.KindNull}
			}

			return Value{}
		}

		return Value{Kind: vec.KindNull}
	}

	return c.valueAt(row)
}

func (t *LookupTable) valueAt(col, row int) Value {
	if row < 0 {
		return Value{Kind: vec.KindNull}
	}
	if col == LookupMatchCol {
		return Value{Kind: vec.KindBool, Bool: true}
	}
	if col < 0 || col >= len(t.cols) {
		return Value{Kind: vec.KindNull}
	}

	return t.cols[col].valueAt(row)
}

// EvalValueField probes t with vals and preserves the absent-vs-null
// distinction when field is true.
func (t *LookupTable) EvalValueField(col int, vals []Value, field bool, buf []byte) (Value, []byte) {
	if !field || col == LookupMatchCol {
		return t.EvalValue(col, vals, buf)
	}
	if t == nil || t.Entries == 0 || len(vals) != t.numKeys || col < 0 || col >= len(t.cols) {
		return Value{}, buf
	}
	row := t.probeValues(vals)
	if row < 0 {
		return Value{}, buf
	}

	return t.cols[col].valueAtField(row, true), buf
}

func (t *LookupTable) probeValues(vals []Value) int {
	switch t.keyMode {
	case lookupKeyString:
		v := vals[0]
		if v.IsNull() {
			if t.matchNull {
				return int(t.nullRow)
			}

			return -1
		}
		if v.Kind != vec.KindString {
			return -1
		}

		return t.probeString(v.Bytes)
	case lookupKeyInt:
		v := vals[0]
		if v.IsNull() {
			if t.matchNull {
				return int(t.nullRow)
			}

			return -1
		}
		switch v.Kind {
		case vec.KindInt:
			return t.probeInt(v.Int)
		case vec.KindFloat:
			if iv, ok := whole(v.Float); ok {
				return t.probeInt(iv)
			}
		}

		return -1
	case lookupKeyEncoded:
		var stack [64]byte
		key := stack[:0]
		for _, v := range vals {
			if v.IsNull() {
				if !t.matchNull {
					return -1
				}
				key = AppendKey(key, Value{})

				continue
			}
			key = AppendKey(key, v)
		}

		return t.probeEncoded(key)
	}

	return -1
}

// LookupString probes a single-key table with raw string bytes b and returns
// column col (or null on miss).
func (t *LookupTable) LookupString(col int, b []byte) Value {
	if t == nil || t.Entries == 0 || t.numKeys != 1 {
		return Value{Kind: vec.KindNull}
	}
	var row int
	switch t.keyMode {
	case lookupKeyString:
		row = t.probeString(b)
	case lookupKeyEncoded:
		var stack [64]byte
		key := appendKeyBytes(stack[:0], tagString, b, false)
		row = t.probeEncoded(key)
	default:
		return Value{Kind: vec.KindNull}
	}

	return t.valueAt(col, row)
}

// EvalValue probes t with vals (length == t.numKeys) and returns column col.
func (t *LookupTable) EvalValue(col int, vals []Value, buf []byte) (Value, []byte) {
	if t == nil || t.Entries == 0 || len(vals) != t.numKeys {
		return Value{Kind: vec.KindNull}, buf
	}
	row := t.probeValues(vals)

	return t.valueAt(col, row), buf
}

// LookupBuilder incrementally collects rows for an immutable LookupTable,
// enforcing row caps, optional unique-key checks, and mem.Budget accounting.
type LookupBuilder struct {
	budget           *mem.Budget
	acct             mem.Account
	numKeys          int
	numCols          int
	maxRows          int
	rejectDuplicates bool
	matchNull        bool
	nullRow          int32
	entries          int

	// Key tracking during build.
	allStringKeys bool
	allIntKeys    bool
	keyKindSeen   vec.Kind
	mixedKeyKinds bool
	rawIntKeys    []int64
	rawStrOffs    []uint32
	rawStrData    []byte

	// Canonical AppendKey deduplication table during build.
	encOffs []uint32
	encData []byte
	tags    []uint8
	slots   []uint32
	mask    uint64
	encBuf  []byte

	// Per-column staged values (zero-pointer slices).
	cols []lookupColBuilder
}

type lookupColBuilder struct {
	kindsMask       uint8
	hasNull         bool
	hasExplicitNull bool
	rowKinds        []vec.Kind
	rowSlots        []uint32
	ints            []int64
	floats          []float64
	bools           vec.Bitmap
	boolCount       int
	offs            []uint32
	data            []byte
}

// NewLookupBuilder starts building a LookupTable with numKeys join keys and
// numCols payload columns charged to budget.
func NewLookupBuilder(budget *mem.Budget, numKeys, numCols int, rejectDuplicates bool, maxRows int) *LookupBuilder {
	return NewLookupBuilderHint(budget, numKeys, numCols, rejectDuplicates, maxRows, 0)
}

// NewLookupBuilderHint starts building a LookupTable pre-sized for hintRows
// expected entries when hintRows > 0.
func NewLookupBuilderHint(budget *mem.Budget, numKeys, numCols int, rejectDuplicates bool, maxRows, hintRows int) *LookupBuilder {
	if hintRows < 0 {
		hintRows = 0
	}
	if maxRows > 0 && hintRows > maxRows {
		hintRows = maxRows
	}
	cols := make([]lookupColBuilder, numCols)
	for i := range cols {
		if hintRows > 0 {
			cols[i].rowKinds = make([]vec.Kind, 0, hintRows)
			cols[i].rowSlots = make([]uint32, 0, hintRows)
		}
		cols[i].offs = []uint32{0}
	}
	encOffs := make([]uint32, 1, hintRows+1)
	var rawStrOffs []uint32
	if numKeys == 1 {
		rawStrOffs = make([]uint32, 1, hintRows+1)
	}

	return &LookupBuilder{
		budget:           budget,
		acct:             mem.NewAccount(budget, "lookup"),
		numKeys:          numKeys,
		numCols:          numCols,
		maxRows:          maxRows,
		rejectDuplicates: rejectDuplicates,
		nullRow:          -1,
		allStringKeys:    numKeys == 1,
		allIntKeys:       numKeys == 1,
		rawStrOffs:       rawStrOffs,
		encOffs:          encOffs,
		cols:             cols,
	}
}

// SetMatchNullKeys configures b so rows with NULL keys are retained and probed
// as a matching partition rather than skipped. Must be called before AddRow.
func (b *LookupBuilder) SetMatchNullKeys(matchNull bool) {
	b.matchNull = matchNull
}

// Close releases all memory held by an unfrozen builder.
func (b *LookupBuilder) Close() {
	if b == nil {
		return
	}
	b.acct.ReleaseAll()
	b.tags = nil
	b.slots = nil
	b.encOffs = nil
	b.encData = nil
	b.rawIntKeys = nil
	b.rawStrOffs = nil
	b.rawStrData = nil
	b.cols = nil
}

func (b *LookupBuilder) heldBytes() int64 {
	n := int64(cap(b.tags)) +
		int64(cap(b.slots))*4 +
		int64(cap(b.encOffs))*4 +
		int64(cap(b.encData)) +
		int64(cap(b.rawIntKeys))*8 +
		int64(cap(b.rawStrOffs))*4 +
		int64(cap(b.rawStrData))
	for i := range b.cols {
		c := &b.cols[i]
		n += int64(cap(c.rowKinds)) +
			int64(cap(c.rowSlots))*4 +
			int64(cap(c.ints))*8 +
			int64(cap(c.floats))*8 +
			int64(cap(c.bools))*8 +
			int64(cap(c.offs))*4 +
			int64(cap(c.data))
	}

	return n
}

func (b *LookupBuilder) growHash() error {
	newCap := 16
	if len(b.tags) > 0 {
		newCap = len(b.tags) * 2
	}
	// Charge before allocating the new hash table so tight limits trigger early.
	if err := b.acct.Set(b.heldBytes() + int64(newCap)*5); err != nil {
		return err
	}
	tags := make([]uint8, newCap)
	slots := make([]uint32, newCap)
	mask := uint64(newCap - 1)
	offs, data := b.encOffs, b.encData
	for row := 0; row < b.entries; row++ {
		key := data[offs[row]:offs[row+1]]
		h := vec.Hash(key)
		tg := uint8(h>>56) | 1
		for i := h & mask; ; i = (i + 1) & mask {
			if tags[i] == 0 {
				tags[i] = tg
				slots[i] = uint32(row)

				break
			}
		}
	}
	b.tags, b.slots, b.mask = tags, slots, mask

	return b.acct.Set(b.heldBytes())
}

// AddRow inserts one right-side row. Rows with any null key are ignored unless
// SetMatchNullKeys(true) was set. Duplicate keys either return
// ErrLookupDuplicateKey (when rejectDuplicates is set) or are ignored (first
// row wins).
func (b *LookupBuilder) AddRow(keys, vals []Value) error {
	enc := b.encBuf[:0]
	for _, k := range keys {
		if k.IsNull() {
			if !b.matchNull {
				return nil
			}
			enc = AppendKey(enc, Value{})

			continue
		}
		enc = AppendKey(enc, k)
	}
	b.encBuf = enc

	if len(b.tags) == 0 || (b.entries+1)*2 > len(b.tags) {
		if err := b.growHash(); err != nil {
			return err
		}
	}

	h := vec.Hash(enc)
	tg := uint8(h>>56) | 1
	mask := b.mask
	var insertSlot uint64
	for i := h & mask; ; i = (i + 1) & mask {
		t := b.tags[i]
		if t == 0 {
			insertSlot = i

			break
		}
		if t == tg {
			row := b.slots[i]
			if string(b.encData[b.encOffs[row]:b.encOffs[row+1]]) == string(enc) {
				if b.rejectDuplicates {
					return ErrLookupDuplicateKey
				}

				return nil
			}
		}
	}

	if b.maxRows > 0 && b.entries >= b.maxRows {
		return ErrLookupTooLarge
	}

	rowID := b.entries
	if uint64(len(b.encData))+uint64(len(enc)) > math.MaxUint32 {
		return errComputedStrings
	}
	b.encData = append(b.encData, enc...)
	b.encOffs = append(b.encOffs, uint32(len(b.encData)))
	b.tags[insertSlot] = tg
	b.slots[insertSlot] = uint32(rowID)

	if b.numKeys == 1 {
		k := keys[0]
		if k.IsNull() {
			b.nullRow = int32(rowID)
			if b.allStringKeys {
				// Keep rawStrOffs dense with an empty placeholder at nullRow.
				b.rawStrOffs = append(b.rawStrOffs, uint32(len(b.rawStrData)))
			}
			if b.allIntKeys {
				b.rawIntKeys = append(b.rawIntKeys, 0)
			}
		} else {
			if b.keyKindSeen == KindAny {
				b.keyKindSeen = k.Kind
			} else if b.keyKindSeen != k.Kind {
				b.mixedKeyKinds = true
			}
			if b.allStringKeys {
				if k.Kind == vec.KindString && uint64(len(b.rawStrData))+uint64(len(k.Bytes)) <= math.MaxUint32 {
					b.rawStrData = append(b.rawStrData, k.Bytes...)
					b.rawStrOffs = append(b.rawStrOffs, uint32(len(b.rawStrData)))
				} else {
					b.allStringKeys = false
					b.rawStrData = nil
					b.rawStrOffs = nil
				}
			}
			if b.allIntKeys {
				switch k.Kind {
				case vec.KindInt:
					b.rawIntKeys = append(b.rawIntKeys, k.Int)
				case vec.KindFloat:
					if iv, ok := whole(k.Float); ok {
						b.rawIntKeys = append(b.rawIntKeys, iv)
					} else {
						b.allIntKeys = false
						b.rawIntKeys = nil
					}
				default:
					b.allIntKeys = false
					b.rawIntKeys = nil
				}
			}
		}
	}

	for ci := range b.cols {
		c := &b.cols[ci]
		var v Value
		if ci < len(vals) {
			v = vals[ci]
		}
		if v.IsNull() {
			c.hasNull = true
			if v.Kind == vec.KindNull {
				c.hasExplicitNull = true
				c.rowKinds = append(c.rowKinds, vec.KindNull)
			} else {
				c.rowKinds = append(c.rowKinds, KindAny)
			}
			c.rowSlots = append(c.rowSlots, 0)

			continue
		}
		c.kindsMask |= kindBit(v.Kind)
		c.rowKinds = append(c.rowKinds, v.Kind)
		switch v.Kind {
		case vec.KindBool:
			slot := c.boolCount
			c.boolCount++
			words := vec.BitmapWords(c.boolCount)
			if len(c.bools) < words {
				c.bools = append(c.bools, 0)
			}
			if v.Bool {
				c.bools.Set(slot)
			}
			c.rowSlots = append(c.rowSlots, uint32(slot))
		case vec.KindInt:
			c.rowSlots = append(c.rowSlots, uint32(len(c.ints)))
			c.ints = append(c.ints, v.Int)
		case vec.KindFloat:
			c.rowSlots = append(c.rowSlots, uint32(len(c.floats)))
			c.floats = append(c.floats, v.Float)
		case vec.KindString, vec.KindVariant:
			if uint64(len(c.data))+uint64(len(v.Bytes)) > math.MaxUint32 {
				return errComputedStrings
			}
			c.rowSlots = append(c.rowSlots, uint32(len(c.offs)-1))
			c.data = append(c.data, v.Bytes...)
			c.offs = append(c.offs, uint32(len(c.data)))
		default:
			c.hasNull = true
			c.rowKinds[len(c.rowKinds)-1] = vec.KindNull
			c.rowSlots = append(c.rowSlots, 0)
		}
	}

	b.entries++
	if b.entries&63 == 0 {
		if err := b.acct.Set(b.heldBytes()); err != nil {
			return err
		}
	}

	return nil
}

// Freeze builds the final immutable LookupTable, charges its exact backing
// slices to its mem.Account, and releases temporary build state.
func (b *LookupBuilder) Freeze() (*LookupTable, error) {
	defer b.Close()

	lt := &LookupTable{
		id:         nextLookupID.Add(1),
		numKeys:    b.numKeys,
		matchNull:  b.matchNull,
		nullRow:    b.nullRow,
		Entries:    b.entries,
		ValueKinds: make([]vec.Kind, b.numCols),
		cols:       make([]lookupCol, b.numCols),
		acct:       mem.NewAccount(b.budget, "lookup"),
	}
	if b.entries == 0 {
		lt.keyMode = lookupKeyEmpty
		for i := range lt.cols {
			lt.cols[i].kind = vec.KindNull
			lt.ValueKinds[i] = vec.KindNull
		}

		return lt, nil
	}

	// Build final open-addressed key index in optimal mode.
	htSize := 16
	for htSize < b.entries*2 {
		htSize <<= 1
	}
	mask := uint64(htSize - 1)
	lt.tags = make([]uint8, htSize)
	lt.slots = make([]uint32, htSize)

	switch {
	case b.allStringKeys && b.keyKindSeen == vec.KindString:
		lt.keyMode = lookupKeyString
		lt.KeyKind = vec.KindString
		lt.keyOffs = b.rawStrOffs
		lt.keyData = b.rawStrData
		b.rawStrOffs, b.rawStrData = nil, nil
		for row := 0; row < b.entries; row++ {
			if int32(row) == b.nullRow {
				continue
			}
			k := lt.keyData[lt.keyOffs[row]:lt.keyOffs[row+1]]
			h := vec.Hash(k)
			tg := uint8(h>>56) | 1
			for i := h & mask; ; i = (i + 1) & mask {
				if lt.tags[i] == 0 {
					lt.tags[i] = tg
					lt.slots[i] = uint32(row)

					break
				}
			}
		}
	case b.allIntKeys && (b.keyKindSeen == vec.KindInt || b.keyKindSeen == vec.KindFloat):
		lt.keyMode = lookupKeyInt
		lt.KeyKind = vec.KindInt
		lt.intKeys = b.rawIntKeys
		b.rawIntKeys = nil
		for row := 0; row < b.entries; row++ {
			if int32(row) == b.nullRow {
				continue
			}
			h := vec.Mix64(uint64(lt.intKeys[row]))
			tg := uint8(h>>56) | 1
			for i := h & mask; ; i = (i + 1) & mask {
				if lt.tags[i] == 0 {
					lt.tags[i] = tg
					lt.slots[i] = uint32(row)

					break
				}
			}
		}
	default:
		lt.keyMode = lookupKeyEncoded
		if b.numKeys == 1 && !b.mixedKeyKinds && b.nullRow < 0 {
			lt.KeyKind = b.keyKindSeen
		}
		lt.keyOffs = b.encOffs
		lt.keyData = b.encData
		b.encOffs, b.encData = nil, nil
		for row := 0; row < b.entries; row++ {
			k := lt.keyData[lt.keyOffs[row]:lt.keyOffs[row+1]]
			h := vec.Hash(k)
			tg := uint8(h>>56) | 1
			for i := h & mask; ; i = (i + 1) & mask {
				if lt.tags[i] == 0 {
					lt.tags[i] = tg
					lt.slots[i] = uint32(row)

					break
				}
			}
		}
	}

	// Compact each payload column into its tightest dense representation.
	for ci := range b.cols {
		cb := &b.cols[ci]
		dst := &lt.cols[ci]
		dst.kindsMask = cb.kindsMask
		n := b.entries

		if cb.hasExplicitNull {
			dst.explicitNull = make(vec.Bitmap, vec.BitmapWords(n))
			for row := 0; row < n; row++ {
				if cb.rowKinds[row] == vec.KindNull {
					dst.explicitNull.Set(row)
				}
			}
		}
		switch {
		case cb.kindsMask == 0:
			dst.kind = vec.KindNull
		case bits.OnesCount8(cb.kindsMask) == 1:
			k := vec.Kind(bits.TrailingZeros8(cb.kindsMask))
			dst.kind = k
			if cb.hasNull {
				dst.valid = make(vec.Bitmap, vec.BitmapWords(n))
			}
			switch k {
			case vec.KindBool:
				dst.bools = make(vec.Bitmap, vec.BitmapWords(n))
				for row := 0; row < n; row++ {
					if cb.rowKinds[row] == vec.KindBool {
						if dst.valid != nil {
							dst.valid.Set(row)
						}
						if cb.bools.Get(int(cb.rowSlots[row])) {
							dst.bools.Set(row)
						}
					}
				}
			case vec.KindInt:
				dst.ints = make([]int64, n)
				for row := 0; row < n; row++ {
					if cb.rowKinds[row] == vec.KindInt {
						if dst.valid != nil {
							dst.valid.Set(row)
						}
						dst.ints[row] = cb.ints[cb.rowSlots[row]]
					}
				}
			case vec.KindFloat:
				dst.floats = make([]float64, n)
				for row := 0; row < n; row++ {
					if cb.rowKinds[row] == vec.KindFloat {
						if dst.valid != nil {
							dst.valid.Set(row)
						}
						dst.floats[row] = cb.floats[cb.rowSlots[row]]
					}
				}
			case vec.KindString:
				freezeLookupStrings(dst, cb, n)
			case vec.KindVariant:
				dst.offs = make([]uint32, n+1)
				dst.data = make([]byte, 0, len(cb.data))
				for row := 0; row < n; row++ {
					if cb.rowKinds[row] == vec.KindVariant {
						if dst.valid != nil {
							dst.valid.Set(row)
						}
						sl := cb.rowSlots[row]
						dst.data = append(dst.data, cb.data[cb.offs[sl]:cb.offs[sl+1]]...)
					}
					dst.offs[row+1] = uint32(len(dst.data))
				}
			}
		default:
			dst.kind = KindAny
			if cb.hasNull {
				dst.valid = make(vec.Bitmap, vec.BitmapWords(n))
				for row := 0; row < n; row++ {
					if cb.rowKinds[row] != vec.KindNull && cb.rowKinds[row] != KindAny {
						dst.valid.Set(row)
					}
				}
			}
			dst.rowKinds = cb.rowKinds
			dst.rowSlots = cb.rowSlots
			dst.ints = cb.ints
			dst.floats = cb.floats
			dst.bools = cb.bools
			dst.offs = cb.offs
			dst.data = cb.data
			cb.rowKinds, cb.rowSlots, cb.ints, cb.floats, cb.bools, cb.offs, cb.data = nil, nil, nil, nil, nil, nil, nil
		}
		lt.ValueKinds[ci] = dst.kind
	}

	// Release builder temporary accounting before charging the final table so
	// Peak/Used reflect the frozen table accurately.
	b.acct.ReleaseAll()
	if err := lt.acct.ReserveNow(lt.heldBytes()); err != nil {
		lt.Release()

		return nil, err
	}

	return lt, nil
}

// freezeLookupStrings deduplicates a single-kind KindString column into a
// compact dictionary (<= 65536 unique values) so block evaluation can emit
// zero-copy vec.Dict columns directly, falling back to flat bytes above 65536.
func freezeLookupStrings(dst *lookupCol, cb *lookupColBuilder, n int) {
	htSize := 16
	for htSize < n*2 && htSize < 1<<18 {
		htSize <<= 1
	}
	ht := make([]uint32, htSize)
	htMask := uint64(htSize - 1)
	dictOffs := make([]uint32, 1, min(n, 256)+1)
	dictData := make([]byte, 0, min(len(cb.data), 4096))
	codes := make([]uint16, n)
	tooMany := false

	for row := 0; row < n; row++ {
		if cb.rowKinds[row] != vec.KindString {
			continue
		}
		if dst.valid != nil {
			dst.valid.Set(row)
		}
		sl := cb.rowSlots[row]
		v := cb.data[cb.offs[sl]:cb.offs[sl+1]]
		h := vec.Hash(v)
		found := false
		for i := h & htMask; ; i = (i + 1) & htMask {
			ent := ht[i]
			if ent == 0 {
				u := len(dictOffs) - 1
				if u >= 1<<16 {
					tooMany = true

					break
				}
				dictData = append(dictData, v...)
				dictOffs = append(dictOffs, uint32(len(dictData)))
				ht[i] = uint32(u + 1)
				codes[row] = uint16(u)
				found = true

				break
			}
			code := int(ent - 1)
			if string(dictData[dictOffs[code]:dictOffs[code+1]]) == string(v) {
				codes[row] = uint16(code)
				found = true

				break
			}
		}
		if tooMany || !found {
			break
		}
	}

	if !tooMany {
		u := len(dictOffs) - 1
		dst.dictValid = true
		dst.dictLen = u
		dst.dictOffs = dictOffs
		dst.dictData = dictData
		if u <= 256 {
			c8 := make([]uint8, n)
			for i, c := range codes {
				c8[i] = uint8(c)
			}
			dst.rowCodes8 = c8
		} else {
			dst.rowCodes16 = codes
		}

		return
	}

	// Fallback: >65536 unique string values stored flat.
	dst.offs = make([]uint32, n+1)
	dst.data = make([]byte, 0, len(cb.data))
	for row := 0; row < n; row++ {
		if cb.rowKinds[row] == vec.KindString {
			if dst.valid != nil {
				dst.valid.Set(row)
			}
			sl := cb.rowSlots[row]
			dst.data = append(dst.data, cb.data[cb.offs[sl]:cb.offs[sl+1]]...)
		}
		dst.offs[row+1] = uint32(len(dst.data))
	}
}

// BuildLookupTableFromResult constructs an immutable LookupTable directly from
// a columnar exec.Result without materializing per-row maps.
func BuildLookupTableFromResult(
	ctx context.Context,
	budget *mem.Budget,
	res *Result,
	keyCols []int,
	valCols []int,
	rejectDuplicates bool,
	maxRows int,
) (*LookupTable, error) {
	return BuildLookupTableFromResultWithNulls(ctx, budget, res, keyCols, valCols, rejectDuplicates, false, maxRows)
}

// BuildLookupTableFromResultWithNulls is BuildLookupTableFromResult with
// optional NULL-key matching for partitioned window lookups (eventstats).
func BuildLookupTableFromResultWithNulls(
	ctx context.Context,
	budget *mem.Budget,
	res *Result,
	keyCols []int,
	valCols []int,
	rejectDuplicates bool,
	matchNull bool,
	maxRows int,
) (*LookupTable, error) {
	if !matchNull && res != nil && res.Rows > 0 && len(keyCols) == 1 && keyCols[0] >= 0 && keyCols[0] < len(res.Columns) &&
		res.Columns[keyCols[0]].Kind == vec.KindString {
		if lt, ok, err := buildSingleStringLookupFromResult(ctx, budget, res, keyCols[0], valCols, rejectDuplicates, maxRows); ok || err != nil {
			return lt, err
		}
	}

	hint := 0
	if res != nil {
		hint = res.Rows
	}
	b := NewLookupBuilderHint(budget, len(keyCols), len(valCols), rejectDuplicates, maxRows, hint)
	b.SetMatchNullKeys(matchNull)
	defer b.Close()

	if res == nil || res.Rows == 0 {
		return b.Freeze()
	}
	keys := make([]Value, len(keyCols))
	vals := make([]Value, len(valCols))
	for row := 0; row < res.Rows; row++ {
		if row&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		for i, kc := range keyCols {
			if kc >= 0 && kc < len(res.Columns) {
				keys[i] = res.Value(row, kc)
			} else {
				keys[i] = Value{Kind: vec.KindNull}
			}
		}
		for i, vc := range valCols {
			if vc >= 0 && vc < len(res.Columns) {
				vals[i] = res.Value(row, vc)
			} else {
				vals[i] = Value{}
			}
		}
		if err := b.AddRow(keys, vals); err != nil {
			return nil, err
		}
	}

	return b.Freeze()
}

// buildSingleStringLookupFromResult builds a lookupKeyString LookupTable in
// one pass directly from a columnar exec.Result without AppendKey staging,
// slice doublings, or a second rehash.
func buildSingleStringLookupFromResult(
	ctx context.Context,
	budget *mem.Budget,
	res *Result,
	keyCol int,
	valCols []int,
	rejectDuplicates bool,
	maxRows int,
) (*LookupTable, bool, error) {
	n := res.Rows
	if maxRows > 0 && n > maxRows {
		// Check whether deduplication or null skipping brings it under maxRows
		// via the general builder.
		return nil, false, nil
	}
	// Require every value column to be absent or a single fixed non-mixed kind
	// so we can populate dense arrays in one pass.
	for _, vc := range valCols {
		if vc >= 0 && vc < len(res.Columns) {
			k := res.Columns[vc].Kind
			if k == KindAny || k == vec.KindVariant {
				return nil, false, nil
			}
		}
	}

	htSize := 16
	for htSize < n*2 {
		htSize <<= 1
	}
	kc := &res.Columns[keyCol]
	keyBytesEst := len(kc.strs.data)
	estBytes := int64(htSize)*5 + int64(n+1)*4 + int64(keyBytesEst) + int64(n)*4
	lt := &LookupTable{
		id:         nextLookupID.Add(1),
		numKeys:    1,
		KeyKind:    vec.KindString,
		ValueKinds: make([]vec.Kind, len(valCols)),
		keyMode:    lookupKeyString,
		nullRow:    -1,
		cols:       make([]lookupCol, len(valCols)),
		acct:       mem.NewAccount(budget, "lookup"),
	}
	if err := lt.acct.ReserveNow(estBytes); err != nil {
		lt.Release()

		return nil, true, err
	}

	tags := make([]uint8, htSize)
	slots := make([]uint32, htSize)
	mask := uint64(htSize - 1)
	keyOffs := make([]uint32, 1, n+1)
	keyData := make([]byte, 0, keyBytesEst)
	keptRows := make([]int32, 0, n)

	for row := 0; row < n; row++ {
		if row&1023 == 0 {
			if err := ctx.Err(); err != nil {
				lt.Release()

				return nil, true, err
			}
		}
		kv := res.Value(row, keyCol)
		if kv.Kind != vec.KindString {
			continue
		}
		b := kv.Bytes
		h := vec.Hash(b)
		tg := uint8(h>>56) | 1
		dup := false
		var insertSlot uint64
		for i := h & mask; ; i = (i + 1) & mask {
			t := tags[i]
			if t == 0 {
				insertSlot = i

				break
			}
			if t == tg {
				prev := slots[i]
				if string(keyData[keyOffs[prev]:keyOffs[prev+1]]) == string(b) {
					if rejectDuplicates {
						lt.Release()

						return nil, true, ErrLookupDuplicateKey
					}
					dup = true

					break
				}
			}
		}
		if dup {
			continue
		}
		if uint64(len(keyData))+uint64(len(b)) > math.MaxUint32 {
			lt.Release()

			return nil, true, errComputedStrings
		}
		rowID := uint32(len(keptRows))
		keyData = append(keyData, b...)
		keyOffs = append(keyOffs, uint32(len(keyData)))
		tags[insertSlot] = tg
		slots[insertSlot] = rowID
		keptRows = append(keptRows, int32(row))
	}

	entries := len(keptRows)
	lt.Entries = entries
	if entries == 0 {
		lt.keyMode = lookupKeyEmpty
		lt.KeyKind = KindAny
		for i := range lt.cols {
			lt.cols[i].kind = vec.KindNull
			lt.ValueKinds[i] = vec.KindNull
		}
		_ = lt.acct.Set(lt.heldBytes())

		return lt, true, nil
	}
	lt.tags, lt.slots, lt.keyOffs, lt.keyData = tags, slots, keyOffs, keyData

	// Populate each output column directly from keptRows.
	for ci, vc := range valCols {
		dst := &lt.cols[ci]
		if vc < 0 || vc >= len(res.Columns) {
			dst.kind = vec.KindNull
			lt.ValueKinds[ci] = vec.KindNull

			continue
		}
		srcCol := &res.Columns[vc]
		k := srcCol.Kind
		switch k {
		case vec.KindString:
			if err := fillDirectLookupStrings(dst, res, vc, keptRows, &lt.acct, lt.heldBytes()); err != nil {
				lt.Release()

				return nil, true, err
			}
			lt.ValueKinds[ci] = dst.kind
		case vec.KindInt:
			dst.ints = make([]int64, entries)
			hasNull := false
			for i, srcRow := range keptRows {
				v := res.Value(int(srcRow), vc)
				if v.Kind == vec.KindInt {
					dst.ints[i] = v.Int
					if dst.valid != nil {
						dst.valid.Set(i)
					}
				} else {
					if !hasNull {
						hasNull = true
						dst.valid = make(vec.Bitmap, vec.BitmapWords(entries))
						for prev := 0; prev < i; prev++ {
							dst.valid.Set(prev)
						}
					}
					if v.Kind == vec.KindNull {
						if dst.explicitNull == nil {
							dst.explicitNull = make(vec.Bitmap, vec.BitmapWords(entries))
						}
						dst.explicitNull.Set(i)
					}
				}
			}
			if dst.valid != nil && dst.valid.Count() == 0 {
				dst.ints = nil
				dst.valid = nil
				dst.kind = vec.KindNull
			} else {
				dst.kind = vec.KindInt
				dst.kindsMask = kindBit(vec.KindInt)
			}
			lt.ValueKinds[ci] = dst.kind
		case vec.KindFloat:
			dst.floats = make([]float64, entries)
			hasNull := false
			for i, srcRow := range keptRows {
				v := res.Value(int(srcRow), vc)
				if v.Kind == vec.KindFloat {
					dst.floats[i] = v.Float
					if dst.valid != nil {
						dst.valid.Set(i)
					}
				} else {
					if !hasNull {
						hasNull = true
						dst.valid = make(vec.Bitmap, vec.BitmapWords(entries))
						for prev := 0; prev < i; prev++ {
							dst.valid.Set(prev)
						}
					}
					if v.Kind == vec.KindNull {
						if dst.explicitNull == nil {
							dst.explicitNull = make(vec.Bitmap, vec.BitmapWords(entries))
						}
						dst.explicitNull.Set(i)
					}
				}
			}
			if dst.valid != nil && dst.valid.Count() == 0 {
				dst.floats = nil
				dst.valid = nil
				dst.kind = vec.KindNull
			} else {
				dst.kind = vec.KindFloat
				dst.kindsMask = kindBit(vec.KindFloat)
			}
			lt.ValueKinds[ci] = dst.kind
		case vec.KindBool:
			dst.bools = make(vec.Bitmap, vec.BitmapWords(entries))
			hasNull := false
			for i, srcRow := range keptRows {
				v := res.Value(int(srcRow), vc)
				if v.Kind == vec.KindBool {
					if v.Bool {
						dst.bools.Set(i)
					}
					if dst.valid != nil {
						dst.valid.Set(i)
					}
				} else {
					if !hasNull {
						hasNull = true
						dst.valid = make(vec.Bitmap, vec.BitmapWords(entries))
						for prev := 0; prev < i; prev++ {
							dst.valid.Set(prev)
						}
					}
					if v.Kind == vec.KindNull {
						if dst.explicitNull == nil {
							dst.explicitNull = make(vec.Bitmap, vec.BitmapWords(entries))
						}
						dst.explicitNull.Set(i)
					}
				}
			}
			if dst.valid != nil && dst.valid.Count() == 0 {
				dst.bools = nil
				dst.valid = nil
				dst.kind = vec.KindNull
			} else {
				dst.kind = vec.KindBool
				dst.kindsMask = kindBit(vec.KindBool)
			}
			lt.ValueKinds[ci] = dst.kind
		default:
			dst.kind = vec.KindNull
			lt.ValueKinds[ci] = vec.KindNull
		}
	}

	if err := lt.acct.Set(lt.heldBytes()); err != nil {
		lt.Release()

		return nil, true, err
	}

	return lt, true, nil
}

func fillDirectLookupStrings(dst *lookupCol, res *Result, vc int, keptRows []int32, acct *mem.Account, baseHeld int64) error {
	entries := len(keptRows)
	htSize := 16
	for htSize < entries*2 && htSize < 1<<18 {
		htSize <<= 1
	}
	// Charge temporary intern table + codes before allocating.
	if err := acct.Set(baseHeld + int64(htSize)*4 + int64(entries)*2); err != nil {
		return err
	}
	ht := make([]uint32, htSize)
	htMask := uint64(htSize - 1)
	dictOffs := make([]uint32, 1, min(entries, 256)+1)
	dictData := make([]byte, 0, min(len(res.Columns[vc].strs.data), 4096))
	codes := make([]uint16, entries)
	validCount := 0
	tooMany := false

	for i, srcRow := range keptRows {
		v := res.Value(int(srcRow), vc)
		if v.Kind != vec.KindString {
			if dst.valid == nil {
				dst.valid = make(vec.Bitmap, vec.BitmapWords(entries))
				for prev := 0; prev < i; prev++ {
					dst.valid.Set(prev)
				}
			}
			if v.Kind == vec.KindNull {
				if dst.explicitNull == nil {
					dst.explicitNull = make(vec.Bitmap, vec.BitmapWords(entries))
				}
				dst.explicitNull.Set(i)
			}

			continue
		}
		if dst.valid != nil {
			dst.valid.Set(i)
		}
		validCount++
		b := v.Bytes
		h := vec.Hash(b)
		for slot := h & htMask; ; slot = (slot + 1) & htMask {
			ent := ht[slot]
			if ent == 0 {
				u := len(dictOffs) - 1
				if u >= 1<<16 {
					tooMany = true

					break
				}
				dictData = append(dictData, b...)
				dictOffs = append(dictOffs, uint32(len(dictData)))
				ht[slot] = uint32(u + 1)
				codes[i] = uint16(u)

				break
			}
			code := int(ent - 1)
			if string(dictData[dictOffs[code]:dictOffs[code+1]]) == string(b) {
				codes[i] = uint16(code)

				break
			}
		}
		if tooMany {
			break
		}
	}

	if validCount == 0 {
		dst.valid = nil
		dst.kind = vec.KindNull

		return nil
	}
	dst.kind = vec.KindString
	dst.kindsMask = kindBit(vec.KindString)
	if !tooMany {
		u := len(dictOffs) - 1
		dst.dictValid = true
		dst.dictLen = u
		dst.dictOffs = dictOffs
		dst.dictData = dictData
		if u <= 256 {
			c8 := make([]uint8, entries)
			for i, c := range codes {
				c8[i] = uint8(c)
			}
			dst.rowCodes8 = c8
		} else {
			dst.rowCodes16 = codes
		}

		return nil
	}

	// Fallback: >65536 unique strings stored flat.
	dst.valid = nil
	dst.explicitNull = nil
	dst.offs = make([]uint32, entries+1)
	dst.data = make([]byte, 0, len(res.Columns[vc].strs.data))
	for i, srcRow := range keptRows {
		v := res.Value(int(srcRow), vc)
		if v.Kind == vec.KindString {
			if dst.valid != nil {
				dst.valid.Set(i)
			}
			dst.data = append(dst.data, v.Bytes...)
		} else {
			if dst.valid == nil {
				dst.valid = make(vec.Bitmap, vec.BitmapWords(entries))
				for prev := 0; prev < i; prev++ {
					dst.valid.Set(prev)
				}
			}
			if v.Kind == vec.KindNull {
				if dst.explicitNull == nil {
					dst.explicitNull = make(vec.Bitmap, vec.BitmapWords(entries))
				}
				dst.explicitNull.Set(i)
			}
		}
		dst.offs[i+1] = uint32(len(dst.data))
	}

	return nil
}

// evalLookup evaluates OpLookup for n selected rows using dictionary-preserving
// fast paths for single-key string/int columns and falling back to overEntries,
// overPairEntries, or byRow for multi-key and mixed-kind lookups.
func (w *worker) evalLookup(e *sexpr, n int, idx []uint32) (operand, error) {
	lt := e.lookup
	if n == 0 || lt == nil || lt.Entries == 0 {
		return operand{dense: true, computed: !e.lookupField}, nil
	}
	colIdx := int(e.lookupCol)
	if colIdx >= 0 && colIdx >= len(lt.cols) {
		return operand{dense: true, computed: !e.lookupField}, nil
	}
	// When lookupField is set and the column holds explicit JSON null values,
	// evaluate through the explicit-null-aware path so matched explicit nulls
	// keep KindNull while unmatched rows remain absent.
	if e.lookupField && colIdx >= 0 && lt.cols[colIdx].explicitNull != nil {
		return w.evalLookupFieldWithNulls(e, n, idx)
	}
	if colIdx >= 0 && lt.cols[colIdx].kind == vec.KindNull {
		return operand{dense: true, computed: !e.lookupField}, nil
	}

	if len(e.args) == 1 {
		keyOp, err := w.operand(e.args[0], n, idx)
		if err != nil {
			return operand{}, err
		}
		if keyOp.emptyNonNull() {
			if lt.matchNull && lt.nullRow >= 0 {
				o := w.constLookupOperand(&w.outs[e.slot], lt.valueAt(colIdx, int(lt.nullRow)), n, nil, true, n, nil)
				o.computed = !e.lookupField

				return o, nil
			}
			if lt.matchNull && lt.keyMode == lookupKeyEncoded {
				if row := lt.probeValues([]Value{{}}); row >= 0 {
					o := w.constLookupOperand(&w.outs[e.slot], lt.valueAt(colIdx, row), n, nil, true, n, nil)
					o.computed = !e.lookupField

					return o, nil
				}
			}

			return operand{dense: true, computed: !e.lookupField}, nil
		}
		if only := keyOp.onlyNonNull(); only != nil && (!lt.matchNull || only.Valid == nil) {
			switch only.Kind {
			case vec.KindString:
				if lt.keyMode == lookupKeyInt {
					return operand{dense: true, computed: !e.lookupField}, nil
				}
				if only.Layout == vec.Const {
					o := w.evalLookupConstString(e, only, keyOp.dense, n, idx)
					o.computed = !e.lookupField

					return o, nil
				}
				if only.Layout == vec.Dict && only.DictLen() > 0 && only.DictLen() < n {
					if o, handled, err := w.evalLookupDictString(e, only, keyOp.dense, n, idx); handled || err != nil {
						o.computed = !e.lookupField

						return o, err
					}
				}
				if o, handled := w.evalLookupFlatString(e, only, keyOp.dense, n, idx); handled {
					o.computed = !e.lookupField

					return o, nil
				}
			case vec.KindInt:
				if lt.keyMode == lookupKeyInt {
					if only.Layout == vec.Const {
						o := w.evalLookupConstInt(e, only, keyOp.dense, n, idx)
						o.computed = !e.lookupField

						return o, nil
					}
					if o, handled := w.evalLookupFlatInt(e, only, keyOp.dense, n, idx); handled {
						o.computed = !e.lookupField

						return o, nil
					}
				}
			}
		}
		// General single-key fallback (mixed kinds, floats, etc.).
		base := len(w.opers)
		w.opers = append(w.opers, keyOp)
		defer func() { w.opers = w.opers[:base] }()
		args := w.opers[base:]
		if k := loneDictionary(e, args, n); k >= 0 {
			o, err := w.overEntries(e, args, k, n, idx)
			o.computed = !e.lookupField

			return o, err
		}
		o, err := w.byRow(e, args, n, idx, &w.outs[e.slot].row)
		o.computed = !e.lookupField

		return o, err
	}

	// Multi-key lookup: evaluate all key arguments and use pairDictionary or byRow.
	base := len(w.opers)
	defer func() { w.opers = w.opers[:base] }()
	for _, a := range e.args {
		o, err := w.operand(a, n, idx)
		if err != nil {
			return operand{}, err
		}
		w.opers = append(w.opers, o)
	}
	args := w.opers[base:]
	if k := loneDictionary(e, args, n); k >= 0 {
		o, err := w.overEntries(e, args, k, n, idx)
		o.computed = !e.lookupField

		return o, err
	}
	if k0, k1 := pairDictionary(e, args, n); k0 >= 0 {
		o, err := w.overPairEntries(e, args, k0, k1, n, idx)
		o.computed = !e.lookupField

		return o, err
	}
	o, err := w.byRow(e, args, n, idx, &w.outs[e.slot].row)
	o.computed = !e.lookupField

	return o, err
}

func (w *worker) evalLookupFieldWithNulls(e *sexpr, n int, idx []uint32) (operand, error) {
	base := len(w.opers)
	defer func() { w.opers = w.opers[:base] }()
	for _, a := range e.args {
		o, err := w.operand(a, n, idx)
		if err != nil {
			return operand{}, err
		}
		w.opers = append(w.opers, o)
	}
	args := w.opers[base:]
	s := &w.outs[e.slot]
	b := &s.row
	b.begin(n)
	vbase := len(w.vals)
	vals := w.values(len(args))
	defer func() { w.vals = w.vals[:vbase] }()
	lt, colIdx := e.lookup, int(e.lookupCol)
	buf := s.buf
	for j := 0; j < n; j++ {
		if j&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		for i := range args {
			if args[i].dense {
				vals[i] = args[i].at(j)
			} else {
				vals[i] = args[i].at(r)
			}
		}
		var v Value
		v, buf = lt.EvalValueField(colIdx, vals, true, buf[:0])
		if v.Kind == vec.KindNull {
			b.putNull(j)
		} else if v.Kind != KindAny {
			b.put(j, v)
		}
	}
	s.buf = buf
	o, err := b.finish()
	o.computed = false

	return o, err
}

func (w *worker) constLookupOperand(s *scalarOut, v Value, srcRows int, srcValid vec.Bitmap, dense bool, n int, idx []uint32) operand {
	if v.IsNull() {
		return operand{dense: true, computed: true}
	}
	rows, outDense := srcRows, dense
	if srcValid == nil && idx != nil && !dense {
		rows, outDense = n, true
	}
	c := &s.dict
	*c = vec.Column{Kind: v.Kind, Layout: vec.Const, Rows: rows, Valid: srcValid}
	switch v.Kind {
	case vec.KindBool:
		s.lits[0] = uint64(btoi(v.Bool))
		c.Bools = s.lits[:]
	case vec.KindInt:
		s.constInt[0] = v.Int
		c.Ints = s.constInt[:]
	case vec.KindFloat:
		s.constFloat[0] = v.Float
		c.Floats = s.constFloat[:]
	case vec.KindString, vec.KindVariant:
		s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(v.Bytes)))
		c.Offsets, c.Data = s.dictOffs, v.Bytes
	}
	o := operand{dense: outDense, computed: true}
	o.cols[v.Kind] = c

	return o
}

func (w *worker) evalLookupConstString(e *sexpr, src *vec.Column, dense bool, n int, idx []uint32) operand {
	if src.DictLen() == 0 {
		return operand{dense: true, computed: true}
	}
	v := e.lookup.LookupString(int(e.lookupCol), src.DictValue(0))

	return w.constLookupOperand(&w.outs[e.slot], v, src.Rows, src.Valid, dense, n, idx)
}

func (w *worker) evalLookupConstInt(e *sexpr, src *vec.Column, dense bool, n int, idx []uint32) operand {
	row := e.lookup.probeInt(src.Ints[0])
	v := e.lookup.valueAt(int(e.lookupCol), row)

	return w.constLookupOperand(&w.outs[e.slot], v, src.Rows, src.Valid, dense, n, idx)
}

func (t *LookupTable) probeStringAny(b []byte) int {
	if t.keyMode == lookupKeyString {
		return t.probeString(b)
	}
	var stack [64]byte
	key := appendKeyBytes(stack[:0], tagString, b, false)

	return t.probeEncoded(key)
}

// evalLookupDictString probes each dictionary entry of src once and maps codes
// directly onto LookupTable's deduplicated string dictionary (preserving
// vec.Dict / Codes8 for downstream Histogram8), numeric slices, or bool match
// bitmaps with zero per-row hashing.
func (w *worker) evalLookupDictString(e *sexpr, src *vec.Column, dense bool, n int, idx []uint32) (operand, bool, error) {
	lt := e.lookup
	colIdx := int(e.lookupCol)
	s := &w.outs[e.slot]
	entries := src.DictLen()
	srcValid := src.Valid != nil
	gather := idx != nil && !dense
	outRows := n
	outDense := true
	if !gather && n == src.Rows {
		outDense = dense
	}

	if colIdx == LookupMatchCol {
		matchedCount := 0
		table := sized(s.buf, max(entries, 256))
		s.buf = table
		clear(table[:entries])
		offs, data := src.Offsets, src.Data
		if lt.keyMode == lookupKeyString {
			for code := 0; code < entries; code++ {
				if lt.probeString(data[offs[code]:offs[code+1]]) >= 0 {
					table[code] = 0xFF
					matchedCount++
				}
			}
		} else {
			for code := 0; code < entries; code++ {
				if lt.probeStringAny(data[offs[code]:offs[code+1]]) >= 0 {
					table[code] = 0xFF
					matchedCount++
				}
			}
		}
		if matchedCount == 0 {
			return operand{dense: true, computed: true}, true, nil
		}
		s.lits[0] = 1
		if matchedCount == entries {
			return w.constLookupOperand(s, Value{Kind: vec.KindBool, Bool: true}, src.Rows, src.Valid, dense, n, idx), true, nil
		}
		outValid, validCount := buildDictValidBitmap(s, src, table, outRows, srcValid, gather, idx)
		if validCount == 0 {
			return operand{dense: true, computed: true}, true, nil
		}
		if validCount == outRows {
			outValid = nil
		}
		s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: outRows, Valid: outValid, Bools: s.lits[:]}
		o := operand{dense: outDense, computed: true}
		o.cols[vec.KindBool] = &s.dict

		return o, true, nil
	}

	col := &lt.cols[colIdx]
	switch col.kind {
	case vec.KindString:
		if !col.dictValid || col.dictLen > 256 || col.dictLen == 0 {
			return operand{}, false, nil
		}
		remap := sized(w.dictRemap, entries)
		w.dictRemap = remap
		offs, data := src.Offsets, src.Data
		validEntries := 0
		firstCode := uint32(0)
		singleCode := true
		directStr := lt.keyMode == lookupKeyString
		for code := 0; code < entries; code++ {
			var row int
			if directStr {
				row = lt.probeString(data[offs[code]:offs[code+1]])
			} else {
				row = lt.probeStringAny(data[offs[code]:offs[code+1]])
			}
			if row < 0 || (col.valid != nil && !col.valid.Get(row)) {
				remap[code] = 0

				continue
			}
			c := uint32(col.rowCodes8[row]) + 1
			remap[code] = c
			if validEntries == 0 {
				firstCode = c
			} else if c != firstCode {
				singleCode = false
			}
			validEntries++
		}
		if validEntries == 0 {
			return operand{dense: true, computed: true}, true, nil
		}
		if singleCode {
			c := int(firstCode - 1)
			valBytes := col.dictData[col.dictOffs[c]:col.dictOffs[c+1]]
			if validEntries == entries {
				return w.constLookupOperand(s, Value{Kind: vec.KindString, Bytes: valBytes}, src.Rows, src.Valid, dense, n, idx), true, nil
			}
			table := sized(s.buf, max(entries, 256))
			s.buf = table
			for code := 0; code < entries; code++ {
				if remap[code] != 0 {
					table[code] = 0xFF
				} else {
					table[code] = 0
				}
			}
			outValid, validCount := buildDictValidBitmap(s, src, table, outRows, srcValid, gather, idx)
			if validCount == 0 {
				return operand{dense: true, computed: true}, true, nil
			}
			if validCount == outRows {
				outValid = nil
			}
			s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(valBytes)))
			s.dict = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Const,
				Rows:    outRows,
				Valid:   outValid,
				Offsets: s.dictOffs,
				Data:    valBytes,
			}
			o := operand{dense: outDense, computed: true}
			o.cols[vec.KindString] = &s.dict

			return o, true, nil
		}

		dstCodes := sized(s.codes, outRows)
		s.codes = dstCodes
		allValid := validEntries == entries && !srcValid
		if allValid {
			if len(src.Codes8) != 0 {
				var map8 [256]uint8
				for i, m := range remap {
					map8[i] = uint8(m - 1)
				}
				srcCodes := src.Codes8
				if !gather {
					if entries <= 64 {
						vec.MaskLookup8(dstCodes, srcCodes[:outRows], map8[:entries])
					} else {
						for j, sc := range srcCodes[:outRows] {
							dstCodes[j] = map8[sc]
						}
					}
				} else {
					for j, r := range idx[:outRows] {
						dstCodes[j] = map8[srcCodes[r]]
					}
				}
			} else {
				srcCodes := src.Codes16
				if !gather {
					for j, sc := range srcCodes[:outRows] {
						dstCodes[j] = uint8(remap[sc] - 1)
					}
				} else {
					for j, r := range idx[:outRows] {
						dstCodes[j] = uint8(remap[srcCodes[r]] - 1)
					}
				}
			}
			s.dict = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Dict,
				Rows:    outRows,
				Offsets: col.dictOffs,
				Data:    col.dictData,
				Codes8:  dstCodes,
			}
			o := operand{dense: outDense, computed: true}
			o.cols[vec.KindString] = &s.dict

			return o, true, nil
		}

		// Nullable output: preserve Histogram8 invariant (invalid rows have code 0).
		words := vec.BitmapWords(outRows)
		dstValid := vec.Bitmap(sized(s.bools, words))
		s.bools = dstValid
		validCount := 0
		if len(src.Codes8) != 0 {
			var map8 [256]uint8
			var vmap [256]uint8
			for i, m := range remap {
				if m != 0 {
					map8[i] = uint8(m - 1)
					vmap[i] = 1
				}
			}
			srcCodes := src.Codes8
			switch {
			case !srcValid && !gather:
				fullWords := outRows >> 6
				for wi := 0; wi < fullWords; wi++ {
					base := wi << 6
					sc := srcCodes[base : base+64]
					dc := dstCodes[base : base+64]
					var word uint64
					for k := uint(0); k < 64; k++ {
						c := sc[k]
						dc[k] = map8[c]
						word |= uint64(vmap[c]) << k
					}
					dstValid[wi] = word
					validCount += bits.OnesCount64(word)
				}
				if rem := outRows & 63; rem != 0 {
					base := fullWords << 6
					var word uint64
					for k := uint(0); k < uint(rem); k++ {
						c := srcCodes[base+int(k)]
						dstCodes[base+int(k)] = map8[c]
						word |= uint64(vmap[c]) << k
					}
					dstValid[fullWords] = word
					validCount += bits.OnesCount64(word)
				}
			default:
				clear(dstValid)
				for j := 0; j < outRows; j++ {
					r := j
					if gather {
						r = int(idx[j])
					}
					if srcValid && !src.Valid.Get(r) {
						dstCodes[j] = 0

						continue
					}
					c := srcCodes[r]
					if vmap[c] != 0 {
						dstCodes[j] = map8[c]
						dstValid[j>>6] |= 1 << (uint(j) & 63)
						validCount++
					} else {
						dstCodes[j] = 0
					}
				}
			}
		} else {
			clear(dstValid)
			srcCodes := src.Codes16
			for j := 0; j < outRows; j++ {
				r := j
				if gather {
					r = int(idx[j])
				}
				if srcValid && !src.Valid.Get(r) {
					dstCodes[j] = 0

					continue
				}
				if m := remap[srcCodes[r]]; m != 0 {
					dstCodes[j] = uint8(m - 1)
					dstValid[j>>6] |= 1 << (uint(j) & 63)
					validCount++
				} else {
					dstCodes[j] = 0
				}
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true, nil
		}
		var outValid vec.Bitmap
		if validCount < outRows {
			outValid = dstValid
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    outRows,
			Valid:   outValid,
			Offsets: col.dictOffs,
			Data:    col.dictData,
			Codes8:  dstCodes,
		}
		o := operand{dense: outDense, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, true, nil

	case vec.KindInt:
		entVals := sized(s.ints[0], entries)
		s.ints[0] = entVals
		var entValid vec.Bitmap
		validCount := 0
		offs, data := src.Offsets, src.Data
		for code := 0; code < entries; code++ {
			row := lt.probeStringAny(data[offs[code]:offs[code+1]])
			if row >= 0 && (col.valid == nil || col.valid.Get(row)) {
				entVals[code] = col.ints[row]
				if entValid != nil {
					entValid.Set(code)
				}
				validCount++
			} else {
				if entValid == nil {
					entValid = s.ent.cols[vec.KindInt].UseValid(entries)
					for prev := 0; prev < code; prev++ {
						entValid.Set(prev)
					}
				}
				entVals[code] = 0
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true, nil
		}
		entCol := vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: entries, Valid: entValid, Ints: entVals}

		return gatherDictInts(s, src, dense, &entCol, false, 0, n, idx), true, nil

	case vec.KindFloat:
		entVals := sized(s.floats[0], entries)
		s.floats[0] = entVals
		var entValid vec.Bitmap
		validCount := 0
		offs, data := src.Offsets, src.Data
		for code := 0; code < entries; code++ {
			row := lt.probeStringAny(data[offs[code]:offs[code+1]])
			if row >= 0 && (col.valid == nil || col.valid.Get(row)) {
				entVals[code] = col.floats[row]
				if entValid != nil {
					entValid.Set(code)
				}
				validCount++
			} else {
				if entValid == nil {
					entValid = s.ent.cols[vec.KindFloat].UseValid(entries)
					for prev := 0; prev < code; prev++ {
						entValid.Set(prev)
					}
				}
				entVals[code] = 0
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true, nil
		}
		entCol := vec.Column{Kind: vec.KindFloat, Layout: vec.Flat, Rows: entries, Valid: entValid, Floats: entVals}

		return gatherDictFloats(s, src, dense, &entCol, false, 0, n, idx), true, nil
	}

	return operand{}, false, nil
}

func buildDictValidBitmap(s *scalarOut, src *vec.Column, table []byte, outRows int, srcValid, gather bool, idx []uint32) (vec.Bitmap, int) {
	words := vec.BitmapWords(outRows)
	dstValid := vec.Bitmap(sized(s.bools, words))
	s.bools = dstValid
	if !srcValid && !gather && len(src.Codes8) != 0 {
		mask := sized(s.valid[2], outRows)
		s.valid[2] = mask
		vec.MaskLookup8(mask, src.Codes8[:outRows], table)
		vec.BitmapFromMask(dstValid, mask)
		if rem := uint(outRows) & 63; rem != 0 {
			dstValid[words-1] &= (uint64(1) << rem) - 1
		}

		return dstValid, dstValid.Count()
	}
	clear(dstValid)
	validCount := 0
	for j := 0; j < outRows; j++ {
		r := j
		if gather {
			r = int(idx[j])
		}
		if srcValid && !src.Valid.Get(r) {
			continue
		}
		if table[src.Code(r)] != 0 {
			dstValid[j>>6] |= 1 << (uint(j) & 63)
			validCount++
		}
	}

	return dstValid, validCount
}

// evalLookupFlatString evaluates a single-key string lookup on Flat (or
// high-cardinality Dict) string inputs directly without Value boxing or
// per-row closure dispatch.
func (w *worker) evalLookupFlatString(e *sexpr, src *vec.Column, dense bool, n int, idx []uint32) (operand, bool) {
	lt := e.lookup
	colIdx := int(e.lookupCol)
	s := &w.outs[e.slot]
	srcValid := src.Valid != nil
	gather := idx != nil && !dense
	isDict := src.Layout == vec.Dict
	directStr := lt.keyMode == lookupKeyString
	offs, data := src.Offsets, src.Data

	if colIdx == LookupMatchCol {
		dstValid := vec.Bitmap(sized(s.bools, vec.BitmapWords(n)))
		s.bools = dstValid
		clear(dstValid)
		validCount := 0
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				continue
			}
			var key []byte
			if isDict {
				key = src.DictValue(src.Code(r))
			} else {
				key = data[offs[r]:offs[r+1]]
			}
			var row int
			if directStr {
				row = lt.probeString(key)
			} else {
				row = lt.probeStringAny(key)
			}
			if row >= 0 {
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true
		}
		var outValid vec.Bitmap
		if validCount < n {
			outValid = dstValid
		}
		s.lits[0] = 1
		s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: n, Valid: outValid, Bools: s.lits[:]}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindBool] = &s.dict

		return o, true
	}

	col := &lt.cols[colIdx]
	switch col.kind {
	case vec.KindString:
		if !col.dictValid || col.dictLen > 256 || col.dictLen == 0 {
			return operand{}, false
		}
		dstCodes := sized(s.codes, n)
		s.codes = dstCodes
		dstValid := vec.Bitmap(sized(s.bools, vec.BitmapWords(n)))
		s.bools = dstValid
		clear(dstValid)
		validCount := 0
		c8 := col.rowCodes8
		colValid := col.valid
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				dstCodes[j] = 0

				continue
			}
			var key []byte
			if isDict {
				key = src.DictValue(src.Code(r))
			} else {
				key = data[offs[r]:offs[r+1]]
			}
			var row int
			if directStr {
				row = lt.probeString(key)
			} else {
				row = lt.probeStringAny(key)
			}
			if row >= 0 && (colValid == nil || colValid.Get(row)) {
				dstCodes[j] = c8[row]
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				dstCodes[j] = 0
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true
		}
		var outValid vec.Bitmap
		if validCount < n {
			outValid = dstValid
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    n,
			Valid:   outValid,
			Offsets: col.dictOffs,
			Data:    col.dictData,
			Codes8:  dstCodes,
		}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, true

	case vec.KindInt:
		dstCol := &s.row.cols[vec.KindInt]
		out := sized(dstCol.Ints, n)
		dstCol.Ints = out
		dstValid := dstCol.UseValid(n)
		validCount := 0
		colValid := col.valid
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				out[j] = 0

				continue
			}
			var key []byte
			if isDict {
				key = src.DictValue(src.Code(r))
			} else {
				key = data[offs[r]:offs[r+1]]
			}
			var row int
			if directStr {
				row = lt.probeString(key)
			} else {
				row = lt.probeStringAny(key)
			}
			if row >= 0 && (colValid == nil || colValid.Get(row)) {
				out[j] = col.ints[row]
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				out[j] = 0
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true
		}
		var outValid vec.Bitmap
		if validCount < n {
			outValid = dstValid
		}
		s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Valid: outValid, Ints: out}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindInt] = &s.dict

		return o, true

	case vec.KindFloat:
		dstCol := &s.row.cols[vec.KindFloat]
		out := sized(dstCol.Floats, n)
		dstCol.Floats = out
		dstValid := dstCol.UseValid(n)
		validCount := 0
		colValid := col.valid
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				out[j] = 0

				continue
			}
			var key []byte
			if isDict {
				key = src.DictValue(src.Code(r))
			} else {
				key = data[offs[r]:offs[r+1]]
			}
			var row int
			if directStr {
				row = lt.probeString(key)
			} else {
				row = lt.probeStringAny(key)
			}
			if row >= 0 && (colValid == nil || colValid.Get(row)) {
				out[j] = col.floats[row]
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				out[j] = 0
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true
		}
		var outValid vec.Bitmap
		if validCount < n {
			outValid = dstValid
		}
		s.dict = vec.Column{Kind: vec.KindFloat, Layout: vec.Flat, Rows: n, Valid: outValid, Floats: out}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindFloat] = &s.dict

		return o, true
	}

	return operand{}, false
}

// evalLookupFlatInt evaluates a single-key int64 lookup on Flat int64 inputs.
func (w *worker) evalLookupFlatInt(e *sexpr, src *vec.Column, dense bool, n int, idx []uint32) (operand, bool) {
	lt := e.lookup
	colIdx := int(e.lookupCol)
	s := &w.outs[e.slot]
	srcValid := src.Valid != nil
	gather := idx != nil && !dense
	inInts := src.Ints

	if colIdx == LookupMatchCol {
		dstValid := vec.Bitmap(sized(s.bools, vec.BitmapWords(n)))
		s.bools = dstValid
		clear(dstValid)
		validCount := 0
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				continue
			}
			if lt.probeInt(inInts[r]) >= 0 {
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true
		}
		var outValid vec.Bitmap
		if validCount < n {
			outValid = dstValid
		}
		s.lits[0] = 1
		s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: n, Valid: outValid, Bools: s.lits[:]}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindBool] = &s.dict

		return o, true
	}

	col := &lt.cols[colIdx]
	switch col.kind {
	case vec.KindString:
		if !col.dictValid || col.dictLen > 256 || col.dictLen == 0 {
			return operand{}, false
		}
		dstCodes := sized(s.codes, n)
		s.codes = dstCodes
		dstValid := vec.Bitmap(sized(s.bools, vec.BitmapWords(n)))
		s.bools = dstValid
		clear(dstValid)
		validCount := 0
		c8 := col.rowCodes8
		colValid := col.valid
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				dstCodes[j] = 0

				continue
			}
			row := lt.probeInt(inInts[r])
			if row >= 0 && (colValid == nil || colValid.Get(row)) {
				dstCodes[j] = c8[row]
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				dstCodes[j] = 0
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true
		}
		var outValid vec.Bitmap
		if validCount < n {
			outValid = dstValid
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    n,
			Valid:   outValid,
			Offsets: col.dictOffs,
			Data:    col.dictData,
			Codes8:  dstCodes,
		}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, true

	case vec.KindInt:
		dstCol := &s.row.cols[vec.KindInt]
		out := sized(dstCol.Ints, n)
		dstCol.Ints = out
		dstValid := dstCol.UseValid(n)
		validCount := 0
		colValid := col.valid
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				out[j] = 0

				continue
			}
			row := lt.probeInt(inInts[r])
			if row >= 0 && (colValid == nil || colValid.Get(row)) {
				out[j] = col.ints[row]
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				out[j] = 0
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true
		}
		var outValid vec.Bitmap
		if validCount < n {
			outValid = dstValid
		}
		s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Valid: outValid, Ints: out}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindInt] = &s.dict

		return o, true

	case vec.KindFloat:
		dstCol := &s.row.cols[vec.KindFloat]
		out := sized(dstCol.Floats, n)
		dstCol.Floats = out
		dstValid := dstCol.UseValid(n)
		validCount := 0
		colValid := col.valid
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				out[j] = 0

				continue
			}
			row := lt.probeInt(inInts[r])
			if row >= 0 && (colValid == nil || colValid.Get(row)) {
				out[j] = col.floats[row]
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				out[j] = 0
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, true
		}
		var outValid vec.Bitmap
		if validCount < n {
			outValid = dstValid
		}
		s.dict = vec.Column{Kind: vec.KindFloat, Layout: vec.Flat, Rows: n, Valid: outValid, Floats: out}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindFloat] = &s.dict

		return o, true
	}

	return operand{}, false
}
