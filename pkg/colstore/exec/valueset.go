package exec

import (
	"bytes"
	"context"
	"errors"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	valueSetShards = 64
	valueSetMask   = valueSetShards - 1

	hexInitKeys  = 64
	hexPageShift = 12
	hexPageKeys  = 1 << hexPageShift // 4096 keys = 64 KiB
	hexPageMask  = hexPageKeys - 1

	genInitPage = 4 << 10
	genPageMax  = 64 << 10 // 16 pages per 1 MiB pooled slab, low per-shard tail waste

	// genShard entry layout: [len:22 | pageIdx:24 | off:18].
	genOffBits    = 18
	genOffMask    = (1 << genOffBits) - 1
	genPageBits   = 24
	genPageShift  = genOffBits
	genPageMask   = (1 << genPageBits) - 1
	genLenShift   = genOffBits + genPageBits
	genLongMarker = (1 << (64 - genLenShift)) - 1

	// Slot entry layout: [fp8:8 | (localID+1):24]. 0 means empty.
	slotIDMask = 0x00FFFFFF
	slotFPMask = 0xFF000000
	maxShardID = slotIDMask - 1

	// maxTokenFilterKeys bounds the number of string keys for which Freeze
	// records token-filter hashes for ScanOptions.Either.
	maxTokenFilterKeys = 65536

	writerBatchCap = 32
	writerGenBytes = 16 << 10
)

// ErrValueSetTooLarge is returned by ValueSet builders when the distinct key
// count exceeds the configured cardinality cap.
var ErrValueSetTooLarge = errors.New("exec: value set exceeds cardinality threshold")

var (
	valueSetSlots32    mem.Sized[uint32]
	valueSetEntries64  mem.Sized[uint64]
	valueSetWriterPool = sync.Pool{New: func() any { return new(ValueSetWriter) }}
)

// ValueSet holds the distinct scalar values of an IN subquery in 64
// zero-pointer shards backed by pooled arena slabs and pooled flat index
// slices. 32-character lowercase hexadecimal strings are stored in packed
// 16-byte form ([2]uint64); other strings live in arena byte pages indexed by
// a flat uint64 entry directory.
//
// Callers populate a ValueSet concurrently through NewWriter (or single-
// threaded via Add* methods), call Freeze once before probing, and call
// Release when the outer query finishes.
type ValueSet struct {
	budget *mem.Budget
	op     string

	arenaMu    sync.Mutex
	arena      *mem.Arena
	arenaBytes int64

	hexShards [valueSetShards]hexShard

	genMu      sync.Mutex
	genShards  *[valueSetShards]genShard
	hasGeneral atomic.Bool

	// Atomic mode flags written during build, guarded with !Load() before
	// Store(true) so hot workers never dirty a shared cache line.
	hasNull       atomic.Bool
	hasEmpty      atomic.Bool
	hasNonNumeric atomic.Bool

	// approxKeys tracks total distinct string keys across shards during build
	// (updated per shard flush, never per row) for early cardinality cutoffs.
	approxKeys atomic.Int64

	metaMu       sync.Mutex
	texts        *NumberSet
	numbers      *NumberSet
	bools        [2]bool
	hasNumber    bool
	hasBool      bool
	hasOther     bool
	hasNaN       bool
	hasAny       bool
	extraBytes   int64
	metaCharged  int64
	tokenCharged int64

	// Immutable snapshot fields set by Freeze.
	frozen            bool
	hexCount          int
	genCount          int
	strCount          int
	hasNullFlag       bool
	hasEmptyFlag      bool
	hasNonNumericFlag bool
	hasGeneralFlag    bool
	minHex, maxHex    [2]uint64
	minKey, maxKey    []byte
	tokenHashes       []uint64
	tokenBuilt        atomic.Bool
	// Register-blocked 64-bit bloom filter for packed hex16 keys, built in
	// Freeze when hexCount >= hexBloomMinKeys to reject misses in L2/L3 cache.
	hexBloom     []uint64
	hexBloomMask uint
	bloomCharged int64
	bloomBytes   int64

	released atomic.Bool
}

type hexShard struct {
	mu      sync.Mutex
	pages   [][]uint64
	slots   []uint32
	count   uint32
	baseID  uint32
	minHex  [2]uint64
	maxHex  [2]uint64
	charged int64
	bytes   int64
	// Pad to 128 bytes (power of two) to avoid false sharing between adjacent
	// shard mutexes and turn shard indexing into a single bit shift.
	_ [16]byte
}

type genShard struct {
	mu      sync.Mutex
	bufs    [][]byte
	pageOff int
	entries []uint64
	slots   []uint32
	count   uint32
	baseID  uint32
	minID   uint32
	maxID   uint32
	charged int64
	bytes   int64
}

// NewValueSet creates an empty ValueSet that charges its memory growth against
// budget under operator op. A nil budget disables enforcement while still
// tracking retained bytes.
func NewValueSet(budget *mem.Budget, op string) *ValueSet {
	if op == "" {
		op = "subquery"
	}

	return &ValueSet{
		budget: budget,
		op:     op,
		arena:  mem.NewArena(),
	}
}

// hashHex16 hashes a canonical packed 16-byte hex key with full 64-bit
// avalanche across shard (low 6 bits), bucket (middle bits), and tag (top 8).
func hashHex16(lo, hi uint64) uint64 {
	const (
		k0 = 0x9e3779b97f4a7c15
		k1 = 0xbf58476d1ce4e5b9
		k2 = 0x94d049bb133111eb
	)
	a, b := bits.Mul64(lo^k0, k1)
	c, d := bits.Mul64(a^b^hi, k2)

	return c ^ d
}

// hexMayBeNumeric reports whether all 32 nibbles of (lo, hi) fall in
// {'0'..'9', 'e'}, the only characters a 32-char lowercase hex string can
// contain if it parses as a number via numberText.
func hexMayBeNumeric(lo, hi uint64) bool {
	const m = 0x8888888888888888
	a := (lo & ((lo << 1) | (lo << 2)) & m) &^ (lo & (lo << 1) & (lo << 2) & ((^lo) << 3) & m)
	b := (hi & ((hi << 1) | (hi << 2)) & m) &^ (hi & (hi << 1) & (hi << 2) & ((^hi) << 3) & m)

	return (a | b) == 0
}

func setFlag(flag *atomic.Bool) {
	if !flag.Load() {
		flag.Store(true)
	}
}

func (s *ValueSet) allocHexPage(keys int) ([]uint64, error) {
	need := int64(keys) * 16
	s.arenaMu.Lock()
	defer s.arenaMu.Unlock()
	if s.budget != nil {
		if err := s.budget.Reserve(need, s.op); err != nil {
			return nil, err
		}
	}
	s.arenaBytes += need

	return mem.Raw[uint64](s.arena, 2*keys, 2*keys), nil
}

func (s *ValueSet) allocGenPage(size int) ([]byte, error) {
	need := int64((size + 7) &^ 7)
	s.arenaMu.Lock()
	defer s.arenaMu.Unlock()
	if s.budget != nil {
		if err := s.budget.Reserve(need, s.op); err != nil {
			return nil, err
		}
	}
	s.arenaBytes += need

	return mem.Raw[byte](s.arena, size, size), nil
}

func (s *ValueSet) ensureGeneral() (*[valueSetShards]genShard, error) {
	if s.hasGeneral.Load() {
		return s.genShards, nil
	}
	s.genMu.Lock()
	defer s.genMu.Unlock()
	if s.genShards == nil {
		s.genShards = new([valueSetShards]genShard)
		s.hasGeneral.Store(true)
	}

	return s.genShards, nil
}

func (s *ValueSet) addNumericText(v Value) error {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if s.texts == nil {
		s.texts = NewNumberSet()
	}
	s.texts.Add(v)

	return s.syncMetaChargeLocked()
}

func (s *ValueSet) syncMetaChargeLocked() error {
	want := int64(s.texts.Retained() + s.numbers.Retained())
	if want > s.metaCharged {
		delta := want - s.metaCharged
		if s.budget != nil {
			if err := s.budget.Reserve(delta, s.op); err != nil {
				return err
			}
		}
		s.metaCharged = want
		s.extraBytes = s.metaCharged + s.tokenCharged
	}

	return nil
}

func (s *ValueSet) recordHexNumeric(lo, hi uint64, localNonNum *bool) error {
	if !hexMayBeNumeric(lo, hi) {
		if localNonNum != nil {
			*localNonNum = true
		} else {
			setFlag(&s.hasNonNumeric)
		}

		return nil
	}
	buf := part.FormatHex32Array(lo, hi)
	if n, ok := numberText(buf[:]); ok {
		return s.addNumericText(n)
	}
	if localNonNum != nil {
		*localNonNum = true
	} else {
		setFlag(&s.hasNonNumeric)
	}

	return nil
}

func (s *ValueSet) recordBytesNumeric(b []byte, localNonNum *bool) error {
	if n, ok := numberText(b); ok {
		return s.addNumericText(n)
	}
	if localNonNum != nil {
		*localNonNum = true
	} else {
		setFlag(&s.hasNonNumeric)
	}

	return nil
}

func (sh *hexShard) keyAt(id uint32) (uint64, uint64) {
	p := sh.pages[id>>hexPageShift]
	off := (id & hexPageMask) << 1

	return p[off], p[off+1]
}

func (sh *hexShard) growSlots(s *ValueSet) error {
	newCap := 16
	if len(sh.slots) > 0 {
		newCap = len(sh.slots) * 2
	}
	need := int64(newCap) * 4
	if s.budget != nil {
		if err := s.budget.Reserve(need, s.op); err != nil {
			return err
		}
		sh.charged += need
	}
	oldSlots := sh.slots
	ns := valueSetSlots32.Get(newCap)
	clear(ns)
	mask := uint64(newCap - 1)
	for _, slot := range oldSlots {
		if slot == 0 {
			continue
		}
		id := (slot & slotIDMask) - 1
		lo, hi := sh.keyAt(id)
		idx := (hashHex16(lo, hi) >> 6) & mask
		for ns[idx] != 0 {
			idx = (idx + 1) & mask
		}
		ns[idx] = slot
	}
	sh.slots = ns
	if oldSlots != nil {
		oldBytes := int64(cap(oldSlots)) * 4
		valueSetSlots32.Put(oldSlots)
		if s.budget != nil {
			s.budget.Release(oldBytes)
			sh.charged -= oldBytes
		}
	}
	sh.bytes = int64(cap(sh.slots)) * 4

	return nil
}

func (sh *hexShard) insert(s *ValueSet, lo, hi, h uint64) (bool, error) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.insertLocked(s, lo, hi, h)
}

// insertLocked inserts (lo, hi) with precomputed hash h into sh. Caller holds sh.mu.
func (sh *hexShard) insertLocked(s *ValueSet, lo, hi, h uint64) (inserted bool, err error) {
	if len(sh.slots) == 0 || int(sh.count+1)*4 > len(sh.slots)*3 {
		if err := sh.growSlots(s); err != nil {
			return false, err
		}
	}
	mask := uint64(len(sh.slots) - 1)
	fp := uint32(h>>56) << 24
	idx := (h >> 6) & mask
	for {
		slot := sh.slots[idx]
		if slot == 0 {
			break
		}
		if slot&slotFPMask == fp {
			id := (slot & slotIDMask) - 1
			kl, kh := sh.keyAt(id)
			if kl == lo && kh == hi {
				return false, nil
			}
		}
		idx = (idx + 1) & mask
	}
	if sh.count >= maxShardID {
		return false, ErrValueSetTooLarge
	}
	id := sh.count
	pageIdx := int(id >> hexPageShift)
	off := int(id&hexPageMask) << 1
	switch {
	case len(sh.pages) == 0:
		p, err := s.allocHexPage(hexInitKeys)
		if err != nil {
			return false, err
		}
		sh.pages = append(sh.pages, p)
	case pageIdx == 0 && id == hexInitKeys && len(sh.pages[0]) == 2*hexInitKeys:
		p, err := s.allocHexPage(hexPageKeys)
		if err != nil {
			return false, err
		}
		copy(p, sh.pages[0])
		sh.pages[0] = p
	case pageIdx >= len(sh.pages):
		p, err := s.allocHexPage(hexPageKeys)
		if err != nil {
			return false, err
		}
		sh.pages = append(sh.pages, p)
	}
	p := sh.pages[pageIdx]
	p[off], p[off+1] = lo, hi
	sh.slots[idx] = fp | (id + 1)
	sh.count++
	key := [2]uint64{lo, hi}
	if sh.count == 1 {
		sh.minHex, sh.maxHex = key, key
	} else if part.CompareHex16(key, sh.minHex) < 0 {
		sh.minHex = key
	} else if part.CompareHex16(key, sh.maxHex) > 0 {
		sh.maxHex = key
	}

	return true, nil
}

func (sh *genShard) keyAt(id uint32) []byte {
	e := sh.entries[id]
	n := int(e >> genLenShift)
	if n == 0 {
		return nil
	}
	page := sh.bufs[(e>>genPageShift)&genPageMask]
	if n == genLongMarker {
		return page
	}
	off := int(e & genOffMask)

	return page[off : off+n]
}

func (sh *genShard) growSlots(s *ValueSet) error {
	newCap := 16
	if len(sh.slots) > 0 {
		newCap = len(sh.slots) * 2
	}
	need := int64(newCap) * 4
	if s.budget != nil {
		if err := s.budget.Reserve(need, s.op); err != nil {
			return err
		}
		sh.charged += need
	}
	oldSlots := sh.slots
	ns := valueSetSlots32.Get(newCap)
	clear(ns)
	mask := uint64(newCap - 1)
	for _, slot := range oldSlots {
		if slot == 0 {
			continue
		}
		id := (slot & slotIDMask) - 1
		idx := (vec.Hash(sh.keyAt(id)) >> 6) & mask
		for ns[idx] != 0 {
			idx = (idx + 1) & mask
		}
		ns[idx] = slot
	}
	sh.slots = ns
	if oldSlots != nil {
		oldBytes := int64(cap(oldSlots)) * 4
		valueSetSlots32.Put(oldSlots)
		if s.budget != nil {
			s.budget.Release(oldBytes)
			sh.charged -= oldBytes
		}
	}
	sh.bytes = int64(cap(sh.slots))*4 + int64(cap(sh.entries))*8

	return nil
}

func (sh *genShard) growEntries(s *ValueSet) error {
	newCap := 16
	if cap(sh.entries) > 0 {
		newCap = cap(sh.entries) * 2
	}
	need := int64(newCap) * 8
	if s.budget != nil {
		if err := s.budget.Reserve(need, s.op); err != nil {
			return err
		}
		sh.charged += need
	}
	oldEntries := sh.entries
	ne := valueSetEntries64.Get(newCap)[:len(oldEntries)]
	copy(ne, oldEntries)
	sh.entries = ne
	if oldEntries != nil {
		oldBytes := int64(cap(oldEntries)) * 8
		valueSetEntries64.Put(oldEntries)
		if s.budget != nil {
			s.budget.Release(oldBytes)
			sh.charged -= oldBytes
		}
	}
	sh.bytes = int64(cap(sh.slots))*4 + int64(cap(sh.entries))*8

	return nil
}

func (sh *genShard) appendBytesLocked(s *ValueSet, b []byte) (uint64, error) {
	n := len(b)
	if n == 0 {
		return 0, nil
	}
	if n > genPageMax {
		page, err := s.allocGenPage(n)
		if err != nil {
			return 0, err
		}
		copy(page, b)
		pageIdx := uint64(len(sh.bufs))
		if pageIdx > genPageMask {
			return 0, ErrValueSetTooLarge
		}
		sh.bufs = append(sh.bufs, page)
		encLen := uint64(n)
		if n >= genLongMarker {
			encLen = genLongMarker
		}

		return encLen<<genLenShift | pageIdx<<genPageShift, nil
	}
	if len(sh.bufs) == 0 || sh.pageOff+n > len(sh.bufs[len(sh.bufs)-1]) {
		nextSize := genInitPage
		if len(sh.bufs) > 0 {
			nextSize = min(len(sh.bufs[len(sh.bufs)-1])*2, genPageMax)
		}
		if nextSize < n {
			nextSize = min(max(n, genInitPage), genPageMax)
		}
		page, err := s.allocGenPage(nextSize)
		if err != nil {
			return 0, err
		}
		if uint64(len(sh.bufs)) > genPageMask {
			return 0, ErrValueSetTooLarge
		}
		sh.bufs = append(sh.bufs, page)
		sh.pageOff = 0
	}
	pageIdx := uint64(len(sh.bufs) - 1)
	off := sh.pageOff
	copy(sh.bufs[pageIdx][off:], b)
	sh.pageOff += n

	return uint64(n)<<genLenShift | pageIdx<<genPageShift | uint64(off), nil
}

func (sh *genShard) insert(s *ValueSet, b []byte, h uint64) (bool, error) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.insertLocked(s, b, h)
}

func (sh *genShard) insertLocked(s *ValueSet, b []byte, h uint64) (inserted bool, err error) {
	if len(sh.slots) == 0 || int(sh.count+1)*4 > len(sh.slots)*3 {
		if err := sh.growSlots(s); err != nil {
			return false, err
		}
	}
	mask := uint64(len(sh.slots) - 1)
	fp := uint32(h>>56) << 24
	idx := (h >> 6) & mask
	for {
		slot := sh.slots[idx]
		if slot == 0 {
			break
		}
		if slot&slotFPMask == fp {
			id := (slot & slotIDMask) - 1
			if bytes.Equal(sh.keyAt(id), b) {
				return false, nil
			}
		}
		idx = (idx + 1) & mask
	}
	if sh.count >= maxShardID {
		return false, ErrValueSetTooLarge
	}
	if len(sh.entries) == cap(sh.entries) {
		if err := sh.growEntries(s); err != nil {
			return false, err
		}
	}
	entry, err := sh.appendBytesLocked(s, b)
	if err != nil {
		return false, err
	}
	id := sh.count
	sh.entries = append(sh.entries, entry)
	sh.slots[idx] = fp | (id + 1)
	sh.count++
	if sh.count == 1 {
		sh.minID, sh.maxID = id, id
	} else if bytes.Compare(b, sh.keyAt(sh.minID)) < 0 {
		sh.minID = id
	} else if bytes.Compare(b, sh.keyAt(sh.maxID)) > 0 {
		sh.maxID = id
	}

	return true, nil
}

// AddHex16 inserts a canonical packed 16-byte lowercase hex string into s.
func (s *ValueSet) AddHex16(lo, hi uint64) error {
	h := hashHex16(lo, hi)
	sh := &s.hexShards[h&valueSetMask]
	inserted, err := sh.insert(s, lo, hi, h)
	if err != nil || !inserted {
		return err
	}
	s.approxKeys.Add(1)

	return s.recordHexNumeric(lo, hi, nil)
}

// AddBytes inserts a string key into s, routing 32-byte lowercase hexadecimal
// strings into packed 16-byte shards and all other strings into general shards.
func (s *ValueSet) AddBytes(b []byte) error {
	if len(b) == 32 {
		if lo, hi, ok := part.ParseHex32(b); ok {
			return s.AddHex16(lo, hi)
		}
	}
	if len(b) == 0 {
		setFlag(&s.hasEmpty)
	}
	shards, err := s.ensureGeneral()
	if err != nil {
		return err
	}
	h := vec.Hash(b)
	sh := &shards[h&valueSetMask]
	inserted, err := sh.insert(s, b, h)
	if err != nil || !inserted {
		return err
	}
	s.approxKeys.Add(1)

	return s.recordBytesNumeric(b, nil)
}

// AddNull records that the subquery emitted at least one NULL or missing value.
func (s *ValueSet) AddNull() { setFlag(&s.hasNull) }

// AddValue inserts any scalar Value into s.
func (s *ValueSet) AddValue(v Value) error {
	switch v.Kind {
	case KindAny, vec.KindNull:
		s.AddNull()

		return nil
	case vec.KindString:
		return s.AddBytes(v.Bytes)
	case vec.KindInt, vec.KindFloat:
		s.metaMu.Lock()
		defer s.metaMu.Unlock()
		s.hasNumber = true
		if v.Kind == vec.KindFloat && v.Float != v.Float {
			s.hasNaN = true

			return nil
		}
		if s.numbers == nil {
			s.numbers = NewNumberSet()
		}
		s.numbers.Add(v)

		return s.syncMetaChargeLocked()
	case vec.KindBool:
		s.metaMu.Lock()
		s.hasBool = true
		if v.Bool {
			s.bools[1] = true
		} else {
			s.bools[0] = true
		}
		s.metaMu.Unlock()

		return nil
	default:
		s.metaMu.Lock()
		s.hasOther = true
		s.metaMu.Unlock()

		return nil
	}
}

// ValueSetWriter buffers inserts from one scan worker into 64 small per-shard
// batches before taking each shard lock, avoiding lock contention and keeping
// context cancellation and cardinality checks off the per-row hot path.
type ValueSetWriter struct {
	s       *ValueSet
	ctx     context.Context
	maxKeys int

	hexBuf   [valueSetShards][writerBatchCap][2]uint64
	hexHash  [valueSetShards][writerBatchCap]uint64
	hexCount [valueSetShards]uint8

	genData  []byte
	genItems [valueSetShards][writerBatchCap]genItem
	genCount [valueSetShards]uint8
	genTotal int

	hasNull       bool
	hasEmpty      bool
	hasNonNumeric bool
}

type genItem struct {
	off  uint32
	len  uint32
	hash uint64
}

// NewWriter returns a pooled per-goroutine batched writer targeting s. When
// maxKeys > 0, flushes fail with ErrValueSetTooLarge once distinct string keys
// exceed maxKeys. Call Flush before Freeze and Release when done.
func (s *ValueSet) NewWriter(ctx context.Context, maxKeys int) *ValueSetWriter {
	w := valueSetWriterPool.Get().(*ValueSetWriter)
	w.s = s
	w.ctx = ctx
	w.maxKeys = maxKeys
	clear(w.hexCount[:])
	clear(w.genCount[:])
	w.genData = w.genData[:0]
	w.genTotal = 0
	w.hasNull = false
	w.hasEmpty = false
	w.hasNonNumeric = false
	return w
}

// Release returns w to the pool. Safe to call on a nil receiver.
func (w *ValueSetWriter) Release() {
	if w == nil {
		return
	}
	w.s = nil
	w.ctx = nil
	w.maxKeys = 0
	if cap(w.genData) > 64<<10 {
		w.genData = nil
	} else {
		w.genData = w.genData[:0]
	}
	valueSetWriterPool.Put(w)
}

// AddHex16 buffers a packed 16-byte lowercase hex key.
func (w *ValueSetWriter) AddHex16(lo, hi uint64) error {
	h := hashHex16(lo, hi)
	si := h & valueSetMask
	n := w.hexCount[si]
	w.hexBuf[si][n] = [2]uint64{lo, hi}
	w.hexHash[si][n] = h
	n++
	w.hexCount[si] = n
	if n == writerBatchCap {
		return w.flushHexShard(int(si))
	}

	return nil
}

// AddHex16Batch buffers a slice of packed 16-byte lowercase hex keys.
func (w *ValueSetWriter) AddHex16Batch(vals [][2]uint64) error {
	for _, k := range vals {
		h := hashHex16(k[0], k[1])
		si := h & valueSetMask
		n := w.hexCount[si]
		w.hexBuf[si][n] = k
		w.hexHash[si][n] = h
		n++
		w.hexCount[si] = n
		if n == writerBatchCap {
			if err := w.flushHexShard(int(si)); err != nil {
				return err
			}
		}
	}

	return nil
}

// AddBytes buffers an arbitrary byte-string key, routing lowercase hex32 keys
// onto the packed hex path.
func (w *ValueSetWriter) AddBytes(b []byte) error {
	if len(b) == 32 {
		if lo, hi, ok := part.ParseHex32(b); ok {
			return w.AddHex16(lo, hi)
		}
	}
	if len(b) == 0 {
		w.hasEmpty = true
	}
	if len(b) > writerGenBytes {
		if err := w.flushGenAll(); err != nil {
			return err
		}

		return w.insertGenDirect(b)
	}
	if len(w.genData)+len(b) > writerGenBytes {
		if err := w.flushGenAll(); err != nil {
			return err
		}
	}
	h := vec.Hash(b)
	si := h & valueSetMask
	off := uint32(len(w.genData))
	w.genData = append(w.genData, b...)
	n := w.genCount[si]
	w.genItems[si][n] = genItem{off: off, len: uint32(len(b)), hash: h}
	n++
	w.genCount[si] = n
	w.genTotal++
	if n == writerBatchCap {
		return w.flushGenShard(int(si))
	}

	return nil
}

// AddNull records a NULL or missing value.
func (w *ValueSetWriter) AddNull() { w.hasNull = true }

// AddValue buffers any scalar Value.
func (w *ValueSetWriter) AddValue(v Value) error {
	switch v.Kind {
	case KindAny, vec.KindNull:
		w.hasNull = true

		return nil
	case vec.KindString:
		return w.AddBytes(v.Bytes)
	default:
		return w.s.AddValue(v)
	}
}

func (w *ValueSetWriter) checkLimits() error {
	if w.ctx != nil {
		if err := w.ctx.Err(); err != nil {
			return w.s.budget.Check(err)
		}
	}
	if w.s.budget != nil {
		if err := w.s.budget.Err(); err != nil {
			return err
		}
	}

	return nil
}

func (w *ValueSetWriter) flushHexShard(si int) error {
	n := int(w.hexCount[si])
	if n == 0 {
		return nil
	}
	w.hexCount[si] = 0
	if err := w.checkLimits(); err != nil {
		return err
	}
	s := w.s
	sh := &s.hexShards[si]
	var numKeys [writerBatchCap][2]uint64
	numCount := 0
	added := int64(0)
	if err := func() error {
		sh.mu.Lock()
		defer sh.mu.Unlock()
		for i := 0; i < n; i++ {
			k := w.hexBuf[si][i]
			inserted, err := sh.insertLocked(s, k[0], k[1], w.hexHash[si][i])
			if err != nil {
				return err
			}
			if !inserted {
				continue
			}
			added++
			if hexMayBeNumeric(k[0], k[1]) {
				numKeys[numCount] = k
				numCount++
			} else {
				w.hasNonNumeric = true
			}
		}
		return nil
	}(); err != nil {
		return err
	}
	for i := 0; i < numCount; i++ {
		if err := s.recordHexNumeric(numKeys[i][0], numKeys[i][1], &w.hasNonNumeric); err != nil {
			return err
		}
	}
	if added > 0 {
		total := s.approxKeys.Add(added)
		if w.maxKeys > 0 && total > int64(w.maxKeys) {
			return ErrValueSetTooLarge
		}
	}

	return nil
}

func (w *ValueSetWriter) flushGenShard(si int) error {
	n := int(w.genCount[si])
	if n == 0 {
		return nil
	}
	w.genCount[si] = 0
	w.genTotal -= n
	if err := w.checkLimits(); err != nil {
		return err
	}
	s := w.s
	shards, err := s.ensureGeneral()
	if err != nil {
		return err
	}
	sh := &shards[si]
	var insertedIdx [writerBatchCap]uint8
	insCount := 0
	if err := func() error {
		sh.mu.Lock()
		defer sh.mu.Unlock()
		for i := 0; i < n; i++ {
			it := w.genItems[si][i]
			b := w.genData[it.off : it.off+it.len]
			inserted, err := sh.insertLocked(s, b, it.hash)
			if err != nil {
				return err
			}
			if inserted {
				insertedIdx[insCount] = uint8(i)
				insCount++
			}
		}
		return nil
	}(); err != nil {
		return err
	}
	for i := 0; i < insCount; i++ {
		it := w.genItems[si][insertedIdx[i]]
		b := w.genData[it.off : it.off+it.len]
		if err := s.recordBytesNumeric(b, &w.hasNonNumeric); err != nil {
			return err
		}
	}
	if insCount > 0 {
		total := s.approxKeys.Add(int64(insCount))
		if w.maxKeys > 0 && total > int64(w.maxKeys) {
			return ErrValueSetTooLarge
		}
	}
	if w.genTotal == 0 {
		w.genData = w.genData[:0]
	}

	return nil
}

func (w *ValueSetWriter) flushGenAll() error {
	if w.genTotal == 0 {
		w.genData = w.genData[:0]

		return nil
	}
	for si := 0; si < valueSetShards; si++ {
		if w.genCount[si] > 0 {
			if err := w.flushGenShard(si); err != nil {
				return err
			}
		}
	}
	w.genData = w.genData[:0]
	w.genTotal = 0

	return nil
}

func (w *ValueSetWriter) insertGenDirect(b []byte) error {
	if err := w.checkLimits(); err != nil {
		return err
	}
	s := w.s
	shards, err := s.ensureGeneral()
	if err != nil {
		return err
	}
	h := vec.Hash(b)
	sh := &shards[h&valueSetMask]
	inserted, err := sh.insert(s, b, h)
	if err != nil || !inserted {
		return err
	}
	if err := s.recordBytesNumeric(b, &w.hasNonNumeric); err != nil {
		return err
	}
	if total := s.approxKeys.Add(1); w.maxKeys > 0 && total > int64(w.maxKeys) {
		return ErrValueSetTooLarge
	}

	return nil
}

// Flush pushes all buffered keys and flags to the ValueSet.
func (w *ValueSetWriter) Flush() error {
	for si := 0; si < valueSetShards; si++ {
		if w.hexCount[si] > 0 {
			if err := w.flushHexShard(si); err != nil {
				return err
			}
		}
	}
	if err := w.flushGenAll(); err != nil {
		return err
	}
	if w.hasNull {
		setFlag(&w.s.hasNull)
		w.hasNull = false
	}
	if w.hasEmpty {
		setFlag(&w.s.hasEmpty)
		w.hasEmpty = false
	}
	if w.hasNonNumeric {
		setFlag(&w.s.hasNonNumeric)
		w.hasNonNumeric = false
	}

	return nil
}

// Freeze finalizes s for concurrent lock-free probing: assigns dense IDs
// 0..StringLen()-1 across all shards, computes [minKey, maxKey] and
// [minHex, maxHex], and builds sorted token-filter hashes when StringLen() <=
// 65,536.
func (s *ValueSet) Freeze(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return s.budget.Check(ctx.Err())
	}
	if s.frozen {
		return nil
	}
	s.hasNullFlag = s.hasNull.Load()
	s.hasEmptyFlag = s.hasEmpty.Load()
	s.hasNonNumericFlag = s.hasNonNumeric.Load()
	s.hasGeneralFlag = s.hasGeneral.Load()

	var id uint32
	hasHex := false
	var minHex, maxHex [2]uint64
	for i := range s.hexShards {
		if i&255 == 0 && ctx != nil && ctx.Err() != nil {
			return s.budget.Check(ctx.Err())
		}
		sh := &s.hexShards[i]
		sh.baseID = id
		id += sh.count
		if sh.count == 0 {
			continue
		}
		if !hasHex {
			minHex, maxHex, hasHex = sh.minHex, sh.maxHex, true
		} else {
			if part.CompareHex16(sh.minHex, minHex) < 0 {
				minHex = sh.minHex
			}
			if part.CompareHex16(sh.maxHex, maxHex) > 0 {
				maxHex = sh.maxHex
			}
		}
	}
	s.hexCount = int(id)
	s.minHex, s.maxHex = minHex, maxHex

	var minKey, maxKey []byte
	hasKey := false
	if hasHex {
		lo := part.FormatHex32Array(minHex[0], minHex[1])
		hi := part.FormatHex32Array(maxHex[0], maxHex[1])
		minKey = append([]byte(nil), lo[:]...)
		maxKey = append([]byte(nil), hi[:]...)
		hasKey = true
	}

	if s.genShards != nil {
		for i := range s.genShards {
			if i&255 == 0 && ctx != nil && ctx.Err() != nil {
				return s.budget.Check(ctx.Err())
			}
			sh := &s.genShards[i]
			sh.baseID = id
			id += sh.count
			if sh.count == 0 {
				continue
			}
			smin, smax := sh.keyAt(sh.minID), sh.keyAt(sh.maxID)
			if !hasKey {
				minKey = append([]byte(nil), smin...)
				maxKey = append([]byte(nil), smax...)
				hasKey = true
			} else {
				if bytes.Compare(smin, minKey) < 0 {
					minKey = append(minKey[:0], smin...)
				}
				if bytes.Compare(smax, maxKey) > 0 {
					maxKey = append(maxKey[:0], smax...)
				}
			}
		}
	}
	s.strCount = int(id)
	s.genCount = s.strCount - s.hexCount
	s.minKey, s.maxKey = minKey, maxKey

	if s.strCount > 0 && s.strCount <= maxInSetTokenProbes {
		if err := s.buildTokenHashes(ctx); err != nil {
			return err
		}
		s.tokenBuilt.Store(true)
	} else if s.strCount == 0 || s.strCount > maxTokenFilterKeys {
		s.tokenBuilt.Store(true)
	}
	if err := s.buildHexBloom(ctx); err != nil {
		return err
	}
	s.frozen = true

	return nil
}

// hexBloomMinKeys is the minimum distinct packed hex16 key count at which
// Freeze builds a single-word register-blocked bloom filter.
const hexBloomMinKeys = 256

func hasOptionalHeadroom(b *mem.Budget, need int64) bool {
	if b == nil {
		return true
	}
	if b.Err() != nil {
		return false
	}
	if lim := b.Limit(); lim > 0 && b.Used()+need > lim*3/4 {
		return false
	}

	return true
}

func (s *ValueSet) buildHexBloom(ctx context.Context) error {
	if s.hexCount < hexBloomMinKeys {
		return nil
	}
	// Target 4..8 bits/key (0.5..1.0 B/key, 3 bits per 64-bit register block ->
	// ~3%..14% FP, keeping multi-million-key filters inside L2/L3 cache).
	wantWords := max(64, s.hexCount/16)
	nWords := 1
	for nWords < wantWords {
		nWords <<= 1
	}
	need := int64(nWords) * 8
	if !hasOptionalHeadroom(s.budget, need) {
		return nil
	}
	bloom := valueSetEntries64.Get(nWords)
	actualBytes := int64(cap(bloom)) * 8
	if !hasOptionalHeadroom(s.budget, actualBytes) {
		valueSetEntries64.Put(bloom)

		return nil
	}
	if s.budget != nil {
		if err := s.budget.Reserve(actualBytes, s.op); err != nil {
			valueSetEntries64.Put(bloom)

			return err
		}
		s.bloomCharged = actualBytes
	}
	s.bloomBytes = actualBytes
	clear(bloom)
	mask := uint(nWords - 1)
	checked := 0
	for i := range s.hexShards {
		sh := &s.hexShards[i]
		for localID := uint32(0); localID < sh.count; localID++ {
			if checked&1023 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					valueSetEntries64.Put(bloom)
					if s.budget != nil && s.bloomCharged > 0 {
						s.budget.Release(s.bloomCharged)
						s.bloomCharged = 0
					}
					s.bloomBytes = 0

					return s.budget.Check(err)
				}
			}
			checked++
			lo, hi := sh.keyAt(localID)
			h := hashHex16(lo, hi)
			bloom[uint(h>>18)&mask] |= uint64(1)<<(h&63) | uint64(1)<<((h>>6)&63) | uint64(1)<<((h>>12)&63)
		}
	}
	s.hexBloom = bloom
	s.hexBloomMask = mask

	return nil
}

func (s *ValueSet) buildTokenHashes(ctx context.Context) error {
	hashes := valueSetEntries64.Get(s.strCount)[:0]
	var tmp [8]uint64
	checked := 0
	for i := range s.hexShards {
		sh := &s.hexShards[i]
		for localID := uint32(0); localID < sh.count; localID++ {
			if checked&1023 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					valueSetEntries64.Put(hashes)
					return s.budget.Check(err)
				}
			}
			checked++
			lo, hi := sh.keyAt(localID)
			arr := part.FormatHex32Array(lo, hi)
			// Every 32-char lowercase hex string is a single ASCII token; hash
			// directly without splitting or escaping arr to the heap.
			tokHash, _, _ := tokenfilter.HashSingleASCIIToken(arr[:])
			hashes = append(hashes, tokHash)
		}
	}
	if s.genShards != nil {
		for i := range s.genShards {
			sh := &s.genShards[i]
			for localID := uint32(0); localID < sh.count; localID++ {
				if checked&1023 == 0 && ctx != nil {
					if err := ctx.Err(); err != nil {
						valueSetEntries64.Put(hashes)
						return s.budget.Check(err)
					}
				}
				checked++
				hs := tokenfilter.AppendHashesLongestFirst(tmp[:0], sh.keyAt(localID))
				if len(hs) == 0 {
					valueSetEntries64.Put(hashes)
					return nil
				}
				hashes = append(hashes, hs[0])
			}
		}
	}
	slices.Sort(hashes)
	hashes = slices.Compact(hashes)
	need := int64(cap(hashes)) * 8
	if s.budget != nil && need > 0 {
		if err := s.budget.Reserve(need, s.op); err != nil {
			valueSetEntries64.Put(hashes)
			return err
		}
		s.tokenCharged = need
	}
	s.extraBytes = s.metaCharged + int64(cap(hashes))*8
	s.tokenHashes = hashes

	return nil
}

// LookupHex16 returns the dense ID (0..StringLen()-1) of packed hex key
// (lo, hi) and whether it is present in s. Safe for concurrent calls after
// Freeze.
func (s *ValueSet) LookupHex16(lo, hi uint64) (uint32, bool) {
	h := hashHex16(lo, hi)
	if bloom := s.hexBloom; len(bloom) > 0 {
		bitsMask := uint64(1)<<(h&63) | uint64(1)<<((h>>6)&63) | uint64(1)<<((h>>12)&63)
		if bloom[uint(h>>18)&s.hexBloomMask]&bitsMask != bitsMask {
			return 0, false
		}
	}
	sh := &s.hexShards[h&valueSetMask]
	slots := sh.slots
	if len(slots) == 0 {
		return 0, false
	}
	mask := uint(len(slots) - 1)
	fp := uint32(h>>56) << 24
	idx := uint(h>>6) & mask
	pages := sh.pages
	for {
		slot := slots[idx&mask]
		if slot == 0 {
			return 0, false
		}
		if slot&slotFPMask == fp {
			localID := (slot & slotIDMask) - 1
			p := pages[localID>>hexPageShift]
			off := (localID & hexPageMask) << 1
			_ = p[off+1]
			if p[off] == lo && p[off+1] == hi {
				return sh.baseID + localID, true
			}
		}
		idx++
	}
}

// LookupHex16Batch probes all packed hex keys in vals in 16-key batches so
// Bloom filter and shard slot cache misses overlap in parallel, appending the
// dense ID of every matching key to dst.
func (s *ValueSet) LookupHex16Batch(vals [][2]uint64, dst []uint32) []uint32 {
	const batch = 16
	bloom := s.hexBloom
	bloomMask := s.hexBloomMask
	hasBloom := len(bloom) > 0
	var hs [batch]uint64
	var pass [batch]int
	var slots [batch]uint32
	for off := 0; off < len(vals); off += batch {
		chunk := vals[off:min(off+batch, len(vals))]
		n := len(chunk)
		for j := 0; j < n; j++ {
			hs[j] = hashHex16(chunk[j][0], chunk[j][1])
		}
		m := 0
		if hasBloom {
			for j := 0; j < n; j++ {
				h := hs[j]
				bitsMask := uint64(1)<<(h&63) | uint64(1)<<((h>>6)&63) | uint64(1)<<((h>>12)&63)
				if bloom[uint(h>>18)&bloomMask]&bitsMask == bitsMask {
					pass[m] = j
					m++
				}
			}
			if m == 0 {
				continue
			}
		} else {
			for j := 0; j < n; j++ {
				pass[j] = j
			}
			m = n
		}
		// Load primary shard slot for every surviving key in parallel before
		// dereferencing key pages.
		for k := 0; k < m; k++ {
			h := hs[pass[k]]
			sh := &s.hexShards[h&valueSetMask]
			shSlots := sh.slots
			if len(shSlots) == 0 {
				slots[k] = 0

				continue
			}
			slots[k] = shSlots[uint(h>>6)&uint(len(shSlots)-1)]
		}
		for k := 0; k < m; k++ {
			slot := slots[k]
			if slot == 0 {
				continue
			}
			j := pass[k]
			h := hs[j]
			lo, hi := chunk[j][0], chunk[j][1]
			sh := &s.hexShards[h&valueSetMask]
			fp := uint32(h>>56) << 24
			if slot&slotFPMask == fp {
				localID := (slot & slotIDMask) - 1
				p := sh.pages[localID>>hexPageShift]
				po := (localID & hexPageMask) << 1
				_ = p[po+1]
				if p[po] == lo && p[po+1] == hi {
					dst = append(dst, sh.baseID+localID)

					continue
				}
			}
			// Primary slot collided; continue linear probe from next slot.
			shSlots := sh.slots
			mask := uint(len(shSlots) - 1)
			idx := (uint(h>>6) + 1) & mask
			pages := sh.pages
			for {
				sl := shSlots[idx&mask]
				if sl == 0 {
					break
				}
				if sl&slotFPMask == fp {
					localID := (sl & slotIDMask) - 1
					p := pages[localID>>hexPageShift]
					po := (localID & hexPageMask) << 1
					_ = p[po+1]
					if p[po] == lo && p[po+1] == hi {
						dst = append(dst, sh.baseID+localID)

						break
					}
				}
				idx++
			}
		}
	}

	return dst
}

// ContainsHex16 reports whether packed hex key (lo, hi) is in s.
func (s *ValueSet) ContainsHex16(lo, hi uint64) bool {
	h := hashHex16(lo, hi)
	if bloom := s.hexBloom; len(bloom) > 0 {
		bitsMask := uint64(1)<<(h&63) | uint64(1)<<((h>>6)&63) | uint64(1)<<((h>>12)&63)
		if bloom[uint(h>>18)&s.hexBloomMask]&bitsMask != bitsMask {
			return false
		}
	}
	sh := &s.hexShards[h&valueSetMask]
	slots := sh.slots
	if len(slots) == 0 {
		return false
	}
	mask := uint(len(slots) - 1)
	fp := uint32(h>>56) << 24
	idx := uint(h>>6) & mask
	pages := sh.pages
	for {
		slot := slots[idx&mask]
		if slot == 0 {
			return false
		}
		if slot&slotFPMask == fp {
			localID := (slot & slotIDMask) - 1
			p := pages[localID>>hexPageShift]
			off := (localID & hexPageMask) << 1
			_ = p[off+1]
			if p[off] == lo && p[off+1] == hi {
				return true
			}
		}
		idx++
	}
}

// LookupBytes returns the dense ID (0..StringLen()-1) of string b and whether
// it is present in s. Safe for concurrent calls after Freeze.
func (s *ValueSet) LookupBytes(b []byte) (uint32, bool) {
	if s.hexCount > 0 && len(b) == 32 {
		if lo, hi, ok := part.ParseHex32(b); ok {
			return s.LookupHex16(lo, hi)
		}
	}
	if !s.hasGeneralFlag {
		return 0, false
	}
	h := vec.Hash(b)
	sh := &s.genShards[h&valueSetMask]
	slots := sh.slots
	if len(slots) == 0 {
		return 0, false
	}
	mask := uint64(len(slots) - 1)
	fp := uint32(h>>56) << 24
	idx := (h >> 6) & mask
	for {
		slot := slots[idx]
		if slot == 0 {
			return 0, false
		}
		if slot&slotFPMask == fp {
			localID := (slot & slotIDMask) - 1
			if bytes.Equal(sh.keyAt(localID), b) {
				return sh.baseID + localID, true
			}
		}
		idx = (idx + 1) & mask
	}
}

// ContainsBytes reports whether string b is in s. Safe for concurrent calls
// after Freeze.
func (s *ValueSet) ContainsBytes(b []byte) bool {
	if s.hexCount > 0 && len(b) == 32 {
		if lo, hi, ok := part.ParseHex32(b); ok {
			return s.ContainsHex16(lo, hi)
		}
	}
	if !s.hasGeneralFlag {
		return false
	}
	h := vec.Hash(b)
	sh := &s.genShards[h&valueSetMask]
	slots := sh.slots
	if len(slots) == 0 {
		return false
	}
	mask := uint64(len(slots) - 1)
	fp := uint32(h>>56) << 24
	idx := (h >> 6) & mask
	for {
		slot := slots[idx]
		if slot == 0 {
			return false
		}
		if slot&slotFPMask == fp {
			localID := (slot & slotIDMask) - 1
			if bytes.Equal(sh.keyAt(localID), b) {
				return true
			}
		}
		idx = (idx + 1) & mask
	}
}

// ContainsEmpty reports whether "" is among the string keys of s.
func (s *ValueSet) ContainsEmpty() bool { return s != nil && s.hasEmptyFlag }

// Holds reports whether s holds v under IR = semantics, and false for known
// when the outcome is unknown (NULL).
func (s *ValueSet) Holds(v Value) (is, known bool) {
	if s == nil {
		return false, true
	}
	if s.IsEmpty() {
		return false, true
	}
	unknown := s.hasNullFlag || s.hasOther
	switch v.Kind {
	case vec.KindInt, vec.KindFloat:
		if v.Kind == vec.KindFloat && v.Float != v.Float {
			return false, false
		}
		if s.numbers.HasValue(v) {
			return true, true
		}
		if s.texts.HasValue(v) {
			return true, true
		}
		unknown = unknown || s.hasNonNumericFlag || s.hasBool || s.hasNaN
	case vec.KindString:
		if s.ContainsBytes(v.Bytes) {
			return true, true
		}
		if s.hasNumber {
			n, isNum := numberText(v.Bytes)
			if isNum && s.numbers.HasValue(n) {
				return true, true
			}
			unknown = unknown || !isNum || s.hasNaN
		}
		unknown = unknown || s.hasBool
	case vec.KindBool:
		idx := 0
		if v.Bool {
			idx = 1
		}
		if s.bools[idx] {
			return true, true
		}
		unknown = unknown || s.hasNumber || s.strCount > 0
	default:
		return false, false
	}

	return false, !unknown
}

// HoldsKey reports whether s holds v under join-key semantics matching
// exec.AppendKey: strings match strings, integers equal whole floats, NaN
// matches NaN, booleans match booleans, and NULL/missing/variant never match.
func (s *ValueSet) HoldsKey(v Value) bool {
	if s == nil {
		return false
	}
	switch v.Kind {
	case vec.KindString:
		return s.ContainsBytes(v.Bytes)
	case vec.KindInt:
		return s.numbers.HasInt(v.Int)
	case vec.KindFloat:
		if v.Float != v.Float {
			return s.hasNaN
		}
		return s.numbers.HasFloat(v.Float)
	case vec.KindBool:
		if !s.hasBool {
			return false
		}
		if v.Bool {
			return s.bools[1]
		}
		return s.bools[0]
	default:
		return false
	}
}

// HasNaN reports whether s saw at least one NaN float value.
func (s *ValueSet) HasNaN() bool { return s != nil && s.hasNaN }

// AllKeys returns copies of all string keys in s, sorted ascending. Intended
// for small sets (e.g. <= maxTestLeaves for exact sort-key pushdown).
func (s *ValueSet) AllKeys() [][]byte {
	if s == nil || s.strCount == 0 {
		return nil
	}
	out := make([][]byte, 0, s.strCount)
	for i := range s.hexShards {
		sh := &s.hexShards[i]
		for id := uint32(0); id < sh.count; id++ {
			lo, hi := sh.keyAt(id)
			arr := part.FormatHex32Array(lo, hi)
			out = append(out, append([]byte(nil), arr[:]...))
		}
	}
	if s.genShards != nil {
		for i := range s.genShards {
			sh := &s.genShards[i]
			for id := uint32(0); id < sh.count; id++ {
				out = append(out, append([]byte(nil), sh.keyAt(id)...))
			}
		}
	}
	slices.SortFunc(out, bytes.Compare)

	return out
}

// Len returns the number of distinct non-null scalar values in s.
func (s *ValueSet) Len() int {
	if s == nil {
		return 0
	}
	n := s.strCount + s.numbers.Len()
	if s.bools[0] {
		n++
	}
	if s.bools[1] {
		n++
	}

	return n
}

// CopyMetadataFrom propagates type-presence and null metadata from src into
// s without copying src's keys. Used by partitioned semi-join intersections so
// three-valued IN/NOT IN semantics remain exact even when the intersection is
// empty.
func (s *ValueSet) CopyMetadataFrom(src *ValueSet) {
	if s == nil || src == nil || src.IsEmpty() {
		return
	}
	if src.hasNullFlag || src.hasNull.Load() {
		setFlag(&s.hasNull)
	}
	if src.hasNonNumericFlag || src.hasNonNumeric.Load() {
		setFlag(&s.hasNonNumeric)
	}
	s.metaMu.Lock()
	s.hasAny = true
	s.hasNumber = s.hasNumber || src.hasNumber
	s.hasBool = s.hasBool || src.hasBool
	s.hasOther = s.hasOther || src.hasOther
	s.hasNaN = s.hasNaN || src.hasNaN
	s.metaMu.Unlock()
}

// IsEmpty reports whether s contains no values at all (not even NULL or other).
func (s *ValueSet) IsEmpty() bool {
	return s == nil || (!s.hasAny && s.Len() == 0 && !s.hasNullFlag && !s.hasOther && !s.hasNaN && s.texts.Empty())
}

// StringLen returns the number of distinct string keys in s.
func (s *ValueSet) StringLen() int {
	if s == nil {
		return 0
	}

	return s.strCount
}

// HexLen returns the number of distinct packed 16-byte hex keys in s.
func (s *ValueSet) HexLen() int {
	if s == nil {
		return 0
	}

	return s.hexCount
}

// HasHex reports whether s holds at least one packed hex32 string key.
func (s *ValueSet) HasHex() bool { return s != nil && s.hexCount > 0 }

// HexOnly reports whether every string key in s is a packed lowercase hex32 key.
func (s *ValueSet) HexOnly() bool { return s != nil && s.hexCount > 0 && s.genCount == 0 }

// HasStrings reports whether s holds at least one string key.
func (s *ValueSet) HasStrings() bool { return s != nil && s.strCount > 0 }

// HasNull reports whether s saw at least one NULL or missing value.
func (s *ValueSet) HasNull() bool { return s != nil && s.hasNullFlag }

// HasNumber reports whether s holds at least one numeric scalar value.
func (s *ValueSet) HasNumber() bool { return s != nil && s.hasNumber }

// HasBool reports whether s holds at least one boolean scalar value.
func (s *ValueSet) HasBool() bool { return s != nil && s.hasBool }

// HasOther reports whether s saw a non-scalar value.
func (s *ValueSet) HasOther() bool { return s != nil && s.hasOther }

// HasNonNumericText reports whether at least one string key in s did not parse
// as a finite number.
func (s *ValueSet) HasNonNumericText() bool { return s != nil && s.hasNonNumericFlag }

// NumericTexts returns the set of finite numbers parsed from string keys in s.
func (s *ValueSet) NumericTexts() *NumberSet {
	if s == nil {
		return nil
	}

	return s.texts
}

// Numbers returns the set of numeric scalar values in s.
func (s *ValueSet) Numbers() *NumberSet {
	if s == nil {
		return nil
	}

	return s.numbers
}

// MinKey returns the lexicographically smallest string key in s.
func (s *ValueSet) MinKey() []byte {
	if s == nil {
		return nil
	}

	return s.minKey
}

// MaxKey returns the lexicographically largest string key in s.
func (s *ValueSet) MaxKey() []byte {
	if s == nil {
		return nil
	}

	return s.maxKey
}

// MinHex returns the smallest packed hex key in s (valid when HasHex is true).
func (s *ValueSet) MinHex() [2]uint64 {
	if s == nil {
		return [2]uint64{}
	}

	return s.minHex
}

// MaxHex returns the largest packed hex key in s (valid when HasHex is true).
func (s *ValueSet) MaxHex() [2]uint64 {
	if s == nil {
		return [2]uint64{}
	}

	return s.maxHex
}

// TokenHashes returns the sorted, deduplicated longest-token hashes of all
// string keys in s when StringLen() <= 65,536 and every key has a token.
// Hashes for sets larger than maxInSetTokenProbes are computed lazily on demand.
func (s *ValueSet) TokenHashes() []uint64 {
	if s == nil || !s.frozen || s.released.Load() {
		return nil
	}
	if !s.tokenBuilt.Load() {
		s.metaMu.Lock()
		if !s.tokenBuilt.Load() && !s.released.Load() {
			_ = s.buildTokenHashes(context.Background())
			s.tokenBuilt.Store(true)
		}
		s.metaMu.Unlock()
	}

	return s.tokenHashes
}

// RetainedBytes returns the heap bytes retained by s across its arena pages,
// shard slot tables, entry directories, numeric sets, and token hashes.
func (s *ValueSet) RetainedBytes() int64 {
	if s == nil || s.released.Load() {
		return 0
	}
	total := s.arenaBytes + s.extraBytes + s.bloomBytes
	for i := range s.hexShards {
		total += s.hexShards[i].bytes
	}
	if s.genShards != nil {
		for i := range s.genShards {
			total += s.genShards[i].bytes
		}
	}

	return total
}

// Release returns all arena slabs and pooled slices held by s and releases its
// charges from the query memory budget. Safe to call more than once.
func (s *ValueSet) Release() {
	if s == nil || s.released.Swap(true) {
		return
	}
	var releaseTotal int64
	for i := range s.hexShards {
		sh := &s.hexShards[i]
		if sh.slots != nil {
			valueSetSlots32.Put(sh.slots)
			sh.slots = nil
		}
		sh.pages = nil
		releaseTotal += sh.charged
		sh.charged, sh.bytes = 0, 0
	}
	if s.genShards != nil {
		for i := range s.genShards {
			sh := &s.genShards[i]
			if sh.slots != nil {
				valueSetSlots32.Put(sh.slots)
				sh.slots = nil
			}
			if sh.entries != nil {
				valueSetEntries64.Put(sh.entries)
				sh.entries = nil
			}
			sh.bufs = nil
			releaseTotal += sh.charged
			sh.charged, sh.bytes = 0, 0
		}
		s.genShards = nil
	}
	if s.arena != nil {
		s.arena.Free()
		s.arena = nil
	}
	if s.budget != nil {
		releaseTotal += s.arenaBytes + s.metaCharged + s.tokenCharged + s.bloomCharged
		s.budget.Release(releaseTotal)
	}
	if s.tokenHashes != nil {
		valueSetEntries64.Put(s.tokenHashes)
		s.tokenHashes = nil
	}
	if s.hexBloom != nil {
		valueSetEntries64.Put(s.hexBloom)
		s.hexBloom = nil
		s.hexBloomMask = 0
	}
	s.arenaBytes = 0
	s.metaCharged, s.tokenCharged, s.bloomCharged, s.bloomBytes, s.extraBytes = 0, 0, 0, 0, 0
	s.texts, s.numbers = nil, nil
}
