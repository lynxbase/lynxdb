package part

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A part dictionary holds the distinct strings that the blocks of a part
// store as codes at one path, in the order of their bytes. A code is the
// place of a string in that order among the strings the dictionary was laid
// out for; the part may hold fewer of them, since a merge lays a dictionary
// out before it knows which rows it will write, and then says which codes
// have a string. Strings of the most common length are packed like those of
// a packed section, each in a slot of as many bits, so that any of them is
// read where it lies; the others are kept as they are.
//
//	slots       one for every stored string, in order: when some strings
//	            are kept as they are, a bit that marks those, then the
//	            packed codes; eight zero bytes follow the last slot
//	exceptions  for the strings kept as they are: the number of each among
//	            the stored strings, then where each begins among their
//	            bytes and where the last ends, 32 bits each, then the bytes
//	live        when codes lack a string: a bit for every code, set where
//	            it has one, in words of 64 bits, then the number of strings
//	            before every liveBlock codes, 32 bits each
//	metaTail    DictMetaTail (CompatDictMetaTail): 4 KiB page CRC32C table,
//	            front-coded 256 KiB macro-page fence index, and 16 B trailer
//	            with metaCRC; legacy v1 parts without CompatDictMetaTail
//	            store only the page CRC32C table.
//
// After the dictionaries the footer lists the columns that a merge found
// not worth one, each with the number of values it then had: merges leave
// such a column alone until they read twice as many values of it.
//
// The footer holds, for every dictionary, its path, the numbers of its codes
// and of its stored strings, the values of its column in the part, what
// they would take in the forms of single blocks, where its sections lie,
// the sizes of the slots and of the exceptions with their number, whether a
// slot begins with the bit that marks an exception, the head of a packed
// section body that lays out the codes of a slot, and (when CompatDictMetaTail
// is set) the offset and length of DictMetaTail.
const (
	// dictPage is the bytes that one checksum covers, which a read of one
	// string checks and nothing else.
	dictPage = 4096
	// dictMacroPageBytes is the byte stride between fence keys in DictMetaTail.
	dictMacroPageBytes = 256 << 10
	// dictMetaTrailerLen is the fixed trailer length at the end of DictMetaTail:
	// fenceOff (u32), fenceLen (u32), macroPageBytes (u32), metaCRC (u32).
	dictMetaTrailerLen = 16
	// dictFenceRestartInterval resets front-coding shared prefix every 16 fences.
	dictFenceRestartInterval = 16
	// dictAheadGap is the minimum gap coalesced across local dictionary page runs.
	dictAheadGap = 64 << 10
	// dictWholeMaxBytes is the dictionary size at or below which remote reads
	// promote directly to a single full-dictionary fetch.
	dictWholeMaxBytes = 4 << 20
	// dictChunk is the number of strings packed at a time; that many slots
	// end on a byte whatever their bits.
	dictChunk = 4096
	// dictFlush is the size from which the bytes of a dictionary being
	// written are handed on to the file.
	dictFlush = 1 << 20
	liveBlock = 512
	// maxDictStride bounds the length of packed strings, so that one is
	// compared in a buffer on the stack.
	maxDictStride = 255
	// maxDictOthers bounds the strings kept as exceptions: up to as many
	// exceptions as packed strings (plus a small floor) so multi-collection
	// identifier columns share one dictionary without wasting slot bits.
	maxDictOthers = 1
	// Dictionary exception layout modes stored in the 1-byte lead field of
	// SEC_DICTIONARIES.
	dictLeadNone    = 0 // no exceptions
	dictLeadInline  = 1 // legacy inline 1-bit exception flag in each slot + raw exception bytes
	dictLeadCompact = 2 // separate rank-indexed isException bitmap + paged compressed exception payloads
	// Target uncompressed bytes and max strings per compressed exception page.
	excPageBytes      = 16 << 10
	excPageMaxEntries = 4096
)

type dictFence struct {
	entry  uint32 // first stored entry index starting in this macro-page
	off    uint32 // byte offset of key in fenceBuf
	length uint32 // byte length of key
}

// Dictionary is the part dictionary of the string column at one path. It
// reads the bytes of the part where they lie and serves any number of
// goroutines at once.
type Dictionary struct {
	pathID uint32
	codes  int
	stored int
	// values is the number of values of the column in the part, and flat an
	// estimate of the bytes they would take in the forms of single blocks.
	values, flat uint64
	// off and size locate the sections in the part; slotsLen, exceptLen and
	// liveLen are the bytes of the first three, dataLen their sum.
	off, size                             uint64
	slotsLen, exceptLen, liveLen, dataLen uint64
	metaTailOff, metaTailLen              uint64
	hasMetaTail                           bool
	compactExc                            bool
	excBitmapLen                          uint64
	exceptions                            int
	head                                  []byte
	data                                  []byte
	source                                PartSource
	policy                                *IOPolicy
	partBudget                            *mem.Budget
	reader                                packedReader
	scratch                               packScratch
	// DictMetaTail state: loaded and verified once under metaMu, then read
	// lock-free once metaReady is true.
	metaMu      sync.Mutex
	metaReady   atomic.Bool
	metaAdvised atomic.Bool
	crcTable    []byte      // resident 4-byte CRC32C slice (from mmap or pinned cache)
	crcView     SectionView // released on Part.Close()
	fences      []dictFence
	fenceBuf    []byte
	macroBytes  uint32
	metaAcct    mem.Account
	// sound has a bit for every page whose checksum was seen to match
	// since the last Recheck, and asked is set once the kernel was asked
	// for the sections ahead of reads of many strings; wanted has a bit
	// for every page that was asked for alone, ahead of reads of a few.
	sound     []atomic.Uint64
	wanted    []atomic.Uint64
	asked     atomic.Bool
	readAhead func(off, n int)
}

// Len returns the number of codes: every code of the column is below it.
func (d *Dictionary) Len() int { return d.codes }

// Entries returns the number of codes that have a string.
func (d *Dictionary) Entries() int { return d.stored }

// Values returns the number of values that the column holds in the part.
func (d *Dictionary) Values() uint64 { return d.values }

// Size returns the bytes of the dictionary in the part.
func (d *Dictionary) Size() int64 { return int64(d.size) }

// Dictionary returns the part dictionary of the string column at a path,
// which a part has when blocks store that column as codes.
func (p *Part) Dictionary(pathID uint32) (*Dictionary, bool) {
	if uint64(pathID) >= uint64(len(p.dicts)) || p.dicts[pathID] == nil {
		return nil, false
	}

	return p.dicts[pathID], true
}

// readDictionaries reads SEC_DICTIONARIES, whose sections lie before limit,
// and reports whether they can be true.
func (p *Part) readDictionaries(r *reader, limit uint64) bool {
	hasMetaTail := p.compatFlags&CompatDictMetaTail != 0
	n := r.uvarint()
	if r.bad || n > uint64(len(p.paths)) {
		return false
	}
	if n > 0 {
		p.dicts = make([]*Dictionary, len(p.paths))
	}
	for ; n > 0; n-- {
		d := &Dictionary{partBudget: p.memBudget}
		id, codes, stored := r.uvarint(), r.uvarint(), r.uvarint()
		d.values, d.flat, d.off, d.slotsLen = r.uvarint(), r.uvarint(), r.uvarint(), r.uvarint()
		exceptions := r.uvarint()
		d.exceptLen = r.uvarint()
		lead := r.bytes(1)
		head := r.bytes(r.uvarint())
		var metaTailOff, metaTailLen uint64
		if hasMetaTail {
			metaTailOff, metaTailLen = r.uvarint(), r.uvarint()
		}
		if r.bad || id >= uint64(len(p.paths)) || p.dicts[id] != nil || stored == 0 || stored > codes || codes > 1<<32-1 ||
			exceptions > stored || d.slotsLen > limit || d.exceptLen > limit-d.slotsLen || lead[0] > dictLeadCompact ||
			(exceptions > 0 && lead[0] == dictLeadNone) ||
			(lead[0] == dictLeadCompact && (exceptions == 0 || p.incompatFlags&IncompatCompactDictExceptions == 0)) {
			return false
		}
		d.pathID, d.codes, d.stored, d.exceptions = uint32(id), int(codes), int(stored), int(exceptions)
		d.head = bytes.Clone(head)
		rest, err := d.reader.readHead(d.head, &d.scratch)
		if err != nil || len(rest) != 0 || d.reader.stride > maxDictStride {
			return false
		}
		if lead[0] == dictLeadCompact {
			d.compactExc = true
			d.reader.lead = 0
			d.reader.slot = d.reader.bitsPerString
			packed := stored - exceptions
			d.reader.count = int(packed)
			d.excBitmapLen = 8*((stored+63)/64) + 4*(stored/liveBlock+1)
			if d.slotsLen != (packed*uint64(d.reader.slot)+7)/8+8 || d.exceptLen < d.excBitmapLen+24 {
				return false
			}
		} else {
			d.reader.lead = int(lead[0])
			d.reader.slot = d.reader.bitsPerString + d.reader.lead
			d.reader.count = d.stored
			if d.reader.slot == 0 || d.slotsLen != (stored*uint64(d.reader.slot)+7)/8+8 ||
				(exceptions == 0) != (d.exceptLen == 0) || (exceptions > 0 && d.exceptLen < 8*exceptions+4) {
				return false
			}
		}
		if stored < codes {
			d.liveLen = 8*((codes+63)/64) + 4*(codes/liveBlock+1)
		}
		if d.liveLen > limit-d.slotsLen-d.exceptLen {
			return false
		}
		d.dataLen = d.slotsLen + d.exceptLen + d.liveLen
		crcLen := d.crcTableLen()
		if d.off < headerSize || d.off > limit || d.dataLen > limit-d.off {
			return false
		}
		if hasMetaTail {
			if metaTailOff != d.off+d.dataLen || metaTailLen < crcLen+dictMetaTrailerLen || metaTailLen > limit-metaTailOff {
				return false
			}
			d.metaTailOff = metaTailOff
			d.metaTailLen = metaTailLen
			d.hasMetaTail = true
			d.size = d.dataLen + metaTailLen
		} else {
			if crcLen > limit-(d.off+d.dataLen) {
				return false
			}
			d.metaTailOff = d.off + d.dataLen
			d.metaTailLen = crcLen
			d.size = d.dataLen + crcLen
		}
		d.sound = make([]atomic.Uint64, (d.dataLen+dictPage-1)/dictPage/64+1)
		d.wanted = make([]atomic.Uint64, len(d.sound))
		if uint64(len(p.data)) >= d.off+d.size {
			d.bind(p.data)
		}
		p.dicts[id] = d
	}
	n = r.uvarint()
	if r.bad || n > uint64(len(p.paths)) {
		return false
	}
	for ; n > 0; n-- {
		id, values := r.uvarint(), r.uvarint()
		if r.bad || id >= uint64(len(p.paths)) {
			return false
		}
		if p.tried == nil {
			p.tried = map[uint32]uint64{}
		}
		p.tried[uint32(id)] = values
	}

	return !r.bad
}

func (d *Dictionary) crcTableLen() uint64 {
	return 4 * ((d.dataLen + dictPage - 1) / dictPage)
}

// bind makes the dictionary read its sections from data, the bytes of its
// part.
func (d *Dictionary) bind(data []byte) {
	d.data = data[d.off : d.off+d.size]
	d.reader.codes = d.data[:d.slotsLen]
	d.crcTable = d.data[d.dataLen : d.dataLen+d.crcTableLen()]
}

func (d *Dictionary) wholeDictRatio() float64 {
	if d.policy != nil && d.policy.WholeDictRatio > 0 {
		return d.policy.WholeDictRatio
	}

	return 1.0 / sharedAhead
}

func (d *Dictionary) coalesceGap() uint64 {
	if d.policy != nil && d.policy.CoalesceGap > 0 {
		return uint64(d.policy.CoalesceGap)
	}

	return aheadGap
}

func (d *Dictionary) dictCoalesceGap() uint64 {
	return max(d.coalesceGap(), dictAheadGap)
}

func (d *Dictionary) maxReadSize() uint64 {
	if d.policy != nil && d.policy.MaxReadSize > 0 {
		return uint64(d.policy.MaxReadSize)
	}

	return dirReadAheadBytes
}

func (d *Dictionary) macroPageSize() uint64 {
	if d.policy != nil && d.policy.DictMacroPageSize > dictPage {
		return uint64(d.policy.DictMacroPageSize)
	}

	return dictPage
}

func (d *Dictionary) fenceMacroSize() uint64 {
	if d.macroBytes >= dictPage {
		return uint64(d.macroBytes)
	}

	return dictMacroPageBytes
}

// adviseMetaTail issues a single read-ahead request covering DictMetaTail on
// local mmap parts so CRC checks never trigger cross-file 4 KiB tail faults.
func (d *Dictionary) adviseMetaTail() {
	if d.readAhead == nil || d.metaTailLen == 0 || d.asked.Load() {
		return
	}
	if !d.metaAdvised.Swap(true) {
		d.readAhead(int(d.metaTailOff), int(d.metaTailLen))
	}
}

// partMetaContext keeps pinned dictionary metadata off the transient query budget.
func partMetaContext(ctx context.Context, budget *mem.Budget) (context.Context, func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	if budget != nil {
		return mem.WithBudget(ctx, budget), func() {}
	}
	if mem.BudgetFrom(ctx) == nil {
		return ctx, func() {}
	}
	// Strip transient query budget for part-lifetime metadata while keeping
	// caller cancellation and deadline propagation.
	mctx, cancel := context.WithCancel(context.Background())
	stop := context.AfterFunc(ctx, cancel)

	return mctx, func() {
		stop()
		cancel()
	}
}

// ensureMeta loads and verifies DictMetaTail once across concurrent callers.
func (d *Dictionary) ensureMeta(ctx context.Context) error {
	if d.metaReady.Load() {
		return nil
	}

	return d.loadMeta(ctx)
}

func (d *Dictionary) loadMeta(ctx context.Context) error {
	d.metaMu.Lock()
	defer d.metaMu.Unlock()
	if d.metaReady.Load() {
		return nil
	}
	crcLen := d.crcTableLen()
	if d.data != nil {
		d.adviseMetaTail()
		if !d.hasMetaTail {
			d.crcTable = d.data[d.dataLen : d.dataLen+crcLen]
			d.metaReady.Store(true)

			return nil
		}
		tail := d.data[d.dataLen : d.dataLen+d.metaTailLen]
		if err := d.verifyAndParseMetaTail(tail, crcLen); err != nil {
			return err
		}
		d.crcTable = tail[:crcLen]
		d.metaReady.Store(true)

		return nil
	}
	if d.source == nil {
		return ErrCorrupt
	}
	mctx, done := partMetaContext(ctx, d.partBudget)
	defer done()
	for attempt := range 2 {
		view, err := d.source.PinRange(mctx, int64(d.metaTailOff), int64(d.metaTailLen))
		if err != nil {
			return err
		}
		if uint64(len(view.Data)) != d.metaTailLen {
			view.Release()
			if attempt == 0 {
				if inv, ok := d.source.(RangeInvalidator); ok {
					inv.InvalidateRange(int64(d.metaTailOff), int64(d.metaTailLen))

					continue
				}
			}

			return ErrCorrupt
		}
		if !d.hasMetaTail {
			d.crcView.Release()
			d.crcView = view
			d.crcTable = view.Data[:crcLen]
			d.metaReady.Store(true)

			return nil
		}
		if err := d.verifyAndParseMetaTail(view.Data, crcLen); err != nil {
			view.Release()
			if attempt == 0 && err == ErrCorrupt {
				if inv, ok := d.source.(RangeInvalidator); ok {
					inv.InvalidateRange(int64(d.metaTailOff), int64(d.metaTailLen))

					continue
				}
			}

			return err
		}
		d.crcView.Release()
		d.crcView = view
		d.crcTable = view.Data[:crcLen]
		d.metaReady.Store(true)

		return nil
	}

	return ErrCorrupt
}

func (d *Dictionary) verifyAndParseMetaTail(tail []byte, crcLen uint64) error {
	if uint64(len(tail)) < crcLen+dictMetaTrailerLen {
		return ErrCorrupt
	}
	tr := tail[len(tail)-dictMetaTrailerLen:]
	wantCRC := binary.LittleEndian.Uint32(tr[12:])
	if crc32.Checksum(tail[:len(tail)-4], castagnoli) != wantCRC {
		return ErrCorrupt
	}
	fenceOff := uint64(binary.LittleEndian.Uint32(tr[0:]))
	fenceLen := uint64(binary.LittleEndian.Uint32(tr[4:]))
	macroBytes := binary.LittleEndian.Uint32(tr[8:])
	if fenceOff != crcLen || fenceLen == 0 || fenceOff+fenceLen+dictMetaTrailerLen != uint64(len(tail)) {
		return ErrCorrupt
	}
	if macroBytes < dictPage || macroBytes%dictPage != 0 {
		return ErrCorrupt
	}
	fences, fenceBuf, err := d.parseFenceIndex(tail[fenceOff : fenceOff+fenceLen])
	if err != nil {
		return err
	}
	if d.partBudget != nil {
		memBytes := int64(cap(fences))*int64(unsafe.Sizeof(dictFence{})) + int64(cap(fenceBuf))
		d.metaAcct.Init(d.partBudget, "part.dict_meta")
		if err := d.metaAcct.Set(memBytes); err != nil {
			d.metaAcct.ReleaseAll()

			return err
		}
	}
	d.fences = fences
	d.fenceBuf = fenceBuf
	d.macroBytes = macroBytes

	return nil
}

func (d *Dictionary) parseFenceIndex(src []byte) ([]dictFence, []byte, error) {
	var fences []dictFence
	var buf []byte
	var prevEntry, prevOff, prevLen uint32
	idx := 0
	for len(src) > 0 {
		if len(src) < 4 {
			return nil, nil, ErrCorrupt
		}
		entry := binary.LittleEndian.Uint32(src[:4])
		src = src[4:]
		shared, n1 := binary.Uvarint(src)
		if n1 <= 0 {
			return nil, nil, ErrCorrupt
		}
		src = src[n1:]
		suffLen, n2 := binary.Uvarint(src)
		if n2 <= 0 || suffLen > uint64(len(src)-n2) {
			return nil, nil, ErrCorrupt
		}
		src = src[n2:]
		suffix := src[:suffLen]
		src = src[suffLen:]
		if idx == 0 {
			if entry != 0 || shared != 0 {
				return nil, nil, ErrCorrupt
			}
		} else {
			if entry <= prevEntry || uint64(entry) >= uint64(d.stored) {
				return nil, nil, ErrCorrupt
			}
			if idx%dictFenceRestartInterval == 0 && shared != 0 {
				return nil, nil, ErrCorrupt
			}
			if shared > uint64(prevLen) {
				return nil, nil, ErrCorrupt
			}
		}
		keyLen := shared + suffLen
		if keyLen > uint64(maxSectionSize) || uint64(len(buf))+keyLen > uint64(maxSectionSize) {
			return nil, nil, ErrCorrupt
		}
		off := uint32(len(buf))
		if shared > 0 {
			buf = append(buf, buf[prevOff:prevOff+uint32(shared)]...)
		}
		buf = append(buf, suffix...)
		if idx > 0 && bytes.Compare(buf[prevOff:prevOff+prevLen], buf[off:off+uint32(keyLen)]) >= 0 {
			return nil, nil, ErrCorrupt
		}
		fences = append(fences, dictFence{entry: entry, off: off, length: uint32(keyLen)})
		prevEntry, prevOff, prevLen = entry, off, uint32(keyLen)
		idx++
	}
	if len(fences) == 0 {
		return nil, nil, ErrCorrupt
	}

	return fences, buf, nil
}

func (d *Dictionary) fenceKey(i int) []byte {
	f := d.fences[i]

	return d.fenceBuf[f.off : f.off+f.length]
}

const (
	fenceBefore = iota
	fenceExact
	fenceRange
)

// fenceBounds binary-searches the resident macro-page fence index in RAM.
func (d *Dictionary) fenceBounds(value []byte) (loEntry, hiEntry, exactIdx, status int) {
	switch c := bytes.Compare(d.fenceKey(0), value); {
	case c > 0:
		return 0, 0, 0, fenceBefore
	case c == 0:
		return 0, 0, int(d.fences[0].entry), fenceExact
	}
	lo, hi := 1, len(d.fences)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		switch c := bytes.Compare(d.fenceKey(mid), value); {
		case c < 0:
			lo = mid + 1
		case c > 0:
			hi = mid
		default:
			return 0, 0, int(d.fences[mid].entry), fenceExact
		}
	}
	m := lo - 1
	loEntry = int(d.fences[m].entry) + 1
	if m+1 < len(d.fences) {
		hiEntry = int(d.fences[m+1].entry)
	} else {
		hiEntry = d.stored
	}

	return loEntry, hiEntry, 0, fenceRange
}

// close releases cached DictMetaTail SectionView and metadata memory.
func (d *Dictionary) close() {
	d.metaMu.Lock()
	defer d.metaMu.Unlock()
	d.crcView.Release()
	if d.data == nil {
		d.crcTable = nil
	}
	d.fences = nil
	d.fenceBuf = nil
	d.metaAcct.ReleaseAll()
	d.metaReady.Store(false)
}

// ahead asks for the sections of the dictionary ahead of reads of many of
// its strings, once until the pages of the part are let go of.
func (d *Dictionary) ahead() {
	if d.readAhead == nil {
		if d.data == nil && d.source != nil && !d.asked.Load() && !d.asked.Swap(true) {
			d.source.PrefetchRanges(context.Background(), []ByteRange{{Off: int64(d.off), Len: int64(d.size)}})
		}

		return
	}
	if d.asked.Load() || d.asked.Swap(true) {
		return
	}
	d.readAhead(int(d.off), int(d.size))
}

// advise asks for the sections of the dictionary unconditionally, so a merge
// prefetches pages that the kernel may have evicted since an earlier read.
func (d *Dictionary) advise() {
	if d.size == 0 {
		return
	}
	if d.readAhead == nil {
		if d.data == nil && d.source != nil {
			d.asked.Store(true)
			d.source.PrefetchRanges(context.Background(), []ByteRange{{Off: int64(d.off), Len: int64(d.size)}})
		}

		return
	}
	d.asked.Store(true)
	d.readAhead(int(d.off), int(d.size))
}

// Ahead asks for the sections of the dictionary ahead of reads of the
// strings of n of its codes, when those, each on a page of its own at
// worst, may lie on more than WholeDictRatio of the dictionary's bytes.
func (d *Dictionary) Ahead(n int) {
	if n <= 0 {
		return
	}
	if (d.data == nil && d.size <= dictWholeMaxBytes) ||
		float64(uint64(n)*d.macroPageSize()) >= float64(d.dataLen)*d.wholeDictRatio() {
		d.ahead()
	}
}

// aheadOf asks for the pages that reading the strings of codes takes, a few
// codes whose strings lie far apart, so that the pages come together and
// not one after another as they are read. It leaves out the pages that were
// asked for so before, and those read since the last Recheck, which it
// takes to be in memory, and uses spans as its scratch.
func (d *Dictionary) aheadOf(codes []uint32, spans [][2]uint32) [][2]uint32 {
	if len(codes) == 0 || d.asked.Load() {
		return spans
	}
	if d.data == nil {
		if d.source != nil {
			d.prefetchRemoteCodes(codes)
		}

		return spans
	}
	if d.readAhead == nil {
		return spans
	}
	// Promote to whole-dictionary sequential read-ahead when touched 256 KiB
	// macro-pages (or worst-case 4 KiB pages) exceed WholeDictRatio.
	if float64(uint64(len(codes))*dictPage) >= float64(d.dataLen)*d.wholeDictRatio() {
		d.ahead()

		return spans
	}
	if d.liveLen == 0 && !d.compactExc && d.slotsLen > dictMacroPageBytes {
		macro := d.fenceMacroSize()
		totalMacros := (d.slotsLen + macro - 1) / macro
		threshold := max(uint64(1), uint64(float64(totalMacros)*d.wholeDictRatio()))
		if uint64(len(codes)) >= threshold && totalMacros <= 4096 {
			var seen [64]uint64
			var unique uint64
			slotBits := uint64(d.reader.slot)
			for _, code := range codes {
				if int(code) >= d.stored {
					continue
				}
				m := ((uint64(code) * slotBits) >> 3) / macro
				bit := uint64(1) << (m & 63)
				if seen[m>>6]&bit == 0 {
					seen[m>>6] |= bit
					unique++
					if unique >= threshold {
						d.ahead()

						return spans
					}
				}
			}
		}
	}
	// Advise DictMetaTail once up front so page CRC checks never fault
	// across the file tail page-by-page.
	d.adviseMetaTail()

	gapPages := uint32(max(1, d.dictCoalesceGap()/dictPage))
	spans = spans[:0]
	add := func(off, n uint64) {
		if n == 0 {
			return
		}
		for pg := off / dictPage; pg <= (off+n-1)/dictPage && pg < uint64(len(d.sound))*64; pg++ {
			if bit := uint64(1) << (pg & 63); (d.sound[pg>>6].Load()|d.wanted[pg>>6].Load())&bit == 0 {
				d.wanted[pg>>6].Or(bit)
				spans = append(spans, [2]uint32{uint32(pg), uint32(pg) + 1})
			}
		}
	}
	ask := func() {
		slices.SortFunc(spans, func(x, y [2]uint32) int { return cmp.Compare(x[0], y[0]) })
		for i := 0; i < len(spans); {
			from, to := spans[i][0], spans[i][1]
			for i++; i < len(spans) && spans[i][0] <= to+gapPages; i++ {
				to = max(to, spans[i][1])
			}
			end := min(uint64(to)*dictPage, d.dataLen)
			if start := uint64(from) * dictPage; start < end {
				d.readAhead(int(d.off+start), int(end-start))
			}
		}
		spans = spans[:0]
	}
	if d.liveLen != 0 {
		// The bits that tell which codes have a string are read first, to
		// number the strings.
		live := d.slotsLen + d.exceptLen
		for _, code := range codes {
			if int(code) >= d.codes {
				continue
			}
			block := uint64(code) / liveBlock
			add(live+8*block*(liveBlock/64), 8*(uint64(code)>>6-block*(liveBlock/64)+1))
			add(live+8*uint64((d.codes+63)/64)+4*block, 4)
		}
		ask()
	}
	if d.compactExc {
		add(d.slotsLen, d.excBitmapLen)
		ask()
		span := uint64(d.reader.slot+7)/8 + 8
		for _, code := range codes {
			if i, err := d.index(code); err == nil {
				isExc, rank, ok := d.excRank(i)
				if ok && !isExc && d.reader.slot > 0 {
					at := uint64(i-rank) * uint64(d.reader.slot) >> 3
					add(at, min(span, d.slotsLen-at))
				}
			}
		}
		ask()

		return spans
	}
	span := uint64(d.reader.slot+7)/8 + 8
	for _, code := range codes {
		if i, err := d.index(code); err == nil {
			at := uint64(i) * uint64(d.reader.slot) >> 3
			add(at, min(span, d.slotsLen-at))
		}
	}
	ask()

	return spans
}

func (d *Dictionary) prefetchRemoteCodes(codes []uint32) {
	if d.size <= dictWholeMaxBytes {
		d.ahead()

		return
	}
	if d.liveLen != 0 || d.compactExc {
		if float64(uint64(len(codes))*d.macroPageSize()) >= float64(d.dataLen)*d.wholeDictRatio() {
			d.ahead()
		}

		return
	}
	macro := max(d.macroPageSize(), dictPage)
	macro = ((macro + dictPage - 1) / dictPage) * dictPage
	totalMacros := max(uint64(1), (d.slotsLen+macro-1)/macro)
	threshold := max(uint64(1), uint64(float64(totalMacros)*d.wholeDictRatio()))
	slotBits := uint64(d.reader.slot)
	var ranges []ByteRange
	for _, code := range codes {
		if int(code) >= d.stored {
			continue
		}
		at := (uint64(code) * slotBits) >> 3
		start := (at / macro) * macro
		end := min(start+macro, d.dataLen)
		ranges = append(ranges, ByteRange{Off: int64(d.off + start), Len: int64(end - start)})
	}
	if len(ranges) == 0 {
		return
	}
	slices.SortFunc(ranges, func(a, b ByteRange) int { return cmp.Compare(a.Off, b.Off) })
	// Deduplicate macro-pages and check whole-dictionary promotion threshold.
	unique := 0
	for i, r := range ranges {
		if i == 0 || r.Off != ranges[i-1].Off {
			ranges[unique] = r
			unique++
		}
	}
	ranges = ranges[:unique]
	if uint64(unique) >= threshold {
		d.ahead()

		return
	}
	// Coalesce across policy CoalesceGap capped at MaxReadSize.
	gap := int64(d.coalesceGap())
	maxRead := int64(d.maxReadSize())
	coalesced := ranges[:0]
	for i := 0; i < len(ranges); {
		off, end := ranges[i].Off, ranges[i].Off+ranges[i].Len
		for i++; i < len(ranges) && ranges[i].Off <= end+gap && ranges[i].Off+ranges[i].Len-off <= maxRead; i++ {
			end = max(end, ranges[i].Off+ranges[i].Len)
		}
		coalesced = append(coalesced, ByteRange{Off: off, Len: end - off})
	}
	if !d.metaReady.Load() {
		coalesced = append(coalesced, ByteRange{Off: int64(d.metaTailOff), Len: int64(d.metaTailLen)})
	}
	d.source.PrefetchRanges(context.Background(), coalesced)
}

// PackedMayHold reports whether one of the strings that the dictionary
// packs, those of the one length, may hold the pattern. False tells that
// none does, which it learns from their layout, the bytes that each of
// their positions takes, without reading one; true tells nothing. The
// strings of other lengths, which Odd tells apart, are not looked at.
func (d *Dictionary) PackedMayHold(p *tokenfilter.Pattern) bool {
	r := &d.reader
	if d.stored == d.exceptions {
		return false
	}
	var sets [maxDictStride]tokenfilter.ByteSet
	for i, c := range r.template {
		sets[i].Add(c)
	}
	for _, step := range r.schedule {
		for j := 0; j < step.count; j++ {
			set := &sets[step.at+j]
			*set = tokenfilter.ByteSet{}
			for _, c := range r.table[(step.first+j)<<maxPackedBits:][:1<<step.width] {
				set.Add(c)
			}
		}
	}

	return p.Within(sets[:r.stride])
}

// Odd reports whether the dictionary keeps strings as they are, of other
// lengths than the one it packs.
func (d *Dictionary) Odd() bool { return d.exceptions != 0 }

// AppendOdd appends to dst those of codes, which ascend, whose strings the
// dictionary keeps as they are. It reads the numbers of those strings, a
// few bytes for each that the dictionary keeps so, and for a dictionary
// some of whose codes lack a string the bits that tell which, not a string.
func (d *Dictionary) AppendOdd(dst, codes []uint32) ([]uint32, error) {
	count := uint64(d.exceptions)
	if count == 0 {
		return dst, nil
	}
	if d.data == nil {
		return d.appendOddRemote(context.Background(), dst, codes)
	}
	if d.compactExc {
		if !d.checkedExcBitmap() {
			return dst, ErrCorrupt
		}
		bm := d.data[d.slotsLen : d.slotsLen+d.excBitmapLen]
		for _, code := range codes {
			i, err := d.index(code)
			if err != nil {
				return dst, err
			}
			if binary.LittleEndian.Uint64(bm[8*(uint64(i)>>6):])>>(uint(i)&63)&1 != 0 {
				dst = append(dst, code)
			}
		}

		return dst, nil
	}
	base := d.slotsLen
	if !d.checked(base, 4*count) {
		return dst, ErrCorrupt
	}
	numbers := d.data[base : base+4*count]
	at := uint64(0)
	for _, code := range codes {
		i, err := d.index(code)
		if err != nil {
			return dst, err
		}
		// The numbers ascend as the codes do: the next is looked for from
		// where the last was, in steps that double.
		step := uint64(1)
		for at+step <= count && binary.LittleEndian.Uint32(numbers[4*(at+step-1):]) < uint32(i) {
			at += step
			step *= 2
		}
		for step /= 2; step > 0; step /= 2 {
			if at+step <= count && binary.LittleEndian.Uint32(numbers[4*(at+step-1):]) < uint32(i) {
				at += step
			}
		}
		if at < count && binary.LittleEndian.Uint32(numbers[4*at:]) == uint32(i) {
			dst = append(dst, code)
		}
	}

	return dst, nil
}

// checked reports whether the n bytes at off of the sections match the
// checksums of their pages, which it takes for the pages that were not seen
// to match since the last Recheck.
func (d *Dictionary) checked(off, n uint64) bool {
	if n == 0 {
		return true
	}
	if off+n > d.dataLen {
		return false
	}
	if !d.metaReady.Load() {
		if err := d.loadMeta(context.Background()); err != nil {
			return false
		}
	}
	for pg := off / dictPage; pg <= (off+n-1)/dictPage; pg++ {
		if d.sound[pg>>6].Load()>>(pg&63)&1 != 0 {
			continue
		}
		page := d.data[pg*dictPage : min((pg+1)*dictPage, d.dataLen)]
		if crc32.Checksum(page, castagnoli) != binary.LittleEndian.Uint32(d.crcTable[4*pg:]) {
			return false
		}
		d.sound[pg>>6].Or(1 << (pg & 63))
	}

	return true
}

// recheck makes every read of the dictionary check its pages and DictMetaTail
// again.
func (d *Dictionary) recheck() {
	for i := range d.sound {
		d.sound[i].Store(0)
	}
	d.metaMu.Lock()
	d.metaReady.Store(false)
	if d.data == nil {
		d.crcView.Release()
		d.crcTable = nil
		d.fences = nil
		d.fenceBuf = nil
		d.metaAcct.ReleaseAll()
	}
	d.metaMu.Unlock()
}

// entry appends stored string i to dst.
func (d *Dictionary) entry(dst []byte, i int) ([]byte, error) {
	if d.compactExc {
		return d.entryCompact(dst, i, nil)
	}
	r := &d.reader
	bit := uint64(i) * uint64(r.slot)
	at := bit >> 3
	// The codes of a slot are read in words of eight bytes, the last of
	// which may reach into the zero bytes after the slots.
	if !d.checked(at, min(uint64(r.slot+7)/8+8, d.slotsLen-at)) {
		return dst, ErrCorrupt
	}
	if r.lead != 0 && d.data[at]>>(bit&7)&1 != 0 {
		return d.exception(dst, i)
	}
	n := len(dst)
	if cap(dst)-n < r.stride {
		dst = append(dst, r.template...)
	} else {
		dst = dst[:n+r.stride]
	}
	r.put(dst[n:], i, i+1)

	return dst, nil
}

// exception appends stored string i, one kept as it is, to dst.
func (d *Dictionary) exception(dst []byte, i int) ([]byte, error) {
	base, count := d.slotsLen, uint64(d.exceptions)
	lo, hi := uint64(0), count
	for lo < hi {
		mid := (lo + hi) / 2
		if !d.checked(base+4*mid, 4) {
			return dst, ErrCorrupt
		}
		if binary.LittleEndian.Uint32(d.data[base+4*mid:]) < uint32(i) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	ends := base + 4*count
	if lo == count || !d.checked(base+4*lo, 4) || binary.LittleEndian.Uint32(d.data[base+4*lo:]) != uint32(i) ||
		!d.checked(ends+4*lo, 8) {
		return dst, ErrCorrupt
	}
	from, to := uint64(binary.LittleEndian.Uint32(d.data[ends+4*lo:])), uint64(binary.LittleEndian.Uint32(d.data[ends+4*lo+4:]))
	text := ends + 4*(count+1)
	if from > to || to > base+d.exceptLen-text || !d.checked(text+from, to-from) {
		return dst, ErrCorrupt
	}

	return append(dst, d.data[text+from:text+to]...), nil
}

// liveWord returns word i of the bits that tell which codes have a string.
func (d *Dictionary) liveWord(i uint64) (uint64, bool) {
	at := d.slotsLen + d.exceptLen + 8*i
	if !d.checked(at, 8) {
		return 0, false
	}

	return binary.LittleEndian.Uint64(d.data[at:]), true
}

// before returns the number of stored strings whose codes lie below block
// number b of liveBlock codes.
func (d *Dictionary) before(b uint64) (uint64, bool) {
	at := d.slotsLen + d.exceptLen + 8*uint64((d.codes+63)/64) + 4*b
	if !d.checked(at, 4) {
		return 0, false
	}

	return uint64(binary.LittleEndian.Uint32(d.data[at:])), true
}

// index returns the number of the string of code among the stored strings;
// it fails for a code that has none.
func (d *Dictionary) index(code uint32) (int, error) {
	if d.liveLen == 0 {
		if int(code) >= d.stored {
			return 0, ErrCorrupt
		}

		return int(code), nil
	}
	if int(code) >= d.codes {
		return 0, ErrCorrupt
	}
	word := uint64(code) >> 6
	w, ok := d.liveWord(word)
	if !ok || w>>(code&63)&1 == 0 {
		return 0, ErrCorrupt
	}
	n, ok := d.before(uint64(code) / liveBlock)
	if !ok {
		return 0, ErrCorrupt
	}
	for i := uint64(code) / liveBlock * (liveBlock / 64); i < word; i++ {
		v, ok := d.liveWord(i)
		if !ok {
			return 0, ErrCorrupt
		}
		n += uint64(bits.OnesCount64(v))
	}

	return int(n) + bits.OnesCount64(w&(1<<(code&63)-1)), nil
}

// rank is index for a dictionary some of whose codes lack a string, once
// the caller has checked the bits that tell which, as a reader of many
// strings does for all of them at once: it reads those bits as they lie and
// reports whether code, which is below the number of codes, has a string.
func (d *Dictionary) rank(code uint32) (int, bool) {
	live := d.data[d.slotsLen+d.exceptLen:]
	word := uint64(code) >> 6
	w := binary.LittleEndian.Uint64(live[8*word:])
	if w>>(code&63)&1 == 0 {
		return 0, false
	}
	block := uint64(code) / liveBlock
	n := uint64(binary.LittleEndian.Uint32(live[8*uint64((d.codes+63)/64)+4*block:]))
	for i := block * (liveBlock / 64); i < word; i++ {
		n += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(live[8*i:])))
	}

	return int(n) + bits.OnesCount64(w&(1<<(code&63)-1)), true
}

// checkedLive reports whether the bits that tell which codes have a string
// match their checksums.
func (d *Dictionary) checkedLive() bool { return d.checked(d.slotsLen+d.exceptLen, d.liveLen) }

// code returns the code of stored string i.
func (d *Dictionary) code(i int) (uint32, error) {
	if d.liveLen == 0 {
		return uint32(i), nil
	}
	// The last block of codes that begins at or before string i.
	lo, hi := uint64(0), uint64(d.codes)/liveBlock+1
	for lo+1 < hi {
		mid := (lo + hi) / 2
		n, ok := d.before(mid)
		if !ok {
			return 0, ErrCorrupt
		}
		if n <= uint64(i) {
			lo = mid
		} else {
			hi = mid
		}
	}
	left, ok := d.before(lo)
	if !ok {
		return 0, ErrCorrupt
	}
	left = uint64(i) - left
	for word := lo * (liveBlock / 64); word < uint64(d.codes+63)/64; word++ {
		w, ok := d.liveWord(word)
		if !ok {
			return 0, ErrCorrupt
		}
		if c := uint64(bits.OnesCount64(w)); left >= c {
			left -= c

			continue
		}
		for ; left > 0; left-- {
			w &= w - 1
		}

		return uint32(word<<6) + uint32(bits.TrailingZeros64(w)), nil
	}

	return 0, ErrCorrupt
}

// Value appends the string of code to dst. It reads the pages of the part
// that hold that string and no others.
func (d *Dictionary) Value(dst []byte, code uint32) ([]byte, error) {
	if d.data == nil {
		return d.ValueContext(context.Background(), dst, code)
	}
	i, err := d.index(code)
	if err != nil {
		return dst, err
	}

	return d.entry(dst, i)
}

// ValueContext is Value bound to ctx for remote PartSource dictionaries.
func (d *Dictionary) ValueContext(ctx context.Context, dst []byte, code uint32) ([]byte, error) {
	if d.data != nil {
		return d.Value(dst, code)
	}
	if d.source == nil {
		return dst, ErrCorrupt
	}
	if err := d.ensureMeta(ctx); err != nil {
		return dst, err
	}
	if d.size <= dictWholeMaxBytes {
		for attempt := range 2 {
			view, err := d.pinDataZone(ctx)
			if err != nil {
				return dst, err
			}
			var v Dictionary
			d.initBoundView(&v, view.Data)
			out, err := v.Value(dst, code)
			view.Release()
			if err == nil {
				return out, nil
			}
			if attempt == 0 && err == ErrCorrupt {
				if inv, ok := d.source.(RangeInvalidator); ok {
					inv.InvalidateRange(int64(d.off), int64(d.dataLen))

					continue
				}
			}

			return dst, err
		}

		return dst, ErrCorrupt
	}

	return d.valueRemoteMacro(ctx, dst, code)
}

// checkPinnedPages verifies every 4 KiB page covering [off, off+length) inside
// pinnedData (which starts at dictionary-relative byte pinStart) against the
// resident crcTable.
func (d *Dictionary) checkPinnedPages(pinnedData []byte, pinStart, off, length uint64) bool {
	if length == 0 {
		return true
	}
	if off+length > d.dataLen {
		return false
	}
	firstPg := off / dictPage
	lastPg := (off + length - 1) / dictPage
	for pg := firstPg; pg <= lastPg; pg++ {
		if d.sound[pg>>6].Load()>>(pg&63)&1 != 0 {
			continue
		}
		pgStart := pg * dictPage
		pgEnd := min((pg+1)*dictPage, d.dataLen)
		if pgStart < pinStart || pgEnd > pinStart+uint64(len(pinnedData)) {
			return false
		}
		page := pinnedData[pgStart-pinStart : pgEnd-pinStart]
		want := binary.LittleEndian.Uint32(d.crcTable[4*pg:])
		if crc32.Checksum(page, castagnoli) != want {
			return false
		}
		d.sound[pg>>6].Or(1 << (pg & 63))
	}

	return true
}

func (d *Dictionary) pinDictSlice(ctx context.Context, off, length uint64) ([]byte, SectionView, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if off+length > d.dataLen {
		return nil, SectionView{}, ErrCorrupt
	}
	if err := d.ensureMeta(ctx); err != nil {
		return nil, SectionView{}, err
	}
	macro := d.macroPageSize()
	if macro < dictPage {
		macro = dictPage
	}
	macro = ((macro + dictPage - 1) / dictPage) * dictPage
	start := (off / macro) * macro
	end := min(((off+length+macro-1)/macro)*macro, d.dataLen)
	for attempt := range 2 {
		view, err := d.source.PinRange(ctx, int64(d.off+start), int64(end-start))
		if err != nil {
			return nil, SectionView{}, err
		}
		if uint64(len(view.Data)) == end-start && d.checkPinnedPages(view.Data, start, off, length) {
			return view.Data[off-start : off-start+length], view, nil
		}
		view.Release()
		if attempt == 0 {
			if inv, ok := d.source.(RangeInvalidator); ok {
				inv.InvalidateRange(int64(d.off+start), int64(end-start))

				continue
			}
		}

		return nil, SectionView{}, ErrCorrupt
	}

	return nil, SectionView{}, ErrCorrupt
}

func (d *Dictionary) valueRemoteMacro(ctx context.Context, dst []byte, code uint32) ([]byte, error) {
	i := int(code)
	if d.liveLen == 0 {
		if i >= d.stored {
			return dst, ErrCorrupt
		}
	} else {
		if i >= d.codes {
			return dst, ErrCorrupt
		}
		live := d.slotsLen + d.exceptLen
		block := uint64(code) / liveBlock
		word := uint64(code) >> 6
		wStart := block * (liveBlock / 64)
		wordsBytes, wv, err := d.pinDictSlice(ctx, live+8*wStart, 8*(word-wStart+1))
		if err != nil {
			return dst, err
		}
		w := binary.LittleEndian.Uint64(wordsBytes[8*(word-wStart):])
		if w>>(code&63)&1 == 0 {
			wv.Release()

			return dst, ErrCorrupt
		}
		var n uint64
		for k := uint64(0); k < word-wStart; k++ {
			n += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(wordsBytes[8*k:])))
		}
		wv.Release()
		beforeBytes, bv, err := d.pinDictSlice(ctx, live+8*uint64((d.codes+63)/64)+4*block, 4)
		if err != nil {
			return dst, err
		}
		n += uint64(binary.LittleEndian.Uint32(beforeBytes))
		bv.Release()
		i = int(n) + bits.OnesCount64(w&(1<<(code&63)-1))
	}
	if d.compactExc {
		return d.valueCompactRemoteMacro(ctx, dst, i)
	}
	r := d.reader
	bit := uint64(i) * uint64(r.slot)
	at := bit >> 3
	span := min(uint64(r.slot+7)/8+8, d.slotsLen-at)
	slotBytes, sv, err := d.pinDictSlice(ctx, at, span)
	if err != nil {
		return dst, err
	}
	defer sv.Release()
	if r.lead != 0 && slotBytes[0]>>(bit&7)&1 != 0 {
		var excView SectionView
		var excStart uint64
		defer excView.Release()

		return d.exceptionFromRemote(ctx, dst, i, &excView, &excStart)
	}
	// Unpack slot i directly from slotBytes by shifting bit offset to bit&7.
	n := len(dst)
	if cap(dst)-n < r.stride {
		dst = append(dst, r.template...)
	} else {
		dst = dst[:n+r.stride]
	}
	r.codes = slotBytes
	r.putBit(dst[n:], int(bit&7))

	return dst, nil
}

// exceptionFromRemote pins only the small exceptions section (4 KiB-aligned)
// into excView on first use and extracts stored exception entry i, retrying
// once via RangeInvalidator on CRC mismatch.
func (d *Dictionary) exceptionFromRemote(ctx context.Context, dst []byte, i int, excView *SectionView, excStart *uint64) ([]byte, error) {
	if d.exceptions == 0 || d.exceptLen == 0 {
		return dst, ErrCorrupt
	}
	base, count := d.slotsLen, uint64(d.exceptions)
	pinStart := (base / dictPage) * dictPage
	pinEnd := min(((base+d.exceptLen+dictPage-1)/dictPage)*dictPage, d.dataLen)
	for attempt := range 2 {
		if excView.Data == nil {
			view, err := d.source.PinRange(ctx, int64(d.off+pinStart), int64(pinEnd-pinStart))
			if err != nil {
				return dst, err
			}
			if uint64(len(view.Data)) != pinEnd-pinStart {
				view.Release()
				if attempt == 0 {
					if inv, ok := d.source.(RangeInvalidator); ok {
						inv.InvalidateRange(int64(d.off+pinStart), int64(pinEnd-pinStart))

						continue
					}
				}

				return dst, ErrCorrupt
			}
			*excView = view
			*excStart = pinStart
		}
		data := excView.Data
		start := *excStart
		corrupt := false
		lo, hi := uint64(0), count
		for lo < hi {
			mid := (lo + hi) / 2
			if !d.checkPinnedPages(data, start, base+4*mid, 4) {
				corrupt = true

				break
			}
			if binary.LittleEndian.Uint32(data[base+4*mid-start:]) < uint32(i) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if !corrupt {
			ends := base + 4*count
			if lo == count || !d.checkPinnedPages(data, start, base+4*lo, 4) ||
				binary.LittleEndian.Uint32(data[base+4*lo-start:]) != uint32(i) ||
				!d.checkPinnedPages(data, start, ends+4*lo, 8) {
				corrupt = true
			} else {
				from := uint64(binary.LittleEndian.Uint32(data[ends+4*lo-start:]))
				to := uint64(binary.LittleEndian.Uint32(data[ends+4*lo+4-start:]))
				text := ends + 4*(count+1)
				if from > to || to > base+d.exceptLen-text || !d.checkPinnedPages(data, start, text+from, to-from) {
					corrupt = true
				} else {
					return append(dst, data[text+from-start:text+to-start]...), nil
				}
			}
		}
		excView.Release()
		if attempt == 0 {
			if inv, ok := d.source.(RangeInvalidator); ok {
				inv.InvalidateRange(int64(d.off+pinStart), int64(pinEnd-pinStart))

				continue
			}
		}

		return dst, ErrCorrupt
	}

	return dst, ErrCorrupt
}

// codeRemote maps stored entry index i back to its code, pinning only the
// live section when sparse codes exist (0 GETs when liveLen == 0).
func (d *Dictionary) codeRemote(ctx context.Context, i int) (uint32, error) {
	if d.liveLen == 0 {
		return uint32(i), nil
	}
	liveOff := d.slotsLen + d.exceptLen
	pinStart := (liveOff / dictPage) * dictPage
	pinEnd := min(((liveOff+d.liveLen+dictPage-1)/dictPage)*dictPage, d.dataLen)
	for attempt := range 2 {
		view, err := d.source.PinRange(ctx, int64(d.off+pinStart), int64(pinEnd-pinStart))
		if err != nil {
			return 0, err
		}
		if uint64(len(view.Data)) == pinEnd-pinStart && d.checkPinnedPages(view.Data, pinStart, liveOff, d.liveLen) {
			live := view.Data[liveOff-pinStart : liveOff-pinStart+d.liveLen]
			words := uint64((d.codes + 63) / 64)
			beforeBase := 8 * words
			lo, hi := uint64(0), uint64(d.codes)/liveBlock+1
			for lo+1 < hi {
				mid := (lo + hi) / 2
				if uint64(binary.LittleEndian.Uint32(live[beforeBase+4*mid:])) <= uint64(i) {
					lo = mid
				} else {
					hi = mid
				}
			}
			left := uint64(i) - uint64(binary.LittleEndian.Uint32(live[beforeBase+4*lo:]))
			for word := lo * (liveBlock / 64); word < words; word++ {
				w := binary.LittleEndian.Uint64(live[8*word:])
				if c := uint64(bits.OnesCount64(w)); left >= c {
					left -= c

					continue
				}
				for ; left > 0; left-- {
					w &= w - 1
				}
				view.Release()

				return uint32(word<<6) + uint32(bits.TrailingZeros64(w)), nil
			}
			view.Release()

			return 0, ErrCorrupt
		}
		view.Release()
		if attempt == 0 {
			if inv, ok := d.source.(RangeInvalidator); ok {
				inv.InvalidateRange(int64(d.off+pinStart), int64(pinEnd-pinStart))

				continue
			}
		}

		return 0, ErrCorrupt
	}

	return 0, ErrCorrupt
}

// findBuffers holds the strings that searches of dictionaries compare.
var findBuffers = sync.Pool{New: func() any { return new([]byte) }}

// Find returns the code of value and whether the dictionary holds it. When
// DictMetaTail is present, it binary-searches the resident 256 KiB macro-page
// fence index in RAM first and then searches only the single target macro-page.
func (d *Dictionary) Find(value []byte) (code uint32, ok bool, err error) {
	return d.search(value, false)
}

// LowerBound returns the smallest live code whose string is >= value (or
// uint32(d.Len()) when every stored string is < value) and whether that entry
// equals value.
func (d *Dictionary) LowerBound(value []byte) (code uint32, exact bool, err error) {
	return d.search(value, true)
}

func (d *Dictionary) search(value []byte, needBound bool) (code uint32, exact bool, err error) {
	if d.data == nil {
		return d.searchContext(context.Background(), value, needBound)
	}
	if err = d.ensureMeta(context.Background()); err != nil {
		return 0, false, err
	}
	lo, hi := 0, d.stored
	if len(d.fences) > 0 {
		loEntry, hiEntry, exactIdx, status := d.fenceBounds(value)
		switch status {
		case fenceBefore:
			if !needBound {
				return 0, false, nil
			}
			if d.stored == 0 {
				return uint32(d.codes), false, nil
			}
			code, err = d.code(0)

			return code, false, err
		case fenceExact:
			code, err = d.code(exactIdx)

			return code, err == nil, err
		case fenceRange:
			lo, hi = loEntry, hiEntry
			if lo < hi && d.readAhead != nil && !d.asked.Load() {
				if d.compactExc {
					loExc, ok1 := d.excRankBefore(lo)
					hiExc, ok2 := d.excRankBefore(hi)
					if ok1 && ok2 && d.reader.slot > 0 {
						loPacked, hiPacked := lo-loExc, hi-hiExc
						if hiPacked > loPacked {
							slotBits := uint64(d.reader.slot)
							slotSpan := uint64(d.reader.slot+7)/8 + 8
							firstByte := (uint64(loPacked) * slotBits) >> 3
							lastEnd := min(((uint64(hiPacked-1)*slotBits)>>3)+slotSpan, d.slotsLen)
							firstPg := firstByte / dictPage
							lastPg := (lastEnd - 1) / dictPage
							if bit := uint64(1) << (firstPg & 63); (d.sound[firstPg>>6].Load()|d.wanted[firstPg>>6].Load())&bit == 0 {
								for pg := firstPg; pg <= lastPg && pg < uint64(len(d.wanted))*64; pg++ {
									d.wanted[pg>>6].Or(1 << (pg & 63))
								}
								pinStart := firstPg * dictPage
								pinEnd := min((lastPg+1)*dictPage, d.dataLen)
								d.readAhead(int(d.off+pinStart), int(pinEnd-pinStart))
							}
						}
					}
				} else {
					slotBits := uint64(d.reader.slot)
					slotSpan := uint64(d.reader.slot+7)/8 + 8
					firstByte := (uint64(lo) * slotBits) >> 3
					lastEnd := min(((uint64(hi-1)*slotBits)>>3)+slotSpan, d.slotsLen)
					firstPg := firstByte / dictPage
					lastPg := (lastEnd - 1) / dictPage
					if bit := uint64(1) << (firstPg & 63); (d.sound[firstPg>>6].Load()|d.wanted[firstPg>>6].Load())&bit == 0 {
						for pg := firstPg; pg <= lastPg && pg < uint64(len(d.wanted))*64; pg++ {
							d.wanted[pg>>6].Or(1 << (pg & 63))
						}
						pinStart := firstPg * dictPage
						pinEnd := min((lastPg+1)*dictPage, d.dataLen)
						d.readAhead(int(d.off+pinStart), int(pinEnd-pinStart))
					}
				}
			}
		}
	}
	if lo < hi {
		buf := findBuffers.Get().(*[]byte)
		defer findBuffers.Put(buf)
		var cur *excPageCursor
		if d.compactExc {
			cur = excPageCursors.Get().(*excPageCursor)
			defer putExcCursor(cur)
		}
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if *buf, err = d.entryCached((*buf)[:0], mid, cur); err != nil {
				return 0, false, err
			}
			switch c := bytes.Compare(*buf, value); {
			case c < 0:
				lo = mid + 1
			case c > 0:
				hi = mid
			default:
				code, err = d.code(mid)

				return code, err == nil, err
			}
		}
	}
	if !needBound {
		return 0, false, nil
	}
	if lo >= d.stored {
		return uint32(d.codes), false, nil
	}
	code, err = d.code(lo)

	return code, false, err
}

// FindContext locates value using DictMetaTail's fence index (<= 2 GETs cold,
// 1 GET warm on remote PartSources, 0 payload GETs on exact fence hits or
// out-of-range keys).
func (d *Dictionary) FindContext(ctx context.Context, value []byte) (code uint32, ok bool, err error) {
	return d.searchContext(ctx, value, false)
}

// LowerBoundContext is LowerBound bound to ctx for remote PartSource dictionaries.
func (d *Dictionary) LowerBoundContext(ctx context.Context, value []byte) (code uint32, exact bool, err error) {
	return d.searchContext(ctx, value, true)
}

func (d *Dictionary) searchContext(ctx context.Context, value []byte, needBound bool) (code uint32, exact bool, err error) {
	if d.data != nil {
		return d.search(value, needBound)
	}
	if d.source == nil {
		return 0, false, ErrCorrupt
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err = d.ensureMeta(ctx); err != nil {
		return 0, false, err
	}
	if len(d.fences) == 0 {
		return d.searchRemoteLegacy(ctx, value, needBound)
	}
	loEntry, hiEntry, exactIdx, status := d.fenceBounds(value)
	switch status {
	case fenceBefore:
		if !needBound {
			return 0, false, nil
		}
		if d.stored == 0 {
			return uint32(d.codes), false, nil
		}
		code, err = d.codeRemote(ctx, 0)

		return code, false, err
	case fenceExact:
		code, err = d.codeRemote(ctx, exactIdx)

		return code, err == nil, err
	}
	if loEntry >= hiEntry {
		if !needBound {
			return 0, false, nil
		}
		if loEntry >= d.stored {
			return uint32(d.codes), false, nil
		}
		code, err = d.codeRemote(ctx, loEntry)

		return code, false, err
	}
	if d.compactExc {
		return d.searchCompactRemote(ctx, value, loEntry, hiEntry, needBound)
	}
	slotBits := uint64(d.reader.slot)
	slotSpan := uint64(d.reader.slot+7)/8 + 8
	firstByte := (uint64(loEntry) * slotBits) >> 3
	lastStart := (uint64(hiEntry-1) * slotBits) >> 3
	lastEnd := min(lastStart+slotSpan, d.slotsLen)
	pinStart := (firstByte / dictPage) * dictPage
	pinEnd := min(((lastEnd+dictPage-1)/dictPage)*dictPage, d.dataLen)

	buf := findBuffers.Get().(*[]byte)
	defer findBuffers.Put(buf)
	var excView SectionView
	var excStart uint64
	defer excView.Release()

	for attempt := range 2 {
		view, perr := d.source.PinRange(ctx, int64(d.off+pinStart), int64(pinEnd-pinStart))
		if perr != nil {
			return 0, false, perr
		}
		if uint64(len(view.Data)) != pinEnd-pinStart {
			view.Release()
			if attempt == 0 {
				if inv, hasInv := d.source.(RangeInvalidator); hasInv {
					inv.InvalidateRange(int64(d.off+pinStart), int64(pinEnd-pinStart))

					continue
				}
			}

			return 0, false, ErrCorrupt
		}
		lo, hi := loEntry, hiEntry
		foundIdx := -1
		corruptPayload := false
		var searchErr error
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			*buf, corruptPayload, searchErr = d.entryFromPinned(ctx, (*buf)[:0], mid, view.Data, pinStart, &excView, &excStart)
			if corruptPayload || searchErr != nil {
				break
			}
			switch c := bytes.Compare(*buf, value); {
			case c < 0:
				lo = mid + 1
			case c > 0:
				hi = mid
			default:
				foundIdx = mid
				lo = hi
			}
		}
		view.Release()
		if corruptPayload {
			if attempt == 0 {
				if inv, hasInv := d.source.(RangeInvalidator); hasInv {
					inv.InvalidateRange(int64(d.off+pinStart), int64(pinEnd-pinStart))

					continue
				}
			}

			return 0, false, ErrCorrupt
		}
		if searchErr != nil {
			return 0, false, searchErr
		}
		if foundIdx >= 0 {
			code, err = d.codeRemote(ctx, foundIdx)

			return code, err == nil, err
		}
		if !needBound {
			return 0, false, nil
		}
		if lo >= d.stored {
			return uint32(d.codes), false, nil
		}
		code, err = d.codeRemote(ctx, lo)

		return code, false, err
	}

	return 0, false, ErrCorrupt
}

func (d *Dictionary) entryFromPinned(ctx context.Context, dst []byte, i int, pinnedData []byte, pinStart uint64, excView *SectionView, excStart *uint64) ([]byte, bool, error) {
	r := d.reader
	bit := uint64(i) * uint64(r.slot)
	at := bit >> 3
	span := min(uint64(r.slot+7)/8+8, d.slotsLen-at)
	if !d.checkPinnedPages(pinnedData, pinStart, at, span) {
		return dst, true, nil
	}
	slotBytes := pinnedData[at-pinStart:]
	if r.lead != 0 && slotBytes[0]>>(bit&7)&1 != 0 {
		out, err := d.exceptionFromRemote(ctx, dst, i, excView, excStart)

		return out, false, err
	}
	n := len(dst)
	if cap(dst)-n < r.stride {
		dst = append(dst, r.template...)
	} else {
		dst = dst[:n+r.stride]
	}
	r.codes = slotBytes
	r.putBit(dst[n:], int(bit&7))

	return dst, false, nil
}

func (d *Dictionary) searchRemoteLegacy(ctx context.Context, value []byte, needBound bool) (uint32, bool, error) {
	for attempt := range 2 {
		view, err := d.pinDataZone(ctx)
		if err != nil {
			return 0, false, err
		}
		var v Dictionary
		d.initBoundView(&v, view.Data)
		code, ok, err := v.search(value, needBound)
		view.Release()
		if err == nil {
			return code, ok, nil
		}
		if attempt == 0 && err == ErrCorrupt {
			if inv, hasInv := d.source.(RangeInvalidator); hasInv {
				inv.InvalidateRange(int64(d.off), int64(d.dataLen))

				continue
			}
		}

		return 0, false, err
	}

	return 0, false, ErrCorrupt
}

// initBoundView initializes dst as a temporary view of d bound to pinned
// dictionary bytes data, sharing d's atomic sound/wanted slices and resident
// DictMetaTail state.
func (d *Dictionary) initBoundView(dst *Dictionary, data []byte) {
	dst.pathID = d.pathID
	dst.codes = d.codes
	dst.stored = d.stored
	dst.values = d.values
	dst.flat = d.flat
	dst.off = d.off
	dst.size = d.size
	dst.slotsLen = d.slotsLen
	dst.exceptLen = d.exceptLen
	dst.liveLen = d.liveLen
	dst.dataLen = d.dataLen
	dst.metaTailOff = d.metaTailOff
	dst.metaTailLen = d.metaTailLen
	dst.hasMetaTail = d.hasMetaTail
	dst.compactExc = d.compactExc
	dst.excBitmapLen = d.excBitmapLen
	dst.exceptions = d.exceptions
	dst.head = d.head
	dst.data = data
	dst.source = d.source
	dst.policy = d.policy
	dst.reader = d.reader
	dst.reader.codes = data[:d.slotsLen]
	dst.sound = d.sound
	dst.wanted = d.wanted
	dst.readAhead = d.readAhead
	if d.metaReady.Load() {
		dst.crcTable = d.crcTable
		dst.fences = d.fences
		dst.fenceBuf = d.fenceBuf
		dst.macroBytes = d.macroBytes
		dst.metaReady.Store(true)
	}
}

func (d *Dictionary) pinDataZone(ctx context.Context) (SectionView, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	view, err := d.source.PinRange(ctx, int64(d.off), int64(d.dataLen))
	if err != nil {
		return SectionView{}, err
	}
	if uint64(len(view.Data)) != d.dataLen {
		view.Release()

		return SectionView{}, ErrCorrupt
	}

	return view, nil
}

// shouldPinWholeData reports whether resolving codes over a remote PartSource
// should fetch the full data zone in one GET instead of individual macro-pages.
func (d *Dictionary) shouldPinWholeData(codes []uint32) bool {
	if d.dataLen <= dictWholeMaxBytes {
		return true
	}
	macro := max(d.macroPageSize(), dictPage)
	macro = ((macro + dictPage - 1) / dictPage) * dictPage
	totalMacros := max(uint64(1), (d.slotsLen+macro-1)/macro)
	threshold := max(uint64(1), uint64(float64(totalMacros)*d.wholeDictRatio()))
	if uint64(len(codes)) < threshold {
		return false
	}
	if d.liveLen != 0 || d.compactExc || totalMacros > 4096 {
		return float64(uint64(len(codes))*macro) >= float64(d.dataLen)*d.wholeDictRatio()
	}
	var seen [64]uint64
	var unique uint64
	slotBits := uint64(d.reader.slot)
	for _, code := range codes {
		if int(code) >= d.stored {
			continue
		}
		m := ((uint64(code) * slotBits) >> 3) / macro
		bit := uint64(1) << (m & 63)
		if seen[m>>6]&bit == 0 {
			seen[m>>6] |= bit
			unique++
			if unique >= threshold {
				return true
			}
		}
	}

	return false
}

// resolvedDictValues holds deduplicated strings resolved from remote macro-page pins.
type resolvedDictValues struct {
	data    []byte
	offs    []uint32
	codePos []uint32 // maps each input code index to its position in offs
}

// resolveCodesRemote resolves every code in codes into deduplicated strings by
// pinning coalesced macro-page runs one at a time (bounded by IOPolicy
// CoalesceGap and MaxReadSize) with 0 leaked pins on error or cancellation.
func (d *Dictionary) resolveCodesRemote(ctx context.Context, codes []uint32) (resolvedDictValues, error) {
	n := len(codes)
	if n == 0 {
		return resolvedDictValues{}, nil
	}
	indices := make([]uint32, n)
	if d.liveLen == 0 {
		for i, c := range codes {
			if int(c) >= d.stored {
				return resolvedDictValues{}, ErrCorrupt
			}
			indices[i] = c
		}
	} else {
		liveBytes, lv, err := d.pinDictSlice(ctx, d.slotsLen+d.exceptLen, d.liveLen)
		if err != nil {
			return resolvedDictValues{}, err
		}
		words := uint64((d.codes + 63) / 64)
		beforeBase := 8 * words
		for i, c := range codes {
			if int(c) >= d.codes {
				lv.Release()

				return resolvedDictValues{}, ErrCorrupt
			}
			word := uint64(c) >> 6
			w := binary.LittleEndian.Uint64(liveBytes[8*word:])
			if w>>(c&63)&1 == 0 {
				lv.Release()

				return resolvedDictValues{}, ErrCorrupt
			}
			block := uint64(c) / liveBlock
			rank := uint64(binary.LittleEndian.Uint32(liveBytes[beforeBase+4*block:]))
			for k := block * (liveBlock / 64); k < word; k++ {
				rank += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(liveBytes[8*k:])))
			}
			indices[i] = uint32(int(rank) + bits.OnesCount64(w&(1<<(c&63)-1)))
		}
		lv.Release()
	}

	// Sort (storedIdx, origPos) so each macro-page run is pinned at most once
	// and duplicate codes decode once.
	type pair struct {
		idx uint32
		pos uint32
	}
	pairs := make([]pair, n)
	for i, idx := range indices {
		pairs[i] = pair{idx: idx, pos: uint32(i)}
	}
	slices.SortFunc(pairs, func(a, b pair) int { return cmp.Compare(a.idx, b.idx) })

	// Compact unique stored indices and record mapping from origPos -> uniquePos.
	codePos := make([]uint32, n)
	uniqIdx := make([]uint32, 0, n)
	for _, p := range pairs {
		if len(uniqIdx) == 0 || uniqIdx[len(uniqIdx)-1] != p.idx {
			uniqIdx = append(uniqIdx, p.idx)
		}
		codePos[p.pos] = uint32(len(uniqIdx) - 1)
	}
	if d.compactExc {
		valData, valOffs, err := d.resolveCompactUniqueRemote(ctx, uniqIdx)
		if err != nil {
			return resolvedDictValues{}, err
		}

		return resolvedDictValues{data: valData, offs: valOffs, codePos: codePos}, nil
	}

	macro := max(d.macroPageSize(), dictPage)
	macro = ((macro + dictPage - 1) / dictPage) * dictPage
	gap := d.coalesceGap()
	maxRead := max(d.maxReadSize(), macro)
	slotBits := uint64(d.reader.slot)
	slotSpan := uint64(d.reader.slot+7)/8 + 8

	valData := make([]byte, 0, len(uniqIdx)*d.reader.stride)
	valOffs := make([]uint32, len(uniqIdx)+1)
	var excView SectionView
	var excStart uint64
	defer excView.Release()

	for u := 0; u < len(uniqIdx); {
		firstAt := (uint64(uniqIdx[u]) * slotBits) >> 3
		runStart := (firstAt / macro) * macro
		firstEnd := min(firstAt+slotSpan, d.slotsLen)
		runEnd := min(((firstEnd+macro-1)/macro)*macro, d.dataLen)
		endU := u + 1
		for endU < len(uniqIdx) {
			nextAt := (uint64(uniqIdx[endU]) * slotBits) >> 3
			nextStart := (nextAt / macro) * macro
			nextEnd := min(((min(nextAt+slotSpan, d.slotsLen)+macro-1)/macro)*macro, d.dataLen)
			if nextStart > runEnd+gap || nextEnd-runStart > maxRead {
				break
			}
			runEnd = max(runEnd, nextEnd)
			endU++
		}
		var perr error
		for attempt := range 2 {
			view, err := d.source.PinRange(ctx, int64(d.off+runStart), int64(runEnd-runStart))
			if err != nil {
				return resolvedDictValues{}, err
			}
			if uint64(len(view.Data)) != runEnd-runStart {
				view.Release()
				if attempt == 0 {
					if inv, hasInv := d.source.(RangeInvalidator); hasInv {
						inv.InvalidateRange(int64(d.off+runStart), int64(runEnd-runStart))

						continue
					}
				}

				return resolvedDictValues{}, ErrCorrupt
			}
			savedLen := len(valData)
			corrupt := false
			perr = nil
			for k := u; k < endU; k++ {
				valOffs[k] = uint32(len(valData))
				valData, corrupt, perr = d.entryFromPinned(ctx, valData, int(uniqIdx[k]), view.Data, runStart, &excView, &excStart)
				if corrupt || perr != nil {
					break
				}
			}
			view.Release()
			if !corrupt && perr == nil {
				break
			}
			valData = valData[:savedLen]
			if corrupt && attempt == 0 {
				if inv, hasInv := d.source.(RangeInvalidator); hasInv {
					inv.InvalidateRange(int64(d.off+runStart), int64(runEnd-runStart))

					continue
				}
			}
			if perr != nil {
				return resolvedDictValues{}, perr
			}

			return resolvedDictValues{}, ErrCorrupt
		}
		u = endU
	}
	valOffs[len(uniqIdx)] = uint32(len(valData))

	return resolvedDictValues{data: valData, offs: valOffs, codePos: codePos}, nil
}

func (d *Dictionary) fillContext(ctx context.Context, dst *vec.Column, codes []uint32, sparse bool, rows int) error {
	if d.data != nil {
		return d.fill(dst, codes, sparse, rows)
	}
	if d.source == nil {
		return ErrCorrupt
	}
	if err := d.ensureMeta(ctx); err != nil {
		return err
	}
	if len(codes) == 0 {
		dst.Data = dst.Data[:0]
		dst.Offsets = grow(dst.Offsets, rows+1)
		clear(dst.Offsets)
		dst.Layout = vec.Flat

		return nil
	}
	if d.shouldPinWholeData(codes) {
		for attempt := range 2 {
			view, err := d.pinDataZone(ctx)
			if err != nil {
				return err
			}
			var v Dictionary
			d.initBoundView(&v, view.Data)
			err = v.fill(dst, codes, sparse, rows)
			view.Release()
			if err == nil {
				return nil
			}
			if attempt == 0 && err == ErrCorrupt {
				if inv, ok := d.source.(RangeInvalidator); ok {
					inv.InvalidateRange(int64(d.off), int64(d.dataLen))

					continue
				}
			}

			return err
		}

		return ErrCorrupt
	}
	resolved, err := d.resolveCodesRemote(ctx, codes)
	if err != nil {
		return err
	}
	data := dst.Data[:0]
	dst.Offsets = grow(dst.Offsets, rows+1)
	offsets := dst.Offsets
	next := 0
	for row := 0; row < rows; row++ {
		offsets[row] = uint32(len(data))
		if sparse && !dst.Valid.Get(row) {
			continue
		}
		u := resolved.codePos[next]
		next++
		data = append(data, resolved.data[resolved.offs[u]:resolved.offs[u+1]]...)
	}
	if len(data) > maxSectionSize {
		return ErrCorrupt
	}
	offsets[rows] = uint32(len(data))
	dst.Data, dst.Layout = data, vec.Flat

	return nil
}

func (d *Dictionary) appendOddRemote(ctx context.Context, dst, codes []uint32) ([]uint32, error) {
	if d.source == nil {
		return dst, ErrCorrupt
	}
	if err := d.ensureMeta(ctx); err != nil {
		return dst, err
	}
	if d.compactExc {
		bm, bv, err := d.pinDictSlice(ctx, d.slotsLen, d.excBitmapLen)
		if err != nil {
			return dst, err
		}
		defer bv.Release()
		var liveBytes []byte
		var lv SectionView
		if d.liveLen != 0 {
			liveBytes, lv, err = d.pinDictSlice(ctx, d.slotsLen+d.exceptLen, d.liveLen)
			if err != nil {
				return dst, err
			}
			defer lv.Release()
		}
		words := uint64((d.codes + 63) / 64)
		beforeBase := 8 * words
		for _, code := range codes {
			var i int
			if d.liveLen == 0 {
				if int(code) >= d.stored {
					return dst, ErrCorrupt
				}
				i = int(code)
			} else {
				if int(code) >= d.codes {
					return dst, ErrCorrupt
				}
				word := uint64(code) >> 6
				w := binary.LittleEndian.Uint64(liveBytes[8*word:])
				if w>>(code&63)&1 == 0 {
					return dst, ErrCorrupt
				}
				block := uint64(code) / liveBlock
				rank := uint64(binary.LittleEndian.Uint32(liveBytes[beforeBase+4*block:]))
				for k := block * (liveBlock / 64); k < word; k++ {
					rank += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(liveBytes[8*k:])))
				}
				i = int(rank) + bits.OnesCount64(w&(1<<(code&63)-1))
			}
			if binary.LittleEndian.Uint64(bm[8*(uint64(i)>>6):])>>(uint(i)&63)&1 != 0 {
				dst = append(dst, code)
			}
		}

		return dst, nil
	}
	count := uint64(d.exceptions)
	numbers, nv, err := d.pinDictSlice(ctx, d.slotsLen, 4*count)
	if err != nil {
		return dst, err
	}
	defer nv.Release()

	var liveBytes []byte
	var lv SectionView
	if d.liveLen != 0 {
		liveBytes, lv, err = d.pinDictSlice(ctx, d.slotsLen+d.exceptLen, d.liveLen)
		if err != nil {
			return dst, err
		}
		defer lv.Release()
	}
	words := uint64((d.codes + 63) / 64)
	beforeBase := 8 * words
	at := uint64(0)
	for _, code := range codes {
		var i int
		if d.liveLen == 0 {
			if int(code) >= d.stored {
				return dst, ErrCorrupt
			}
			i = int(code)
		} else {
			if int(code) >= d.codes {
				return dst, ErrCorrupt
			}
			word := uint64(code) >> 6
			w := binary.LittleEndian.Uint64(liveBytes[8*word:])
			if w>>(code&63)&1 == 0 {
				return dst, ErrCorrupt
			}
			block := uint64(code) / liveBlock
			rank := uint64(binary.LittleEndian.Uint32(liveBytes[beforeBase+4*block:]))
			for k := block * (liveBlock / 64); k < word; k++ {
				rank += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(liveBytes[8*k:])))
			}
			i = int(rank) + bits.OnesCount64(w&(1<<(code&63)-1))
		}
		step := uint64(1)
		for at+step <= count && binary.LittleEndian.Uint32(numbers[4*(at+step-1):]) < uint32(i) {
			at += step
			step *= 2
		}
		for step /= 2; step > 0; step /= 2 {
			if at+step <= count && binary.LittleEndian.Uint32(numbers[4*(at+step-1):]) < uint32(i) {
				at += step
			}
		}
		if at < count && binary.LittleEndian.Uint32(numbers[4*at:]) == uint32(i) {
			dst = append(dst, code)
		}
	}

	return dst, nil
}

func (d *Dictionary) widestEntryRemote(ctx context.Context) (int64, error) {
	if d.source == nil {
		return 0, ErrCorrupt
	}
	if d.exceptions == 0 {
		return int64(d.reader.stride), nil
	}
	if err := d.ensureMeta(ctx); err != nil {
		return 0, err
	}
	if d.compactExc {
		off := d.slotsLen + d.excBitmapLen + 4
		b, bv, err := d.pinDictSlice(ctx, off, 4)
		if err != nil {
			return 0, err
		}
		maxLen := uint64(binary.LittleEndian.Uint32(b))
		bv.Release()
		if maxLen > maxSectionSize {
			return 0, ErrCorrupt
		}

		return max(int64(d.reader.stride), int64(maxLen)), nil
	}
	count := uint64(d.exceptions)
	endsOff := d.slotsLen + 4*count
	ends, ev, err := d.pinDictSlice(ctx, endsOff, 4*(count+1))
	if err != nil {
		return 0, err
	}
	defer ev.Release()
	widest := int64(d.reader.stride)
	limit := d.slotsLen + d.exceptLen - endsOff - 4*(count+1)
	prev := uint64(binary.LittleEndian.Uint32(ends))
	for i := uint64(0); i < count; i++ {
		next := uint64(binary.LittleEndian.Uint32(ends[4*(i+1):]))
		if next < prev || next > limit {
			return 0, ErrCorrupt
		}
		widest = max(widest, int64(next-prev))
		prev = next
	}

	return widest, nil
}

// entryStats gathers, over the strings of a dictionary, what packing those
// of one length takes: the least and the greatest byte at each position,
// eight positions to a word, and how often every byte occurs, in four tables
// that take turns so that equal neighbours do not wait on each other.
type entryStats struct {
	stride  int
	first   []byte
	lo, hi  []byte
	loWords []uint64
	hiWords []uint64
	hists   [4][256]uint64
	// packed counts the strings of the length, others and otherBytes the
	// strings of other lengths and their bytes.
	packed, others, otherBytes uint64
}

func (s *entryStats) reset(stride int) {
	*s = entryStats{
		stride: stride, first: s.first[:0], lo: growBytes(s.lo, stride), hi: growBytes(s.hi, stride),
		loWords: growWords(s.loWords, stride/8), hiWords: growWords(s.hiWords, stride/8),
	}
}

func (s *entryStats) add(val []byte) {
	if len(val) != s.stride {
		s.others++
		s.otherBytes += uint64(len(val))

		return
	}
	loW, hiW := s.loWords, s.hiWords
	tail := 8 * len(loW)
	if s.packed == 0 {
		s.first = append(s.first[:0], val...)
		for w := range loW {
			loW[w] = binary.LittleEndian.Uint64(val[8*w:])
			hiW[w] = loW[w]
		}
		copy(s.lo[tail:], val[tail:])
		copy(s.hi[tail:], val[tail:])
	}
	for w := range loW {
		x := binary.LittleEndian.Uint64(val[8*w:])
		below := (lessBytes(x, loW[w]) >> 7) * 0xFF
		above := (lessBytes(hiW[w], x) >> 7) * 0xFF
		loW[w] = x&below | loW[w]&^below
		hiW[w] = x&above | hiW[w]&^above
	}
	lo, hi := s.lo[:len(val)], s.hi[:len(val)]
	for p := tail; p < len(val); p++ {
		lo[p], hi[p] = min(lo[p], val[p]), max(hi[p], val[p])
	}
	i := 0
	for ; i+4 <= len(val); i += 4 {
		b := val[i : i+4 : i+4]
		s.hists[0][b[0]]++
		s.hists[1][b[1]]++
		s.hists[2][b[2]]++
		s.hists[3][b[3]]++
	}
	for ; i < len(val); i++ {
		s.hists[0][val[i]]++
	}
	s.packed++
}

// sums spells the least and the greatest bytes out into lo and hi and
// returns how often every byte occurs.
func (s *entryStats) sums() (hist [256]uint64) {
	for w := range s.loWords {
		binary.LittleEndian.PutUint64(s.lo[8*w:], s.loWords[w])
		binary.LittleEndian.PutUint64(s.hi[8*w:], s.hiWords[w])
	}
	for c := range hist {
		hist[c] = s.hists[0][c] + s.hists[1][c] + s.hists[2][c] + s.hists[3][c]
	}

	return hist
}

// packLayout is how the strings of one length of a dictionary are packed:
// the head of a packed section body and what packing a string takes.
type packLayout struct {
	stride, bits, lead int
	code               [256]uint8
	head               []byte
	varPos             []int
	bases, widths      []byte
	steps              []codeStep
}

// set lays out the packing of the strings that s has seen and reports
// whether they pack: when the bytes that differ between them come from at
// most 64 symbols and at least half of the strings share the modal length.
func (l *packLayout) set(s *entryStats) bool {
	if s.packed == 0 || s.stride > maxDictStride || s.others > s.packed/maxDictOthers+16 {
		return false
	}
	hist := s.sums()
	for p, c := range s.first {
		if s.lo[p] == s.hi[p] {
			hist[c] -= s.packed
		}
	}
	var symbols [1 << maxPackedBits]byte
	n := 0
	l.code = [256]uint8{}
	for c, seen := range hist {
		if seen == 0 {
			continue
		}
		if n == len(symbols) {
			return false
		}
		l.code[c], symbols[n] = uint8(n), byte(c)
		n++
	}
	// One string alone has no byte that differs, and a head needs a symbol.
	n = max(n, 1)
	l.stride, l.bits, l.lead = s.stride, 0, dictLeadNone
	if s.others > 0 {
		l.lead = dictLeadCompact
	}
	l.head = binary.AppendUvarint(l.head[:0], uint64(s.stride))
	l.head = append(l.head, byte(n))
	l.head = append(l.head, symbols[:n]...)
	l.head = append(l.head, s.first...)
	l.varPos, l.bases, l.widths = l.varPos[:0], l.bases[:0], l.widths[:0]
	for p := 0; p < s.stride; p++ {
		base, width := l.code[s.lo[p]], byte(bits.Len8(l.code[s.hi[p]]-l.code[s.lo[p]]))
		l.head = append(l.head, base, width)
		if width > 0 {
			l.varPos, l.bases, l.widths = append(l.varPos, p), append(l.bases, base), append(l.widths, width)
			l.bits += int(width)
		}
	}
	l.steps = packSchedule(l.steps[:0], l.varPos, l.bases, l.widths)

	return l.bits > 0 || l.lead > 0
}

// size returns the estimated bytes of a dictionary of this layout that stores
// stored strings, others of them in otherBytes bytes as exceptions, and that
// has codes codes.
func (l *packLayout) size(stored, others, otherBytes, codes uint64) uint64 {
	var packed uint64
	if others < stored {
		packed = stored - others
	}
	slots := (packed*uint64(l.bits)+7)/8 + 8
	n := slots
	if others > 0 {
		// Rank-indexed isException bitmap + excBefore prefix popcounts.
		n += 8*((stored+63)/64) + 4*(stored/liveBlock+1)
		// Exception page directory + compressed exception pages.
		pages := otherBytes/excPageBytes + 1
		compressed := otherBytes
		if otherBytes >= minCompressSize {
			compressed = otherBytes * 3 / 5
		}
		n += 8 + 8*(pages+1) + compressed
	}
	if stored < codes {
		n += 8*((codes+63)/64) + 4*(codes/liveBlock+1)
	}
	fences := ((slots+otherBytes)/dictMacroPageBytes + 1) * uint64(min(l.stride, 32)+6)

	return n + 4*((n+dictPage-1)/dictPage) + fences + dictMetaTrailerLen
}

// dictWriter writes the sections of one dictionary as its strings come, in
// order, and holds little more than the page being filled.
type dictWriter struct {
	w *Writer
	l *packLayout
	// chunk holds the packed slots of the last modal-length strings, n of them,
	// until dictChunk are packed; pending holds section bytes not written yet
	// and sums the checksums of written 4 KiB pages.
	chunk   []byte
	n       int
	stored  uint64
	pending []byte
	sums    []byte
	dataLen uint64
	// Streaming front-coded fence index state built alongside slot and exception writes.
	bitOff       uint64
	nextFenceBit uint64
	excBytes     uint64
	nextExcFence uint64
	fenceCount   uint32
	fenceBuf     []byte
	prevFence    []byte
	// Compact exception state: rank-indexed isException bitmap and streamed
	// compressed 16 KiB exception pages.
	exceptions    uint64
	maxExcLen     uint32
	isExc         vec.Bitmap
	excPageCount  uint32
	excPageLens   []byte
	excPageData   []byte
	excPageRaw    []byte
	excZbuf       []byte
	excPageFirsts []uint32
	excPageEnds   []uint32
	excPayloads   []byte
}

func (dw *dictWriter) begin(w *Writer, l *packLayout) {
	dw.w, dw.l, dw.n, dw.stored, dw.dataLen = w, l, 0, 0, 0
	dw.bitOff, dw.nextFenceBit, dw.excBytes, dw.nextExcFence, dw.fenceCount = 0, 0, 0, 0, 0
	dw.chunk = growBytes(dw.chunk, dictChunk*l.bits/8+8)
	clear(dw.chunk)
	dw.pending, dw.sums = dw.pending[:0], dw.sums[:0]
	dw.fenceBuf, dw.prevFence = dw.fenceBuf[:0], dw.prevFence[:0]
	dw.exceptions, dw.maxExcLen, dw.excPageCount = 0, 0, 0
	clear(dw.isExc)
	dw.isExc = dw.isExc[:0]
	dw.excPageLens, dw.excPageData, dw.excPageRaw = dw.excPageLens[:0], dw.excPageData[:0], dw.excPageRaw[:0]
	dw.excPageFirsts = append(dw.excPageFirsts[:0], 0)
	dw.excPageEnds = append(dw.excPageEnds[:0], 0)
	dw.excPayloads = dw.excPayloads[:0]
}

func commonPrefixLen(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}

	return i
}

func (dw *dictWriter) recordFence(val []byte) {
	dw.fenceBuf = binary.LittleEndian.AppendUint32(dw.fenceBuf, uint32(dw.stored))
	shared := 0
	if dw.fenceCount%dictFenceRestartInterval != 0 {
		shared = commonPrefixLen(dw.prevFence, val)
	}
	suffix := val[shared:]
	dw.fenceBuf = binary.AppendUvarint(dw.fenceBuf, uint64(shared))
	dw.fenceBuf = binary.AppendUvarint(dw.fenceBuf, uint64(len(suffix)))
	dw.fenceBuf = append(dw.fenceBuf, suffix...)
	dw.prevFence = append(dw.prevFence[:0], val...)
	dw.fenceCount++
}

func (dw *dictWriter) flushExcPage() {
	if dw.excPageCount == 0 {
		return
	}
	dw.excPageRaw = append(dw.excPageRaw[:0], dw.excPageLens...)
	dw.excPageRaw = append(dw.excPageRaw, dw.excPageData...)
	dw.excPayloads = dw.w.values.appendBlob(dw.excPayloads, dw.excPageRaw, &dw.excZbuf)
	dw.excPageFirsts = append(dw.excPageFirsts, uint32(dw.exceptions))
	dw.excPageEnds = append(dw.excPageEnds, uint32(len(dw.excPayloads)))
	dw.excPageLens = dw.excPageLens[:0]
	dw.excPageData = dw.excPageData[:0]
	dw.excPageCount = 0
}

// add stores the next string.
func (dw *dictWriter) add(val []byte) {
	l := dw.l
	if dw.stored == 0 || dw.bitOff >= dw.nextFenceBit || (l.lead == dictLeadCompact && dw.excBytes >= dw.nextExcFence) {
		dw.recordFence(val)
		dw.nextFenceBit = ((dw.bitOff>>3)/dictMacroPageBytes + 1) * (dictMacroPageBytes << 3)
		dw.nextExcFence = (dw.excBytes/dictMacroPageBytes + 1) * dictMacroPageBytes
	}
	if len(val) != l.stride {
		if l.lead == dictLeadNone && dw.w.err == nil {
			// The layout was made for other strings than it is given.
			dw.w.err = errShared
		}
		need := vec.BitmapWords(int(dw.stored) + 1)
		if len(dw.isExc) < need {
			oldLen := len(dw.isExc)
			target := max(need, oldLen*2)
			if cap(dw.isExc) < target {
				next := make(vec.Bitmap, target)
				copy(next, dw.isExc)
				dw.isExc = next
			} else {
				dw.isExc = dw.isExc[:target]
				clear(dw.isExc[oldLen:])
			}
		}
		dw.isExc.Set(int(dw.stored))
		dw.exceptions++
		dw.excBytes += uint64(len(val))
		if uint32(len(val)) > dw.maxExcLen {
			dw.maxExcLen = uint32(len(val))
		}
		dw.excPageLens = binary.AppendUvarint(dw.excPageLens, uint64(len(val)))
		dw.excPageData = append(dw.excPageData, val...)
		dw.excPageCount++
		if len(dw.excPageData) >= excPageBytes || dw.excPageCount >= excPageMaxEntries {
			dw.flushExcPage()
		}
		dw.stored++

		return
	}
	dw.bitOff += uint64(l.bits)
	bitPos := dw.n * l.bits
	out := dw.chunk
	code := &l.code
	for _, step := range l.steps {
		var v uint64
		if step.width != 0 {
			b := val[step.at : step.at+8 : step.at+8]
			v = uint64(code[b[0]]) | uint64(code[b[1]])<<8 | uint64(code[b[2]])<<16 | uint64(code[b[3]])<<24 |
				uint64(code[b[4]])<<32 | uint64(code[b[5]])<<40 | uint64(code[b[6]])<<48 | uint64(code[b[7]])<<56
			v = squeeze(v-step.base, uint(step.width))
		} else {
			shift := uint(0)
			for k := step.first; k < step.first+step.count; k++ {
				v |= uint64(code[val[l.varPos[k]]]-l.bases[k]) << shift
				shift += uint(l.widths[k])
			}
		}
		word := out[bitPos>>3:]
		binary.LittleEndian.PutUint64(word, binary.LittleEndian.Uint64(word)|v<<(bitPos&7))
		bitPos += step.bits
	}
	dw.stored++
	if dw.n++; dw.n == dictChunk {
		dw.flushChunk()
	}
}

// flushChunk hands the slots packed so far on to the sections.
func (dw *dictWriter) flushChunk() {
	if dw.n == 0 {
		return
	}
	size := (dw.n*dw.l.bits + 7) / 8
	if size > 0 {
		dw.emit(dw.chunk[:size])
		clear(dw.chunk[:size+8])
	}
	dw.n = 0
}

// emit appends b to the sections.
func (dw *dictWriter) emit(b []byte) {
	dw.pending = append(dw.pending, b...)
	if len(dw.pending) >= dictFlush {
		dw.flush(false)
	}
}

// flush writes the whole pages of the sections that wait, and with last
// set whatever waits.
func (dw *dictWriter) flush(last bool) {
	n := len(dw.pending) &^ (dictPage - 1)
	if last {
		n = len(dw.pending)
	}
	for at := 0; at < n; at += dictPage {
		dw.sums = binary.LittleEndian.AppendUint32(dw.sums, crc32.Checksum(dw.pending[at:min(at+dictPage, n)], castagnoli))
	}
	dw.w.write(dw.pending[:n])
	dw.dataLen += uint64(n)
	dw.pending = dw.pending[:copy(dw.pending, dw.pending[n:])]
}

// finish writes what follows the slots of a dictionary of codes codes, of
// which those of live have a string, followed by DictMetaTail (CRC table,
// front-coded fence index, and 16-byte trailer), and returns the bytes of the
// slots, the compact exception section, and DictMetaTail's coordinates.
func (dw *dictWriter) finish(codes int, live vec.Bitmap) (slotsLen, exceptLen, metaTailOff, metaTailLen uint64) {
	dw.flushChunk()
	var pad [8]byte
	dw.emit(pad[:])
	slotsLen = dw.dataLen + uint64(len(dw.pending))
	if dw.exceptions > 0 {
		dw.flushExcPage()
		words := (int(dw.stored) + 63) / 64
		if len(dw.isExc) < words {
			oldLen := len(dw.isExc)
			if cap(dw.isExc) < words {
				next := make(vec.Bitmap, words)
				copy(next, dw.isExc)
				dw.isExc = next
			} else {
				dw.isExc = dw.isExc[:words]
				clear(dw.isExc[oldLen:])
			}
		}
		for _, w := range dw.isExc[:words] {
			binary.LittleEndian.PutUint64(pad[:], w)
			dw.emit(pad[:])
		}
		before := uint32(0)
		for b := 0; b <= int(dw.stored)/liveBlock; b++ {
			binary.LittleEndian.PutUint32(pad[:], before)
			dw.emit(pad[:4])
			for _, w := range dw.isExc[min(b*liveBlock/64, words):min((b+1)*liveBlock/64, words)] {
				before += uint32(bits.OnesCount64(w))
			}
		}
		var word [4]byte
		numPages := uint32(len(dw.excPageFirsts) - 1)
		binary.LittleEndian.PutUint32(word[:], numPages)
		dw.emit(word[:])
		binary.LittleEndian.PutUint32(word[:], dw.maxExcLen)
		dw.emit(word[:])
		for _, v := range dw.excPageFirsts {
			binary.LittleEndian.PutUint32(word[:], v)
			dw.emit(word[:])
		}
		for _, v := range dw.excPageEnds {
			binary.LittleEndian.PutUint32(word[:], v)
			dw.emit(word[:])
		}
		dw.emit(dw.excPayloads)
	}
	exceptLen = dw.dataLen + uint64(len(dw.pending)) - slotsLen
	if dw.stored < uint64(codes) {
		words := (codes + 63) / 64
		for _, w := range live[:words] {
			binary.LittleEndian.PutUint64(pad[:], w)
			dw.emit(pad[:])
		}
		before := uint32(0)
		for b := 0; b <= codes/liveBlock; b++ {
			binary.LittleEndian.PutUint32(pad[:], before)
			dw.emit(pad[:4])
			for _, w := range live[min(b*liveBlock/64, words):min((b+1)*liveBlock/64, words)] {
				before += uint32(bits.OnesCount64(w))
			}
		}
	}
	dw.flush(true)
	metaTailOff = dw.w.off
	fenceOff := uint32(len(dw.sums))
	fenceLen := uint32(len(dw.fenceBuf))
	var tr [dictMetaTrailerLen]byte
	binary.LittleEndian.PutUint32(tr[0:], fenceOff)
	binary.LittleEndian.PutUint32(tr[4:], fenceLen)
	binary.LittleEndian.PutUint32(tr[8:], dictMacroPageBytes)
	crc := crc32.Checksum(dw.sums, castagnoli)
	crc = crc32.Update(crc, castagnoli, dw.fenceBuf)
	crc = crc32.Update(crc, castagnoli, tr[:12])
	binary.LittleEndian.PutUint32(tr[12:], crc)
	dw.w.write(dw.sums)
	dw.w.write(dw.fenceBuf)
	dw.w.write(tr[:])
	metaTailLen = uint64(len(dw.sums)) + uint64(len(dw.fenceBuf)) + dictMetaTrailerLen

	return slotsLen, exceptLen, metaTailOff, metaTailLen
}
