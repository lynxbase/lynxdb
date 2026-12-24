package spill

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	// DefaultMaxMergeFanIn is the maximum number of sorted runs merged
	// simultaneously in one Loser Tournament Tree pass (64^2 = 4096 runs).
	DefaultMaxMergeFanIn = 64
	// radixSortThreshold switches from slices.SortFunc to byte-skipping LSD
	// radix sort on the 8-byte inline key prefix.
	radixSortThreshold = 8192
)

// SortEntry packs a sortable row's 8-byte big-endian key prefix inline so
// radix sorting and tie comparisons avoid chasing pointers into keyArena on
// distinct prefixes.
type SortEntry struct {
	Prefix uint64 // first 8 bytes of memcomparable key, big-endian zero-padded
	KeyOff uint32 // offset into keyArena (touched only on prefix tie)
	KeyLen uint32
	RowIdx uint32 // stable tie-break + row lookup in run buffer
}

// SortEntries stably orders entries by their memcomparable keys in keyArena,
// breaking equal-key ties by RowIdx.
func SortEntries(entries []SortEntry, keyArena []byte) {
	SortEntriesScratch(entries, nil, keyArena)
}

// SortEntriesScratch is SortEntries reusing scratch (if cap >= len(entries))
// for zero-allocation repeated run sorts. Returns the possibly grown scratch.
func SortEntriesScratch(entries, scratch []SortEntry, keyArena []byte) []SortEntry {
	n := len(entries)
	if n <= 1 {
		return scratch
	}
	if n < radixSortThreshold {
		slices.SortFunc(entries, func(a, b SortEntry) int {
			return compareSortEntries(a, b, keyArena)
		})
		return scratch
	}

	// Single linear pass: compute byte histograms across all 8 bytes of Prefix
	// so uniform lanes (e.g. shared type tags or high timestamp bytes) are
	// skipped completely.
	var hist [8][256]uint32
	for i := range entries {
		p := entries[i].Prefix
		hist[0][byte(p)]++
		hist[1][byte(p>>8)]++
		hist[2][byte(p>>16)]++
		hist[3][byte(p>>24)]++
		hist[4][byte(p>>32)]++
		hist[5][byte(p>>40)]++
		hist[6][byte(p>>48)]++
		hist[7][byte(p>>56)]++
	}

	if cap(scratch) < n {
		scratch = make([]SortEntry, n)
	} else {
		scratch = scratch[:n]
	}

	src, dst := entries, scratch
	passes := 0
	un := uint32(n)
	for lane := uint(0); lane < 8; lane++ {
		h := &hist[lane]
		first := byte(src[0].Prefix >> (lane * 8))
		if h[first] == un {
			continue
		}
		var sum uint32
		for b := range 256 {
			c := h[b]
			h[b] = sum
			sum += c
		}
		shift := lane * 8
		for i := range src {
			e := src[i]
			b := byte(e.Prefix >> shift)
			pos := h[b]
			h[b] = pos + 1
			dst[pos] = e
		}
		src, dst = dst, src
		passes++
	}
	if passes&1 == 1 {
		copy(entries, src)
	}

	// Prefix is now stably sorted. Resolve any tied-prefix runs by full key
	// bytes and RowIdx.
	for i := 0; i < n-1; {
		p := entries[i].Prefix
		if entries[i+1].Prefix != p {
			i++
			continue
		}
		j := i + 2
		for j < n && entries[j].Prefix == p {
			j++
		}
		slices.SortFunc(entries[i:j], func(a, b SortEntry) int {
			if c := bytes.Compare(
				keyArena[a.KeyOff:a.KeyOff+a.KeyLen],
				keyArena[b.KeyOff:b.KeyOff+b.KeyLen],
			); c != 0 {
				return c
			}
			return cmp.Compare(a.RowIdx, b.RowIdx)
		})
		i = j
	}
	return scratch
}

func compareSortEntries(a, b SortEntry, keyArena []byte) int {
	if a.Prefix != b.Prefix {
		if a.Prefix < b.Prefix {
			return -1
		}
		return 1
	}
	if c := bytes.Compare(
		keyArena[a.KeyOff:a.KeyOff+a.KeyLen],
		keyArena[b.KeyOff:b.KeyOff+b.KeyLen],
	); c != 0 {
		return c
	}
	return cmp.Compare(a.RowIdx, b.RowIdx)
}

// ExtSorterConfig configures an external merge sorter.
type ExtSorterConfig struct {
	Store      Store
	QueryID    string
	Budget     *mem.Budget
	ChunkBytes int
	MaxFanIn   int
}

// ExtSorter buffers rows with memcomparable keys in pointer-free flat arenas,
// sorts runs with 8-byte inline radix prefix sort, spills sorted runs to .lxsp
// when working memory approaches 0.75 * SoftLimit(), and merges up to 64 runs
// simultaneously using a Loser Tournament Tree (multi-pass when >64 runs).
type ExtSorter struct {
	store      Store
	queryID    string
	budget     *mem.Budget
	acct       mem.Account
	chunkBytes int
	maxFanIn   int

	entries     []SortEntry
	radixBuf    []SortEntry
	keyArena    []byte
	payloadOffs []uint32 // len = len(entries)+1
	payloadData []byte
	chunkBuf    []byte

	runs     []File
	finished bool
}

// NewExtSorter creates an external sorter. If cfg.Store is nil, the sorter
// stays purely in-memory while still using 8-byte radix prefix sorting.
func NewExtSorter(cfg ExtSorterConfig) *ExtSorter {
	chunkBytes := cfg.ChunkBytes
	if chunkBytes <= 0 {
		chunkBytes = DefaultChunkBytes
	}
	maxFanIn := cfg.MaxFanIn
	if maxFanIn < 2 {
		maxFanIn = DefaultMaxMergeFanIn
	}
	s := &ExtSorter{
		store:       cfg.Store,
		queryID:     cfg.QueryID,
		budget:      cfg.Budget,
		chunkBytes:  chunkBytes,
		maxFanIn:    maxFanIn,
		payloadOffs: []uint32{0},
	}
	s.acct.Init(cfg.Budget, OpSort)
	return s
}

func (s *ExtSorter) heldBytes() int64 {
	return int64(cap(s.entries)+cap(s.radixBuf))*int64(unsafe.Sizeof(SortEntry{})) +
		int64(cap(s.keyArena)) +
		int64(cap(s.payloadOffs))*4 +
		int64(cap(s.payloadData)) +
		int64(cap(s.chunkBuf))
}

func (s *ExtSorter) runSpillThreshold() int64 {
	if s.budget == nil {
		return 0
	}
	soft := s.budget.SoftLimit()
	if soft <= 0 {
		return 0
	}
	// 0.75 * SoftLimit, leaving headroom for radix scratch and LZ4 write buffer.
	return max(int64(256<<10), (soft*3)/4)
}

// Len returns the number of rows currently buffered in memory (not yet spilled).
func (s *ExtSorter) Len() int { return len(s.entries) }

// SpilledRuns returns the number of sorted runs spilled to disk so far.
func (s *ExtSorter) SpilledRuns() int { return len(s.runs) }

// AdoptFrom flushes any remaining buffered rows in other into a sorted run and
// transfers ownership of all of other's spilled runs into s in O(1) without
// re-reading or re-writing disk data.
func (s *ExtSorter) AdoptFrom(other *ExtSorter) error {
	if other == nil || (len(other.entries) == 0 && len(other.runs) == 0) {
		return nil
	}
	if len(other.entries) > 0 {
		if err := other.SpillRun(); err != nil {
			return err
		}
	}
	s.runs = append(s.runs, other.runs...)
	other.runs = nil
	return nil
}

// Add appends one (memcomparable key, row payload) pair to the current run.
// Spills the current run to disk if memory approaches 0.75 * SoftLimit().
func (s *ExtSorter) Add(key, payload []byte) error {
	if s.finished {
		return errors.New("spill: add after Finish")
	}
	// Guard against uint32 offset overflow in flat arenas (~3.5 GiB per run)
	// or approaching memory soft limit.
	needSpill := false
	if s.store != nil && len(s.entries) > 0 {
		if int64(len(s.keyArena))+int64(len(key)) > math.MaxUint32-1024 ||
			int64(len(s.payloadData))+int64(len(payload)) > math.MaxUint32-1024 {
			needSpill = true
		} else if s.budget != nil {
			// Check spill threshold every 64 rows or on large payloads.
			if len(s.entries)&63 == 0 || len(key)+len(payload) >= 4096 {
				held := s.heldBytes() + int64(len(key)+len(payload))
				thresh := s.runSpillThreshold()
				if (thresh > 0 && held >= thresh) || s.budget.ShouldSpill() {
					needSpill = true
				}
			}
		}
	}
	if needSpill {
		if err := s.SpillRun(); err != nil {
			return err
		}
	}

	keyOff := uint32(len(s.keyArena))
	s.keyArena = append(s.keyArena, key...)
	s.payloadData = append(s.payloadData, payload...)
	s.payloadOffs = append(s.payloadOffs, uint32(len(s.payloadData)))
	s.entries = append(s.entries, SortEntry{
		Prefix: SortKeyPrefix(key),
		KeyOff: keyOff,
		KeyLen: uint32(len(key)),
		RowIdx: uint32(len(s.entries)),
	})

	if len(s.entries)&63 == 0 {
		if err := s.acct.Set(s.heldBytes()); err != nil {
			return err
		}
	}
	return nil
}

// SpillRun sorts the buffered in-memory rows and writes them as one LZ4 .lxsp
// KindSortRun file, then resets in-memory buffers.
func (s *ExtSorter) SpillRun() error {
	return s.spillRun(true)
}

func (s *ExtSorter) spillRun(reuseBufs bool) error {
	if len(s.entries) == 0 {
		return nil
	}
	if s.store == nil {
		return errors.New("spill: cannot spill sort run without Store")
	}
	s.radixBuf = SortEntriesScratch(s.entries, s.radixBuf, s.keyArena)

	f, err := s.store.Create(s.queryID, OpSort)
	if err != nil {
		return err
	}
	if err := f.InitHeader(KindSortRun); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.AttachAccount(&s.acct); err != nil {
		_ = f.Close()
		return err
	}

	targetChunk := s.effectiveChunkBytes()
	if err := s.writeSortedChunks(f, targetChunk); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.FinishWrite(); err != nil {
		_ = f.Close()
		return err
	}
	if s.budget != nil {
		s.budget.AddSpilled(f.BytesWritten())
	}
	s.runs = append(s.runs, f)

	// Under tight memory pressure or during Finish(), drop backing slices
	// completely so RAM returns to baseline. Otherwise reuse slices across
	// consecutive runs to avoid repeated multi-MiB reallocations.
	if !reuseBufs || (s.budget != nil && s.budget.ShouldSpill()) {
		s.entries = nil
		s.radixBuf = nil
		s.keyArena = nil
		s.payloadOffs = []uint32{0}
		s.payloadData = nil
		s.chunkBuf = nil
	} else {
		s.entries = s.entries[:0]
		s.radixBuf = s.radixBuf[:0]
		s.keyArena = s.keyArena[:0]
		s.payloadOffs = s.payloadOffs[:1]
		s.payloadOffs[0] = 0
		s.payloadData = s.payloadData[:0]
		s.chunkBuf = s.chunkBuf[:0]
	}
	return s.acct.SetNow(s.heldBytes())
}

func (s *ExtSorter) effectiveChunkBytes() int {
	chunk := s.chunkBytes
	if s.budget != nil {
		if soft := s.budget.SoftLimit(); soft > 0 && soft < 8<<20 {
			// Under tight budgets (e.g. 2 MiB SoftLimit tests), cap chunk size
			// at 32 KiB so multi-way merge readers stay well below HardLimit.
			chunk = min(chunk, 32<<10)
		}
	}
	return max(chunk, 4<<10)
}

func (s *ExtSorter) writeSortedChunks(f File, targetChunk int) error {
	n := len(s.entries)
	for start := 0; start < n; {
		end := start
		raw := 4 // uint32 rowCount
		for end < n {
			e := s.entries[end]
			row := int(e.RowIdx)
			pLen := int(s.payloadOffs[row+1] - s.payloadOffs[row])
			add := 8 + int(e.KeyLen) + pLen
			if end > start && raw+add > targetChunk {
				break
			}
			raw += add
			end++
		}
		count := end - start
		s.chunkBuf = encodeSortChunk(s.chunkBuf[:0], s.entries[start:end], s.keyArena, s.payloadOffs, s.payloadData)
		if _, _, err := f.WriteFrame(0, uint32(count), s.chunkBuf); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// encodeSortChunk packs count sorted rows in columnar chunk layout:
//
//	[uint32 count]
//	[uint32 keyLens[count]]
//	[uint32 payloadLens[count]]
//	[concatenated key bytes]
//	[concatenated payload bytes]
func encodeSortChunk(dst []byte, entries []SortEntry, keyArena []byte, payloadOffs []uint32, payloadData []byte) []byte {
	count := len(entries)
	totalKey := 0
	totalPayload := 0
	for i := range entries {
		e := entries[i]
		totalKey += int(e.KeyLen)
		r := int(e.RowIdx)
		totalPayload += int(payloadOffs[r+1] - payloadOffs[r])
	}
	total := 4 + count*8 + totalKey + totalPayload
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	binary.LittleEndian.PutUint32(dst[0:4], uint32(count))
	kLenOff := 4
	pLenOff := 4 + count*4
	kDataOff := 4 + count*8
	pDataOff := kDataOff + totalKey
	for i := range entries {
		e := entries[i]
		kl := int(e.KeyLen)
		r := int(e.RowIdx)
		ps, pe := int(payloadOffs[r]), int(payloadOffs[r+1])
		pl := pe - ps
		binary.LittleEndian.PutUint32(dst[kLenOff+i*4:], uint32(kl))
		binary.LittleEndian.PutUint32(dst[pLenOff+i*4:], uint32(pl))
		copy(dst[kDataOff:], keyArena[e.KeyOff:e.KeyOff+e.KeyLen])
		kDataOff += kl
		copy(dst[pDataOff:], payloadData[ps:pe])
		pDataOff += pl
	}
	return dst
}

// Finish finalizes sorting and returns an ExtSortReader streaming rows in
// exact sorted order. If no runs were spilled, rows are served straight from
// memory with zero disk I/O.
func (s *ExtSorter) Finish(ctx context.Context) (*ExtSortReader, error) {
	if s.finished {
		return nil, errors.New("spill: Finish called twice")
	}
	if ctx != nil {
		if err := s.budget.Check(ctx.Err()); err != nil {
			_ = s.Close()
			return nil, err
		}
	}

	// Fast path: everything fit in memory with zero disk I/O.
	if len(s.runs) == 0 {
		s.finished = true
		if len(s.entries) > 1 {
			s.radixBuf = SortEntriesScratch(s.entries, s.radixBuf, s.keyArena)
		}
		s.radixBuf = nil
		if err := s.acct.SetNow(s.heldBytes()); err != nil {
			_ = s.Close()
			return nil, err
		}
		r := &ExtSortReader{
			budget:      s.budget,
			acct:        s.acct,
			inMem:       true,
			entries:     s.entries,
			keyArena:    s.keyArena,
			payloadOffs: s.payloadOffs,
			payloadData: s.payloadData,
		}
		s.acct = mem.Account{}
		s.entries, s.keyArena, s.payloadOffs, s.payloadData = nil, nil, nil, nil
		return r, nil
	}

	// External path: flush remaining buffered rows and drop all run buffers
	// before opening K-way merge readers.
	if len(s.entries) > 0 {
		if err := s.spillRun(false); err != nil {
			_ = s.Close()
			return nil, err
		}
	} else {
		s.entries = nil
		s.radixBuf = nil
		s.keyArena = nil
		s.payloadOffs = nil
		s.payloadData = nil
		s.chunkBuf = nil
		_ = s.acct.SetNow(0)
	}
	s.finished = true

	fanIn := s.effectiveFanIn()
	// Multi-pass generation-by-generation merge preserves chronological run
	// order across passes so equal-key tie-breaking by run index stays stable.
	for len(s.runs) > fanIn {
		if ctx != nil {
			if err := s.budget.Check(ctx.Err()); err != nil {
				_ = s.Close()
				return nil, err
			}
		}
		nextGen := make([]File, 0, (len(s.runs)+fanIn-1)/fanIn)
		for len(s.runs) > 0 {
			take := min(fanIn, len(s.runs))
			if take == 1 {
				nextGen = append(nextGen, s.runs[0])
				s.runs = s.runs[1:]
				continue
			}
			batch := s.runs[:take]
			s.runs = s.runs[take:]
			merged, err := s.mergeRunBatch(ctx, batch)
			for _, f := range batch {
				_ = f.Close()
			}
			if err != nil {
				for _, f := range nextGen {
					_ = f.Close()
				}
				_ = s.Close()
				return nil, err
			}
			nextGen = append(nextGen, merged)
		}
		s.runs = nextGen
	}

	tree, err := newLoserTree(s.runs, &s.acct)
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	r := &ExtSortReader{
		budget: s.budget,
		acct:   s.acct,
		runs:   s.runs,
		tree:   tree,
	}
	s.acct = mem.Account{}
	s.runs = nil
	return r, nil
}

func (s *ExtSorter) effectiveFanIn() int {
	fanIn := s.maxFanIn
	if s.budget != nil {
		if soft := s.budget.SoftLimit(); soft > 0 {
			// Each run reader holds a FrameReader bufio (256 KiB) + decoded chunk.
			perRun := int64(DefaultBufioBytes + s.effectiveChunkBytes())
			allowed := int(soft / perRun)
			if allowed < 2 {
				allowed = 2
			}
			if allowed < fanIn {
				fanIn = allowed
			}
		}
	}
	return max(2, fanIn)
}

func (s *ExtSorter) mergeRunBatch(ctx context.Context, batch []File) (File, error) {
	tree, err := newLoserTree(batch, &s.acct)
	if err != nil {
		return nil, err
	}
	defer tree.release(&s.acct)

	out, err := s.store.Create(s.queryID, OpSort)
	if err != nil {
		return nil, err
	}
	if err := out.InitHeader(KindSortRun); err != nil {
		_ = out.Close()
		return nil, err
	}
	if err := out.AttachAccount(&s.acct); err != nil {
		_ = out.Close()
		return nil, err
	}

	targetChunk := s.effectiveChunkBytes()
	var keys, payloads [][]byte
	var keyPool, payPool []byte
	raw := 4
	flushChunk := func() error {
		if len(keys) == 0 {
			return nil
		}
		buf := encodeMergedSortChunk(s.chunkBuf[:0], keys, payloads)
		s.chunkBuf = buf
		if _, _, err := out.WriteFrame(0, uint32(len(keys)), buf); err != nil {
			return err
		}
		keys = keys[:0]
		payloads = payloads[:0]
		keyPool = keyPool[:0]
		payPool = payPool[:0]
		raw = 4
		return nil
	}

	rows := 0
	for {
		if rows&1023 == 0 && ctx != nil {
			if err := s.budget.Check(ctx.Err()); err != nil {
				_ = out.Close()
				return nil, err
			}
		}
		k, p, ok, err := tree.next()
		if err != nil {
			_ = out.Close()
			return nil, err
		}
		if !ok {
			break
		}
		add := 8 + len(k) + len(p)
		if len(keys) > 0 && raw+add > targetChunk {
			if err := flushChunk(); err != nil {
				_ = out.Close()
				return nil, err
			}
		}
		ks := len(keyPool)
		keyPool = append(keyPool, k...)
		keys = append(keys, keyPool[ks:])
		ps := len(payPool)
		payPool = append(payPool, p...)
		payloads = append(payloads, payPool[ps:])
		raw += add
		rows++
	}
	if err := flushChunk(); err != nil {
		_ = out.Close()
		return nil, err
	}
	if err := out.FinishWrite(); err != nil {
		_ = out.Close()
		return nil, err
	}
	if s.budget != nil {
		s.budget.AddSpilled(out.BytesWritten())
	}
	s.chunkBuf = nil
	return out, nil
}

func encodeMergedSortChunk(dst []byte, keys, payloads [][]byte) []byte {
	count := len(keys)
	totalKey, totalPayload := 0, 0
	for i := range keys {
		totalKey += len(keys[i])
		totalPayload += len(payloads[i])
	}
	total := 4 + count*8 + totalKey + totalPayload
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	binary.LittleEndian.PutUint32(dst[0:4], uint32(count))
	kLenOff := 4
	pLenOff := 4 + count*4
	kDataOff := 4 + count*8
	pDataOff := kDataOff + totalKey
	for i := range keys {
		kl, pl := len(keys[i]), len(payloads[i])
		binary.LittleEndian.PutUint32(dst[kLenOff+i*4:], uint32(kl))
		binary.LittleEndian.PutUint32(dst[pLenOff+i*4:], uint32(pl))
		copy(dst[kDataOff:], keys[i])
		kDataOff += kl
		copy(dst[pDataOff:], payloads[i])
		pDataOff += pl
	}
	return dst
}

// Close releases all memory and deletes any spill files owned by the sorter.
func (s *ExtSorter) Close() error {
	var err error
	for _, f := range s.runs {
		err = errors.Join(err, f.Close())
	}
	s.runs = nil
	s.entries = nil
	s.radixBuf = nil
	s.keyArena = nil
	s.payloadOffs = nil
	s.payloadData = nil
	s.chunkBuf = nil
	s.acct.ReleaseAll()
	return err
}

// ExtSortReader streams sorted (key, payload) pairs from either an in-memory
// run or a K-way Loser Tournament Tree over spilled .lxsp runs.
type ExtSortReader struct {
	budget *mem.Budget
	acct   mem.Account

	inMem       bool
	pos         int
	entries     []SortEntry
	keyArena    []byte
	payloadOffs []uint32
	payloadData []byte

	runs []File
	tree *loserTree
}

// Next returns the next sorted (key, payload) pair. The returned slices alias
// internal buffers and are valid only until the next call to Next or Close.
func (r *ExtSortReader) Next() (key, payload []byte, ok bool, err error) {
	if r.inMem {
		if r.pos >= len(r.entries) {
			return nil, nil, false, nil
		}
		e := r.entries[r.pos]
		r.pos++
		row := int(e.RowIdx)
		return r.keyArena[e.KeyOff : e.KeyOff+e.KeyLen],
			r.payloadData[r.payloadOffs[row]:r.payloadOffs[row+1]],
			true, nil
	}
	if r.tree == nil {
		return nil, nil, false, nil
	}
	return r.tree.next()
}

// Close closes and deletes all spill files and releases all memory.
func (r *ExtSortReader) Close() error {
	var err error
	if r.tree != nil {
		r.tree.release(&r.acct)
		r.tree = nil
	}
	for _, f := range r.runs {
		err = errors.Join(err, f.Close())
	}
	r.runs = nil
	r.entries = nil
	r.keyArena = nil
	r.payloadOffs = nil
	r.payloadData = nil
	r.acct.ReleaseAll()
	return err
}

// runCursor streams rows from one .lxsp KindSortRun file chunk-by-chunk with
// zero per-row allocations.
type runCursor struct {
	fr      *FrameReader
	buf     []byte
	count   int
	idx     int
	kLenOff int
	pLenOff int
	kPos    int
	pPos    int

	curPrefix  uint64
	curKey     []byte
	curPayload []byte
	exhausted  bool
}

func (c *runCursor) advance() error {
	if c.exhausted {
		return nil
	}
	for c.idx >= c.count {
		_, payload, err := c.fr.Next(c.buf[:0])
		if err != nil {
			if errors.Is(err, io.EOF) {
				c.exhausted = true
				c.curKey = nil
				c.curPayload = nil
				return nil
			}
			return err
		}
		c.buf = payload
		if len(payload) < 4 {
			return fmt.Errorf("%w: truncated sort chunk (%d bytes)", ErrCorruptSpill, len(payload))
		}
		cnt := int(binary.LittleEndian.Uint32(payload[0:4]))
		headerEnd := 4 + cnt*8
		if len(payload) < headerEnd {
			return fmt.Errorf("%w: truncated sort chunk headers (count=%d len=%d)", ErrCorruptSpill, cnt, len(payload))
		}
		kTotal := 0
		for i := range cnt {
			kTotal += int(binary.LittleEndian.Uint32(payload[4+i*4:]))
		}
		if headerEnd+kTotal > len(payload) {
			return fmt.Errorf("%w: sort chunk key overflow", ErrCorruptSpill)
		}
		c.count = cnt
		c.idx = 0
		c.kLenOff = 4
		c.pLenOff = 4 + cnt*4
		c.kPos = headerEnd
		c.pPos = headerEnd + kTotal
	}

	kl := int(binary.LittleEndian.Uint32(c.buf[c.kLenOff+c.idx*4:]))
	pl := int(binary.LittleEndian.Uint32(c.buf[c.pLenOff+c.idx*4:]))
	if c.kPos+kl > len(c.buf) || c.pPos+pl > len(c.buf) {
		return fmt.Errorf("%w: sort chunk record out of bounds", ErrCorruptSpill)
	}
	c.curKey = c.buf[c.kPos : c.kPos+kl]
	c.curPayload = c.buf[c.pPos : c.pPos+pl]
	c.curPrefix = SortKeyPrefix(c.curKey)
	c.kPos += kl
	c.pPos += pl
	c.idx++
	return nil
}

// loserTree implements a Knuth K-way Loser Tournament Tree (<= 6 comparisons
// per emitted row for K=64) comparing inline uint64 prefixes in registers first
// and breaking equal-key ties by run index to guarantee merge stability.
type loserTree struct {
	cursors []runCursor
	losers  []int32 // losers[0] is the current winner; losers[1..K-1] hold internal losers
	k       int
	started bool
	charged int64
	outKey  []byte
	outPay  []byte
}

func newLoserTree(runs []File, acct *mem.Account) (*loserTree, error) {
	k := len(runs)
	t := &loserTree{
		cursors: make([]runCursor, k),
		losers:  make([]int32, k),
		k:       k,
	}
	if acct != nil {
		charge := int64(k) * DefaultBufioBytes
		if err := acct.Add(charge); err != nil {
			return nil, err
		}
		t.charged = charge
	}
	for i, f := range runs {
		fr, err := f.Reader()
		if err != nil {
			t.release(acct)
			return nil, err
		}
		t.cursors[i].fr = fr
		if err := t.cursors[i].advance(); err != nil {
			t.release(acct)
			return nil, err
		}
	}
	for i := range t.losers {
		t.losers[i] = -1
	}
	for i := k - 1; i >= 0; i-- {
		t.replay(int32(i))
	}
	t.started = true
	return t, nil
}

func (t *loserTree) release(acct *mem.Account) {
	if acct != nil && t.charged > 0 {
		acct.Release(t.charged)
		t.charged = 0
	}
	for i := range t.cursors {
		t.cursors[i].fr.Close()
	}
	t.cursors = nil
	t.losers = nil
}

// replay bubbles leaf idx up to the root, storing each defeated runner at its
// internal node and the overall winner in losers[0]. Compares inline uint64
// prefixes in registers directly before falling back to lessSlow on ties or
// exhausted runs.
func (t *loserTree) replay(idx int32) {
	winner := idx
	cursors := t.cursors
	losers := t.losers
	parent := (int(idx) + t.k) >> 1
	for parent > 0 {
		loser := losers[parent]
		if loser < 0 {
			losers[parent] = winner
			return
		}
		cl := &cursors[loser]
		cw := &cursors[winner]
		var loserWins bool
		if !cl.exhausted && !cw.exhausted && cl.curPrefix != cw.curPrefix {
			loserWins = cl.curPrefix < cw.curPrefix
		} else {
			loserWins = t.lessSlow(loser, winner)
		}
		if loserWins {
			losers[parent] = winner
			winner = loser
		}
		parent >>= 1
	}
	losers[0] = winner
}

func (t *loserTree) lessSlow(a, b int32) bool {
	ca := &t.cursors[a]
	cb := &t.cursors[b]
	if ca.exhausted != cb.exhausted {
		return !ca.exhausted
	}
	if ca.exhausted {
		return a < b
	}
	if c := bytes.Compare(ca.curKey, cb.curKey); c != 0 {
		return c < 0
	}
	return a < b
}

func (t *loserTree) next() (key, payload []byte, ok bool, err error) {
	if t.k == 0 {
		return nil, nil, false, nil
	}
	w := t.losers[0]
	if w < 0 || t.cursors[w].exhausted {
		return nil, nil, false, nil
	}
	c := &t.cursors[w]
	// Copy out into reusable slices before advancing the winning cursor (which
	// may overwrite c.buf when loading the next frame).
	t.outKey = append(t.outKey[:0], c.curKey...)
	t.outPay = append(t.outPay[:0], c.curPayload...)
	if err := c.advance(); err != nil {
		return nil, nil, false, err
	}
	t.replay(w)
	return t.outKey, t.outPay, true, nil
}
