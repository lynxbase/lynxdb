package cache

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// DefaultSegmentBytes is the default 64 MiB pre-allocated O_DIRECT segment file size.
	DefaultSegmentBytes int64 = 64 << 20

	// MinSegmentBytes is the 1 MiB lower bound on segment file size (used by
	// compact unit tests; config.Validate enforces >= 4 MiB for server configs).
	MinSegmentBytes int64 = 1 << 20

	// MaxSegmentBytes is the 256 MiB upper bound on segment file size so every
	// 4 KiB slot offset fits inside a uint16 PageOffset.
	MaxSegmentBytes int64 = 256 << 20

	nvmePageSize         = mem.AlignedPageSize // 4 KiB
	slotHeaderSize       = 64
	segTrailerBytes      = 64 << 10 // 64 KiB trailer at EOF - 64 KiB
	segTrailerHeaderSize = 64
	slotDescSize         = 40
	maxSlotDescs         = (segTrailerBytes - segTrailerHeaderSize) / slotDescSize // 1,636

	defaultStagingBufBytes   = 4 << 20 // 4 MiB sequential O_DIRECT flush unit
	defaultMaxPendingBatches = 8       // Up to 32 MiB staged per lane before write-through drops
	defaultIdleFlushInterval = 250 * time.Millisecond

	slotMagic          uint32 = 0x4C584331 // "LXC1"
	segTrailerMagic    uint32 = 0x4C585331 // "LXS1"
	segTrailerVersion  uint32 = 1
	snapMagic          uint32 = 0x4C584E31 // "LXN1"
	snapVersion        uint32 = 1
	snapHeaderBytes           = 64
	snapSegRecordBytes        = 24

	// Stream indices for physical flash separation.
	StreamHotControl uint8 = 0 // ClassMetadata (5% floor) + ClassIndex (25% floor) >= 30%
	StreamData       uint8 = 1 // ClassColumnar (50%) + ClassTextBlob (20%) <= 70% (borrows idle)
	numNVMeStreams         = 2

	numWriterLanes = 4 // (StreamHotControl, StreamData) x (QueueSmall, QueueMain)

	segClosingBias int32 = -1 << 29
)

var (
	// ErrCacheLocked reports that another process holds an exclusive flock on cache.lock.
	ErrCacheLocked = errors.New("cache: nvme cache directory is locked by another process")

	errCorruptSegmentTrailer = errors.New("cache: invalid or unsealed segment index trailer")
	errCorruptSnapshot       = errors.New("cache: invalid or stale index.snap")

	crc32cTable = crc32.MakeTable(crc32.Castagnoli)
)

func align4K(n int) int {
	return (n + (nvmePageSize - 1)) &^ (nvmePageSize - 1)
}

func streamForClass(c objstore.PriorityClass) uint8 {
	if c >= objstore.ClassIndex {
		return StreamHotControl
	}
	return StreamData
}

func laneIndex(stream uint8, q QueueKind) int {
	if q == QueueMain {
		return int(stream&1)*2 + 1
	}
	return int(stream&1) * 2
}

// formatSegFileName formats "seg-NNNNNN.dat" without fmt.Sprintf allocations.
func formatSegFileName(segID uint16) string {
	var buf [14]byte
	buf[0], buf[1], buf[2], buf[3] = 's', 'e', 'g', '-'
	v := uint32(segID)
	for i := 9; i >= 4; i-- {
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	buf[10], buf[11], buf[12], buf[13] = '.', 'd', 'a', 't'
	return string(buf[:])
}

func parseSegFileName(name string) (uint16, bool) {
	if len(name) != 14 || name[:4] != "seg-" || name[10:] != ".dat" {
		return 0, false
	}
	var v uint32
	for i := 4; i < 10; i++ {
		ch := name[i]
		if ch < '0' || ch > '9' {
			return 0, false
		}
		v = v*10 + uint32(ch-'0')
	}
	if v > 0xFFFF {
		return 0, false
	}
	return uint16(v), true
}

// slotDesc describes one 4 KiB-aligned slot inside a sealed 64 KiB SegmentIndex trailer.
type slotDesc struct {
	Key        BlockKey
	PageOffset uint16
	DataLen    uint32
	PayloadCRC uint32
}

type segTrailerHeader struct {
	SegID      uint32
	Generation uint64
	Stream     uint8
	Queue      QueueKind
	Count      uint16
}

func encodeBlockKey32(dst []byte, k BlockKey) {
	_ = dst[31]
	binary.LittleEndian.PutUint64(dst[0:8], k.ObjIDLo)
	binary.LittleEndian.PutUint64(dst[8:16], k.ObjIDHi)
	binary.LittleEndian.PutUint64(dst[16:24], k.Offset)
	binary.LittleEndian.PutUint32(dst[24:28], k.Length)
	dst[28] = byte(k.Class)
	dst[29] = 0
	dst[30] = 0
	dst[31] = 0
}

func decodeBlockKey32(src []byte) BlockKey {
	_ = src[31]
	return BlockKey{
		ObjIDLo: binary.LittleEndian.Uint64(src[0:8]),
		ObjIDHi: binary.LittleEndian.Uint64(src[8:16]),
		Offset:  binary.LittleEndian.Uint64(src[16:24]),
		Length:  binary.LittleEndian.Uint32(src[24:28]),
		Class:   objstore.PriorityClass(src[28]),
	}
}

// encodeSlot formats [64 B SlotHeader | payload | zero-pad to 4 KiB] into dst
// and returns the computed Castagnoli PayloadCRC32C.
func encodeSlot(dst []byte, gen uint64, key BlockKey, payload []byte) uint32 {
	dataLen := uint32(len(payload))
	total := align4K(slotHeaderSize + len(payload))
	_ = dst[total-1]
	hdr := dst[:slotHeaderSize:slotHeaderSize]

	payloadCRC := crc32.Checksum(payload, crc32cTable)
	binary.LittleEndian.PutUint32(hdr[0:4], slotMagic)
	binary.LittleEndian.PutUint64(hdr[4:12], gen)
	encodeBlockKey32(hdr[12:44], key)
	binary.LittleEndian.PutUint32(hdr[44:48], dataLen)
	binary.LittleEndian.PutUint32(hdr[48:52], payloadCRC)
	hdrCRC := crc32.Checksum(hdr[0:52], crc32cTable)
	binary.LittleEndian.PutUint32(hdr[52:56], hdrCRC)
	clear(hdr[56:64])

	copy(dst[slotHeaderSize:slotHeaderSize+len(payload)], payload)
	if padStart := slotHeaderSize + len(payload); padStart < total {
		clear(dst[padStart:total])
	}
	return payloadCRC
}

type slotVerifyResult uint8

const (
	slotVerifyOK slotVerifyResult = iota
	slotVerifyGenMismatch
	slotVerifyCorrupt
)

// verifySlot validates the 64-byte SlotHeader and PayloadCRC32C in rawSlot.
func verifySlot(rawSlot []byte, wantGen uint32, wantKey BlockKey, wantLen uint32) slotVerifyResult {
	if len(rawSlot) < slotHeaderSize+int(wantLen) {
		return slotVerifyCorrupt
	}
	hdr := rawSlot[:slotHeaderSize:slotHeaderSize]
	magic := binary.LittleEndian.Uint32(hdr[0:4])
	hdrGen := binary.LittleEndian.Uint64(hdr[4:12])
	wantHdrCRC := binary.LittleEndian.Uint32(hdr[52:56])
	gotHdrCRC := crc32.Checksum(hdr[0:52], crc32cTable)
	if magic == slotMagic && gotHdrCRC == wantHdrCRC && uint32(hdrGen) != wantGen {
		return slotVerifyGenMismatch
	}
	if magic != slotMagic || gotHdrCRC != wantHdrCRC {
		return slotVerifyCorrupt
	}
	if uint32(hdrGen) != wantGen {
		return slotVerifyGenMismatch
	}
	dataLen := binary.LittleEndian.Uint32(hdr[44:48])
	if dataLen != wantLen {
		return slotVerifyCorrupt
	}
	if decodeBlockKey32(hdr[12:44]) != wantKey {
		return slotVerifyCorrupt
	}
	wantPayloadCRC := binary.LittleEndian.Uint32(hdr[48:52])
	payload := rawSlot[slotHeaderSize : slotHeaderSize+int(dataLen)]
	if crc32.Checksum(payload, crc32cTable) != wantPayloadCRC {
		return slotVerifyCorrupt
	}
	return slotVerifyOK
}

// encodeSegTrailer encodes a 64 KiB SegmentIndex trailer into dst (len == 64 KiB).
func encodeSegTrailer(dst []byte, hdr segTrailerHeader, descs []slotDesc) {
	_ = dst[segTrailerBytes-1]
	clear(dst[:segTrailerBytes])

	count := min(len(descs), maxSlotDescs)
	binary.LittleEndian.PutUint32(dst[0:4], segTrailerMagic)
	binary.LittleEndian.PutUint32(dst[4:8], segTrailerVersion)
	binary.LittleEndian.PutUint32(dst[8:12], hdr.SegID)
	binary.LittleEndian.PutUint64(dst[12:20], hdr.Generation)
	dst[20] = hdr.Stream
	binary.LittleEndian.PutUint16(dst[21:23], uint16(count))
	dst[23] = byte(hdr.Queue)

	off := segTrailerHeaderSize
	for i := range count {
		d := descs[i]
		rec := dst[off : off+slotDescSize]
		binary.LittleEndian.PutUint64(rec[0:8], d.Key.ObjIDLo)
		binary.LittleEndian.PutUint64(rec[8:16], d.Key.ObjIDHi)
		binary.LittleEndian.PutUint64(rec[16:24], d.Key.Offset)
		binary.LittleEndian.PutUint32(rec[24:28], d.Key.Length)
		rec[28] = byte(d.Key.Class)
		rec[29] = 0
		binary.LittleEndian.PutUint16(rec[30:32], d.PageOffset)
		binary.LittleEndian.PutUint32(rec[32:36], d.DataLen)
		binary.LittleEndian.PutUint32(rec[36:40], d.PayloadCRC)
		off += slotDescSize
	}

	crc := crc32.Checksum(dst[0:60], crc32cTable)
	crc = crc32.Update(crc, crc32cTable, dst[segTrailerHeaderSize:off])
	binary.LittleEndian.PutUint32(dst[60:64], crc)
}

// decodeSegTrailer validates a 64 KiB SegmentIndex trailer and appends its
// Count SlotDesc entries onto dstDescs.
func decodeSegTrailer(src []byte, wantSegID uint32, maxPayloadPages uint16, dstDescs []slotDesc) (segTrailerHeader, []slotDesc, error) {
	if len(src) < segTrailerBytes {
		return segTrailerHeader{}, dstDescs[:0], errCorruptSegmentTrailer
	}
	magic := binary.LittleEndian.Uint32(src[0:4])
	ver := binary.LittleEndian.Uint32(src[4:8])
	segID := binary.LittleEndian.Uint32(src[8:12])
	gen := binary.LittleEndian.Uint64(src[12:20])
	stream := src[20]
	count := binary.LittleEndian.Uint16(src[21:23])
	queue := QueueKind(src[23])
	if queue != QueueMain {
		queue = QueueSmall
	}
	wantCRC := binary.LittleEndian.Uint32(src[60:64])

	if magic != segTrailerMagic || ver != segTrailerVersion || segID != wantSegID ||
		gen == 0 || stream >= numNVMeStreams || int(count) > maxSlotDescs {
		return segTrailerHeader{}, dstDescs[:0], errCorruptSegmentTrailer
	}

	descEnd := segTrailerHeaderSize + int(count)*slotDescSize
	crc := crc32.Checksum(src[0:60], crc32cTable)
	crc = crc32.Update(crc, crc32cTable, src[segTrailerHeaderSize:descEnd])
	if crc != wantCRC {
		return segTrailerHeader{}, dstDescs[:0], errCorruptSegmentTrailer
	}

	out := dstDescs[:0]
	if cap(out) < int(count) {
		out = make([]slotDesc, 0, count)
	}
	off := segTrailerHeaderSize
	for range int(count) {
		rec := src[off : off+slotDescSize]
		cls := objstore.PriorityClass(rec[28])
		pageOff := binary.LittleEndian.Uint16(rec[30:32])
		dataLen := binary.LittleEndian.Uint32(rec[32:36])
		if cls > objstore.ClassMetadata || dataLen == 0 {
			return segTrailerHeader{}, dstDescs[:0], errCorruptSegmentTrailer
		}
		slotPages := align4K(slotHeaderSize+int(dataLen)) / nvmePageSize
		if uint32(pageOff)+uint32(slotPages) > uint32(maxPayloadPages) {
			return segTrailerHeader{}, dstDescs[:0], errCorruptSegmentTrailer
		}
		out = append(out, slotDesc{
			Key: BlockKey{
				ObjIDLo: binary.LittleEndian.Uint64(rec[0:8]),
				ObjIDHi: binary.LittleEndian.Uint64(rec[8:16]),
				Offset:  binary.LittleEndian.Uint64(rec[16:24]),
				Length:  binary.LittleEndian.Uint32(rec[24:28]),
				Class:   cls,
			},
			PageOffset: pageOff,
			DataLen:    dataLen,
			PayloadCRC: binary.LittleEndian.Uint32(rec[36:40]),
		})
		off += slotDescSize
	}

	return segTrailerHeader{
		SegID:      segID,
		Generation: gen,
		Stream:     stream,
		Queue:      queue,
		Count:      count,
	}, out, nil
}

// segFileSlot holds pointer-free per-segment OS handle and atomic generation
// state so []segFileSlot across 16,384 segments (1 TiB) lives in a GC noscan span.
type segFileSlot struct {
	openMu    sync.Mutex
	refs      atomic.Int32
	handle    atomic.Uint64
	gen       atomic.Uint64
	stream    atomic.Uint32
	queue     atomic.Uint32
	allocated atomic.Bool
	isDirect  atomic.Bool
}

type stagingBatch struct {
	abuf        *mem.AlignedBuf
	trailerAbuf *mem.AlignedBuf
	segID       uint16
	stream      uint8
	queue       QueueKind
	gen         uint64
	basePage    uint16
	usedPages   atomic.Uint32
	sealSeg     bool
	totalDescs  uint16
	descs       []slotDesc
}

// streamLaneWriter manages sequential 4 MiB RAM staging buffers and a dedicated
// background O_DIRECT flusher for one (Stream, QueueKind) lane.
type streamLaneWriter struct {
	cache      *NVMeCache
	stream     uint8
	queue      QueueKind
	stagingCap int
	maxPending int

	mu             sync.Mutex
	spaceCond      *sync.Cond
	hasActiveSeg   bool
	activeSegID    uint16
	activeGen      uint64
	activeNextPage uint16
	activeDescs    []slotDesc
	curBatch       *stagingBatch
	pending        []*stagingBatch
	lastAppendNano int64
	closed         bool

	readMu      sync.RWMutex
	flushing    *stagingBatch
	liveBatches atomic.Int32

	flushCh chan struct{}
	stopCh  chan struct{}
	doneCh  chan struct{}
}

func (w *streamLaneWriter) init(c *NVMeCache, stream uint8, queue QueueKind, stagingCap, maxPending int) {
	w.cache = c
	w.stream = stream
	w.queue = queue
	w.stagingCap = stagingCap
	w.maxPending = maxPending
	w.spaceCond = sync.NewCond(&w.mu)
	w.flushCh = make(chan struct{}, 1)
	w.stopCh = make(chan struct{})
	w.doneCh = make(chan struct{})
	go w.runFlusher()
}

func (w *streamLaneWriter) signalFlusher() {
	select {
	case w.flushCh <- struct{}{}:
	default:
	}
}

// tryReadStaging copies key's verified payload into dst directly from RAM (~1-2 us)
// if (segID, gen, pageOff) still resides in curBatch, pending, or flushing.
func (w *streamLaneWriter) tryReadStaging(
	segID uint16,
	wantGen uint32,
	pageOff uint16,
	wantKey BlockKey,
	wantLen uint32,
	dst []byte,
) (hit bool, corrupt bool) {
	if w.liveBatches.Load() <= 0 {
		return false, false
	}
	slotBytes := align4K(slotHeaderSize + int(wantLen))
	slotPages := uint32(slotBytes / nvmePageSize)

	w.readMu.RLock()
	defer w.readMu.RUnlock()

	checkBatch := func(b *stagingBatch) (matched bool, ok bool) {
		if b == nil || b.segID != segID || uint32(b.gen) != wantGen {
			return false, false
		}
		used := b.usedPages.Load()
		if uint32(pageOff) < uint32(b.basePage) || uint32(pageOff)+slotPages > uint32(b.basePage)+used {
			return false, false
		}
		relOff := int(pageOff-b.basePage) * nvmePageSize
		raw := b.abuf.Bytes[relOff : relOff+slotBytes]
		res := verifySlot(raw, wantGen, wantKey, wantLen)
		if res != slotVerifyOK {
			return true, false
		}
		copy(dst[:wantLen], raw[slotHeaderSize:slotHeaderSize+int(wantLen)])
		return true, true
	}

	if matched, ok := checkBatch(w.curBatch); matched {
		return ok, !ok
	}
	for i := len(w.pending) - 1; i >= 0; i-- {
		if matched, ok := checkBatch(w.pending[i]); matched {
			return ok, !ok
		}
	}
	if matched, ok := checkBatch(w.flushing); matched {
		return ok, !ok
	}
	return false, false
}

// appendSlot appends [64B SlotHeader | data | ZeroPad] into w's 4 MiB RAM staging
// buffer (0 disk syscalls) and updates L2Index immediately.
// When blocking is false (write-through path), returns false without waiting if
// the pending staging queue is saturated.
func (w *streamLaneWriter) appendSlot(
	key BlockKey,
	data []byte,
	initFreq uint8,
	blocking bool,
	allowEvict bool,
) bool {
	slotBytes := align4K(slotHeaderSize + len(data))
	if slotBytes > w.stagingCap || slotBytes > int(w.cache.maxPayloadPages)*nvmePageSize {
		return false
	}
	slotPages := uint16(slotBytes / nvmePageSize)

	w.mu.Lock()
	for {
		if w.closed || w.cache.closed.Load() || w.cache.isAdmissionPaused() {
			w.mu.Unlock()
			return false
		}

		// Seal active segment if it cannot fit slotPages or reached maxSlotDescs.
		if w.hasActiveSeg && (uint32(w.activeNextPage)+uint32(slotPages) > uint32(w.cache.maxPayloadPages) || len(w.activeDescs) >= maxSlotDescs) {
			if len(w.pending) >= w.maxPending {
				if !blocking {
					w.mu.Unlock()
					return false
				}
				w.spaceCond.Wait()
				continue
			}
			w.sealActiveSegmentLocked()
			continue
		}

		// Claim a fresh segment when none is active.
		if !w.hasActiveSeg {
			if !blocking && len(w.pending) >= w.maxPending {
				w.mu.Unlock()
				return false
			}
			w.mu.Unlock()
			segID, gen, ok := w.cache.claimSegmentForWriter(w.stream, w.queue, allowEvict, blocking)
			w.mu.Lock()
			if !ok {
				w.mu.Unlock()
				return false
			}
			if w.closed || w.cache.closed.Load() {
				w.mu.Unlock()
				w.cache.returnUnusedSegment(segID)
				return false
			}
			if w.hasActiveSeg {
				w.mu.Unlock()
				w.cache.returnUnusedSegment(segID)
				w.mu.Lock()
				continue
			}
			w.hasActiveSeg = true
			w.activeSegID = segID
			w.activeGen = gen
			w.activeNextPage = 0
			w.activeDescs = w.activeDescs[:0]
		}

		// Rotate curBatch to pending if it cannot hold slotBytes.
		if w.curBatch != nil && int(w.curBatch.usedPages.Load())*nvmePageSize+slotBytes > w.stagingCap {
			if len(w.pending) >= w.maxPending {
				if !blocking {
					w.mu.Unlock()
					return false
				}
				w.spaceCond.Wait()
				continue
			}
			w.enqueueCurBatchLocked(false, nil, 0)
		}

		if w.curBatch == nil {
			if len(w.pending) >= w.maxPending {
				if !blocking {
					w.mu.Unlock()
					return false
				}
				w.spaceCond.Wait()
				continue
			}
			abuf, err := w.cache.stagingPool.Get(context.Background(), w.stagingCap, "")
			if err != nil {
				w.mu.Unlock()
				return false
			}
			batch := &stagingBatch{
				abuf:     abuf,
				segID:    w.activeSegID,
				stream:   w.stream,
				queue:    w.queue,
				gen:      w.activeGen,
				basePage: w.activeNextPage,
				descs:    make([]slotDesc, 0, 64),
			}
			w.readMu.Lock()
			w.curBatch = batch
			w.liveBatches.Add(1)
			w.readMu.Unlock()
		}

		break
	}

	b := w.curBatch
	curUsedPages := uint16(b.usedPages.Load())
	pageOff := b.basePage + curUsedPages
	writeOff := int(curUsedPages) * nvmePageSize

	payloadCRC := encodeSlot(b.abuf.Bytes[writeOff:writeOff+slotBytes], b.gen, key, data)
	desc := slotDesc{
		Key:        key,
		PageOffset: pageOff,
		DataLen:    uint32(len(data)),
		PayloadCRC: payloadCRC,
	}
	w.activeDescs = append(w.activeDescs, desc)
	b.descs = append(b.descs, desc)
	w.activeNextPage += slotPages
	w.lastAppendNano = w.cache.now().UnixNano()

	// Publish pages with atomic store after slot bytes are written into b.abuf.
	w.readMu.Lock()
	b.usedPages.Store(uint32(curUsedPages + slotPages))
	w.readMu.Unlock()

	segID := b.segID
	gen32 := uint32(b.gen)

	// Proactively enqueue batch if completely full or segment reached capacity.
	if (int(curUsedPages+slotPages)*nvmePageSize == w.stagingCap) && len(w.pending) < w.maxPending {
		if w.activeNextPage >= w.cache.maxPayloadPages || len(w.activeDescs) >= maxSlotDescs {
			w.sealActiveSegmentLocked()
		} else {
			w.enqueueCurBatchLocked(false, nil, 0)
		}
	}
	w.mu.Unlock()

	w.cache.indexPut(key, segID, pageOff, uint32(len(data)), gen32, initFreq)
	return true
}

func (w *streamLaneWriter) sealActiveSegmentLocked() {
	if !w.hasActiveSeg {
		return
	}
	if len(w.activeDescs) == 0 {
		segID := w.activeSegID
		w.hasActiveSeg = false
		w.activeNextPage = 0
		go w.cache.returnUnusedSegment(segID)
		return
	}
	tbuf, err := w.cache.stagingPool.Get(context.Background(), segTrailerBytes, "")
	if err != nil {
		return
	}
	encodeSegTrailer(tbuf.Bytes[:segTrailerBytes], segTrailerHeader{
		SegID:      uint32(w.activeSegID),
		Generation: w.activeGen,
		Stream:     w.stream,
		Queue:      w.queue,
		Count:      uint16(len(w.activeDescs)),
	}, w.activeDescs)

	if w.curBatch == nil {
		abuf, err := w.cache.stagingPool.Get(context.Background(), nvmePageSize, "")
		if err != nil {
			w.cache.stagingPool.Put(tbuf)
			return
		}
		batch := &stagingBatch{
			abuf:     abuf,
			segID:    w.activeSegID,
			stream:   w.stream,
			queue:    w.queue,
			gen:      w.activeGen,
			basePage: w.activeNextPage,
		}
		w.readMu.Lock()
		w.curBatch = batch
		w.liveBatches.Add(1)
		w.readMu.Unlock()
	}

	totalDescs := uint16(len(w.activeDescs))
	w.enqueueCurBatchLocked(true, tbuf, totalDescs)
	w.hasActiveSeg = false
	w.activeNextPage = 0
	w.activeDescs = w.activeDescs[:0]
}

func (w *streamLaneWriter) enqueueCurBatchLocked(seal bool, trailer *mem.AlignedBuf, totalDescs uint16) {
	b := w.curBatch
	if b == nil {
		return
	}
	b.sealSeg = seal
	b.trailerAbuf = trailer
	b.totalDescs = totalDescs

	w.readMu.Lock()
	w.curBatch = nil
	w.pending = append(w.pending, b)
	w.readMu.Unlock()

	w.signalFlusher()
}

// flushSync drains all currently buffered slots in curBatch and pending to disk.
// When sealActive is true (used on clean Close), it also writes the 64 KiB
// SegmentIndex trailer for any non-empty active segment.
func (w *streamLaneWriter) flushSync(sealActive bool) {
	w.mu.Lock()
	if sealActive && w.hasActiveSeg {
		w.sealActiveSegmentLocked()
	} else if w.curBatch != nil && w.curBatch.usedPages.Load() > 0 {
		w.enqueueCurBatchLocked(false, nil, 0)
	}
	for len(w.pending) > 0 || w.flushing != nil {
		w.signalFlusher()
		w.spaceCond.Wait()
	}
	w.mu.Unlock()
}

func (w *streamLaneWriter) stop(sealActive bool) {
	w.flushSync(sealActive)

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		<-w.doneCh
		return
	}
	w.closed = true
	if w.hasActiveSeg && len(w.activeDescs) == 0 {
		segID := w.activeSegID
		w.hasActiveSeg = false
		w.mu.Unlock()
		w.cache.returnUnusedSegment(segID)
	} else {
		w.mu.Unlock()
	}
	close(w.stopCh)
	w.spaceCond.Broadcast()
	<-w.doneCh
}

func (w *streamLaneWriter) runFlusher() {
	defer close(w.doneCh)
	idleInterval := w.cache.idleFlushInterval
	if idleInterval <= 0 {
		idleInterval = defaultIdleFlushInterval
	}
	ticker := time.NewTicker(idleInterval)
	defer ticker.Stop()

	for {
		var batch *stagingBatch
		w.mu.Lock()
		if len(w.pending) > 0 {
			batch = w.pending[0]
			w.readMu.Lock()
			copy(w.pending, w.pending[1:])
			w.pending[len(w.pending)-1] = nil
			w.pending = w.pending[:len(w.pending)-1]
			w.flushing = batch
			w.readMu.Unlock()
		}
		w.mu.Unlock()

		if batch != nil {
			w.flushOneBatch(batch)
			continue
		}

		select {
		case <-w.stopCh:
			// Drain anything left before exiting.
			for {
				w.mu.Lock()
				if len(w.pending) == 0 {
					w.mu.Unlock()
					return
				}
				b := w.pending[0]
				w.readMu.Lock()
				copy(w.pending, w.pending[1:])
				w.pending[len(w.pending)-1] = nil
				w.pending = w.pending[:len(w.pending)-1]
				w.flushing = b
				w.readMu.Unlock()
				w.mu.Unlock()
				w.flushOneBatch(b)
			}
		case <-w.flushCh:
		case <-ticker.C:
			nowNano := w.cache.now().UnixNano()
			w.mu.Lock()
			if w.curBatch != nil && w.curBatch.usedPages.Load() > 0 &&
				nowNano-w.lastAppendNano >= idleInterval.Nanoseconds() &&
				len(w.pending) < w.maxPending {
				w.enqueueCurBatchLocked(false, nil, 0)
			}
			w.mu.Unlock()
		}
	}
}

func (w *streamLaneWriter) flushOneBatch(b *stagingBatch) {
	c := w.cache
	var writeErr error

	// Verify space before pre-allocating a brand-new segment file on disk.
	slot := &c.segs[b.segID]
	if !slot.allocated.Load() {
		if !c.canAllocateNewSegmentFile() {
			writeErr = errNoSpaceHeadroom
		}
	}

	var h rawFileHandle
	if writeErr == nil {
		h, writeErr = c.acquireSegHandle(b.segID, true)
	}
	if writeErr == nil {
		usedBytes := int(b.usedPages.Load()) * nvmePageSize
		if usedBytes > 0 {
			writeErr = c.pwriteSeg(b.segID, h, b.abuf.Bytes[:usedBytes], int64(b.basePage)*nvmePageSize)
		}
		if writeErr == nil && b.sealSeg && b.trailerAbuf != nil {
			writeErr = c.pwriteSeg(b.segID, h, b.trailerAbuf.Bytes[:segTrailerBytes], c.segmentBytes-segTrailerBytes)
		}
		c.releaseSegHandle(b.segID)
	}

	if writeErr != nil {
		for _, d := range b.descs {
			c.indexDeleteIfMatch(d.Key, b.segID, d.PageOffset, uint32(b.gen))
		}
		if colstore.IsDiskFull(writeErr) {
			c.handleDiskFull()
		}
		if b.sealSeg {
			c.abortActiveSegment(b.segID, b.gen)
		} else {
			w.mu.Lock()
			if w.hasActiveSeg && w.activeSegID == b.segID && w.activeGen == b.gen {
				for _, d := range w.activeDescs {
					c.indexDeleteIfMatch(d.Key, b.segID, d.PageOffset, uint32(b.gen))
				}
				w.hasActiveSeg = false
				w.activeNextPage = 0
				w.activeDescs = w.activeDescs[:0]
				if w.curBatch != nil && w.curBatch.segID == b.segID && w.curBatch.gen == b.gen {
					orphan := w.curBatch
					w.readMu.Lock()
					w.curBatch = nil
					w.liveBatches.Add(-1)
					w.readMu.Unlock()
					c.stagingPool.Put(orphan.abuf)
				}
				w.mu.Unlock()
				c.abortActiveSegment(b.segID, b.gen)
			} else {
				w.mu.Unlock()
			}
		}
	} else if b.sealSeg {
		c.onSegmentSealed(b.segID, b.stream, b.queue, b.gen, b.totalDescs)
	}

	w.mu.Lock()
	w.readMu.Lock()
	w.flushing = nil
	w.liveBatches.Add(-1)
	w.readMu.Unlock()
	w.spaceCond.Broadcast()
	w.mu.Unlock()

	c.stagingPool.Put(b.abuf)
	if b.trailerAbuf != nil {
		c.stagingPool.Put(b.trailerAbuf)
	}
}

var errNoSpaceHeadroom = fmt.Errorf("cache: volume free space below required headroom")
