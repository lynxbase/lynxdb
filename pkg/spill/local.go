package spill

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

// LocalStore implements Store over a local NVMe scratch directory with
// DiskQuota enforcement, unlink-on-open crash safety, and per-operator
// cumulative byte counters for Prometheus telemetry.
type LocalStore struct {
	dir        string
	runDir     string
	runPrefix  string
	chunkBytes int
	compress   bool
	cipher     Cipher
	quota      *DiskQuota

	dirOnce sync.Once
	dirErr  error

	seq atomic.Uint64

	// Per-operator cumulative spilled bytes for lynxdb_spill_bytes_total.
	aggBytes      atomic.Int64
	distinctBytes atomic.Int64
	sortBytes     atomic.Int64
	joinBytes     atomic.Int64
	otherBytes    atomic.Int64

	// keepLinked disables unlink-on-open (used only by internal tests that
	// corrupt on-disk bytes after writing).
	keepLinked bool
}

// NewLocalStore constructs a LocalStore backed by cfg. If cfg.Quota is nil, a
// DiskQuota is constructed from cfg.Dir, cfg.MaxBytes, and cfg.MinFreeSpace.
func NewLocalStore(cfg Config) *LocalStore {
	quota := cfg.Quota
	if quota == nil {
		quota = NewDiskQuota(QuotaConfig{
			SpillDir:      cfg.Dir,
			MaxSpillBytes: cfg.MaxBytes,
			MinFreeSpace:  cfg.MinFreeSpace,
		})
	}
	dir := cfg.Dir
	if dir == "" {
		dir = quota.Dir()
	}
	chunkBytes := cfg.ChunkBytes
	if chunkBytes <= 0 {
		chunkBytes = DefaultChunkBytes
	}
	var nonce [6]byte
	_, _ = rand.Read(nonce[:])
	runName := fmt.Sprintf("run-%d-%s", os.Getpid(), hex.EncodeToString(nonce[:]))
	var runDir string
	if dir != "" {
		runDir = filepath.Join(dir, runName)
	}
	return &LocalStore{
		dir:        dir,
		runDir:     runDir,
		runPrefix:  runName,
		chunkBytes: chunkBytes,
		compress:   cfg.Compress,
		cipher:     cfg.Cipher,
		quota:      quota,
	}
}

// Quota returns the underlying DiskQuota shared by this store.
func (s *LocalStore) Quota() *DiskQuota {
	if s == nil {
		return nil
	}
	return s.quota
}

// Dir returns the root spill directory.
func (s *LocalStore) Dir() string {
	if s == nil {
		return ""
	}
	return s.dir
}

// ChunkBytes returns the configured target uncompressed chunk size.
func (s *LocalStore) ChunkBytes() int {
	if s == nil || s.chunkBytes <= 0 {
		return DefaultChunkBytes
	}
	return s.chunkBytes
}

// Usage returns the current active spill bytes and effective disk byte limit.
func (s *LocalStore) Usage() (usedBytes, limitBytes int64) {
	if s == nil || s.quota == nil {
		return 0, 0
	}
	return s.quota.Used(), s.quota.Limit()
}

// BytesByOp returns cumulative spilled bytes per operator label for
// lynxdb_spill_bytes_total{op=...}.
func (s *LocalStore) BytesByOp() [4]struct {
	Op    string
	Bytes int64
} {
	if s == nil {
		return [4]struct {
			Op    string
			Bytes int64
		}{
			{Op: OpAgg},
			{Op: OpDistinct},
			{Op: OpSort},
			{Op: OpJoin},
		}
	}
	return [4]struct {
		Op    string
		Bytes int64
	}{
		{Op: OpAgg, Bytes: s.aggBytes.Load()},
		{Op: OpDistinct, Bytes: s.distinctBytes.Load()},
		{Op: OpSort, Bytes: s.sortBytes.Load()},
		{Op: OpJoin, Bytes: s.joinBytes.Load()},
	}
}

func (s *LocalStore) recordBytes(op string, n int64) {
	if s == nil || n <= 0 {
		return
	}
	switch op {
	case OpAgg:
		s.aggBytes.Add(n)
	case OpDistinct:
		s.distinctBytes.Add(n)
	case OpSort:
		s.sortBytes.Add(n)
	case OpJoin:
		s.joinBytes.Add(n)
	default:
		s.otherBytes.Add(n)
	}
}

// Close removes this store's empty run directory.
func (s *LocalStore) Close() error {
	if s == nil || s.runDir == "" {
		return nil
	}
	err := os.RemoveAll(s.runDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// SweepStale removes orphaned run-* directories and stray .lxsp files inside
// the spill root left behind by prior boots or crashed processes.
func (s *LocalStore) SweepStale() (removedFiles int, reclaimedBytes int64, err error) {
	if s == nil || s.dir == "" {
		return 0, 0, nil
	}
	entries, rerr := os.ReadDir(s.dir)
	if rerr != nil {
		if errors.Is(rerr, os.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, rerr
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == s.runPrefix {
			continue
		}
		full := filepath.Join(s.dir, name)
		if entry.IsDir() {
			if !strings.HasPrefix(name, "run-") {
				continue
			}
			// Skip directories owned by a different live process (e.g. concurrent
			// tests or instances sharing a parent dir); always reclaim our own
			// dead-nonce runs or dead PIDs.
			if pid, ok := parseRunDirPID(name); ok && pid != os.Getpid() && pidAlive(pid) {
				continue
			}
			files, bytes := countTree(full)
			if rmErr := os.RemoveAll(full); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				err = errors.Join(err, rmErr)
				continue
			}
			removedFiles += files
			reclaimedBytes += bytes
			continue
		}
		if strings.HasSuffix(name, ".lxsp") {
			if info, serr := entry.Info(); serr == nil {
				reclaimedBytes += info.Size()
			}
			if rmErr := os.Remove(full); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				err = errors.Join(err, rmErr)
				continue
			}
			removedFiles++
		}
	}
	return removedFiles, reclaimedBytes, err
}

func parseRunDirPID(name string) (int, bool) {
	rest, ok := strings.CutPrefix(name, "run-")
	if !ok {
		return 0, false
	}
	pidStr, _, ok := strings.Cut(rest, "-")
	if !ok {
		return 0, false
	}
	pid, err := strconv.Atoi(pidStr)
	if err != nil || pid <= 0 {
		return 0, false
	}
	return pid, true
}

func countTree(root string) (files int, total int64) {
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		files++
		if info, ierr := d.Info(); ierr == nil {
			total += info.Size()
		}
		return nil
	})
	return files, total
}

func (s *LocalStore) ensureRunDir() error {
	s.dirOnce.Do(func() {
		if s.runDir == "" {
			s.dirErr = errors.New("spill: empty spill directory")
			return
		}
		s.dirErr = os.MkdirAll(s.runDir, 0o700)
	})
	return s.dirErr
}

// Create opens a new append-only .lxsp spill file under the store's run
// directory. On Unix the path is unlinked immediately after open so even
// SIGKILL reclaims 100% of disk blocks.
func (s *LocalStore) Create(queryID, op string) (File, error) {
	if s == nil {
		return nil, errors.New("spill: nil store")
	}
	if err := s.ensureRunDir(); err != nil {
		return nil, err
	}
	id := s.seq.Add(1)
	safeQID := sanitizeName(queryID)
	safeOp := sanitizeName(op)
	path := filepath.Join(s.runDir, fmt.Sprintf("%s-%s-%d.lxsp", safeOp, safeQID, id))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		if isNoSpaceErr(err) {
			return nil, s.diskFullError(op, 0, "enospc")
		}
		return nil, err
	}
	linkedPath := path
	if !s.keepLinked {
		if uerr := unlinkOnOpen(path); uerr == nil {
			linkedPath = ""
		}
	}
	bw := bufioWriterPool.Get().(*bufio.Writer)
	bw.Reset(f)
	return &localFile{
		store:      s,
		op:         op,
		f:          f,
		linkedPath: linkedPath,
		bw:         bw,
		compress:   s.compress,
		cipher:     s.cipher,
	}, nil
}

func sanitizeName(s string) string {
	if s == "" {
		return "x"
	}
	var b strings.Builder
	b.Grow(min(len(s), 24))
	for i := 0; i < len(s) && b.Len() < 24; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return "x"
	}
	return b.String()
}

func (s *LocalStore) diskFullError(op string, req int64, reason string) error {
	used, limit := s.Usage()
	return &DiskFullError{
		Op:        op,
		Requested: req,
		Used:      used,
		Limit:     limit,
		Reason:    reason,
	}
}

type localFile struct {
	store      *LocalStore
	op         string
	f          *os.File
	linkedPath string

	bw          *bufio.Writer
	hdrBuf      [FrameHeaderSize]byte
	comp        lz4.Compressor
	compBuf     []byte
	encBuf      []byte
	compress    bool
	cipher      Cipher
	acct        *mem.Account
	acctCharged int64

	headerWritten bool
	finished      bool
	offset        int64
	reserved      int64
	rawBytes      int64

	closeOnce sync.Once
	closed    atomic.Bool
}

func (lf *localFile) AttachAccount(acct *mem.Account) error {
	lf.acct = acct
	if acct == nil {
		return nil
	}
	return lf.chargeScratch(DefaultBufioBytes)
}

func (lf *localFile) chargeScratch(need int64) error {
	if lf.acct == nil || need <= lf.acctCharged {
		return nil
	}
	delta := need - lf.acctCharged
	if err := lf.acct.Add(delta); err != nil {
		return err
	}
	lf.acctCharged = need
	return nil
}

func (lf *localFile) releaseScratch() {
	if lf.acct != nil && lf.acctCharged > 0 {
		lf.acct.Release(lf.acctCharged)
		lf.acctCharged = 0
	}
	if lf.bw != nil {
		lf.bw.Reset(nil)
		bufioWriterPool.Put(lf.bw)
		lf.bw = nil
	}
	lf.compBuf = nil
	lf.encBuf = nil
	lf.comp = lz4.Compressor{}
}

func (lf *localFile) reserveDisk(n int64) error {
	if lf.store.quota == nil || n <= 0 {
		return nil
	}
	if err := lf.store.quota.Reserve(n); err != nil {
		var dfe *DiskFullError
		if errors.As(err, &dfe) && dfe.Op == "" {
			dfe.Op = lf.op
		}
		return err
	}
	lf.reserved += n
	return nil
}

func (lf *localFile) InitHeader(kind FileKind) error {
	if lf.headerWritten {
		return nil
	}
	if lf.closed.Load() {
		return errors.New("spill: write to closed file")
	}
	if err := lf.reserveDisk(FileHeaderSize); err != nil {
		return err
	}
	codec := CodecRaw
	if lf.compress {
		codec = CodecLZ4
	}
	var flags uint8
	if lf.cipher != nil {
		flags |= HeaderFlagEncrypted
	}
	var hdr [FileHeaderSize]byte
	EncodeFileHeader(hdr[:], FileHeader{
		Version: lxspVersion,
		Kind:    kind,
		Codec:   codec,
		Flags:   flags,
	})
	if _, err := lf.bw.Write(hdr[:]); err != nil {
		if isNoSpaceErr(err) {
			return lf.store.diskFullError(lf.op, FileHeaderSize, "enospc")
		}
		return err
	}
	lf.offset = FileHeaderSize
	lf.headerWritten = true
	lf.store.recordBytes(lf.op, FileHeaderSize)
	return nil
}

func (lf *localFile) WriteFrame(partitionID, rowCount uint32, payload []byte) (int64, int, error) {
	if lf.closed.Load() || lf.finished {
		return 0, 0, errors.New("spill: write to closed or finished file")
	}
	if !lf.headerWritten {
		if err := lf.InitHeader(KindAggPartition); err != nil {
			return 0, 0, err
		}
	}
	frameOffset := lf.offset
	stored, flags, compBuf, encBuf, err := encodeFramePayload(
		&lf.comp, lf.cipher, lf.compress, payload, uint64(frameOffset), lf.compBuf, lf.encBuf,
	)
	lf.compBuf = compBuf
	lf.encBuf = encBuf
	if err != nil {
		return 0, 0, err
	}
	if err := lf.chargeScratch(int64(DefaultBufioBytes + cap(lf.compBuf) + cap(lf.encBuf))); err != nil {
		return 0, 0, err
	}

	frameBytes := FrameHeaderSize + len(stored)
	if err := lf.reserveDisk(int64(frameBytes)); err != nil {
		return 0, 0, err
	}

	EncodeFrameHeader(lf.hdrBuf[:], FrameHeader{
		PartitionID: partitionID,
		RowCount:    rowCount,
		RawLen:      uint32(len(payload)),
		StoredLen:   uint32(len(stored)),
		Flags:       flags,
		CRC32C:      crc32.Checksum(stored, castagnoliTable),
	})
	if _, err := lf.bw.Write(lf.hdrBuf[:]); err != nil {
		return 0, 0, lf.wrapWriteErr(err, int64(frameBytes))
	}
	if len(stored) > 0 {
		if _, err := lf.bw.Write(stored); err != nil {
			return 0, 0, lf.wrapWriteErr(err, int64(frameBytes))
		}
	}
	lf.offset += int64(frameBytes)
	lf.rawBytes += int64(len(payload))
	lf.store.recordBytes(lf.op, int64(frameBytes))
	return frameOffset, frameBytes, nil
}

func (lf *localFile) wrapWriteErr(err error, req int64) error {
	if isNoSpaceErr(err) {
		return lf.store.diskFullError(lf.op, req, "enospc")
	}
	return err
}

func (lf *localFile) FinishWrite() error {
	if lf.finished {
		return nil
	}
	if lf.closed.Load() {
		return errors.New("spill: finish closed file")
	}
	if lf.headerWritten {
		if err := lf.reserveDisk(FrameHeaderSize); err != nil {
			return err
		}
		var eofHdr [FrameHeaderSize]byte
		EncodeFrameHeader(eofHdr[:], FrameHeader{
			Flags:  FrameFlagEOF,
			CRC32C: crc32.Checksum(nil, castagnoliTable),
		})
		if _, err := lf.bw.Write(eofHdr[:]); err != nil {
			return lf.wrapWriteErr(err, FrameHeaderSize)
		}
		lf.offset += FrameHeaderSize
		lf.store.recordBytes(lf.op, FrameHeaderSize)
	}
	if lf.bw != nil {
		if err := lf.bw.Flush(); err != nil {
			return lf.wrapWriteErr(err, 0)
		}
	}
	lf.finished = true
	lf.releaseScratch()
	return nil
}

// ReadFrameAt reads and decodes the frame at byte offset using pread. Safe for
// concurrent readers once FinishWrite has returned.
func (lf *localFile) ReadFrameAt(offset int64, dst []byte) (FrameHeader, []byte, error) {
	if lf.closed.Load() {
		return FrameHeader{}, nil, errors.New("spill: read from closed file")
	}
	var hdrBuf [FrameHeaderSize]byte
	if _, err := readFullAt(lf.f, hdrBuf[:], offset); err != nil {
		return FrameHeader{}, nil, fmt.Errorf("%w: pread frame header at %d: %v", ErrCorruptSpill, offset, err)
	}
	fh, err := DecodeFrameHeader(hdrBuf[:])
	if err != nil {
		return FrameHeader{}, nil, err
	}
	if fh.Flags&FrameFlagEOF != 0 {
		return fh, nil, io.EOF
	}
	stored := make([]byte, fh.StoredLen)
	if _, err := readFullAt(lf.f, stored, offset+FrameHeaderSize); err != nil {
		return FrameHeader{}, nil, fmt.Errorf("%w: pread frame payload at %d: %v", ErrCorruptSpill, offset, err)
	}
	out, _, err := decodeFramePayload(fh, stored, lf.cipher, uint64(offset), dst, nil)
	if err != nil {
		return FrameHeader{}, nil, err
	}
	return fh, out, nil
}

// ReadFrameAtScratch is a zero-allocation variant of ReadFrameAt for callers
// that own reusable stored and decrypt scratch buffers (such as partition
// mergers).
func ReadFrameAtScratch(f File, offset int64, dst, storedBuf, scratchBuf []byte) (FrameHeader, []byte, []byte, []byte, error) {
	lf, ok := f.(*localFile)
	if !ok {
		fh, out, err := f.ReadFrameAt(offset, dst)
		return fh, out, storedBuf, scratchBuf, err
	}
	if lf.closed.Load() {
		return FrameHeader{}, nil, storedBuf, scratchBuf, errors.New("spill: read from closed file")
	}
	var hdrBuf [FrameHeaderSize]byte
	if _, err := readFullAt(lf.f, hdrBuf[:], offset); err != nil {
		return FrameHeader{}, nil, storedBuf, scratchBuf, fmt.Errorf("%w: pread frame header at %d: %v", ErrCorruptSpill, offset, err)
	}
	fh, err := DecodeFrameHeader(hdrBuf[:])
	if err != nil {
		return FrameHeader{}, nil, storedBuf, scratchBuf, err
	}
	if fh.Flags&FrameFlagEOF != 0 {
		return fh, nil, storedBuf, scratchBuf, io.EOF
	}
	n := int(fh.StoredLen)
	if cap(storedBuf) < n {
		storedBuf = make([]byte, n)
	} else {
		storedBuf = storedBuf[:n]
	}
	if _, err := readFullAt(lf.f, storedBuf, offset+FrameHeaderSize); err != nil {
		return FrameHeader{}, nil, storedBuf, scratchBuf, fmt.Errorf("%w: pread frame payload at %d: %v", ErrCorruptSpill, offset, err)
	}
	out, scratchBuf, err := decodeFramePayload(fh, storedBuf, lf.cipher, uint64(offset), dst, scratchBuf)
	if err != nil {
		return FrameHeader{}, nil, storedBuf, scratchBuf, err
	}
	return fh, out, storedBuf, scratchBuf, nil
}

func readFullAt(f *os.File, buf []byte, off int64) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := f.ReadAt(buf[total:], off+int64(total))
		total += n
		if err != nil {
			if err == io.EOF && total == len(buf) {
				return total, nil
			}
			return total, err
		}
	}
	return total, nil
}

func (lf *localFile) Reader() (*FrameReader, error) {
	if lf.closed.Load() {
		return nil, errors.New("spill: reader on closed file")
	}
	if !lf.finished {
		if err := lf.FinishWrite(); err != nil {
			return nil, err
		}
	}
	sr := io.NewSectionReader(lf.f, 0, lf.offset)
	return NewFrameReader(sr, lf.cipher)
}

func (lf *localFile) BytesWritten() int64    { return lf.offset }
func (lf *localFile) RawBytesWritten() int64 { return lf.rawBytes }

func (lf *localFile) Close() error {
	var retErr error
	lf.closeOnce.Do(func() {
		lf.closed.Store(true)
		lf.releaseScratch()
		if lf.f != nil {
			retErr = lf.f.Close()
			lf.f = nil
		}
		if lf.linkedPath != "" {
			if rerr := os.Remove(lf.linkedPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				retErr = errors.Join(retErr, rerr)
			}
			lf.linkedPath = ""
		}
		if lf.store != nil && lf.store.quota != nil && lf.reserved > 0 {
			lf.store.quota.Release(lf.reserved)
			lf.reserved = 0
		}
	})
	return retErr
}
