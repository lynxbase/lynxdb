package spill

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

type xorCipher struct{ key byte }

func (c xorCipher) Seal(dst, plaintext []byte, frameSeq uint64) ([]byte, error) {
	mask := c.key ^ byte(frameSeq)
	for _, b := range plaintext {
		dst = append(dst, b^mask)
	}
	return dst, nil
}

func (c xorCipher) Open(dst, ciphertext []byte, frameSeq uint64) ([]byte, error) {
	mask := c.key ^ byte(frameSeq)
	for _, b := range ciphertext {
		dst = append(dst, b^mask)
	}
	return dst, nil
}

func TestLocalStoreRoundTripLZ4AndCompressionRatio(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.MaxBytes = 64 << 20
	store := NewLocalStore(cfg)
	defer store.Close()

	f, err := store.Create("q-123", OpAgg)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer f.Close()

	if err := f.InitHeader(KindAggPartition); err != nil {
		t.Fatalf("InitHeader: %v", err)
	}

	// Highly compressible log/trace payload.
	var logPayload []byte
	for i := range 2000 {
		logPayload = fmt.Appendf(logPayload, "trace_id=%032x service=checkout host=node-%02d duration=%d status=200\n", i%50, i%8, 100+i%40)
	}
	off1, n1, err := f.WriteFrame(7, 2000, logPayload)
	if err != nil {
		t.Fatalf("WriteFrame 1: %v", err)
	}
	if n1 >= len(logPayload)/2 {
		t.Fatalf("expected >= 2x compression on log payload: raw=%d storedFrame=%d", len(logPayload), n1)
	}

	// Incompressible random payload should skip LZ4.
	randPayload := make([]byte, 16<<10)
	if _, err := rand.Read(randPayload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	off2, _, err := f.WriteFrame(9, 1, randPayload)
	if err != nil {
		t.Fatalf("WriteFrame 2: %v", err)
	}

	if err := f.FinishWrite(); err != nil {
		t.Fatalf("FinishWrite: %v", err)
	}

	// Sequential FrameReader check.
	r, err := f.Reader()
	if err != nil {
		t.Fatalf("Reader: %v", err)
	}
	if r.Header().Kind != KindAggPartition || r.Header().Codec != CodecLZ4 {
		t.Fatalf("unexpected header: %+v", r.Header())
	}
	fh1, got1, err := r.Next(nil)
	if err != nil {
		t.Fatalf("Next 1: %v", err)
	}
	if fh1.PartitionID != 7 || fh1.RowCount != 2000 || fh1.Flags&FrameFlagLZ4 == 0 {
		t.Fatalf("unexpected fh1: %+v", fh1)
	}
	if !bytes.Equal(got1, logPayload) {
		t.Fatal("payload 1 mismatch")
	}

	fh2, got2, err := r.Next(got1[:0])
	if err != nil {
		t.Fatalf("Next 2: %v", err)
	}
	if fh2.PartitionID != 9 || fh2.RowCount != 1 || fh2.Flags&FrameFlagLZ4 != 0 {
		t.Fatalf("expected uncompressed frame for random data, got %+v", fh2)
	}
	if !bytes.Equal(got2, randPayload) {
		t.Fatal("payload 2 mismatch")
	}
	if _, _, err := r.Next(nil); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got %v", err)
	}

	// Concurrent ReadFrameAtScratch check.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var dst, stored, scratch []byte
			var h FrameHeader
			var err error
			for range 10 {
				h, dst, stored, scratch, err = ReadFrameAtScratch(f, off1, dst, stored, scratch)
				if err != nil || h.PartitionID != 7 || !bytes.Equal(dst, logPayload) {
					t.Errorf("ReadFrameAtScratch off1 failed: err=%v h=%+v", err, h)
					return
				}
				h, dst, stored, scratch, err = ReadFrameAtScratch(f, off2, dst, stored, scratch)
				if err != nil || h.PartitionID != 9 || !bytes.Equal(dst, randPayload) {
					t.Errorf("ReadFrameAtScratch off2 failed: err=%v h=%+v", err, h)
					return
				}
			}
		}()
	}
	wg.Wait()

	usedBefore, _ := store.Usage()
	if usedBefore != f.BytesWritten() {
		t.Fatalf("Usage=%d, want BytesWritten=%d", usedBefore, f.BytesWritten())
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	usedAfter, _ := store.Usage()
	if usedAfter != 0 {
		t.Fatalf("Usage after Close=%d, want 0", usedAfter)
	}
}

func TestLocalStoreCipherRoundTrip(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	cfg.Cipher = xorCipher{key: 0x5A}
	store := NewLocalStore(cfg)
	defer store.Close()

	f, err := store.Create("q-enc", OpSort)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer f.Close()

	payload := bytes.Repeat([]byte("sensitive-log-line-1234567890\n"), 500)
	off, _, err := f.WriteFrame(0, 500, payload)
	if err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := f.FinishWrite(); err != nil {
		t.Fatalf("FinishWrite: %v", err)
	}

	r, err := f.Reader()
	if err != nil {
		t.Fatalf("Reader: %v", err)
	}
	if r.Header().Flags&HeaderFlagEncrypted == 0 {
		t.Fatal("expected HeaderFlagEncrypted")
	}
	fh, got, err := r.Next(nil)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if fh.Flags&FrameFlagEncrypted == 0 || !bytes.Equal(got, payload) {
		t.Fatalf("decrypted payload mismatch (flags=%d)", fh.Flags)
	}

	_, gotAt, err := f.ReadFrameAt(off, nil)
	if err != nil || !bytes.Equal(gotAt, payload) {
		t.Fatalf("ReadFrameAt encrypted failed: err=%v", err)
	}
}

func TestLocalStoreCRC32CDetectsBitFlip(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	store := NewLocalStore(cfg)
	store.keepLinked = true
	defer store.Close()

	f, err := store.Create("q-corrupt", OpJoin)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer f.Close()

	payload := bytes.Repeat([]byte("corrupt-me-check-crc32c "), 400)
	off, _, err := f.WriteFrame(3, 400, payload)
	if err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := f.FinishWrite(); err != nil {
		t.Fatalf("FinishWrite: %v", err)
	}

	// Flip a single bit in the stored payload on disk.
	lf := f.(*localFile)
	var one [1]byte
	flipPos := off + FrameHeaderSize + 10
	if _, err := lf.f.ReadAt(one[:], flipPos); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	one[0] ^= 0x01
	if _, err := lf.f.WriteAt(one[:], flipPos); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	if _, _, err := f.ReadFrameAt(off, nil); !errors.Is(err, ErrCorruptSpill) {
		t.Fatalf("ReadFrameAt expected ErrCorruptSpill, got %v", err)
	}
	r, err := f.Reader()
	if err != nil {
		t.Fatalf("Reader: %v", err)
	}
	if _, _, err := r.Next(nil); !errors.Is(err, ErrCorruptSpill) {
		t.Fatalf("FrameReader.Next expected ErrCorruptSpill, got %v", err)
	}
}

func TestLocalStoreQuotaAndBudgetAccount(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	cfg.MaxBytes = 4096
	cfg.Compress = false
	store := NewLocalStore(cfg)
	defer store.Close()

	budget := mem.NewBudget(64<<20, nil)
	acct := mem.NewAccount(budget, "spill")
	defer acct.ReleaseAll()

	f, err := store.Create("q-full", OpSort)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := f.AttachAccount(&acct); err != nil {
		t.Fatalf("AttachAccount: %v", err)
	}
	if _, _, err := f.WriteFrame(0, 1, make([]byte, 8192)); !errors.Is(err, ErrSpillDiskFull) {
		t.Fatalf("expected ErrSpillDiskFull, got %v", err)
	} else if !strings.Contains(err.Error(), "storage.max_spill_bytes") || !strings.Contains(err.Error(), "op=sort") {
		t.Fatalf("expected error to name storage.max_spill_bytes and op=sort, got %q", err.Error())
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if used, _ := store.Usage(); used != 0 {
		t.Fatalf("leaked usage %d after Close", used)
	}
	if acct.Held() != 0 {
		t.Fatalf("leaked account bytes %d after Close", acct.Held())
	}
}

func TestLocalStoreSweepStale(t *testing.T) {
	dir := t.TempDir()
	// Simulate orphaned directory from a dead PID and a stray .lxsp file.
	orphanDir := filepath.Join(dir, "run-999999-deadbeef")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	data := make([]byte, 4096)
	binary.LittleEndian.PutUint64(data, 42)
	if err := os.WriteFile(filepath.Join(orphanDir, "agg-q1-1.lxsp"), data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "stray.lxsp"), data[:1024], 0o600); err != nil {
		t.Fatalf("WriteFile stray: %v", err)
	}

	store := NewLocalStore(DefaultConfig(dir))
	defer store.Close()

	removed, reclaimed, err := store.SweepStale()
	if err != nil {
		t.Fatalf("SweepStale: %v", err)
	}
	if removed != 2 || reclaimed != 5120 {
		t.Fatalf("SweepStale = (%d, %d), want (2, 5120)", removed, reclaimed)
	}
	if _, err := os.Stat(orphanDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphanDir still exists: %v", err)
	}
}
