package spill

import (
	"context"
	"errors"
	"io"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

// Operator labels used for spill file attribution and Prometheus metrics
// (lynxdb_spill_bytes_total{op=...}).
const (
	OpAgg      = "agg"
	OpDistinct = "distinct"
	OpSort     = "sort"
	OpJoin     = "join"
)

// ErrCorruptSpill reports a magic, version, framing, or CRC32C mismatch when
// reading back a .lxsp spill chunk.
var ErrCorruptSpill = errors.New("spill: corrupt .lxsp frame or CRC32C mismatch")

// Store manages temporary spill files on local NVMe scratch storage.
// It is an exported open-core interface so downstream implementations can wrap
// or replace local scratch storage without touching internal operators.
type Store interface {
	Create(queryID, op string) (File, error)
	Usage() (usedBytes, limitBytes int64)
	SweepStale() (removedFiles int, reclaimedBytes int64, err error)
}

// File is a single append-then-read .lxsp spill file owned by one query
// operator. WriteFrame appends compressed, checksummed frames sequentially;
// FinishWrite flushes buffered bytes to the OS so concurrent ReadFrameAt calls
// or sequential FrameReader scans can read frames back. Close releases all disk
// quota reservations, deletes the underlying file if still linked, and closes
// the descriptor.
type File interface {
	// InitHeader writes the 16-byte .lxsp file header for kind. Must be called
	// once before the first WriteFrame; WriteFrame calls it automatically with
	// KindAggPartition if not already initialized.
	InitHeader(kind FileKind) error
	// AttachAccount binds an optional memory account to charge the writer's
	// reusable raw/compression/bufio buffers.
	AttachAccount(acct *mem.Account) error
	// WriteFrame appends one .lxsp chunk frame and returns its byte offset in
	// the file and its total on-disk frame length (header + stored payload).
	WriteFrame(partitionID, rowCount uint32, payload []byte) (offset int64, frameBytes int, err error)
	// FinishWrite flushes buffered writes to the OS, writes an EOF sentinel
	// frame, and releases writer scratch buffers while keeping the file open
	// for reading.
	FinishWrite() error
	// ReadFrameAt reads and verifies the single frame starting at byte offset
	// using pread (safe for concurrent callers after FinishWrite). It appends
	// the decoded uncompressed payload to dst[:0] and returns the frame header
	// and payload slice.
	ReadFrameAt(offset int64, dst []byte) (FrameHeader, []byte, error)
	// Reader returns a sequential frame reader starting at the first frame
	// after the 16-byte file header.
	Reader() (*FrameReader, error)
	// BytesWritten returns total on-disk bytes written to this file (including
	// file and frame headers).
	BytesWritten() int64
	// RawBytesWritten returns total uncompressed payload bytes written.
	RawBytesWritten() int64
	// Close flushes nothing, closes the file descriptor, unlinks any path, and
	// releases reserved bytes back to the Store's DiskQuota. Safe to call
	// multiple times.
	Close() error
}

// ChunkRef locates a single .lxsp frame inside a set of operator spill files.
// Compact 20-byte (24-byte padded) descriptor: <200 KiB metadata per 1 GiB
// spilled at 128 KiB chunks.
type ChunkRef struct {
	Offset   int64
	FileID   uint32
	RowCount uint32
}

// Config configures a LocalStore on local NVMe scratch storage.
type Config struct {
	Dir          string     // default: <data_dir>/spill; recommended ephemeral NVMe mount
	MaxBytes     int64      // storage.max_spill_bytes (default: min(64 GiB, 50% free space))
	MinFreeSpace int64      // inherited from storage.min_free_space
	ChunkBytes   int        // target uncompressed chunk size (default: 128 KiB)
	Compress     bool       // default: true via DefaultConfig (LZ4 block via pierrec/lz4/v4)
	Cipher       Cipher     // optional chunk payload encryption hook
	Quota        *DiskQuota // optional pre-constructed DiskQuota shared with database metrics
}

// DefaultConfig returns a Config with recommended production defaults.
func DefaultConfig(dir string) Config {
	return Config{
		Dir:        dir,
		ChunkBytes: DefaultChunkBytes,
		Compress:   true,
	}
}

type storeContextKey struct{}
type queryIDContextKey struct{}

// WithStore attaches a spill.Store to ctx for out-of-core query operators.
func WithStore(ctx context.Context, s Store) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, storeContextKey{}, s)
}

// StoreFrom retrieves the spill.Store attached to ctx, or nil if spilling is
// not configured.
func StoreFrom(ctx context.Context) Store {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(storeContextKey{}).(Store)
	return s
}

// WithQueryID attaches a query identifier to ctx for spill file attribution.
func WithQueryID(ctx context.Context, queryID string) context.Context {
	if queryID == "" {
		return ctx
	}
	return context.WithValue(ctx, queryIDContextKey{}, queryID)
}

// QueryIDFrom retrieves the query identifier attached to ctx, or "q" if unset.
func QueryIDFrom(ctx context.Context) string {
	if ctx == nil {
		return "q"
	}
	if id, ok := ctx.Value(queryIDContextKey{}).(string); ok && id != "" {
		return id
	}
	return "q"
}

// isEOF reports whether err indicates end of stream.
func isEOF(err error) bool {
	return errors.Is(err, io.EOF)
}
