// Package manifest implements the CRC32C-checksummed binary LXMF v1 manifest
// store for both local POSIX directories and lock-free S3-compatible object
// stores with conditional-write CAS, monotonic epoch fencing, advisory leases,
// periodic Zstd checkpoints, and boundary-first deferred garbage collection.
//
// All storage contracts live in pkg/colstore/manifest so enterprise modules
// (multi-writer coordinator, KMS envelope encryption) can wrap Store without
// forking core storage packages.
package manifest

import (
	"context"
	"crypto/rand"
	"errors"

	"github.com/google/uuid"
)

var (
	// ErrFenced reports that a higher WriterEpoch has claimed write leadership.
	ErrFenced = errors.New("manifest: writer fenced by higher epoch")

	// ErrWriterConflict reports that another live writer holds an unexpired advisory lease.
	ErrWriterConflict = errors.New("manifest: active writer holds unexpired lease")

	// ErrCorrupt reports a damaged header, payload, checksum mismatch, or chain violation.
	ErrCorrupt = errors.New("manifest: corrupt record or checksum mismatch")

	// ErrUnsupportedExtension reports an unknown mandatory TLV extension tag (bit0 == 1).
	ErrUnsupportedExtension = errors.New("manifest: unsupported mandatory extension")

	// ErrClosed reports an operation attempted on a closed manifest store.
	ErrClosed = errors.New("manifest: store closed")

	// ErrReadOnly reports a Commit attempted on a read-only manifest store.
	ErrReadOnly = errors.New("manifest: store is read-only")
)

// Location identifies where an immutable part file resides.
type Location uint8

const (
	LocationLocal     Location = 0
	LocationLocalCold Location = 1
	LocationS3        Location = 2
)

// TailHint records exact LXPT v1 footer and block-directory offsets inside a
// part object so cold nodes open a remote part in 1 coalesced ranged GET.
type TailHint struct {
	FooterOff uint64
	FooterLen uint64
	DirsOff   uint64
	DirsLen   uint64
}

// PartEntry stores self-describing metadata for one live immutable part so
// cold nodes populate colstore.Table with 0 .part GETs.
type PartEntry struct {
	PartID    uint64
	Key       string
	ETag      string
	SHA256    [32]byte
	Location  Location
	Size      uint64
	Run       uint64
	Tier      int
	Partition int64
	Rows      uint64
	RawBytes  uint64
	MinTime   int64
	MaxTime   int64
	Tail      TailHint
}

// RetiredEntry tracks a part removed from the live table while waiting for
// gc_grace_period to elapse before physical S3 deletion.
type RetiredEntry struct {
	Key          string
	Location     Location
	Size         uint64
	RetiredAtMs  int64
	RetiredAtSeq uint64
}

// Known forward-compatible TLV extension tags carried in LXMF v1 payloads.
const (
	// ExtTagLoadLedgerEntry carries idempotent load source URI + ETag + rows.
	ExtTagLoadLedgerEntry uint64 = 1
	// ExtTagDeleteMeta carries query-delete tombstone bitmap/marker metadata.
	ExtTagDeleteMeta uint64 = 2
)

// Extension is a forward-compatible TLV record in an LXMF v1 payload.
// Unknown tags with bit0 == 0 are skipped by length; unknown tags with
// bit0 == 1 are mandatory and fail decoding with ErrUnsupportedExtension.
type Extension struct {
	Tag   uint64 // 1=LoadLedgerEntry, 2=DeleteMeta
	Value []byte
}

// CommitDelta describes one atomic manifest state transition.
type CommitDelta struct {
	Add             []PartEntry
	Remove          []RetiredEntry
	WALWatermarkSeq uint64
	GCWatermarkSeq  uint64
	PurgedGCKeys    []string
	NextRunID       uint64
	Extensions      []Extension
	IsFenceOnly     bool
}

// DeltaRecord is one decoded LXMF v1 record (either incremental delta or full checkpoint).
type DeltaRecord struct {
	Seq             uint64
	ParentSeq       uint64
	WriterEpoch     uint64
	WriterID        [16]byte
	CommitNonce     [16]byte
	CommittedAtMs   int64
	WALWatermarkSeq uint64
	GCWatermarkSeq  uint64
	NextRunID       uint64
	IsCheckpoint    bool
	IsFenceOnly     bool
	Add             []PartEntry
	Remove          []RetiredEntry
	PendingGC       []RetiredEntry
	PurgedGCKeys    []string
	Extensions      []Extension
}

// Snapshot is the materialized manifest state returned by Store.Open.
type Snapshot struct {
	Seq             uint64
	WriterEpoch     uint64
	WALWatermarkSeq uint64
	GCWatermarkSeq  uint64
	NextRunID       uint64
	Parts           []PartEntry
	PendingGC       []RetiredEntry
	Extensions      []Extension
}

// Store abstracts manifest persistence, atomic commit fencing, and reader
// polling across local POSIX directories and S3-compatible object stores.
type Store interface {
	Open(ctx context.Context) (Snapshot, error)
	Commit(ctx context.Context, delta CommitDelta) (seq uint64, err error)
	Poll(ctx context.Context, sinceSeq uint64) ([]DeltaRecord, uint64, error)
	Epoch() uint64
	Close() error
}

// NewUUIDv7 returns a 16-byte UUIDv7 for WriterID and CommitNonce fields.
func NewUUIDv7() [16]byte {
	id, err := uuid.NewV7()
	if err == nil {
		return [16]byte(id)
	}
	var fallback [16]byte
	_, _ = rand.Read(fallback[:])

	return fallback
}
