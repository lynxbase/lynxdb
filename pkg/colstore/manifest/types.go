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
	"encoding/binary"
	"errors"
	"strings"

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

// MaxPartKeyBoundBytes caps the length of encoded sort-key bounds carried in
// PartEntry so pathological multi-kilobyte keys never bloat manifest payloads.
const MaxPartKeyBoundBytes = 1024

// PartKeyBounds holds the optional encoded sort-key bounds of a part's first
// and last rows (nil for time-ordered indexes).
type PartKeyBounds struct {
	FirstKey string
	LastKey  string
}

// BlobSidecarRef identifies an immutable .lxblob sidecar object referenced by
// a part's SEC_BLOB_TIER footer section for ref-counted LXMF v1 GC.
type BlobSidecarRef struct {
	Name         string
	Size         uint64
	SHA256Prefix [16]byte
}

// ImpactRef identifies the optional immutable BM25 directory for one part.
// The key shares the unique part ID, so no reference counting is needed.
type ImpactRef struct {
	ETag       string
	Size, Tail uint64
}

// ImpactKey derives the LXIX sibling key of an S3 part.
func ImpactKey(partKey string) string { return strings.TrimSuffix(partKey, ".part") + ".lxidx" }

// PartEntry stores self-describing metadata for one live immutable part so
// cold nodes populate colstore.Table with 0 .part GETs.
// Group pointer-bearing fields at the start to minimize the GC scan prefix.
type PartEntry struct {
	// TimeFolds is the binary column summary for unopened S3 parts.
	TimeFolds       string
	Key             string
	ETag            string
	KeyBounds       *PartKeyBounds
	BlobSidecar     *BlobSidecarRef
	Impacts         *ImpactRef
	PartID          uint64
	SHA256          [32]byte
	Size            uint64
	Run             uint64
	Tier            int
	Partition       int64
	Rows            uint64
	RawBytes        uint64
	MinTime         int64
	MaxTime         int64
	Tail            TailHint
	Location        Location
	DeferredIndexes bool
}

// KeyRange returns the optional encoded (FirstKey, LastKey) bounds of e, or
// empty strings for time-ordered or legacy parts without stored key bounds.
func (e *PartEntry) KeyRange() (firstKey, lastKey string) {
	if e.KeyBounds == nil {
		return "", ""
	}
	return e.KeyBounds.FirstKey, e.KeyBounds.LastKey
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
	// ExtTagS3SyncSeq records the highest S3 LXMF v1 manifest sequence mirrored
	// into a local hybrid manifest for crash-safe dual-manifest reconciliation.
	ExtTagS3SyncSeq uint64 = 4
	// ExtTagPartKeyBounds carries optional per-Add-entry encoded (FirstKey, LastKey)
	// sort-key bounds for 0-GET cold range-overlap compaction pruning.
	// Even tag (bit0 == 0) keeps LXMF v1 forward-compatible with older readers.
	ExtTagPartKeyBounds uint64 = 6
	// ExtTagWALCommittedSeqs carries the small sorted set of WAL sequence numbers
	// already committed in this index strictly above WALWatermarkSeq when an
	// out-of-order flush commits ahead of an older in-flight WAL record.
	// Even tag (bit0 == 0) keeps LXMF v1 forward-compatible with older readers.
	ExtTagWALCommittedSeqs uint64 = 8
	// ExtTagPartBlobSidecars carries optional per-Add-entry .lxblob sidecar
	// descriptors (Name, Size, SHA256Prefix) for ref-counted manifest GC.
	// Even tag (bit0 == 0) keeps LXMF v1 forward-compatible with older readers.
	ExtTagPartBlobSidecars uint64 = 10
	// ExtTagPartTimeFolds stores one length-prefixed summary per added part.
	ExtTagPartTimeFolds uint64 = 12
	// ExtTagPartImpacts carries the optional .lxidx size, tail length and ETag.
	ExtTagPartImpacts uint64 = 14
	// ExtTagPartDeferredIndexes records the sparse indices of added parts written
	// with CompatDeferredIndexes so unopened remote handles preserve rewrite debt.
	// Even tag (bit0 == 0) keeps LXMF v1 forward-compatible with older readers.
	ExtTagPartDeferredIndexes uint64 = 16
)

// EncodeWALCommittedSeqs encodes seqs as delta-uvarints in an optional LXMF v1
// extension so crash replay skips already-committed out-of-order WAL records.
func EncodeWALCommittedSeqs(seqs []uint64) Extension {
	if len(seqs) == 0 {
		return Extension{}
	}
	sorted := make([]uint64, len(seqs))
	copy(sorted, seqs)
	for i := 1; i < len(sorted); i++ {
		v := sorted[i]
		j := i - 1
		for j >= 0 && sorted[j] > v {
			sorted[j+1] = sorted[j]
			j--
		}
		sorted[j+1] = v
	}
	buf := make([]byte, 0, len(sorted)*2+4)
	var prev uint64
	for i, s := range sorted {
		if i > 0 && s == prev {
			continue
		}
		if i == 0 {
			buf = binary.AppendUvarint(buf, s)
		} else {
			buf = binary.AppendUvarint(buf, s-prev)
		}
		prev = s
	}
	return Extension{Tag: ExtTagWALCommittedSeqs, Value: buf}
}

// DecodeWALCommittedSeqs extracts all committed WAL sequence numbers strictly
// greater than watermark from ExtTagWALCommittedSeqs extensions.
func DecodeWALCommittedSeqs(exts []Extension, watermark uint64) map[uint64]struct{} {
	var out map[uint64]struct{}
	for _, ext := range exts {
		if ext.Tag != ExtTagWALCommittedSeqs || len(ext.Value) == 0 {
			continue
		}
		b := ext.Value
		var cur uint64
		first := true
		for len(b) > 0 {
			v, n := binary.Uvarint(b)
			if n <= 0 {
				break
			}
			b = b[n:]
			if first {
				cur = v
				first = false
			} else {
				cur += v
			}
			if cur > watermark {
				if out == nil {
					out = make(map[uint64]struct{}, 4)
				}
				out[cur] = struct{}{}
			}
		}
	}
	return out
}

// EncodeS3SyncSeq builds the optional TLV extension recording s3Seq in a local
// hybrid manifest record.
func EncodeS3SyncSeq(s3Seq uint64) Extension {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], s3Seq)
	return Extension{Tag: ExtTagS3SyncSeq, Value: buf[:]}
}

// LatestS3SyncSeq scans extensions and returns the highest recorded s3_seq.
func LatestS3SyncSeq(exts []Extension) (uint64, bool) {
	var best uint64
	var found bool
	for _, ext := range exts {
		if ext.Tag == ExtTagS3SyncSeq && len(ext.Value) == 8 {
			seq := binary.BigEndian.Uint64(ext.Value)
			if !found || seq > best {
				best = seq
				found = true
			}
		}
	}
	return best, found
}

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
