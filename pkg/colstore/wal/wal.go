// Package wal implements a group-committed Write-Ahead Log for LynxDB ingest
// supporting local NVMe segments (local_wal) and cross-index shared S3 segments
// (s3_durable).
//
// All WAL contracts (Durability, Record, WAL, Observer, and sentinel errors)
// live in pkg/colstore/wal so downstream open-core or enterprise modules
// (such as KMS-encrypted WAL or Raft-replicated WAL) can wrap or replace the
// implementation without forking core storage packages.
package wal

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Durability selects the acknowledgement durability guarantee for an ingest write.
type Durability uint8

const (
	// DurabilityMemory acknowledges once events are shredded into in-memory
	// append shards, before flushing to disk or S3.
	DurabilityMemory Durability = 0
	// DurabilityLocalWAL acknowledges once events are durably group-committed
	// into an LZ4/CRC32C LXWL frame flushed via fdatasync on local NVMe.
	DurabilityLocalWAL Durability = 1
	// DurabilityS3Durable acknowledges once events are durably group-committed
	// into an immutable shared S3 WAL segment via PutIfNoneMatch.
	DurabilityS3Durable Durability = 2
)

// String returns the canonical config and wire name of d.
func (d Durability) String() string {
	switch d {
	case DurabilityMemory:
		return "memory"
	case DurabilityLocalWAL:
		return "local_wal"
	case DurabilityS3Durable:
		return "s3_durable"
	default:
		return fmt.Sprintf("durability(%d)", uint8(d))
	}
}

// ParseDurability parses a durability mode name ("memory", "local_wal", or
// "s3_durable"). An empty string defaults to DurabilityMemory.
func ParseDurability(s string) (Durability, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "memory":
		return DurabilityMemory, nil
	case "local_wal":
		return DurabilityLocalWAL, nil
	case "s3_durable":
		return DurabilityS3Durable, nil
	default:
		return DurabilityMemory, fmt.Errorf("wal: invalid durability %q (want memory, local_wal, or s3_durable)", s)
	}
}

type durabilityCtxKey struct{}

// WithDurability attaches an explicit per-request durability mode to ctx.
func WithDurability(ctx context.Context, d Durability) context.Context {
	return context.WithValue(ctx, durabilityCtxKey{}, d)
}

// DurabilityFromContext extracts a per-request durability mode attached with
// WithDurability.
func DurabilityFromContext(ctx context.Context) (Durability, bool) {
	if ctx == nil {
		return DurabilityMemory, false
	}
	d, ok := ctx.Value(durabilityCtxKey{}).(Durability)
	return d, ok
}

// Record is one validated ingest batch appended to the shared WAL.
type Record struct {
	Index string
	AtNS  int64
	Text  bool
	Since int64
	Lines []byte
}

// DurableEntry pairs an index name with the WAL sequence number just committed
// for it, delivered synchronously to OnDurable before callers are awakened.
type DurableEntry struct {
	Index string
	Seq   uint64
}

// WAL is the open-core write-ahead log contract implemented by LocalWAL and S3WAL.
type WAL interface {
	Append(ctx context.Context, rec Record) (uint64, error)
	TruncateBefore(ctx context.Context, watermarkSeq uint64) error
	Replay(ctx context.Context, minWatermark uint64, fn func(seq uint64, rec Record) error) error
	Close() error
}

// BatchAppender is an optional extension implemented by WAL backends that can
// enqueue multiple records from a single request into one group-commit batch.
type BatchAppender interface {
	AppendBatch(ctx context.Context, recs []Record) (seqs []uint64, err error)
}

// AsyncAppender is an optional extension that stages a record for group-commit
// and returns a wait function so callers can overlap pure-CPU work (such as
// NDJSON shredding) with background fdatasync or S3 PUT without exposing rows
// before durability is confirmed.
type AsyncAppender interface {
	Stage(ctx context.Context, rec Record) (seq uint64, wait func() error, err error)
}

// DurableSeqProvider is an optional extension reporting the highest WAL
// sequence number durably committed so far.
type DurableSeqProvider interface {
	DurableSeq() uint64
}

// Observer receives group-commit, error, and truncation telemetry for
// Prometheus metrics without coupling pkg/colstore/wal to Prometheus.
type Observer interface {
	ObserveWALCommit(mode string, elapsed time.Duration, records int, rawBytes, compressedBytes int64, s3Puts int)
	ObserveWALError(mode string)
	ObserveWALTruncate(mode string, segments int)
}

var (
	// ErrCorrupt reports a damaged LXWL frame header, payload, CRC32C checksum,
	// or unsupported version/codec.
	ErrCorrupt = errors.New("wal: corrupt frame or checksum mismatch")

	// ErrClosed reports an operation attempted on a closed WAL.
	ErrClosed = errors.New("wal: closed")

	// ErrFenced reports that a higher writer epoch fenced this S3 WAL writer.
	ErrFenced = errors.New("wal: writer fenced by higher epoch")

	// ErrUnavailable reports a failed WAL write (disk full, I/O error, or S3 outage).
	ErrUnavailable = errors.New("wal: write unavailable")
)

const (
	// DefaultLocalBatchBytes flushes local_wal immediately once buffered
	// uncompressed bytes reach 1 MiB.
	DefaultLocalBatchBytes = 1 << 20
	// DefaultLocalCommitInterval bounds group-commit wait on local NVMe.
	DefaultLocalCommitInterval = 5 * time.Millisecond
	// DefaultLocalSegmentBytes rotates local_wal segment files at 64 MiB.
	DefaultLocalSegmentBytes int64 = 64 << 20

	// DefaultS3BatchBytes flushes Standard S3 WAL once uncompressed bytes reach 4 MiB.
	DefaultS3BatchBytes = 4 << 20
	// DefaultS3CommitInterval bounds Standard S3 group-commit wait (~4 PUTs/s).
	DefaultS3CommitInterval = 250 * time.Millisecond

	// DefaultS3EOZBatchBytes flushes S3 Express One Zone WAL at 2 MiB.
	DefaultS3EOZBatchBytes = 2 << 20
	// DefaultS3EOZCommitInterval bounds S3 Express One Zone group-commit wait (~20 PUTs/s).
	DefaultS3EOZCommitInterval = 50 * time.Millisecond
)

// IsS3ExpressOneZone reports whether bucket or endpoint targets an AWS S3
// Express One Zone directory bucket.
func IsS3ExpressOneZone(bucket, endpoint string) bool {
	b := strings.ToLower(strings.TrimSpace(bucket))
	ep := strings.ToLower(strings.TrimSpace(endpoint))
	return strings.HasSuffix(b, "--x-s3") || strings.Contains(ep, "s3express-")
}

type batchSignal struct {
	done chan struct{}
	err  error
}

func newBatchSignal() *batchSignal {
	return &batchSignal{done: make(chan struct{})}
}
