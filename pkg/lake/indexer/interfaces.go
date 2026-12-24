// Package indexer implements single-pass streaming Parquet-to-.lxidx sidecar
// indexing, deterministic 4-hex-sharded shadow-prefix publishing with
// conditional PUT idempotency, Zstd-compressed Sidecar Manifests (LXSM v1),
// and open-core WorkQueue and SidecarRegistry extension seams.
package indexer

import (
	"context"
	"time"
)

// Task describes one immutable Parquet file to index into a .lxidx sidecar.
type Task struct {
	SourceURI   string
	SourceSize  int64
	SourceETag  string
	IcebergMeta *IcebergFileMeta // optional Iceberg FieldID map, snapshot_id, sequence_number
}

// IcebergFileMeta carries optional Apache Iceberg snapshot and schema metadata
// attached to a Parquet data file.
type IcebergFileMeta struct {
	SnapshotID     int64
	SequenceNumber int64
	SchemaID       int32
	FieldIDs       map[string]int32
}

// SidecarRef locates a published .lxidx (or Puffin-wrapped .lxidx) object.
type SidecarRef struct {
	SidecarURI   string
	SidecarSize  int64
	HotcacheLen  uint32
	SourceETag   string
	IsPuffin     bool
	PuffinOffset int64
	PuffinLength int64
}

// AckFunc acknowledges completion (err == nil) or failure (err != nil) of a
// Task returned by WorkQueue.Next.
type AckFunc func(ctx context.Context, err error)

// WorkQueue supplies indexing tasks until exhausted (returning io.EOF).
// OSS implementation: S3PrefixScanner / SliceWorkQueue.
// Enterprise implementation: SQS / EventBridge s3:ObjectCreated fleet consumer
// with visibility leases.
type WorkQueue interface {
	Next(ctx context.Context) (Task, AckFunc, error)
}

// SidecarRegistry resolves and publishes .lxidx locations.
// OSS implementation: ShadowPrefixRegistry with conditional PUT (If-None-Match: *)
// and Zstd Sidecar Manifest (LXSM v1).
// Enterprise implementation: Iceberg REST Catalog Puffin commit hook, KMS, and
// audit trail.
type SidecarRegistry interface {
	Lookup(ctx context.Context, files []Task) (map[string]SidecarRef, error)
	Publish(ctx context.Context, task Task, ref SidecarRef) error
}

// ManifestFlusher is an optional extension implemented by registries that batch
// manifest updates and flush them durably on demand.
type ManifestFlusher interface {
	Flush(ctx context.Context) error
}

// FileResult classifies the outcome of indexing one Parquet file for telemetry.
type FileResult string

const (
	ResultIndexed  FileResult = "indexed"
	ResultSkipped  FileResult = "skipped"
	ResultRaced412 FileResult = "raced_412"
	ResultFailed   FileResult = "failed"
)

// MetricsObserver receives per-file indexing outcomes for Prometheus metrics.
type MetricsObserver interface {
	ObserveFile(result FileResult, sourceBytes, sidecarBytes int64, duration time.Duration)
}

// FileError records a per-file indexing failure in Summary.Errors.
type FileError struct {
	SourceURI string `json:"source_uri"`
	Error     string `json:"error"`
}

// Summary reports aggregate counters and performance metrics for an IndexLake run.
type Summary struct {
	FilesScanned         int64       `json:"files_scanned"`
	FilesIndexed         int64       `json:"files_indexed"`
	FilesSkippedExisting int64       `json:"files_skipped_existing"`
	FilesRaced412        int64       `json:"files_raced_412"`
	FilesFailed          int64       `json:"files_failed"`
	SourceBytes          int64       `json:"source_bytes"`
	SidecarBytes         int64       `json:"sidecar_bytes"`
	OverheadRatio        float64     `json:"overhead_ratio"`
	ThroughputMBS        float64     `json:"throughput_mb_s"`
	PeakRSSBytes         int64       `json:"peak_rss_bytes"`
	S3Gets               int64       `json:"s3_gets"`
	S3Puts               int64       `json:"s3_puts"`
	DurationSeconds      float64     `json:"duration_seconds"`
	DryRun               bool        `json:"dry_run,omitempty"`
	Errors               []FileError `json:"errors,omitempty"`
}
