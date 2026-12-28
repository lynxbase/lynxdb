// Package load implements server-side bulk loading of Parquet, NDJSON, JSON,
// CSV, Elasticsearch bulk, and raw text files (plain, gzip, or zstd) from local
// paths, S3 buckets/globs, and HTTPS URLs with policy allowlists, connect-time
// SSRF protection, coalesced double-buffered Parquet prefetch, and atomic
// LXMF v1 load-ledger checkpointing for zero-duplicate resume.
//
// All extension seams (PolicyGuard, S3ClientFactory, Target) live in Apache-2.0
// pkg/load so downstream modules can plug in per-tenant RBAC, IAM role
// assumption, KMS decryption, or distributed dispatch without modifying core
// packages.
package load

import (
	"context"
	"errors"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

var (
	// ErrForbidden reports a source URI rejected by PolicyGuard or SSRF guard.
	ErrForbidden = errors.New("load: source forbidden by policy")
	// ErrInvalidSpec reports malformed request fields in SourceSpec.
	ErrInvalidSpec = errors.New("load: invalid source specification")
	// ErrNoMatch reports a glob or prefix source that matched zero files.
	ErrNoMatch = errors.New("load: source matched no files")
	// ErrJobNotFound reports an unknown load job ID.
	ErrJobNotFound = errors.New("load: job not found")
	// ErrTooManyJobs reports that MaxConcurrentJobs are already running.
	ErrTooManyJobs = errors.New("load: maximum concurrent jobs reached")
	// ErrRangeUnsupported reports an HTTP origin that refused or ignored Range requests.
	ErrRangeUnsupported = errors.New("load: remote origin does not support byte-range requests (206 Partial Content)")
	// ErrObjectModified reports a remote object whose ETag changed mid-load (412).
	ErrObjectModified = errors.New("load: remote object was modified during load (412 Precondition Failed)")
	// ErrLedgerConflict reports an existing uncommitted giant-file slice with a mismatched ETag/size.
	ErrLedgerConflict = errors.New("load: source changed after partial checkpoint commit; pass force=true to reload")
)

// SourceScheme identifies the transport for a resolved load source.
type SourceScheme string

const (
	SchemeLocal SourceScheme = "local"
	SchemeS3    SourceScheme = "s3"
	SchemeHTTP  SourceScheme = "http"
	SchemeHTTPS SourceScheme = "https"
)

// SourceSpec describes a server-side load request submitted via REST or CLI.
type SourceSpec struct {
	Sources        []string `json:"sources"`
	Index          string   `json:"index"`
	Format         string   `json:"format,omitempty"`
	Compression    string   `json:"compression,omitempty"`
	BinaryAsString bool     `json:"binary_as_string,omitempty"`
	Delimiter      string   `json:"delimiter,omitempty"`
	Cores          int      `json:"cores,omitempty"`
	Resume         *bool    `json:"resume,omitempty"`
	Force          bool     `json:"force,omitempty"`
	CheckpointRGs  int      `json:"checkpoint_row_groups,omitempty"`
	S3Endpoint     string   `json:"s3_endpoint,omitempty"`
	S3Region       string   `json:"s3_region,omitempty"`
	Anonymous      bool     `json:"anonymous,omitempty"`
}

// ResumeEnabled returns the effective resume setting (defaults to true).
func (s SourceSpec) ResumeEnabled() bool {
	if s.Resume == nil {
		return true
	}
	return *s.Resume
}

// ResolvedURI is the canonicalized, policy-authorized representation of a
// single raw source URI.
type ResolvedURI struct {
	Raw       string
	Canonical string
	Scheme    SourceScheme
	Bucket    string
	Key       string
	LocalPath string
	HasGlob   bool
}

// PolicyGuard authorizes resolved external sources before any disk or network I/O.
type PolicyGuard interface {
	AuthorizeSource(ctx context.Context, principal auth.KeyInfo, rawURI string) (ResolvedURI, error)
}

// Target is the storage engine sink that commits loaded parts and queries the
// persisted LXMF v1 load ledger. Implemented by *database.DB.
type Target interface {
	LoadWithLedger(ctx context.Context, index string, cores int, entry *manifest.LoadLedgerEntry, fill func(*colstore.Loader) (colstore.IngestTotals, error)) error
	LoadedEntries(index string) []manifest.LoadLedgerEntry
}

// S3ClientFactory constructs an objstore.Store for reading an S3 bucket.
// Exposed on Manager so tests can inject mock/fault stores and enterprise
// editions can plug in custom IAM/KMS clients.
type S3ClientFactory func(ctx context.Context, bucket, endpoint, region string, anonymous bool) (objstore.Store, error)

// JobStatus represents the lifecycle state of an async server-side load job.
type JobStatus string

const (
	StatusRunning   JobStatus = "running"
	StatusCanceling JobStatus = "canceling"
	StatusDone      JobStatus = "done"
	StatusError     JobStatus = "error"
	StatusCanceled  JobStatus = "canceled"
)

// FileStatus represents the progress state of one concrete source file.
type FileStatus string

const (
	FilePending  FileStatus = "pending"
	FileRunning  FileStatus = "running"
	FileDone     FileStatus = "done"
	FileSkipped  FileStatus = "skipped"
	FileFailed   FileStatus = "failed"
	FileCanceled FileStatus = "canceled"
)

// FileProgress reports live per-file progress and error diagnostics.
type FileProgress struct {
	URI            string     `json:"uri"`
	Status         FileStatus `json:"status"`
	Size           int64      `json:"size"`
	ETag           string     `json:"etag,omitempty"`
	BytesRead      int64      `json:"bytes_read"`
	RowGroupsDone  int        `json:"row_groups_done,omitempty"`
	RowGroupsTotal int        `json:"row_groups_total,omitempty"`
	RowsLoaded     int64      `json:"rows_loaded"`
	RowsFailed     int64      `json:"rows_failed,omitempty"`
	RowsExpired    int64      `json:"rows_expired,omitempty"`
	Retries        int64      `json:"retries,omitempty"`
	Error          string     `json:"error,omitempty"`
}

// JobSnapshot is the JSON-serializable point-in-time status of a LoadJob.
type JobSnapshot struct {
	ID            string         `json:"id"`
	Index         string         `json:"index"`
	Status        JobStatus      `json:"status"`
	KeyID         string         `json:"-"`
	CreatedAt     time.Time      `json:"created_at"`
	StartedAt     time.Time      `json:"started_at"`
	CompletedAt   *time.Time     `json:"completed_at,omitempty"`
	FilesTotal    int            `json:"files_total"`
	FilesDone     int            `json:"files_done"`
	FilesSkipped  int            `json:"files_skipped"`
	FilesFailed   int            `json:"files_failed"`
	FilesLeft     int            `json:"files_left"`
	BytesRead     int64          `json:"bytes_read"`
	BytesTotal    int64          `json:"bytes_total"`
	RowsLoaded    int64          `json:"rows_loaded"`
	RowsFailed    int64          `json:"rows_failed,omitempty"`
	RowsExpired   int64          `json:"rows_expired"`
	S3Gets        int64          `json:"s3_gets"`
	S3Retries     int64          `json:"s3_retries"`
	HTTPGets      int64          `json:"http_gets,omitempty"`
	HTTPRetries   int64          `json:"http_retries,omitempty"`
	ThroughputMBS float64        `json:"throughput_mb_s"`
	ETASeconds    float64        `json:"eta_seconds,omitempty"`
	Error         string         `json:"error,omitempty"`
	Files         []FileProgress `json:"files,omitempty"`
}

// SourceObject is a concrete expanded file ready to be diffed against the
// load ledger and ingested.
type SourceObject struct {
	URI       string
	Scheme    SourceScheme
	Bucket    string
	Key       string
	LocalPath string
	Size      int64 // -1 if unknown prior to opening
	ETag      string
}
