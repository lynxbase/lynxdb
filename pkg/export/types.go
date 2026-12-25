package export

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

const (
	// FormatParquet writes columnar Zstd/Snappy/uncompressed Apache Parquet shards.
	FormatParquet = "parquet"
	// FormatNDJSON writes newline-delimited JSON shards.
	FormatNDJSON = "ndjson"

	CompressionZstd         = "zstd"
	CompressionSnappy       = "snappy"
	CompressionUncompressed = "uncompressed"

	DefaultMaxFileSize         int64         = 256 << 20 // 256 MiB per shard
	DefaultRowGroupRows        int64         = 128 << 10 // 131,072 rows per Parquet row group
	DefaultPageBufferSize      int           = 256 << 10 // 256 KiB per column page buffer
	DefaultMaxOpenWriters      int           = 32        // bounded Hive partition LRU writer pool
	DefaultPartSize            int64         = 16 << 20  // 16 MiB S3 multipart chunk
	DefaultMaxInFlightPerShard int           = 4         // max concurrent UploadPart calls per shard
	DefaultMaxGlobalInFlight   int           = 32        // 32 * 16 MiB = 512 MiB ceiling
	DefaultAbortTimeout        time.Duration = 10 * time.Second
)

var (
	// ErrForbidden indicates the export destination is rejected by PolicyGuard.
	ErrForbidden = errors.New("export destination forbidden")
	// ErrInvalidSpec indicates a malformed export specification or option.
	ErrInvalidSpec = errors.New("invalid export specification")
	// ErrTooManyJobs indicates the concurrent export job limit has been reached.
	ErrTooManyJobs = errors.New("too many concurrent export jobs")
	// ErrNotFound indicates an export job ID does not exist.
	ErrNotFound = errors.New("export job not found")
	// ErrCanceled indicates the export job was canceled.
	ErrCanceled = errors.New("export job canceled")
)

// Sink is the open-core storage seam for streaming multi-part exports.
// Core provides LocalFileSink and S3MultipartSink; downstream enterprise builds
// implement Sink for KMS modular encryption, Iceberg commits, or tenant quotas.
type Sink interface {
	OpenPart(ctx context.Context, relPath string) (PartWriter, error)
	WriteManifest(ctx context.Context, relPath string, data []byte) error
}

// PartWriter is a streaming writer for a single output shard or file.
// Callers must invoke either Commit or Abort on every opened PartWriter.
type PartWriter interface {
	io.Writer
	Commit(ctx context.Context) (CommittedPart, error)
	Abort(ctx context.Context) error
}

// CommittedPart describes one committed output file or S3 object.
type CommittedPart struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
	Rows  int64  `json:"rows,omitempty"`
	ETag  string `json:"etag,omitempty"`
}

// SuccessManifest is the JSON payload written to _SUCCESS after all parts commit.
type SuccessManifest struct {
	Format      string          `json:"format"`
	Compression string          `json:"compression,omitempty"`
	Rows        int64           `json:"rows"`
	Bytes       int64           `json:"bytes"`
	Parts       []CommittedPart `json:"parts"`
	CompletedAt time.Time       `json:"completed_at"`
}

// Result summarizes a completed export.
type Result struct {
	Destination  string          `json:"destination"`
	Format       string          `json:"format"`
	Compression  string          `json:"compression"`
	Rows         int64           `json:"rows"`
	Bytes        int64           `json:"bytes"`
	Parts        []CommittedPart `json:"parts"`
	ManifestPath string          `json:"manifest_path,omitempty"`
	StringFields []string        `json:"string_fields,omitempty"`
	Warnings     []string        `json:"warnings,omitempty"`
}

// NormalizeFormat validates and normalizes an export format string.
func NormalizeFormat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", FormatParquet:
		return FormatParquet, nil
	case FormatNDJSON, "jsonl":
		return FormatNDJSON, nil
	default:
		return "", fmt.Errorf("%w: unsupported format %q (expected parquet or ndjson)", ErrInvalidSpec, raw)
	}
}

// NormalizeCompression validates and normalizes a compression codec name.
func NormalizeCompression(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", CompressionZstd:
		return CompressionZstd, nil
	case CompressionSnappy:
		return CompressionSnappy, nil
	case CompressionUncompressed, "none":
		return CompressionUncompressed, nil
	default:
		return "", fmt.Errorf("%w: unsupported compression %q (expected zstd, snappy, or uncompressed)", ErrInvalidSpec, raw)
	}
}

// ParseByteSize parses human-readable byte sizes such as "256mb", "64mib",
// "1gb", "512kb", or raw integer byte counts.
func ParseByteSize(raw string) (int64, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return 0, nil
	}
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 {
		return 0, fmt.Errorf("%w: invalid byte size %q", ErrInvalidSpec, raw)
	}
	n, err := strconv.ParseInt(s[:i], 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: invalid byte size %q", ErrInvalidSpec, raw)
	}
	unit := strings.TrimSpace(s[i:])
	var mult int64
	switch unit {
	case "", "b":
		mult = 1
	case "k", "kb", "kib":
		mult = 1 << 10
	case "m", "mb", "mib":
		mult = 1 << 20
	case "g", "gb", "gib":
		mult = 1 << 30
	case "t", "tb", "tib":
		mult = 1 << 40
	default:
		return 0, fmt.Errorf("%w: unknown size unit %q in %q", ErrInvalidSpec, unit, raw)
	}
	if n > (1<<62)/mult {
		return 0, fmt.Errorf("%w: byte size %q overflows int64", ErrInvalidSpec, raw)
	}
	return n * mult, nil
}
