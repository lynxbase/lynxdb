// Package backup implements online consistent backups, incremental part
// deduplication, offline verification, and live index restore built on LXMF v1
// manifest checkpoints and colstore snapshot reference pinning.
package backup

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

const (
	// ManifestSchemaV1 is the current schema_v recorded in backup.json.
	ManifestSchemaV1 = 1
	// DefaultConcurrency is the default worker count for parallel part transfers.
	DefaultConcurrency = 4
)

var (
	// ErrInvalidTarget reports a missing, ambiguous, or malformed backup target.
	ErrInvalidTarget = errors.New("backup: invalid target")
	// ErrBackupNotFound reports that no complete backup matches the requested ID.
	ErrBackupNotFound = errors.New("backup: backup not found")
	// ErrIndexNotInBackup reports a requested index absent from the backup.
	ErrIndexNotInBackup = errors.New("backup: index not found in backup")
	// ErrCorruptBackup reports a missing, truncated, or checksum-mismatched artifact.
	ErrCorruptBackup = errors.New("backup: corrupt backup artifact")
	// ErrInvalidName reports an unsafe backup ID, index name, or part filename.
	ErrInvalidName = errors.New("backup: invalid artifact name")
)

// Target specifies a local filesystem directory or an S3-compatible prefix
// (s3://bucket/prefix) holding backups/<id>/ and shared parts/.
type Target struct {
	LocalDir string
	S3Prefix string // s3://bucket/prefix via pkg/objstore
	// ObjStore optionally supplies a pre-configured store (used in tests or
	// when sharing the server's S3 client/credentials).
	ObjStore objstore.Store
	// S3Config optionally supplies credentials/endpoint/region overrides when
	// opening S3Prefix.
	S3Config *s3.Config
}

// Options configures an online backup run.
type Options struct {
	Indexes        []string // empty = all active indexes
	BackupID       string   // optional; defaults to monotonic ULID
	SyncBeforePin  bool     // default true: flush buffered rows before pinning
	Concurrency    int      // default 4
	BandwidthBytes int64    // optional bytes/sec throttle (0 = unlimited)
	IncludeConfig  bool     // opt-in auth/TLS/config export
}

// RestoreOptions configures a live restore run.
type RestoreOptions struct {
	BackupID       string            // empty = latest complete backup
	Indexes        []string          // empty = all indexes in backup
	Rename         map[string]string // source index name -> destination index name
	Concurrency    int               // default 4
	BandwidthBytes int64             // optional bytes/sec throttle
}

// VerifyOptions configures an offline backup verification run.
type VerifyOptions struct {
	BackupID    string // empty = latest complete backup
	Concurrency int    // default 4
}

// Summary reports the outcome of a completed backup.
type Summary struct {
	BackupID    string         `json:"backup_id"`
	CreatedAt   time.Time      `json:"created_at"`
	Indexes     []IndexSummary `json:"indexes"`
	PartsCopied int            `json:"parts_copied"`
	PartsReused int            `json:"parts_reused"`
	BytesCopied int64          `json:"bytes_copied"`
	BytesReused int64          `json:"bytes_reused"`
	ConfigFiles []string       `json:"config_files,omitempty"`
	Duration    time.Duration  `json:"duration_ns"`
	DurationMS  int64          `json:"duration_ms"`
}

// IndexSummary describes one index captured in a backup or restore.
type IndexSummary struct {
	Name       string    `json:"name"`
	SourceName string    `json:"source_name,omitempty"`
	Parts      int       `json:"parts"`
	Events     uint64    `json:"events"`
	Bytes      int64     `json:"bytes"`
	FirstEvent time.Time `json:"first_event,omitzero"`
	LastEvent  time.Time `json:"last_event,omitzero"`
}

// RestoreSummary reports the outcome of a completed restore.
type RestoreSummary struct {
	BackupID      string         `json:"backup_id"`
	Indexes       []IndexSummary `json:"indexes"`
	PartsRestored int            `json:"parts_restored"`
	BytesRestored int64          `json:"bytes_restored"`
	Duration      time.Duration  `json:"duration_ns"`
	DurationMS    int64          `json:"duration_ms"`
}

// VerifyResult reports the outcome of offline backup verification.
type VerifyResult struct {
	BackupID   string         `json:"backup_id"`
	CreatedAt  time.Time      `json:"created_at"`
	Indexes    []IndexSummary `json:"indexes"`
	Parts      int            `json:"parts"`
	Bytes      int64          `json:"bytes"`
	Verified   bool           `json:"verified"`
	DurationMS int64          `json:"duration_ms"`
}

// LocalPartHint ties a local/cold source part to its pooled ULID backup object
// and LXPT v1 trailer CRCs so subsequent incremental backups skip re-hashing
// unchanged local parts with only a 64-byte trailer read.
type LocalPartHint struct {
	SourceKey  string `json:"source_key"`
	PoolKey    string `json:"pool_key"`
	PartID     uint64 `json:"part_id"`
	Size       uint64 `json:"size"`
	Rows       uint64 `json:"rows"`
	MinTime    int64  `json:"min_time"`
	MaxTime    int64  `json:"max_time"`
	FooterCRC  uint32 `json:"footer_crc"`
	TrailerCRC uint32 `json:"trailer_crc"`
	SHA256Hex  string `json:"sha256"`
	ETag       string `json:"etag,omitempty"`
}

// ManifestIndex records one index inside backup.json.
type ManifestIndex struct {
	Name       string          `json:"name"`
	IndexID    string          `json:"index_id,omitempty"`
	Parts      int             `json:"parts"`
	Events     uint64          `json:"events"`
	Bytes      int64           `json:"bytes"`
	FirstEvent *time.Time      `json:"first_event,omitempty"`
	LastEvent  *time.Time      `json:"last_event,omitempty"`
	LocalParts []LocalPartHint `json:"local_parts,omitempty"`
}

// Manifest is the atomic commit descriptor stored at backups/<backup_id>/backup.json.
// Writing backup.json LAST ensures interrupted backups are never treated as complete.
type Manifest struct {
	SchemaV     int             `json:"schema_v"`
	BackupID    string          `json:"backup_id"`
	CreatedAt   time.Time       `json:"created_at"`
	Indexes     []ManifestIndex `json:"indexes"`
	PartsCopied int             `json:"parts_copied"`
	PartsReused int             `json:"parts_reused"`
	BytesCopied int64           `json:"bytes_copied"`
	BytesReused int64           `json:"bytes_reused"`
	ConfigFiles []string        `json:"config_files,omitempty"`
}

// Progress exposes live atomic progress for async backup/restore jobs.
type Progress struct {
	PartsTotal  atomic.Int64
	PartsCopied atomic.Int64
	PartsReused atomic.Int64
	BytesTotal  atomic.Int64
	BytesCopied atomic.Int64
	BytesReused atomic.Int64
}

// ProgressSnapshot is a point-in-time read of Progress.
type ProgressSnapshot struct {
	PartsTotal  int64 `json:"parts_total"`
	PartsCopied int64 `json:"parts_copied"`
	PartsReused int64 `json:"parts_reused"`
	BytesTotal  int64 `json:"bytes_total"`
	BytesCopied int64 `json:"bytes_copied"`
	BytesReused int64 `json:"bytes_reused"`
}

// Snapshot returns a consistent snapshot of the progress counters.
func (p *Progress) Snapshot() ProgressSnapshot {
	if p == nil {
		return ProgressSnapshot{}
	}
	return ProgressSnapshot{
		PartsTotal:  p.PartsTotal.Load(),
		PartsCopied: p.PartsCopied.Load(),
		PartsReused: p.PartsReused.Load(),
		BytesTotal:  p.BytesTotal.Load(),
		BytesCopied: p.BytesCopied.Load(),
		BytesReused: p.BytesReused.Load(),
	}
}

// ConfigFile represents one opt-in server configuration/auth/TLS file exported
// under backups/<backup_id>/config/<RelName> when Options.IncludeConfig is true.
type ConfigFile struct {
	RelName string
	SrcPath string
}

// PinnedIndex holds one pinned index snapshot and its serialized settings.json
// ready for backup.
type PinnedIndex struct {
	Name         string
	IndexID      string
	SettingsJSON json.RawMessage
	Snap         *colstore.BackupSnapshot
}

// MaterializeFunc writes and verifies backed-up parts into a staged target
// directory (for local/hybrid) or S3 prefix (for s3_primary), returning the
// materialized manifest PartEntries for the target server's storage mode.
type MaterializeFunc func(
	ctx context.Context,
	dstDir string,
	dstObjStore objstore.Store,
	dstS3Prefix string,
	mode colstore.StorageMode,
) ([]manifest.PartEntry, error)

// RestoreInstaller bridges backup.Restore into columnar.DB without an import cycle.
type RestoreInstaller interface {
	RestoreIndex(
		ctx context.Context,
		targetName string,
		settingsJSON []byte,
		snapMeta manifest.Snapshot,
		materialize MaterializeFunc,
	) error
}
