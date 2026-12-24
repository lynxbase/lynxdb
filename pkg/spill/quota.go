// Package spill coordinates local NVMe scratch disk quotas and free-space
// headroom for out-of-core query operators so spilling queries abort before
// disk-full protection pauses ingest.
package spill

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
)

const (
	// DefaultMaxSpillBytes caps auto-sized spill disk usage at 64 GiB
	// (min(64 GiB, 50% of free space on spill_dir)).
	DefaultMaxSpillBytes int64 = 64 << 30

	// DefaultSameVolumeMarginMin and DefaultSameVolumeMarginMax bound the
	// extra free-space cushion reserved above storage.min_free_space when
	// spill_dir shares a filesystem with data_dir.
	DefaultSameVolumeMarginMin uint64 = 64 << 20
	DefaultSameVolumeMarginMax uint64 = 1 << 30
)

// ErrSpillDiskFull reports that a spill write would exceed max_spill_bytes or
// encroach on the volume free-space headroom reserved for ingest and merges.
var ErrSpillDiskFull = errors.New("spill: disk quota or free-space headroom exceeded")

// DiskFullError carries detailed quota and volume-headroom state for
// ErrSpillDiskFull diagnostics and HTTP 422 reporting.
type DiskFullError struct {
	Op                string
	Requested         int64
	Used              int64
	Limit             int64
	FreeBytes         uint64
	RequiredFreeBytes uint64
	Reason            string
}

func (e *DiskFullError) Error() string {
	opPrefix := ""
	if e.Op != "" {
		opPrefix = fmt.Sprintf(" (op=%s)", e.Op)
	}
	switch e.Reason {
	case "min_free_space_headroom":
		return fmt.Sprintf("%v%s: requested %d bytes with %d bytes free on spill volume (need >= %d bytes free; adjust storage.min_free_space or storage.max_spill_bytes)",
			ErrSpillDiskFull, opPrefix, e.Requested, e.FreeBytes, e.RequiredFreeBytes)
	case "free_space_check_failed":
		return fmt.Sprintf("%v%s: could not verify free space on spill volume (need >= %d bytes free; storage.max_spill_bytes)",
			ErrSpillDiskFull, opPrefix, e.RequiredFreeBytes)
	case "enospc":
		return fmt.Sprintf("%v%s: spill volume out of disk space (ENOSPC; adjust storage.max_spill_bytes or storage.spill_dir)",
			ErrSpillDiskFull, opPrefix)
	default:
		return fmt.Sprintf("%v%s: requested %d bytes, used %d of %d bytes (storage.max_spill_bytes)",
			ErrSpillDiskFull, opPrefix, e.Requested, e.Used, e.Limit)
	}
}

func (e *DiskFullError) Unwrap() error { return ErrSpillDiskFull }

// QuotaConfig configures a DiskQuota shared across out-of-core spill writers
// (used by pkg/spill operators in issue #107 and exposed on /metrics).
type QuotaConfig struct {
	// SpillDir is the scratch directory for spill chunks. When empty and
	// DataDir is set, it defaults to filepath.Join(DataDir, "spill").
	SpillDir string
	// DataDir is the server data directory, used both to derive the default
	// SpillDir and to detect whether spill_dir shares a filesystem with data_dir.
	DataDir string
	// MaxSpillBytes is the explicit byte cap for spill files. Zero auto-sizes
	// to min(64 GiB, 50% of free space on SpillDir).
	MaxSpillBytes int64
	// MinFreeSpace mirrors storage.min_free_space: spill writes refuse before
	// volume free space drops below this floor (plus a safety margin when
	// SpillDir shares a filesystem with DataDir).
	MinFreeSpace int64
	// SameVolumeMargin optionally overrides the extra headroom reserved above
	// MinFreeSpace when SpillDir shares a volume with DataDir. Zero selects an
	// automatic margin (5% of volume capacity clamped to [64 MiB, 1 GiB] on
	// normal volumes).
	SameVolumeMargin int64
	// StatFS optionally overrides volume free/total space queries for testing.
	StatFS func(dir string) (freeBytes, totalBytes uint64, err error)
	// SameVolume optionally overrides same-filesystem detection for testing.
	SameVolume func(dirA, dirB string) (bool, error)
}

// DiskQuota enforces both the spill byte cap (storage.max_spill_bytes) and
// volume free-space headroom (storage.min_free_space + same-volume margin)
// across all concurrent spilling queries.
type DiskQuota struct {
	dir           string
	dataDir       string
	configuredMax int64
	limit         atomic.Int64
	used          atomic.Int64
	peak          atomic.Int64
	minFree       uint64
	sharesDataVol bool
	safetyMargin  uint64
	statFS        func(dir string) (freeBytes, totalBytes uint64, err error)
}

// NewDiskQuota constructs a DiskQuota from cfg. It probes volume free space
// and same-filesystem status against the nearest existing ancestor directory so
// startup works before SpillDir has been created on disk.
func NewDiskQuota(cfg QuotaConfig) *DiskQuota {
	dir := cfg.SpillDir
	if dir == "" && cfg.DataDir != "" {
		dir = filepath.Join(cfg.DataDir, "spill")
	}
	statFS := cfg.StatFS
	if statFS == nil {
		statFS = statVolumeSpace
	}
	sameVol := cfg.SameVolume
	if sameVol == nil {
		sameVol = sameFilesystem
	}

	var freeBytes, totalBytes uint64
	var statErr error
	if dir != "" {
		freeBytes, totalBytes, statErr = statFS(dir)
	}

	limit := cfg.MaxSpillBytes
	if limit <= 0 {
		if dir != "" && statErr == nil && freeBytes > 0 {
			half := freeBytes / 2
			if half > uint64(DefaultMaxSpillBytes) {
				limit = DefaultMaxSpillBytes
			} else {
				limit = max(int64(1), int64(half))
			}
		} else {
			limit = DefaultMaxSpillBytes
		}
	}

	sharesDataVol := false
	if dir != "" && cfg.DataDir != "" {
		if same, err := sameVol(dir, cfg.DataDir); err == nil {
			sharesDataVol = same
		} else if cfg.SpillDir == "" {
			// Default <data_dir>/spill lives under data_dir unless mounted elsewhere.
			sharesDataVol = true
		}
	}

	var minFree uint64
	if cfg.MinFreeSpace > 0 {
		minFree = uint64(cfg.MinFreeSpace)
	}

	var margin uint64
	if sharesDataVol {
		margin = computeSameVolumeMargin(totalBytes, minFree, cfg.SameVolumeMargin)
	}

	q := &DiskQuota{
		dir:           dir,
		dataDir:       cfg.DataDir,
		configuredMax: cfg.MaxSpillBytes,
		minFree:       minFree,
		sharesDataVol: sharesDataVol,
		safetyMargin:  margin,
		statFS:        statFS,
	}
	q.limit.Store(limit)
	return q
}

func computeSameVolumeMargin(totalBytes, minFree uint64, override int64) uint64 {
	if override > 0 {
		return uint64(override)
	}
	if totalBytes == 0 {
		return max(minFree/4, DefaultSameVolumeMarginMin)
	}
	if totalBytes >= 4*DefaultSameVolumeMarginMin {
		fivePct := totalBytes / 20
		return min(DefaultSameVolumeMarginMax, max(DefaultSameVolumeMarginMin, fivePct))
	}
	// Small test/tmpfs volumes: reserve 10% (at least 1 MiB when volume allows).
	return max(min(totalBytes/4, uint64(1<<20)), totalBytes/10)
}

// Dir returns the resolved spill directory path.
func (q *DiskQuota) Dir() string {
	if q == nil {
		return ""
	}
	return q.dir
}

// Used returns the bytes currently reserved by active spill files.
func (q *DiskQuota) Used() int64 {
	if q == nil {
		return 0
	}
	return q.used.Load()
}

// Peak returns the peak spill bytes reserved since startup.
func (q *DiskQuota) Peak() int64 {
	if q == nil {
		return 0
	}
	return q.peak.Load()
}

// Limit returns the effective maximum spill byte quota.
func (q *DiskQuota) Limit() int64 {
	if q == nil {
		return 0
	}
	return q.limit.Load()
}

// SharesDataVolume reports whether spill_dir resides on the same filesystem as
// data_dir and therefore enforces an extra safety margin above min_free_space.
func (q *DiskQuota) SharesDataVolume() bool {
	if q == nil {
		return false
	}
	return q.sharesDataVol
}

// MinFreeSpace returns the configured storage.min_free_space floor in bytes.
func (q *DiskQuota) MinFreeSpace() uint64 {
	if q == nil {
		return 0
	}
	return q.minFree
}

// SafetyMargin returns the extra free-space cushion reserved above MinFreeSpace
// when spill_dir shares a filesystem with data_dir.
func (q *DiskQuota) SafetyMargin() uint64 {
	if q == nil {
		return 0
	}
	return q.safetyMargin
}

// RequiredFreeBytes returns the minimum free space required on spill_dir after
// a spill write completes (MinFreeSpace + SafetyMargin).
func (q *DiskQuota) RequiredFreeBytes() uint64 {
	if q == nil {
		return 0
	}
	if q.minFree > math.MaxUint64-q.safetyMargin {
		return math.MaxUint64
	}
	return q.minFree + q.safetyMargin
}

// Reserve accounts for chunkLen spill bytes before writing to disk. It enforces
// both Used()+chunkLen <= Limit() and volumeFreeSpace(dir)-chunkLen >=
// RequiredFreeBytes(), returning an error wrapping ErrSpillDiskFull on violation.
func (q *DiskQuota) Reserve(chunkLen int64) error {
	if q == nil || chunkLen <= 0 {
		return nil
	}
	limit := q.limit.Load()
	var next int64
	for {
		cur := q.used.Load()
		if chunkLen > math.MaxInt64-cur {
			return &DiskFullError{
				Requested: chunkLen,
				Used:      cur,
				Limit:     limit,
				Reason:    "quota_exceeded",
			}
		}
		next = cur + chunkLen
		if limit > 0 && next > limit {
			return &DiskFullError{
				Requested: chunkLen,
				Used:      cur,
				Limit:     limit,
				Reason:    "quota_exceeded",
			}
		}
		if q.used.CompareAndSwap(cur, next) {
			break
		}
	}

	reqFree := q.RequiredFreeBytes()
	if q.dir != "" && reqFree > 0 {
		free, _, err := q.statFS(q.dir)
		if err != nil {
			q.used.Add(-chunkLen)
			return &DiskFullError{
				Requested:         chunkLen,
				Used:              q.used.Load(),
				Limit:             limit,
				RequiredFreeBytes: reqFree,
				Reason:            "free_space_check_failed",
			}
		}
		if free < reqFree || free-reqFree < uint64(chunkLen) {
			q.used.Add(-chunkLen)
			return &DiskFullError{
				Requested:         chunkLen,
				Used:              q.used.Load(),
				Limit:             limit,
				FreeBytes:         free,
				RequiredFreeBytes: reqFree,
				Reason:            "min_free_space_headroom",
			}
		}
	}

	q.observePeak(next)
	return nil
}

// Release returns bytes previously reserved by Reserve after spill files are
// deleted or truncated.
func (q *DiskQuota) Release(bytes int64) {
	if q == nil || bytes <= 0 {
		return
	}
	for {
		cur := q.used.Load()
		if cur <= 0 {
			return
		}
		next := max(int64(0), cur-bytes)
		if q.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (q *DiskQuota) observePeak(n int64) {
	for peak := q.peak.Load(); n > peak; peak = q.peak.Load() {
		if q.peak.CompareAndSwap(peak, n) {
			return
		}
	}
}

// existingAncestor walks up from dir until an existing filesystem path is found
// so statfs/device probes succeed before SpillDir is created on first spill.
func existingAncestor(dir string) string {
	p := filepath.Clean(dir)
	for {
		if _, err := os.Stat(p); err == nil {
			return p
		}
		parent := filepath.Dir(p)
		if parent == p {
			return p
		}
		p = parent
	}
}
