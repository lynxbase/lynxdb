package database

import "github.com/lynxbase/lynxdb/pkg/objstore"

// Health describes current storage problems without exposing index names
// or filesystem paths to unauthenticated probes.
type Health struct {
	LowSpace, SpaceUnknown bool
	ColdVolumeLowSpace     bool
	ColdVolumeUnavailable  bool
	IndexUnavailable       bool
	UnavailableIndexCount  int
	PartDamaged            bool
	WriteFailed            bool
	WriterFenced           bool
	RetentionFailed        bool
	MergesBehind           bool
	S3Unreachable          bool
	S3StagingBacklogBytes  int64
}

// Health reports the latest volume check, the state of the last retention pass
// and the open stores. It never writes buffered events.
func (db *DB) Health() Health {
	var h Health
	h.LowSpace = db.pressure.Load() != nil
	h.SpaceUnknown = db.spaceUnknown.Load() || db.coldSpaceUnk.Load()
	h.ColdVolumeLowSpace = db.coldLowSpace.Load()
	h.ColdVolumeUnavailable = db.core.HasUnavailableColdVolume()
	h.IndexUnavailable = db.core.HasUnavailableIndexes()
	h.UnavailableIndexCount = db.core.UnavailableIndexCount()
	h.PartDamaged = db.core.HasDamagedParts()
	h.WriteFailed, h.MergesBehind = db.core.WriteHealth()
	h.WriterFenced = db.core.WriterFenced()
	if sw := db.s3WAL.Load(); sw != nil && sw.Fenced() {
		h.WriterFenced = true
	}
	h.RetentionFailed = db.RetentionStats().LastFailed
	if db.cfg.CircuitBreaker != nil {
		h.S3Unreachable = db.cfg.CircuitBreaker.IsOpen()
	}
	h.S3StagingBacklogBytes = db.core.StagingBacklogBytes()

	return h
}

// CircuitBreaker returns the object-store circuit breaker, or nil in local mode.
func (db *DB) CircuitBreaker() *objstore.CircuitBreaker { return db.cfg.CircuitBreaker }

// EmergencyOffloads returns the cumulative count of emergency S3 offloads.
func (db *DB) EmergencyOffloads() int64 { return db.tierManager.EmergencyOffloads() }

// StagingBacklogBytes returns local NVMe staging bytes awaiting S3 drain in s3_primary mode.
func (db *DB) StagingBacklogBytes() int64 { return db.core.StagingBacklogBytes() }
