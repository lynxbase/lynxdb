package database

// Health describes current storage problems without exposing index names
// or filesystem paths to unauthenticated probes.
type Health struct {
	LowSpace, SpaceUnknown bool
	ColdVolumeLowSpace     bool
	ColdVolumeUnavailable  bool
	IndexUnavailable       bool
	WriteFailed            bool
	WriterFenced           bool
	RetentionFailed        bool
	MergesBehind           bool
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
	h.WriteFailed, h.MergesBehind = db.core.WriteHealth()
	h.WriterFenced = db.core.WriterFenced()
	h.RetentionFailed = db.RetentionStats().LastFailed

	return h
}
