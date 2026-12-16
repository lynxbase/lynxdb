package database

// Health describes current storage problems without exposing index names
// or filesystem paths to unauthenticated probes.
type Health struct {
	LowSpace, SpaceUnknown bool
	IndexUnavailable       bool
	WriteFailed            bool
	RetentionFailed        bool
	MergesBehind           bool
}

// Health checks the volume and reads the state of the last retention pass
// and the open stores. It never writes buffered events.
func (db *DB) Health() Health {
	var h Health
	if minFree := db.cfg.MinFreeSpace; minFree > 0 {
		free, err := freeSpace(db.core.Dir())
		h.SpaceUnknown = err != nil
		h.LowSpace = err == nil && free < uint64(minFree)
	}
	h.IndexUnavailable = db.core.HasUnavailableIndexes()
	h.WriteFailed, h.MergesBehind = db.core.WriteHealth()
	h.RetentionFailed = db.retentionFailed.Load()

	return h
}
