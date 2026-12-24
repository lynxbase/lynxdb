package columnar

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
)

// SettingsPatch specifies mutable settings to update on an existing index.
type SettingsPatch struct {
	SetRetention    bool
	Retention       *time.Duration
	SetMaxTimeRange bool
	MaxTimeRange    *time.Duration
	WordIndex       *bool
}

// SetRetention replaces the override on an existing index. Nil restores
// inheritance. It waits for any pass already using the previous policy.
func (db *DB) SetRetention(index string, retention *time.Duration) (bool, error) {
	return db.UpdateSettings(index, SettingsPatch{SetRetention: true, Retention: retention})
}

// SetMaxTimeRange replaces the query max_time_range override on an existing
// index. Nil restores inheritance of query.max_time_range and zero disables
// the limit for this index.
func (db *DB) SetMaxTimeRange(index string, limit *time.Duration) (bool, error) {
	return db.UpdateSettings(index, SettingsPatch{SetMaxTimeRange: true, MaxTimeRange: limit})
}

// SetWordIndex changes whether subsequent merges and loads of an existing
// index build word lists. Existing parts continue to be read alike; compact
// the index to rewrite existing single-run partitions to match.
func (db *DB) SetWordIndex(index string, on bool) (bool, error) {
	return db.UpdateSettings(index, SettingsPatch{WordIndex: &on})
}

// UpdatePolicy atomically updates mutable policy overrides (retention and/or
// max_time_range) on an existing index.
func (db *DB) UpdatePolicy(index string, retention *time.Duration, setRetention bool, maxTimeRange *time.Duration, setMaxTimeRange bool) (bool, error) {
	return db.UpdateSettings(index, SettingsPatch{
		SetRetention:    setRetention,
		Retention:       retention,
		SetMaxTimeRange: setMaxTimeRange,
		MaxTimeRange:    maxTimeRange,
	})
}

// UpdateSettings atomically updates mutable settings (retention,
// max_time_range, and/or word_index) on an existing index.
func (db *DB) UpdateSettings(index string, patch SettingsPatch) (bool, error) {
	if patch.SetRetention && patch.Retention != nil && *patch.Retention < 0 {
		return false, fmt.Errorf("%w: retention must not be negative", ErrSettings)
	}
	if patch.SetMaxTimeRange && patch.MaxTimeRange != nil && *patch.MaxTimeRange < 0 {
		return false, fmt.Errorf("%w: max_time_range must not be negative", ErrSettings)
	}
	db.retentionMu.RLock()
	defer db.retentionMu.RUnlock()
	if err := db.lockCreate(context.Background(), index); err != nil {
		return false, err
	}
	settings, ok := db.settings[index]
	if !ok {
		db.mu.Unlock()
		return false, nil
	}
	// Reserve this name against deletion and close, without holding the
	// catalog lock during filesystem operations. Ingest can use the old policy.
	dirName := db.dirNameLocked(index)
	db.creating[index] = make(chan struct{})
	db.mu.Unlock()
	defer db.finishCreate(index, nil, Settings{}, "")
	if patch.SetRetention {
		settings.Retention = copySetting(patch.Retention)
	}
	if patch.SetMaxTimeRange {
		settings.MaxTimeRange = copySetting(patch.MaxTimeRange)
	}
	if patch.WordIndex != nil {
		settings.WordIndex = copySetting(patch.WordIndex)
	}
	if db.cfg.Catalog != nil {
		rawSettings, err := encodeSettingsJSON(settings)
		if err != nil {
			return true, err
		}
		if _, err := db.cfg.Catalog.UpdateIndexSettings(context.Background(), index, rawSettings); err != nil {
			return true, err
		}
	}
	root, err := os.OpenRoot(db.cfg.Dir)
	if err != nil {
		return true, err
	}
	defer root.Close()
	published, err := writeSettings(root, dirName, settings)
	if published {
		db.mu.Lock()
		db.settings[index] = settings
		if patch.WordIndex != nil {
			if store := db.stores[index]; store != nil {
				store.SetWordIndex(*patch.WordIndex)
			}
		}
		db.refreshMaxTimeRangeLocked()
		db.mu.Unlock()
	}
	return true, err
}

// Removal describes a committed retention deletion.
type Removal struct {
	colstore.PartitionStats
	Index, Reason string
	Cutoff        time.Time
}

type retentionIndex struct {
	name   string
	store  *colstore.Store
	limit  int64
	cutoff time.Time
	// Each policy can only extend the prefix removed by the preceding one.
	localEnd, end time.Time
}

// ApplyRetention drops expired partitions, then the oldest remaining ones
// over each index's limit and finally the combined limit. A zero cutoff or
// limit disables that policy. Successful removals are returned even when
// another index failed.
func (db *DB) ApplyRetention(cutoff time.Time, maxBytes int64) ([]Removal, error) {
	return db.applyRetention(time.Now(), cutoff, maxBytes)
}

// ApplyRetentionAt evaluates both the default and index-specific age limits
// at the same instant, then applies the size limits.
func (db *DB) ApplyRetentionAt(now time.Time, maxBytes int64) ([]Removal, error) {
	return db.applyRetention(now, ageCutoff(now, db.cfg.Retention), maxBytes)
}

func ageCutoff(now time.Time, retention time.Duration) time.Time {
	if retention <= 0 {
		return time.Time{}
	}
	return now.Add(-retention)
}

func (db *DB) applyRetention(now, fallback time.Time, maxBytes int64) ([]Removal, error) {
	db.retentionMu.Lock()
	defer db.retentionMu.Unlock()
	// Keep the store identity through the pass: a concurrent drop and
	// recreation under the same name must not inherit the old cutoff.
	db.mu.RLock()
	indexes := make([]*retentionIndex, 0, len(db.stores))
	for name, store := range db.stores {
		settings := db.settings[name]
		limit := settings.SizeLimit()
		cutoff := fallback
		if settings.Retention != nil {
			cutoff = ageCutoff(now, *settings.Retention)
		}
		if !cutoff.IsZero() || limit > 0 || maxBytes > 0 {
			indexes = append(indexes, &retentionIndex{name: name, store: store, limit: limit, cutoff: cutoff, localEnd: cutoff, end: cutoff})
		}
	}
	db.mu.RUnlock()

	planRetention(indexes, maxBytes)
	var removed []Removal
	var errs []error
	for _, ix := range indexes {
		if ix.end.IsZero() {
			continue
		}
		parts, err := ix.store.DropStoredBefore(ix.end)
		if err != nil {
			if !errors.Is(err, colstore.ErrClosed) {
				errs = append(errs, fmt.Errorf("index %s: %w", ix.name, err))
			}
			continue
		}
		for _, p := range parts {
			reason := "age"
			switch {
			case p.End.After(ix.localEnd):
				reason = "max_bytes"
			case p.End.After(ix.cutoff):
				reason = "retention_size"
			}
			removed = append(removed, Removal{PartitionStats: p, Index: ix.name, Reason: reason, Cutoff: ix.cutoff})
		}
	}
	return removed, errors.Join(errs...)
}

func planRetention(indexes []*retentionIndex, maxBytes int64) {
	type candidate struct {
		index *retentionIndex
		part  colstore.PartitionStats
	}
	var candidates []candidate
	var total int64
	for _, ix := range indexes {
		if ix.limit == 0 && maxBytes == 0 {
			continue
		}
		parts := ix.store.StoredPartitions()
		for len(parts) > 0 && !parts[0].End.After(ix.end) {
			parts = parts[1:]
		}
		var size int64
		for _, p := range parts {
			size += p.Bytes
		}
		for ix.limit > 0 && size > ix.limit {
			ix.end = parts[0].End
			size -= parts[0].Bytes
			parts = parts[1:]
		}
		ix.localEnd = ix.end
		if maxBytes > 0 {
			total += size
			for _, p := range parts {
				candidates = append(candidates, candidate{ix, p})
			}
		}
	}
	if total <= maxBytes {
		return
	}
	slices.SortFunc(candidates, func(a, b candidate) int {
		if d := a.part.Start.Compare(b.part.Start); d != 0 {
			return d
		}
		return strings.Compare(a.index.name, b.index.name)
	})
	for _, c := range candidates {
		c.index.end = c.part.End
		total -= c.part.Bytes
		if total <= maxBytes {
			break
		}
	}
}
