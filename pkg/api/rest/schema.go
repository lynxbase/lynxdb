package rest

import (
	"errors"
	"net/http"
	"sort"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
)

// indexEntry describes the visible events, storage and settings of an index.
func indexEntry(ix columnar.IndexStats) map[string]interface{} {
	entry := map[string]interface{}{
		"name":                    ix.Name,
		"state":                   "active",
		"events":                  ix.Rows,
		"retention":               config.Duration(ix.Retention).String(),
		"retention_size":          config.ByteSize(ix.Settings.SizeLimit()).String(),
		"bytes":                   ix.Bytes,
		"local_hot_bytes":         ix.LocalHotBytes,
		"local_cold_bytes":        ix.LocalColdBytes,
		"s3_bytes":                ix.S3Bytes,
		"filter_bytes":            ix.FilterBytes,
		"ngram_bytes":             ix.NgramBytes,
		"parts":                   ix.Parts,
		"merges_running":          ix.Merges,
		"runs_to_merge":           ix.RunsToMerge,
		"sort_key":                ix.Settings.SortKey,
		"time_fields":             ix.Settings.TimeFields,
		"partition":               config.Duration(ix.Settings.Partition).String(),
		"part_dictionary":         ix.Settings.PartDictionary,
		"zstd_dict":               ix.Settings.ZstdDictEnabled(),
		"zstd_dict_size":          ix.Settings.EffectiveZstdDictSize(),
		"word_index":              ix.Settings.WordIndex,
		"ngram_filter":            ix.Settings.NgramFilter,
		"max_columns":             ix.Settings.EffectiveMaxColumns(),
		"fold_indexed_attributes": ix.Settings.FoldIndexedAttributes,
	}
	if len(ix.FoldedIntoTime) > 0 {
		entry["folded_into_time"] = ix.FoldedIntoTime
	}
	if ix.Settings.Retention != nil {
		entry["retention_override"] = config.Duration(*ix.Settings.Retention).String()
	}
	if ix.Settings.MaxTimeRange != nil {
		entry["max_time_range_override"] = config.Duration(*ix.Settings.MaxTimeRange).String()
	}
	if ix.Rows > 0 {
		entry["first_event"] = ix.First.Format(time.RFC3339Nano)
		entry["last_event"] = ix.Last.Format(time.RFC3339Nano)
	}
	if len(ix.Writes) > 0 {
		writes := make([]map[string]interface{}, 0, len(ix.Writes))
		for _, t := range ix.Writes {
			writes = append(writes, map[string]interface{}{
				"tier": t.Tier, "parts": t.Parts, "rows": t.Rows, "blocks": t.Blocks,
				"blocks_copied": t.Copied, "blocks_listed": t.Indexed,
			})
		}
		entry["writes_by_tier"] = writes
	}

	return entry
}

func failedIndexEntry(u columnar.UnavailableIndex) map[string]interface{} {
	return map[string]interface{}{
		"name":             u.Name,
		"state":            "failed",
		"error":            u.Error,
		"events":           uint64(0),
		"bytes":            int64(0),
		"local_hot_bytes":  int64(0),
		"local_cold_bytes": int64(0),
		"s3_bytes":         int64(0),
		"parts":            0,
	}
}

func unavailableCause(err error) string {
	var ue *columnar.UnavailableIndexError
	if errors.As(err, &ue) && ue.Cause != nil {
		return ue.Cause.Error()
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

func (s *Server) handleListIndexes(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery) {
		return
	}
	stats := s.db.Stats()
	unavail := s.db.UnavailableIndexes()
	indexes := make([]map[string]interface{}, 0, len(stats)+len(unavail))
	for _, ix := range stats {
		if !s.canReadIndex(r, ix.Name) {
			continue
		}
		indexes = append(indexes, indexEntry(ix))
	}
	for _, u := range unavail {
		if !s.canReadIndex(r, u.Name) {
			continue
		}
		indexes = append(indexes, failedIndexEntry(u))
	}
	if len(unavail) > 0 {
		sort.Slice(indexes, func(i, j int) bool {
			return indexes[i]["name"].(string) < indexes[j]["name"].(string)
		})
	}
	respondData(w, http.StatusOK, map[string]interface{}{
		"indexes": indexes,
	})
}
