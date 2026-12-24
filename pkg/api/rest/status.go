package rest

import (
	"net/http"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
)

// storeTotals sums the stats of the indexes.
type storeTotals struct {
	events                       uint64
	bytes, filters, ngrams       int64
	localHot, localCold, s3Bytes int64
	parts                        int
	merges, runs                 int
	oldest, newest               time.Time
}

func sumStats(stats []columnar.IndexStats) storeTotals {
	var t storeTotals
	for _, ix := range stats {
		t.events += ix.Rows
		t.bytes += ix.Bytes
		t.localHot += ix.LocalHotBytes
		t.localCold += ix.LocalColdBytes
		t.s3Bytes += ix.S3Bytes
		t.filters += ix.FilterBytes
		t.ngrams += ix.NgramBytes
		t.parts += ix.Parts
		t.merges += ix.Merges
		t.runs += ix.RunsToMerge
		if ix.Rows == 0 {
			continue
		}
		if t.oldest.IsZero() || ix.First.Before(t.oldest) {
			t.oldest = ix.First
		}
		if ix.Last.After(t.newest) {
			t.newest = ix.Last
		}
	}

	return t
}

// jobCounts counts the jobs visible to r by their state.
func (s *Server) jobCounts(r *http.Request) map[string]int {
	counts := map[string]int{
		string(database.JobQueued):    0,
		string(database.JobCanceling): 0,
		string(database.JobRunning):   0,
		string(database.JobDone):      0,
		string(database.JobFailed):    0,
		string(database.JobCanceled):  0,
	}
	for _, job := range s.db.Jobs() {
		if !s.canReadJob(r, job.KeyID) {
			continue
		}
		counts[string(job.Status().State)]++
	}

	return counts
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	rawStats := s.db.Stats()
	rawUnavail := s.db.UnavailableIndexes()
	stats := make([]columnar.IndexStats, 0, len(rawStats))
	for _, ix := range rawStats {
		if s.canReadIndex(r, ix.Name) {
			stats = append(stats, ix)
		}
	}
	unavail := make([]columnar.UnavailableIndex, 0, len(rawUnavail))
	for _, u := range rawUnavail {
		if s.canReadIndex(r, u.Name) {
			unavail = append(unavail, u)
		}
	}
	totals := sumStats(stats)
	indexes := make([]map[string]interface{}, 0, len(stats)+len(unavail))
	for _, ix := range stats {
		indexes = append(indexes, indexEntry(ix))
	}
	for _, u := range unavail {
		indexes = append(indexes, failedIndexEntry(u))
	}
	response := map[string]interface{}{
		"uptime_seconds":          int(time.Since(s.started).Seconds()),
		"storage_bytes":           totals.bytes,
		"local_hot_bytes":         totals.localHot,
		"local_cold_bytes":        totals.localCold,
		"s3_bytes":                totals.s3Bytes,
		"filter_bytes":            totals.filters,
		"ngram_bytes":             totals.ngrams,
		"total_events":            totals.events,
		"index_count":             len(stats),
		"unavailable_index_count": len(unavail),
		"part_count":              totals.parts,
		"merges_running":          totals.merges,
		"runs_to_merge":           totals.runs,
		"indexes":                 indexes,
		"jobs":                    s.jobCounts(r),
	}
	if s.rootPool != nil {
		response["query_memory_used_bytes"] = s.rootPool.Query.Used()
		response["query_memory_limit_bytes"] = s.rootPool.Query.Limit()
	}
	if !totals.oldest.IsZero() {
		response["oldest_event"] = totals.oldest.Format(time.RFC3339)
		response["newest_event"] = totals.newest.Format(time.RFC3339)
	}
	respondData(w, http.StatusOK, response)
}

// handleStatus returns a unified server status from the stats of the
// indexes and the jobs.
func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	principal := s.requestPrincipal(r)
	rawStats := s.db.Stats()
	unavailCount := s.db.UnavailableIndexCount()
	if principal != nil && principal.HasReadRestriction() {
		filtered := make([]columnar.IndexStats, 0, len(rawStats))
		for _, ix := range rawStats {
			if s.canReadIndex(r, ix.Name) {
				filtered = append(filtered, ix)
			}
		}
		rawStats = filtered
		unavailCount = 0
		for _, u := range s.db.UnavailableIndexes() {
			if s.canReadIndex(r, u.Name) {
				unavailCount++
			}
		}
	}
	totals := sumStats(rawStats)
	status, reasons := healthStatus(s.db.Health())

	adm := s.db.AdmissionStats()
	queries := map[string]interface{}{
		"active":      adm.Active,
		"max_active":  adm.MaxActive,
		"queued":      adm.Queued,
		"max_queued":  adm.MaxQueued,
		"workers_cap": s.db.QueryWorkersCap(),
	}
	if s.authEnabled() {
		if principal != nil {
			activeByKey := map[string]int{}
			queuedByKey := map[string]int{}
			if principal.Allows(auth.ScopeAdmin) && !principal.HasIndexRestriction() {
				for k, v := range adm.ActiveByKey {
					activeByKey[k] = v
				}
				for k, v := range adm.QueuedByKey {
					queuedByKey[k] = v
				}
			} else {
				if v := adm.ActiveByKey[principal.ID]; v > 0 {
					activeByKey[principal.ID] = v
				}
				if v := adm.QueuedByKey[principal.ID]; v > 0 {
					queuedByKey[principal.ID] = v
				}
			}
			queries["active_by_key"] = activeByKey
			queries["queued_by_key"] = queuedByKey
		}
	}
	data := map[string]interface{}{
		"version":        buildinfo.Version,
		"edition":        buildinfo.Edition,
		"uptime_seconds": int(time.Since(s.started).Seconds()),
		"health":         status,
		"reasons":        reasons,
		"storage": map[string]interface{}{
			"used_bytes":              totals.bytes,
			"local_hot_bytes":         totals.localHot,
			"local_cold_bytes":        totals.localCold,
			"s3_bytes":                totals.s3Bytes,
			"unavailable_index_count": unavailCount,
			"damaged_part_count":      s.db.DamagedPartCount(),
			"merge_workers_active":    s.db.MergeWorkersActive(),
			"merge_workers_limit":     s.db.MergeWorkersLimit(),
			"merge_runs_backlog":      s.db.MergeRunsBacklog(),
			"spill_used_bytes":        s.db.SpillQuota().Used(),
			"spill_limit_bytes":       s.db.SpillQuota().Limit(),
		},
		"events": map[string]interface{}{
			"total": totals.events,
		},
		"queries": queries,
	}
	if s.rootPool != nil {
		data["query_memory_used_bytes"] = s.rootPool.Query.Used()
		data["query_memory_limit_bytes"] = s.rootPool.Query.Limit()
		pools := make(map[string]interface{}, 4)
		for _, p := range s.rootPool.Pools() {
			entry := map[string]interface{}{
				"limit_bytes": p.Limit(),
				"used_bytes":  p.Used(),
				"peak_bytes":  p.Peak(),
			}
			if p == s.rootPool.Query {
				entry["elastic_limit_bytes"] = p.ElasticLimit()
			}
			pools[p.Name()] = entry
		}
		data["memory"] = map[string]interface{}{
			"effective_limit_bytes":         s.rootPool.EffectiveLimit,
			"cache_evicted_for_query_bytes": s.rootPool.EvictedForQueryBytes(),
			"pools":                         pools,
		}
	}
	retention := map[string]interface{}{}
	s.cfgMu.RLock()
	if s.runtimeCfg.Retention > 0 {
		retention["policy"] = time.Duration(s.runtimeCfg.Retention).String()
	}
	s.cfgMu.RUnlock()
	if !totals.oldest.IsZero() {
		retention["oldest_event"] = totals.oldest.Format(time.RFC3339)
	}
	if len(retention) > 0 {
		data["retention"] = retention
	}

	respondData(w, http.StatusOK, data)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	h := s.db.Health()
	status, reasons := healthStatus(h)
	payload := map[string]interface{}{
		"status":  status,
		"reasons": reasons,
		"version": buildinfo.Version,
	}
	if s.remoteStorageActive() || h.S3Unreachable || h.S3StagingBacklogBytes > 0 {
		payload["s3_unreachable"] = h.S3Unreachable
		payload["s3_staging_backlog_bytes"] = h.S3StagingBacklogBytes
	}
	respondData(w, http.StatusOK, payload)
}

func respondHealth(w http.ResponseWriter, status string, reasons []string) {
	respondData(w, http.StatusOK, map[string]interface{}{
		"status":  status,
		"reasons": reasons,
		"version": buildinfo.Version,
	})
}
