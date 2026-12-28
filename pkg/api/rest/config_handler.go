package rest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
)

func (s *Server) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	s.cfgMu.RLock()
	cfg := s.runtimeCfg
	s.cfgMu.RUnlock()
	respondData(w, http.StatusOK, cfg.Redacted())
}

// handlePatchConfig applies a JSON patch of the settings that take effect
// at once. A patch that changes a setting read only at startup is refused,
// so that GET /config reports only settings in effect.
func (s *Server) handlePatchConfig(w http.ResponseWriter, r *http.Request) {
	if !s.requireRoot(w, r) {
		return
	}
	var patch map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, "invalid JSON")

		return
	}

	if len(patch) == 0 {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "empty patch")

		return
	}

	for key := range patch {
		switch key {
		case "listen", "data_dir", "retention", "log_level", "storage", "query", "ingest", "http", "syslog", "tls", "auth", "system_tables", "lake":
		default:
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, "unknown config key: "+key)

			return
		}
	}

	// Apply the patch to a copy of the current runtime config.
	s.cfgMu.RLock()
	current := s.runtimeCfg
	raw, err := json.Marshal(current)
	s.cfgMu.RUnlock()
	if err != nil {
		respondError(w, ErrCodeInternalError, http.StatusInternalServerError, "failed to marshal config: "+err.Error())

		return
	}

	var updated config.Config
	if err := json.Unmarshal(raw, &updated); err != nil {
		respondError(w, ErrCodeInternalError, http.StatusInternalServerError, "failed to unmarshal config: "+err.Error())

		return
	}

	patchRaw, err := json.Marshal(patch)
	if err != nil {
		respondError(w, ErrCodeInternalError, http.StatusInternalServerError, "failed to marshal patch: "+err.Error())

		return
	}
	dec := json.NewDecoder(bytes.NewReader(patchRaw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&updated); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "failed to apply patch: "+err.Error())

		return
	}

	if restart := config.ClassifyReloadChanges(current, &updated).RestartRequired; len(restart) > 0 {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest,
			"these settings take effect only at startup: "+strings.Join(restart, ", "),
			WithSuggestion("Change them in the config file and restart the server"))

		return
	}

	if _, err := s.ReloadConfig(&updated); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())

		return
	}

	s.cfgMu.RLock()
	applied := s.runtimeCfg
	s.cfgMu.RUnlock()
	respondData(w, http.StatusOK, map[string]interface{}{"config": applied.Redacted()})
}

// ReloadConfig validates the supplied config, applies the settings that
// take effect at once, and returns the changed settings that need a restart.
// Those keep their running values, which GET /config reports.
func (s *Server) ReloadConfig(updated *config.Config) ([]string, error) {
	if updated == nil {
		return nil, fmt.Errorf("nil config")
	}
	if err := updated.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	s.cfgMu.Lock()
	old := s.runtimeCfg
	applied, changes := config.Reload(old, updated)
	if err := applied.Validate(); err != nil {
		s.cfgMu.Unlock()

		return nil, fmt.Errorf("invalid config without the settings that need a restart (%s): %w",
			strings.Join(changes.RestartRequired, ", "), err)
	}
	s.runtimeCfg = applied
	s.queryCfg = applied.Query
	s.ingestCfg = applied.Ingest
	defaultTraces := applied.Ingest.OTLP.Routing.DefaultTracesIndex
	if defaultTraces == "" {
		defaultTraces = otlpcommon.DefaultTracesIndex
	}
	s.defaultTracesIndex.Store(&defaultTraces)
	s.shutdownTimeout = defaultShutdownTimeout(applied.HTTP.ShutdownTimeout)
	if s.rootPool != nil && applied.Query.MaxTotalMemory != old.Query.MaxTotalMemory {
		s.rootPool.ConfigureQueryLimit(int64(applied.Query.MaxTotalMemory))
	}
	if s.rootPool != nil && applied.Ingest.MaxBufferBytes != old.Ingest.MaxBufferBytes {
		s.rootPool.ConfigureIngestLimit(int64(applied.Ingest.MaxBufferBytes))
		if s.db != nil {
			s.db.IngestBudget().NotifyLimitChanged()
			s.db.RefreshFlushThresholds()
		}
	}
	if s.db != nil {
		s.db.SetMaxMemory(int64(applied.Query.MaxMemory))
		if c := mergePolicy(applied.Storage); c != mergePolicy(old.Storage) || applied.Storage.MergeMemory != old.Storage.MergeMemory || applied.Storage.MergeWorkers != old.Storage.MergeWorkers {
			if clamped := s.db.SetMergePolicy(c, applied.Storage.MergeWorkers, applied.Storage.MergeMemory.Int64()); clamped && s.logger != nil && s.rootPool != nil {
				s.logger.Warn("storage.merge_memory exceeds effective memory limit; clamping",
					"configured_bytes", int64(applied.Storage.MergeMemory),
					"effective_limit_bytes", s.rootPool.EffectiveLimit)
			}
		}
		if fp := flushPolicy(applied.Storage); fp != flushPolicy(old.Storage) {
			s.db.SetFlushPolicy(fp)
		}
		if applied.Storage.MaxOpenFDs != old.Storage.MaxOpenFDs || applied.Storage.MaxMappedParts != old.Storage.MaxMappedParts {
			s.db.SetPartPoolLimits(applied.Storage.MaxOpenFDs, applied.Storage.MaxMappedParts)
		}
		s.db.SetMaxQueryWorkers(applied.Query.MaxWorkers)
		s.db.SetResultCacheBytes(int64(applied.Query.ResultCacheBytes))
		s.db.SetQueryTimeout(applied.Query.Timeout.Duration())
		s.db.SetMaxTimeRange(applied.Query.MaxTimeRange.Duration())
		if applied.Ingest.BufferWaitTimeout != old.Ingest.BufferWaitTimeout {
			s.db.SetIngestBufferWaitTimeout(applied.Ingest.BufferWaitTimeout.Duration())
		}
		if c := backpressureConfig(applied.Ingest); c != backpressureConfig(old.Ingest) {
			s.db.SetBackpressure(c)
		}
		if applied.Ingest.MaxIndexes != old.Ingest.MaxIndexes {
			s.db.SetMaxIndexes(applied.Ingest.MaxIndexes)
		}
	}
	if s.lakeIndexerMgr != nil {
		s.lakeIndexerMgr.SetMaxTotalMemory(int64(applied.Lake.MaxTotalMemory))
		s.lakeIndexerMgr.SetShutdownTimeout(applied.Lake.ShutdownTimeout.Duration())
	}
	s.cfgMu.Unlock()

	if s.levelVar != nil && old.LogLevel != applied.LogLevel {
		s.levelVar.Set(parseLogLevel(applied.LogLevel))
		if s.logger != nil {
			s.logger.Info("reloaded log_level", "old", old.LogLevel, "new", applied.LogLevel)
		}
	}

	if s.syslogReceiver != nil {
		if err := s.syslogReceiver.ReloadConfig(applied.Syslog); err != nil {
			return nil, fmt.Errorf("reload syslog config: %w", err)
		}
	}
	if s.otlpHTTPReceiver != nil {
		if err := s.otlpHTTPReceiver.ReloadRouting(applied.Ingest.OTLP.Routing); err != nil {
			return nil, fmt.Errorf("reload otlp http routing: %w", err)
		}
	}
	if s.otlpGRPCReceiver != nil {
		if err := s.otlpGRPCReceiver.ReloadRouting(applied.Ingest.OTLP.Routing); err != nil {
			return nil, fmt.Errorf("reload otlp grpc routing: %w", err)
		}
	}
	if s.logger != nil {
		for _, field := range changes.RestartRequired {
			s.logger.Warn("config changed but still requires restart", "field", field)
		}
	}

	return changes.RestartRequired, nil
}

func flushPolicy(s config.StorageConfig) colstore.FlushPolicy {
	return colstore.FlushPolicy{
		FlushInterval:    s.FlushInterval.Duration(),
		FlushBytes:       s.FlushBytes.Int64(),
		BufferBytes:      s.BufferBytes.Int64(),
		FlushPartMinRows: s.FlushPartMinRows,
		FlushMaxParts:    s.FlushMaxParts,
	}
}

func parseLogLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
