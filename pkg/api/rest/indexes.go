package rest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
)

// indexSettingsRequest is the body of PUT /api/v1/indexes/{index}; a field
// left out takes the server's storage setting.
type indexSettingsRequest struct {
	Preset                string           `json:"preset"`
	Retention             json.RawMessage  `json:"retention"`
	RetentionSize         *config.ByteSize `json:"retention_size"`
	MaxTimeRange          json.RawMessage  `json:"max_time_range"`
	SortKey               []string         `json:"sort_key"`
	TimeFields            []string         `json:"time_fields"`
	Partition             *string          `json:"partition"`
	PartDictionary        *bool            `json:"part_dictionary"`
	ZstdDict              *bool            `json:"zstd_dict"`
	ZstdDictSize          config.ByteSize  `json:"zstd_dict_size"`
	WordIndex             *bool            `json:"word_index"`
	NgramFilter           *bool            `json:"ngram_filter"`
	MaxColumns            *int             `json:"max_columns"`
	FoldIndexedAttributes *bool            `json:"fold_indexed_attributes"`
}

// PUT also accepts an empty body to create an index with server defaults.
func decodeIndexSettings(w http.ResponseWriter, r *http.Request, dst any) bool {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, "cannot read index settings")
		return false
	}
	if r.Method == http.MethodPut && len(bytes.TrimSpace(body)) == 0 {
		return true
	}
	if err := strictObject(body, dst); err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, "invalid index settings: "+err.Error())
		return false
	}
	return true
}

// A null override inherits the server retention. Explicit zero disables expiry.
func parseIndexRetention(w http.ResponseWriter, raw json.RawMessage) (*time.Duration, bool) {
	if raw == nil || string(raw) == "null" {
		return nil, true
	}
	var d config.Duration
	if err := json.Unmarshal(raw, &d); err != nil || d < 0 {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "retention must be a nonnegative duration such as 7d, 0 to keep all events, or null to use the server retention")
		return nil, false
	}
	span := d.Duration()
	return &span, true
}

// A null override inherits the server max_time_range. Explicit zero disables the limit.
func parseIndexMaxTimeRange(w http.ResponseWriter, raw json.RawMessage) (*time.Duration, bool) {
	if raw == nil || string(raw) == "null" {
		return nil, true
	}
	var d config.Duration
	if err := json.Unmarshal(raw, &d); err != nil || d < 0 {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "max_time_range must be a nonnegative duration such as 7d, 0 to allow any range, or null to use query.max_time_range")
		return nil, false
	}
	span := d.Duration()
	return &span, true
}

// handleCreateIndex creates an index with the settings of the body, or
// answers with the index when it exists with every setting the body gives.
// PUT /api/v1/indexes/{index}.
func (s *Server) handleCreateIndex(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeIngest, auth.ScopeAdmin) {
		return
	}
	index, ok := requirePathValue(r, w, "index")
	if !ok {
		return
	}
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	var req indexSettingsRequest
	if !decodeIndexSettings(w, r, &req) {
		return
	}
	retention, ok := parseIndexRetention(w, req.Retention)
	if !ok {
		return
	}
	maxTimeRange, ok := parseIndexMaxTimeRange(w, req.MaxTimeRange)
	if !ok {
		return
	}
	want := columnar.Settings{Retention: retention, MaxTimeRange: maxTimeRange, SortKey: req.SortKey, TimeFields: req.TimeFields, PartDictionary: req.PartDictionary, ZstdDict: req.ZstdDict, ZstdDictSize: int(req.ZstdDictSize),
		WordIndex: req.WordIndex, NgramFilter: req.NgramFilter, MaxColumns: req.MaxColumns, FoldIndexedAttributes: req.FoldIndexedAttributes}
	if req.RetentionSize != nil {
		size := req.RetentionSize.Int64()
		want.RetentionSize = &size
	}
	if req.Partition != nil {
		span, err := config.ParseDuration(*req.Partition)
		if err != nil || span <= 0 {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest,
				fmt.Sprintf("partition %q is not a positive span such as 1h or 1d", *req.Partition))

			return
		}
		want.Partition = span.Duration()
	}
	if req.Preset != "" {
		var err error
		want, err = columnar.ApplyPreset(req.Preset, want)
		if err != nil {
			s.respondIndexError(w, index, "create", err)
			return
		}
	}
	settings, created, err := s.db.CreateIndex(index, want)
	if err != nil {
		s.respondIndexError(w, index, "create", err)
		return
	}
	stats, ok := s.db.Index(index)
	if !ok {
		stats = columnar.IndexStats{Name: index, Settings: settings, Retention: settings.EffectiveRetention(s.dbCfg.Retention)}
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "index.create",
		Resource:   index,
		StatusCode: status,
	})
	respondData(w, status, indexEntry(stats))
}

// handleGetIndex describes an index with its settings.
// GET /api/v1/indexes/{index}.
func (s *Server) handleGetIndex(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery) {
		return
	}
	index, ok := requirePathValue(r, w, "index")
	if !ok {
		return
	}
	if !s.requireIndexRead(w, r, index) {
		return
	}
	s.respondIndex(w, index)
}

// PATCH /api/v1/indexes/{index} updates mutable settings (retention, max_time_range, and/or word_index).
func (s *Server) handlePatchIndex(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	index, ok := requirePathValue(r, w, "index")
	if !ok {
		return
	}
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	var req struct {
		Retention    json.RawMessage `json:"retention"`
		MaxTimeRange json.RawMessage `json:"max_time_range"`
		WordIndex    json.RawMessage `json:"word_index"`
	}
	if !decodeIndexSettings(w, r, &req) {
		return
	}
	if req.Retention == nil && req.MaxTimeRange == nil && req.WordIndex == nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "retention, max_time_range, or word_index is required")
		return
	}
	patch := columnar.SettingsPatch{
		SetRetention:    req.Retention != nil,
		SetMaxTimeRange: req.MaxTimeRange != nil,
	}
	if req.Retention != nil {
		patch.Retention, ok = parseIndexRetention(w, req.Retention)
		if !ok {
			return
		}
	}
	if req.MaxTimeRange != nil {
		patch.MaxTimeRange, ok = parseIndexMaxTimeRange(w, req.MaxTimeRange)
		if !ok {
			return
		}
	}
	if req.WordIndex != nil {
		if string(bytes.TrimSpace(req.WordIndex)) == "null" {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, "word_index must be true or false")
			return
		}
		var b bool
		if err := json.Unmarshal(req.WordIndex, &b); err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, "word_index must be true or false")
			return
		}
		patch.WordIndex = &b
	}
	found, err := s.db.UpdateIndexSettings(index, patch)
	if err != nil || !found {
		s.respondIndexError(w, index, "update", err)
		return
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "index.update",
		Resource:   index,
		StatusCode: http.StatusOK,
	})
	s.respondIndex(w, index)
}

// DELETE /api/v1/indexes/{index} removes the index, settings and events.
func (s *Server) handleDeleteIndex(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	index, ok := requirePathValue(r, w, "index")
	if !ok {
		return
	}
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	removed, found, err := s.db.DeleteIndex(index)
	if err != nil || !found {
		s.respondIndexError(w, index, "delete", err)
		return
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "index.delete",
		Resource:   index,
		StatusCode: http.StatusOK,
	})
	respondData(w, http.StatusOK, map[string]any{"index": index, "events": removed.Events, "bytes": removed.Bytes})
}

func (s *Server) respondIndex(w http.ResponseWriter, index string) {
	stats, ok := s.db.Index(index)
	if !ok {
		if uerr := s.db.UnavailableIndexError(index); uerr != nil {
			respondData(w, http.StatusOK, failedIndexEntry(columnar.UnavailableIndex{
				Name:  index,
				Error: unavailableCause(uerr),
			}))
			return
		}
		s.respondIndexError(w, index, "get", nil)
		return
	}
	respondData(w, http.StatusOK, indexEntry(stats))
}

// A missing index returns found=false without an error from the database.
func (s *Server) respondIndexError(w http.ResponseWriter, index, op string, err error) {
	switch {
	case err == nil, errors.Is(err, columnar.ErrNoIndex):
		respondError(w, ErrCodeNotFound, http.StatusNotFound, fmt.Sprintf("index %q not found", index))
	case errors.Is(err, columnar.ErrSettings), errors.Is(err, columnar.ErrIndexName):
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
	case errors.Is(err, columnar.ErrSettingsConflict):
		respondError(w, ErrCodeConflict, http.StatusConflict, err.Error(), WithSuggestion("Use PATCH to change retention, max_time_range, or word_index. Other settings require a new index."))
	case errors.Is(err, columnar.ErrIndexExists):
		respondError(w, ErrCodeConflict, http.StatusConflict, err.Error())
	case errors.Is(err, columnar.ErrIndexUnavailable):
		w.Header().Set("Retry-After", "5")
		respondError(w, ErrCodeIndexUnavailable, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, database.ErrLowSpace), errors.Is(err, columnar.ErrMaxIndexes):
		respondIngestError(w, err)
	case errors.Is(err, columnar.ErrClosed), errors.Is(err, colstore.ErrClosed):
		w.Header().Set("Retry-After", "5")
		respondError(w, ErrCodeShuttingDown, http.StatusServiceUnavailable, "server is shutting down")
	default:
		s.logger.Warn(op+" index failed", "index", index, "error", err)
		respondInternalError(w, op+" index failed: internal error")
	}
}
