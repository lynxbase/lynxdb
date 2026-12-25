package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
)

func (s *Server) lakeBaseDataDir() string {
	if strings.TrimSpace(s.dbCfg.DataDir) != "" {
		return s.dbCfg.DataDir
	}

	return s.ephemeralLakeDir
}

func (s *Server) requireLakeIndexerManager(w http.ResponseWriter) (*indexer.LakeIndexerManager, bool) {
	if s.lakeIndexerMgr == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "lake indexer manager not initialized")

		return nil, false
	}

	return s.lakeIndexerMgr, true
}

// GET /api/v1/lake/indexers (requires admin or query scope).
func (s *Server) handleListLakeIndexers(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin, auth.ScopeQuery) {
		return
	}
	mgr, ok := s.requireLakeIndexerManager(w)
	if !ok {
		return
	}
	list := mgr.List()
	if list == nil {
		list = []indexer.WorkerSnapshot{}
	}
	respondData(w, http.StatusOK, map[string]any{"indexers": list})
}

// GET /api/v1/lake/indexers/{name} (requires admin or query scope).
func (s *Server) handleGetLakeIndexer(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin, auth.ScopeQuery) {
		return
	}
	mgr, ok := s.requireLakeIndexerManager(w)
	if !ok {
		return
	}
	name, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}
	snap, found := mgr.Get(name)
	if !found {
		respondError(w, ErrCodeNotFound, http.StatusNotFound, fmt.Sprintf("lake indexer %q not found", name))

		return
	}
	respondData(w, http.StatusOK, snap)
}

// PUT /api/v1/lake/indexers/{name} (requires admin scope).
func (s *Server) handleUpsertLakeIndexer(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	mgr, ok := s.requireLakeIndexerManager(w)
	if !ok {
		return
	}
	name, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}

	var spec config.LakeIndexerConfig
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	if err := dec.Decode(&spec); err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, fmt.Sprintf("invalid lake indexer body: %v", err))

		return
	}
	if spec.Name == "" {
		spec.Name = name
	} else if spec.Name != name {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest,
			fmt.Sprintf("body name %q does not match path parameter %q", spec.Name, name))

		return
	}

	snap, created, err := mgr.UpsertDynamic(r.Context(), spec)
	if err != nil {
		s.respondLakeIndexerError(w, err)

		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "lake.indexer.upsert",
		Resource:   name,
		StatusCode: status,
	})
	respondData(w, status, snap)
}

// DELETE /api/v1/lake/indexers/{name} (requires admin scope).
func (s *Server) handleDeleteLakeIndexer(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	mgr, ok := s.requireLakeIndexerManager(w)
	if !ok {
		return
	}
	name, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}
	if err := mgr.DeleteDynamic(r.Context(), name, false); err != nil {
		s.respondLakeIndexerError(w, err)

		return
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "lake.indexer.delete",
		Resource:   name,
		StatusCode: http.StatusOK,
	})
	respondData(w, http.StatusOK, map[string]any{"deleted": name})
}

// POST /api/v1/lake/indexers/{name}/pause (requires admin scope).
func (s *Server) handlePauseLakeIndexer(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	mgr, ok := s.requireLakeIndexerManager(w)
	if !ok {
		return
	}
	name, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}
	snap, err := mgr.Pause(name)
	if err != nil {
		s.respondLakeIndexerError(w, err)

		return
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "lake.indexer.pause",
		Resource:   name,
		StatusCode: http.StatusOK,
	})
	respondData(w, http.StatusOK, snap)
}

// POST /api/v1/lake/indexers/{name}/resume (requires admin scope).
func (s *Server) handleResumeLakeIndexer(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	mgr, ok := s.requireLakeIndexerManager(w)
	if !ok {
		return
	}
	name, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}
	snap, err := mgr.Resume(name)
	if err != nil {
		s.respondLakeIndexerError(w, err)

		return
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "lake.indexer.resume",
		Resource:   name,
		StatusCode: http.StatusOK,
	})
	respondData(w, http.StatusOK, snap)
}

// POST /api/v1/lake/indexers/{name}/flush (requires admin scope).
func (s *Server) handleFlushLakeIndexer(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	mgr, ok := s.requireLakeIndexerManager(w)
	if !ok {
		return
	}
	name, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}
	snap, err := mgr.Flush(r.Context(), name)
	if err != nil {
		s.respondLakeIndexerError(w, err)

		return
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "lake.indexer.flush",
		Resource:   name,
		StatusCode: http.StatusOK,
	})
	respondData(w, http.StatusOK, snap)
}

// POST /api/v1/lake/indexers/{name}/backfill (requires admin scope).
func (s *Server) handleBackfillLakeIndexer(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	mgr, ok := s.requireLakeIndexerManager(w)
	if !ok {
		return
	}
	name, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}
	summary, err := mgr.Backfill(r.Context(), name)
	if err != nil {
		s.respondLakeIndexerError(w, err)

		return
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "lake.indexer.backfill",
		Resource:   name,
		StatusCode: http.StatusOK,
	})
	respondData(w, http.StatusOK, summary)
}

func (s *Server) respondLakeIndexerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, indexer.ErrIndexerNotFound):
		respondError(w, ErrCodeNotFound, http.StatusNotFound, err.Error())
	case errors.Is(err, indexer.ErrIndexerExists), errors.Is(err, indexer.ErrIndexerReadOnly):
		respondError(w, ErrCodeConflict, http.StatusConflict, err.Error())
	case errors.Is(err, indexer.ErrInvalidIndexer):
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
	default:
		respondError(w, ErrCodeInternalError, http.StatusInternalServerError, err.Error())
	}
}
