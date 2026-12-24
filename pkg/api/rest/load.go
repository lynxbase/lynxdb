package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/load"
)

func (s *Server) handleCreateLoad(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeIngest) {
		return
	}
	if s.loadManager == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "load manager not initialized")
		return
	}
	var spec load.SourceSpec
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, fmt.Sprintf("invalid load request body: %v", err))
		return
	}

	targetIndex := spec.Index
	if targetIndex == "" {
		targetIndex = database.DefaultSource
	}
	if !s.requireIndexWrite(w, r, targetIndex) {
		return
	}

	var principal auth.KeyInfo
	if key := auth.KeyInfoFromContext(r.Context()); key != nil {
		principal = *key
	}

	snap, err := s.loadManager.Submit(r.Context(), principal, spec)
	if err != nil {
		s.respondLoadError(w, err)
		return
	}
	respondData(w, http.StatusAccepted, snap)
}

func (s *Server) handleGetLoad(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeIngest, auth.ScopeAdmin) {
		return
	}
	if s.loadManager == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "load manager not initialized")
		return
	}
	id, ok := requirePathValue(r, w, "id")
	if !ok {
		return
	}
	snap, found := s.loadManager.Get(id)
	if !found {
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "load job not found")
		return
	}
	if !s.canAccessLoadJob(r, snap) {
		respondError(w, ErrCodeForbidden, http.StatusForbidden, "cannot access another key's load job")
		return
	}
	respondData(w, http.StatusOK, snap)
}

func (s *Server) handleCancelLoad(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeIngest, auth.ScopeAdmin) {
		return
	}
	if s.loadManager == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "load manager not initialized")
		return
	}
	id, ok := requirePathValue(r, w, "id")
	if !ok {
		return
	}
	snap, found := s.loadManager.Get(id)
	if !found {
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "load job not found")
		return
	}
	if !s.canAccessLoadJob(r, snap) {
		respondError(w, ErrCodeForbidden, http.StatusForbidden, "cannot cancel another key's load job")
		return
	}
	updated, err := s.loadManager.Cancel(id)
	if err != nil {
		s.respondLoadError(w, err)
		return
	}
	respondData(w, http.StatusOK, updated)
}

func (s *Server) handleListLoads(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeIngest, auth.ScopeAdmin) {
		return
	}
	if s.loadManager == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "load manager not initialized")
		return
	}
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	if status != "" {
		switch strings.ToLower(status) {
		case string(load.StatusRunning), string(load.StatusCanceling),
			string(load.StatusDone), string(load.StatusError), string(load.StatusCanceled):
		default:
			respondError(w, ErrCodeValidationError, http.StatusBadRequest,
				fmt.Sprintf("invalid status %q; expected running, canceling, done, error, or canceled", status))
			return
		}
	}
	all := s.loadManager.List(status)
	visible := make([]*load.JobSnapshot, 0, len(all))
	for _, snap := range all {
		if s.canAccessLoadJob(r, snap) {
			visible = append(visible, snap)
		}
	}
	respondData(w, http.StatusOK, map[string]any{"jobs": visible})
}

func (s *Server) handlePruneLoadLedger(w http.ResponseWriter, r *http.Request) {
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
	olderThan := s.ingestCfg.Load.LedgerRetention.Duration()
	if raw := strings.TrimSpace(r.URL.Query().Get("older_than")); raw != "" {
		d, err := config.ParseDuration(raw)
		if err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, fmt.Sprintf("invalid older_than duration: %v", err))
			return
		}
		olderThan = time.Duration(d)
	}
	pruned, err := s.db.PruneLoadLedger(index, olderThan)
	if err != nil {
		respondIngestError(w, err)
		return
	}
	respondData(w, http.StatusOK, map[string]any{
		"index":  index,
		"pruned": pruned,
	})
}

func (s *Server) canAccessLoadJob(r *http.Request, snap *load.JobSnapshot) bool {
	if !s.authEnabled() {
		return true
	}
	p := auth.PrincipalFromContext(r.Context())
	if p == nil {
		return false
	}
	if (p.IsRoot || (p.Allows(auth.ScopeAdmin) && !p.HasIndexRestriction())) || snap.KeyID == "" {
		return true
	}
	return p.ID == snap.KeyID
}

func (s *Server) respondLoadError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, load.ErrForbidden):
		respondError(w, ErrCodeForbidden, http.StatusForbidden, err.Error())
	case errors.Is(err, load.ErrInvalidSpec), errors.Is(err, load.ErrNoMatch):
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
	case errors.Is(err, load.ErrJobNotFound):
		respondError(w, ErrCodeNotFound, http.StatusNotFound, err.Error())
	case errors.Is(err, load.ErrLedgerConflict):
		respondError(w, ErrCodeConflict, http.StatusConflict, err.Error())
	case errors.Is(err, load.ErrTooManyJobs):
		respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, err.Error())
	default:
		respondIngestError(w, err)
	}
}
