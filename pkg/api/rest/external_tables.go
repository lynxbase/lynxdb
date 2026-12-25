package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/lake"
	lakecatalog "github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/load"
)

func (s *Server) handleCreateExternalTable(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeIngest, auth.ScopeAdmin) {
		return
	}
	if s.lakeCatalog == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "external table catalog not initialized")
		return
	}
	var spec lake.ExternalTableSpec
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, fmt.Sprintf("invalid external table body: %v", err))
		return
	}

	if spec.Name != "" && !s.requireIndexWrite(w, r, spec.Name) {
		return
	}

	var principal auth.KeyInfo
	if key := auth.KeyInfoFromContext(r.Context()); key != nil {
		principal = *key
	}

	created, err := s.lakeCatalog.Register(r.Context(), principal, spec)
	if err != nil {
		s.respondExternalTableError(w, err)
		return
	}
	respondData(w, http.StatusCreated, created)
}

func (s *Server) handleListExternalTables(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeIngest, auth.ScopeAdmin) {
		return
	}
	if s.lakeCatalog == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "external table catalog not initialized")
		return
	}
	all := s.lakeCatalog.List()
	tables := make([]lake.ExternalTableSpec, 0, len(all))
	for _, t := range all {
		if s.canReadIndex(r, t.Name) {
			tables = append(tables, t)
		}
	}
	respondData(w, http.StatusOK, map[string]any{"tables": tables})
}

func (s *Server) handleDeleteExternalTable(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	if s.lakeCatalog == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "external table catalog not initialized")
		return
	}
	name, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}
	if !s.requireIndexWrite(w, r, name) {
		return
	}
	if err := s.lakeCatalog.Delete(name); err != nil {
		s.respondExternalTableError(w, err)
		return
	}
	respondData(w, http.StatusOK, map[string]any{"deleted": name})
}

func (s *Server) respondExternalTableError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, load.ErrForbidden):
		respondError(w, ErrCodeForbidden, http.StatusForbidden, err.Error())
	case errors.Is(err, lake.ErrTableExists):
		respondError(w, ErrCodeConflict, http.StatusConflict, err.Error())
	case errors.Is(err, lake.ErrTableNotFound), errors.Is(err, lakecatalog.ErrTableNotFound), errors.Is(err, lakecatalog.ErrSnapshotNotFound):
		respondError(w, ErrCodeNotFound, http.StatusNotFound, err.Error())
	case errors.Is(err, lake.ErrInvalidTable), errors.Is(err, lake.ErrUnsupportedFormat),
		errors.Is(err, load.ErrInvalidSpec), errors.Is(err, load.ErrNoMatch):
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
	default:
		respondIngestError(w, err)
	}
}
