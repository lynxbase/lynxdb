package rest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
)

func (s *Server) handleListPartitions(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	index := r.PathValue("index")
	if !s.requireIndexRead(w, r, index) {
		return
	}
	parts, err := s.db.ListPartitions(r.Context(), index)
	s.partitionResponse(w, map[string]any{"partitions": parts}, err)
}

func (s *Server) handleDropPartition(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	index := r.PathValue("index")
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	start, ok := partitionStart(w, r)
	if !ok {
		return
	}
	p, err := s.db.DropPartition(r.Context(), index, start)
	if err == nil {
		s.emitAudit(r.Context(), r, auth.AuditEvent{Action: "partition.drop", Resource: index, StatusCode: http.StatusOK})
	}
	s.partitionResponse(w, p, err)
}

func (s *Server) handleDetachPartition(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	index := r.PathValue("index")
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	start, ok := partitionStart(w, r)
	if !ok {
		return
	}
	var dest struct {
		To string `json:"to"`
	}
	if !decodeArchiveRequest(w, r, &dest) {
		return
	}
	p, err := s.db.DetachPartition(r.Context(), index, start, dest.To)
	if err == nil {
		s.emitAudit(r.Context(), r, auth.AuditEvent{Action: "partition.detach", Resource: index, StatusCode: http.StatusOK})
	}
	s.partitionResponse(w, p, err)
}

func (s *Server) handleAttachPartition(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	index := r.PathValue("index")
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	var src struct {
		From string `json:"from"`
	}
	if !decodeArchiveRequest(w, r, &src) {
		return
	}
	p, err := s.db.AttachPartition(r.Context(), index, src.From)
	if err == nil {
		s.emitAudit(r.Context(), r, auth.AuditEvent{Action: "partition.attach", Resource: index, StatusCode: http.StatusOK})
	}
	s.partitionResponse(w, p, err)
}

func (s *Server) handleMovePartition(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	index := r.PathValue("index")
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	start, ok := partitionStart(w, r)
	if !ok {
		return
	}
	var req struct {
		Tier string `json:"tier"`
	}
	if !decodeArchiveRequest(w, r, &req) {
		return
	}
	var target manifest.Location
	switch req.Tier {
	case "cold_local":
		target = manifest.LocationLocalCold
	case "hot":
		target = manifest.LocationLocal
	case "s3":
		target = manifest.LocationS3
	default:
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, `tier must be "cold_local", "hot", or "s3"`)
		return
	}
	p, err := s.db.MovePartition(r.Context(), index, start, target)
	if err == nil {
		s.emitAudit(r.Context(), r, auth.AuditEvent{Action: "partition.move", Resource: index, StatusCode: http.StatusOK})
	}
	s.partitionResponse(w, p, err)
}

func parseColdOnMissing(mode string) colstore.ColdVolumePolicy {
	if mode == "set_aside" {
		return colstore.ColdOnMissingSetAside
	}
	return colstore.ColdOnMissingFail
}

func partitionStart(w http.ResponseWriter, r *http.Request) (time.Time, bool) {
	value := r.PathValue("start")
	t, err := time.Parse(time.DateOnly, value)
	if err != nil {
		t, err = time.Parse(time.RFC3339Nano, value)
	}
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "start must be a UTC date or RFC3339 timestamp")
		return time.Time{}, false
	}
	return t.UTC(), true
}

func decodeArchiveRequest(w http.ResponseWriter, r *http.Request, dest any) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dest); err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, "invalid archive request: "+err.Error())
		return false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, "expected one JSON object")
		return false
	}
	return true
}

func (s *Server) partitionResponse(w http.ResponseWriter, data any, err error) {
	switch {
	case err == nil:
		respondData(w, http.StatusOK, data)
	case errors.Is(err, colstore.ErrPartitionNotFound), errors.Is(err, columnar.ErrNoIndex):
		respondError(w, ErrCodeNotFound, http.StatusNotFound, err.Error())
	case errors.Is(err, colstore.ErrPartitionExists), errors.Is(err, colstore.ErrIncompatibleArchive), errors.Is(err, colstore.ErrArchiveExists):
		respondError(w, ErrCodeConflict, http.StatusConflict, err.Error())
	case errors.Is(err, colstore.ErrInvalidPartition), errors.Is(err, colstore.ErrInvalidArchive), errors.Is(err, colstore.ErrInvalidTier), errors.Is(err, colstore.ErrColdVolumeNotConfigured):
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
	case errors.Is(err, colstore.ErrColdVolumeUnavailable):
		respondError(w, ErrCodeInternalError, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, colstore.ErrS3Unavailable):
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeS3Unavailable, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, columnar.ErrIndexUnavailable):
		w.Header().Set("Retry-After", "5")
		respondError(w, ErrCodeIndexUnavailable, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, database.ErrLowSpace):
		respondIngestError(w, err)
		return
	case errors.Is(err, columnar.ErrClosed), errors.Is(err, colstore.ErrClosed):
		w.Header().Set("Retry-After", "5")
		respondError(w, ErrCodeShuttingDown, http.StatusServiceUnavailable, "server is shutting down")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		respondError(w, ErrCodeInvalidRequest, http.StatusRequestTimeout, err.Error())
	default:
		s.logger.Warn("partition operation failed", "error", err)
		respondInternalError(w, "partition operation failed: internal error")
	}
}
