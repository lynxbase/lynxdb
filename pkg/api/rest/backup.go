package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/backup"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

type backupRequest struct {
	Target         string   `json:"target"`
	Indexes        []string `json:"indexes,omitempty"`
	BackupID       string   `json:"backup_id,omitempty"`
	SyncBeforePin  *bool    `json:"sync_before_pin,omitempty"`
	Concurrency    int      `json:"concurrency,omitempty"`
	BandwidthLimit string   `json:"bandwidth_limit,omitempty"`
	BandwidthBytes int64    `json:"bandwidth_bytes,omitempty"`
	IncludeConfig  bool     `json:"include_config,omitempty"`
	Async          bool     `json:"async,omitempty"`
	Endpoint       string   `json:"endpoint,omitempty"`
	Region         string   `json:"region,omitempty"`
	ForcePathStyle bool     `json:"force_path_style,omitempty"`
}

type restoreRequest struct {
	Source         string            `json:"source"`
	Target         string            `json:"target,omitempty"` // alias for source
	BackupID       string            `json:"backup_id,omitempty"`
	Indexes        []string          `json:"indexes,omitempty"`
	Rename         map[string]string `json:"rename,omitempty"`
	As             string            `json:"as,omitempty"`
	Concurrency    int               `json:"concurrency,omitempty"`
	BandwidthLimit string            `json:"bandwidth_limit,omitempty"`
	BandwidthBytes int64             `json:"bandwidth_bytes,omitempty"`
	Async          bool              `json:"async,omitempty"`
	Endpoint       string            `json:"endpoint,omitempty"`
	Region         string            `json:"region,omitempty"`
	ForcePathStyle bool              `json:"force_path_style,omitempty"`
}

func decodeStrictJSON(w http.ResponseWriter, r *http.Request, dest any, label string) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dest); err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, "invalid "+label+" request: "+err.Error())
		return false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, "expected one JSON object")
		return false
	}
	return true
}

func (s *Server) buildBackupTarget(raw, endpoint, region string, forcePathStyle bool) (backup.Target, error) {
	tgt, err := backup.ParseTarget(raw)
	if err != nil {
		return backup.Target{}, err
	}
	if tgt.S3Prefix != "" {
		cfg := s3.Config{
			URI:             tgt.S3Prefix,
			Endpoint:        s.storageCfg.ObjectStore.Endpoint,
			Region:          s.storageCfg.ObjectStore.Region,
			ForcePathStyle:  s.storageCfg.ObjectStore.ForcePathStyle,
			Anonymous:       s.storageCfg.ObjectStore.Anonymous,
			AccessKeyID:     s.storageCfg.ObjectStore.AccessKeyID,
			SecretAccessKey: s.storageCfg.ObjectStore.SecretAccessKey,
		}
		if endpoint != "" {
			cfg.Endpoint = endpoint
		}
		if region != "" {
			cfg.Region = region
		}
		if forcePathStyle {
			cfg.ForcePathStyle = true
		}
		tgt.S3Config = &cfg
	}
	return tgt, nil
}

func (s *Server) collectConfigFiles() []backup.ConfigFile {
	if s.dbCfg.DataDir == "" {
		return nil
	}
	var out []backup.ConfigFile
	out = append(out,
		backup.ConfigFile{RelName: "auth/keys.json", SrcPath: filepath.Join(s.dbCfg.DataDir, "auth", "keys.json")},
		backup.ConfigFile{RelName: "tls/server.crt", SrcPath: filepath.Join(s.dbCfg.DataDir, "tls", "server.crt")},
		backup.ConfigFile{RelName: "tls/server.key", SrcPath: filepath.Join(s.dbCfg.DataDir, "tls", "server.key")},
		backup.ConfigFile{RelName: "config.yaml", SrcPath: filepath.Join(s.dbCfg.DataDir, "config.yaml")},
	)
	s.cfgMu.RLock()
	if s.runtimeCfg != nil {
		if s.runtimeCfg.TLS.CertFile != "" {
			out = append(out, backup.ConfigFile{RelName: "tls/custom.crt", SrcPath: s.runtimeCfg.TLS.CertFile})
		}
		if s.runtimeCfg.TLS.KeyFile != "" {
			out = append(out, backup.ConfigFile{RelName: "tls/custom.key", SrcPath: s.runtimeCfg.TLS.KeyFile})
		}
	}
	s.cfgMu.RUnlock()
	return out
}

func parseBandwidthBytes(limitStr string, rawBytes int64) (int64, error) {
	if rawBytes > 0 {
		return rawBytes, nil
	}
	limitStr = strings.TrimSpace(limitStr)
	if limitStr == "" {
		return 0, nil
	}
	bs, err := config.ParseByteSize(limitStr)
	if err != nil {
		return 0, fmt.Errorf("invalid bandwidth_limit %q: %w", limitStr, err)
	}
	return int64(bs), nil
}

func (s *Server) handleCreateBackup(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	var req backupRequest
	if !decodeStrictJSON(w, r, &req, "backup") {
		return
	}
	if p := s.requestPrincipal(r); p != nil && p.HasReadRestriction() {
		if len(req.Indexes) == 0 {
			for _, name := range s.db.Names() {
				if p.CanReadIndex(name) {
					req.Indexes = append(req.Indexes, name)
				}
			}
		} else {
			for _, name := range req.Indexes {
				if !s.requireIndexRead(w, r, name) {
					return
				}
			}
		}
	}
	tgt, err := s.buildBackupTarget(req.Target, req.Endpoint, req.Region, req.ForcePathStyle)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	bw, err := parseBandwidthBytes(req.BandwidthLimit, req.BandwidthBytes)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	syncBeforePin := true
	if req.SyncBeforePin != nil {
		syncBeforePin = *req.SyncBeforePin
	}
	opts := backup.Options{
		Indexes:        req.Indexes,
		BackupID:       req.BackupID,
		SyncBeforePin:  syncBeforePin,
		Concurrency:    req.Concurrency,
		BandwidthBytes: bw,
		IncludeConfig:  req.IncludeConfig,
	}
	var cfgFiles []backup.ConfigFile
	if opts.IncludeConfig {
		cfgFiles = s.collectConfigFiles()
	}

	async := req.Async || strings.EqualFold(r.URL.Query().Get("async"), "true")
	if async {
		job := s.db.StartBackupJob(tgt, opts, cfgFiles)
		respondData(w, http.StatusAccepted, formatStorageJob(job.Status()))
		return
	}

	started := time.Now()
	sum, err := s.db.Backup(r.Context(), tgt, opts, cfgFiles)
	elapsed := time.Since(started)
	if err != nil {
		s.promMetrics.ObserveBackup(elapsed, 0, 0, err)
		s.respondBackupError(w, "backup", err)
		return
	}
	s.promMetrics.ObserveBackup(elapsed, sum.BytesCopied, sum.BytesReused, nil)
	respondData(w, http.StatusOK, sum)
}

func (s *Server) handleListBackups(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	targetRaw := strings.TrimSpace(r.URL.Query().Get("target"))
	jobs := s.db.StorageJobs()
	jobList := make([]map[string]any, 0, len(jobs))
	for _, j := range jobs {
		jobList = append(jobList, formatStorageJob(j.Status()))
	}

	resp := map[string]any{
		"jobs": jobList,
	}
	if targetRaw != "" {
		tgt, err := s.buildBackupTarget(
			targetRaw,
			r.URL.Query().Get("endpoint"),
			r.URL.Query().Get("region"),
			strings.EqualFold(r.URL.Query().Get("force_path_style"), "true"),
		)
		if err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
			return
		}
		manifests, err := s.db.ListBackups(r.Context(), tgt)
		if err != nil {
			s.respondBackupError(w, "list backups", err)
			return
		}
		if manifests == nil {
			manifests = []backup.Manifest{}
		}
		resp["backups"] = manifests
	}
	respondData(w, http.StatusOK, resp)
}

func (s *Server) handleGetBackupJob(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	jobID, ok := requirePathValue(r, w, "id")
	if !ok {
		return
	}
	job, ok := s.db.StorageJob(jobID)
	if !ok {
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "backup/restore job not found")
		return
	}
	respondData(w, http.StatusOK, formatStorageJob(job.Status()))
}

func (s *Server) handleCancelBackupJob(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	jobID, ok := requirePathValue(r, w, "id")
	if !ok {
		return
	}
	job, ok := s.db.StorageJob(jobID)
	if !ok {
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "backup/restore job not found")
		return
	}
	job.Cancel()
	select {
	case <-job.Done():
	case <-r.Context().Done():
		return
	case <-time.After(time.Second):
	}
	st := job.Status()
	out := formatStorageJob(st)
	out["canceled"] = st.State == database.JobCanceled
	respondData(w, http.StatusOK, out)
}

func (s *Server) handleRestore(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	var req restoreRequest
	if !decodeStrictJSON(w, r, &req, "restore") {
		return
	}
	if p := s.requestPrincipal(r); p != nil && len(p.Indexes.Write) > 0 {
		for _, name := range req.Indexes {
			target := name
			if renamed, ok := req.Rename[name]; ok && renamed != "" {
				target = renamed
			}
			if !s.requireIndexWrite(w, r, target) {
				return
			}
		}
		if req.As != "" && !s.requireIndexWrite(w, r, req.As) {
			return
		}
	}
	source := strings.TrimSpace(req.Source)
	if source == "" {
		source = strings.TrimSpace(req.Target)
	}
	tgt, err := s.buildBackupTarget(source, req.Endpoint, req.Region, req.ForcePathStyle)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	bw, err := parseBandwidthBytes(req.BandwidthLimit, req.BandwidthBytes)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}

	rename := req.Rename
	if req.As != "" {
		if len(req.Indexes) != 1 {
			// If backup contains a single index, handle single-index rename cleanly.
			manifests, lerr := s.db.ListBackups(r.Context(), tgt)
			if lerr != nil {
				s.respondBackupError(w, "restore", lerr)
				return
			}
			if len(manifests) == 0 {
				respondError(w, ErrCodeNotFound, http.StatusNotFound, backup.ErrBackupNotFound.Error())
				return
			}
			chosen := manifests[0]
			if req.BackupID != "" {
				found := false
				for _, m := range manifests {
					if m.BackupID == req.BackupID {
						chosen = m
						found = true
						break
					}
				}
				if !found {
					respondError(w, ErrCodeNotFound, http.StatusNotFound, fmt.Sprintf("%s: %s", backup.ErrBackupNotFound, req.BackupID))
					return
				}
			}
			if len(chosen.Indexes) != 1 {
				respondError(w, ErrCodeValidationError, http.StatusBadRequest, "as/--as requires selecting a single index when the backup contains multiple indexes")
				return
			}
			req.Indexes = []string{chosen.Indexes[0].Name}
		}
		if rename == nil {
			rename = make(map[string]string, 1)
		}
		rename[req.Indexes[0]] = req.As
	}

	opts := backup.RestoreOptions{
		BackupID:       req.BackupID,
		Indexes:        req.Indexes,
		Rename:         rename,
		Concurrency:    req.Concurrency,
		BandwidthBytes: bw,
	}

	async := req.Async || strings.EqualFold(r.URL.Query().Get("async"), "true")
	if async {
		job := s.db.StartRestoreJob(tgt, opts)
		respondData(w, http.StatusAccepted, formatStorageJob(job.Status()))
		return
	}

	started := time.Now()
	sum, err := s.db.Restore(r.Context(), tgt, opts)
	elapsed := time.Since(started)
	if err != nil {
		s.promMetrics.ObserveRestore(elapsed, 0, err)
		s.respondBackupError(w, "restore", err)
		return
	}
	s.promMetrics.ObserveRestore(elapsed, sum.BytesRestored, nil)
	respondData(w, http.StatusOK, sum)
}

func formatStorageJob(st database.StorageJobStatus) map[string]any {
	out := map[string]any{
		"type":       "storage_job",
		"job_id":     st.ID,
		"kind":       string(st.Kind),
		"status":     string(st.State),
		"created_at": st.Started.UTC(),
		"progress":   st.Progress,
	}
	if !st.Finished.IsZero() {
		out["completed_at"] = st.Finished.UTC()
	}
	if st.Backup != nil {
		out["backup"] = st.Backup
	}
	if st.Restore != nil {
		out["restore"] = st.Restore
	}
	if st.Err != nil {
		out["error"] = map[string]any{
			"code":    string(backupErrorCode(st.Err)),
			"message": st.Err.Error(),
		}
	}
	return out
}

func backupErrorCode(err error) ErrorCode {
	switch {
	case errors.Is(err, columnar.ErrIndexExists):
		return ErrCodeConflict
	case errors.Is(err, backup.ErrInvalidTarget), errors.Is(err, backup.ErrInvalidName),
		errors.Is(err, columnar.ErrIndexName), errors.Is(err, columnar.ErrSettings):
		return ErrCodeValidationError
	case errors.Is(err, backup.ErrBackupNotFound), errors.Is(err, backup.ErrIndexNotInBackup), errors.Is(err, columnar.ErrNoIndex):
		return ErrCodeNotFound
	case errors.Is(err, columnar.ErrIndexUnavailable):
		return ErrCodeIndexUnavailable
	case errors.Is(err, colstore.ErrS3Unavailable):
		return ErrCodeS3Unavailable
	case errors.Is(err, database.ErrLowSpace):
		return ErrCodeLowSpace
	case errors.Is(err, columnar.ErrMaxIndexes):
		return ErrCodeTooManyRequests
	case errors.Is(err, columnar.ErrClosed), errors.Is(err, colstore.ErrClosed):
		return ErrCodeShuttingDown
	default:
		return ErrCodeInternalError
	}
}

func (s *Server) respondBackupError(w http.ResponseWriter, op string, err error) {
	switch {
	case errors.Is(err, columnar.ErrIndexExists):
		respondError(w, ErrCodeConflict, http.StatusConflict, err.Error(),
			WithSuggestion("Delete the existing index first or pass rename/--as to restore under a new name."))
	case errors.Is(err, backup.ErrInvalidTarget), errors.Is(err, backup.ErrInvalidName),
		errors.Is(err, columnar.ErrIndexName), errors.Is(err, columnar.ErrSettings):
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
	case errors.Is(err, backup.ErrBackupNotFound), errors.Is(err, backup.ErrIndexNotInBackup), errors.Is(err, columnar.ErrNoIndex):
		respondError(w, ErrCodeNotFound, http.StatusNotFound, err.Error())
	case errors.Is(err, backup.ErrCorruptBackup):
		respondError(w, ErrCodeValidationError, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, columnar.ErrIndexUnavailable):
		w.Header().Set("Retry-After", "5")
		respondError(w, ErrCodeIndexUnavailable, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, colstore.ErrS3Unavailable):
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeS3Unavailable, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, database.ErrLowSpace), errors.Is(err, columnar.ErrMaxIndexes):
		respondIngestError(w, err)
	case errors.Is(err, columnar.ErrClosed), errors.Is(err, colstore.ErrClosed):
		w.Header().Set("Retry-After", "5")
		respondError(w, ErrCodeShuttingDown, http.StatusServiceUnavailable, "server is shutting down")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		respondError(w, ErrCodeInvalidRequest, http.StatusRequestTimeout, err.Error())
	default:
		s.logger.Warn(op+" failed", "error", err)
		respondInternalError(w, op+" failed: "+err.Error())
	}
}
