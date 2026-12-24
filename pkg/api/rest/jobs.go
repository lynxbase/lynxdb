package rest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/encode"
)

func normalizeJobStatusFilter(raw string) (database.JobState, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return "", nil
	case "queued":
		return database.JobQueued, nil
	case "canceling":
		return database.JobCanceling, nil
	case "running":
		return database.JobRunning, nil
	case "done":
		return database.JobDone, nil
	case "error":
		return database.JobFailed, nil
	case "canceled":
		return database.JobCanceled, nil
	default:
		return "", fmt.Errorf("invalid job status %q; expected one of queued, running, canceling, done, error, canceled", raw)
	}
}

func (s *Server) jobResultLimit() int {
	if limit := s.currentQueryConfig().DefaultResultLimit; limit > 0 {
		return limit
	}

	return defaultResultLimit
}

func jobError(err error, restricted bool) map[string]interface{} {
	code, _ := queryErrorCode(err)

	return map[string]interface{}{"code": string(code), "message": queryErrorMessage(code, err, restricted)}
}

func (s *Server) keyNameForID(keyID string) string {
	if s.keyStore == nil || keyID == "" {
		return ""
	}
	_, name := s.keyStore.KeyMaxConcurrent(keyID)
	return name
}

// handleGetJob returns the state of a job and, once it is done, its result.
// A job whose request took the whole answer keeps no result; it is
// reported done without one.
func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	defer s.recoverQuery(w)
	if !s.requireScope(w, r, auth.ScopeQuery) {
		return
	}
	jobID, ok := requirePathValue(r, w, "id")
	if !ok {
		return
	}
	job, ok := s.db.Job(jobID)
	if !ok {
		if ljob, lok := s.getLakeJob(jobID); lok && ljob.policyID == requestPolicy(r).ID() {
			if !s.canReadJob(r, ljob.keyID) {
				respondError(w, ErrCodeForbidden, http.StatusForbidden, "cannot access another key's job")
				return
			}
			s.respondLakeJob(w, ljob)

			return
		}
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "job not found")

		return
	}
	if job.PolicyID != requestPolicy(r).ID() {
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "job not found")

		return
	}
	if !s.canReadJob(r, job.KeyID) {
		respondError(w, ErrCodeForbidden, http.StatusForbidden, "cannot access another key's query job")

		return
	}

	w.Header().Set("X-Query-ID", job.ID)
	st, res := job.StatusAndResult()
	data := map[string]interface{}{
		"type":          "job",
		"job_id":        st.ID,
		"status":        string(st.State),
		"query":         st.Query,
		"created_at":    st.Started.UTC(),
		"queue_wait_ms": st.QueueWait.Milliseconds(),
	}
	if st.KeyID != "" {
		data["key_id"] = st.KeyID
		if name := s.keyNameForID(st.KeyID); name != "" {
			data["key_name"] = name
		}
	}
	completedAt := st.Finished
	if completedAt.IsZero() {
		completedAt = st.Started.Add(st.Elapsed)
	}
	switch st.State {
	case database.JobQueued, database.JobRunning, database.JobCanceling:
		data["progress"] = jobProgress(st)
		respondData(w, http.StatusOK, data, WithQueryID(st.ID))
	case database.JobFailed, database.JobCanceled:
		data["completed_at"] = completedAt.UTC()
		data["error"] = jobError(st.Err, job.PolicyID != [32]byte{})
		respondData(w, http.StatusOK, data, WithQueryID(st.ID), WithTook(st.Elapsed))
	default:
		data["completed_at"] = completedAt.UTC()
		meta := []MetaOpt{WithTook(st.Elapsed), WithQueryID(st.ID), WithRowCount(st.Rows, st.RowsPartial)}
		if res != nil {
			buf := encode.GetBuffer()
			defer encode.PutBuffer(buf)
			buf.B = appendResultData(buf.B, res, DetectResultType(job.Plan), s.jobResultLimit(), 0)
			data["results"] = json.RawMessage(buf.B)
			meta = append(meta, WithWarnings(res.Warnings))
		}
		if ioSt := job.IOStats(); ioSt != nil && !ioSt.Empty() {
			meta = append(meta, WithIOStats(ioSt.Snapshot()))
		}
		respondData(w, http.StatusOK, data, meta...)
	}
}

// handleCancelJob cancels a running job.
func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin, auth.ScopeQuery) {
		return
	}
	jobID, ok := requirePathValue(r, w, "id")
	if !ok {
		return
	}
	job, ok := s.db.Job(jobID)
	if !ok {
		if ljob, lok := s.getLakeJob(jobID); lok {
			s.handleCancelLakeJob(w, r, ljob)

			return
		}
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "job not found")
		return
	}
	// Cancel returns no query text or rows. Ownership follows the key even
	// when the submission narrowed its policy for this request.
	if !s.canCancelJob(r, job.KeyID) {
		respondError(w, ErrCodeForbidden, http.StatusForbidden, "cannot cancel another key's query")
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
	data := map[string]interface{}{
		"job_id":   jobID,
		"status":   string(st.State),
		"canceled": st.State == database.JobCanceled,
	}
	if st.State != database.JobCanceling && st.State != database.JobQueued {
		completedAt := st.Finished
		if completedAt.IsZero() {
			completedAt = st.Started.Add(st.Elapsed)
		}
		data["completed_at"] = completedAt.UTC()
	}
	respondData(w, http.StatusOK, data)
}

// handleListJobs lists the jobs the database keeps, the latest first.
func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery) {
		return
	}
	state, err := normalizeJobStatusFilter(r.URL.Query().Get("status"))
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())

		return
	}
	entries := []map[string]interface{}{}
	policy := requestPolicy(r)
	for _, job := range s.db.Jobs() {
		if job.PolicyID != policy.ID() {
			continue
		}
		if !s.canReadJob(r, job.KeyID) {
			continue
		}
		st := job.Status()
		if state != "" && st.State != state {
			continue
		}
		entry := map[string]interface{}{
			"job_id": st.ID, "query": st.Query,
			"status": string(st.State), "created_at": st.Started.UTC(),
			"queue_wait_ms": st.QueueWait.Milliseconds(),
		}
		if st.KeyID != "" {
			entry["key_id"] = st.KeyID
			if name := s.keyNameForID(st.KeyID); name != "" {
				entry["key_name"] = name
			}
		}
		entries = append(entries, entry)
	}
	entries = append(entries, s.listLakeJobEntries(r, policy.ID(), state)...)
	respondData(w, http.StatusOK, map[string]interface{}{"jobs": entries})
}
