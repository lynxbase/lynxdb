package rest

import (
	"net/http"

	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
)

// Only probes can run before the database opens or after shutdown starts.
// Register each admitted request before shutdown can begin waiting for it.
func (s *Server) admitRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requestMu.Lock()
		select {
		case <-s.stopping:
			s.requestMu.Unlock()
			serveUnavailable(w, r, ErrCodeShuttingDown, "shutting down")
			return
		default:
		}
		select {
		case <-s.ready:
			s.requests.Add(1)
			s.requestMu.Unlock()
			defer s.requests.Done()
			next.ServeHTTP(w, r)
		default:
			s.requestMu.Unlock()
			serveUnavailable(w, r, ErrCodeStartingUp, "opening indexes")
		}
	})
}

func serveUnavailable(w http.ResponseWriter, r *http.Request, code ErrorCode, reason string) {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		switch r.URL.Path {
		case "/ready":
			respondReady(w, []string{reason})
			return
		case "/health":
			respondHealth(w, "degraded", []string{reason})
			return
		}
	}
	w.Header().Set("Retry-After", "1")
	respondError(w, code, http.StatusServiceUnavailable, reason)
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	h := s.db.Health()
	reasons := []string{}
	if h.WriterFenced {
		limits.SetErrorReason(w, string(ErrCodeWriterFenced))
		reasons = append(reasons, writerFencedReason)
	}
	if h.LowSpace {
		reasons = append(reasons, lowSpaceReason)
	}
	if h.WriteFailed {
		reasons = append(reasons, writeFailedReason)
	}
	respondReady(w, reasons)
}

func respondReady(w http.ResponseWriter, reasons []string) {
	status := http.StatusOK
	if len(reasons) > 0 {
		status = http.StatusServiceUnavailable
	}
	respondData(w, status, map[string]any{"ready": len(reasons) == 0, "reasons": reasons})
}
