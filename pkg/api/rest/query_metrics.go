package rest

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
)

// Preserve a more specific reason supplied by middleware before it writes
// the common API error, such as a rate limit that also answers 429.
func (sw *statusWriter) SetErrorReason(reason string) {
	if sw.reason == "" {
		sw.reason = ErrorCode(reason)
	}
}

// Count the final HTTP rejection once. A failed job may be polled many
// times, and compilation or admission failures never start a job at all.
func recordQueryRejection(rejected *prometheus.CounterVec, route string, status int, reason ErrorCode) {
	if status < http.StatusBadRequest || status >= http.StatusInternalServerError {
		return
	}
	switch route {
	case "/api/v1/query", "/api/v1/query/stream", "/api/v1/query/explain":
		if reason == "" {
			reason = ErrCodeInvalidRequest
		}
		rejected.WithLabelValues(string(reason)).Inc()
	}
}
