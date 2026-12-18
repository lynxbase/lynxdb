package rest

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type httpMetrics struct {
	pm       *PrometheusMetrics
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	inFlight prometheus.Gauge
}

func newHTTPMetrics(pm *PrometheusMetrics) *httpMetrics {
	m := &httpMetrics{
		pm: pm,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_http_requests_total",
			Help: "Completed HTTP requests by route, method and response status.",
		}, []string{"route", "method", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "lynxdb_http_request_duration_seconds",
			Help:    "Wall time to serve an HTTP request, including the response body.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 20),
		}, []string{"route"}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lynxdb_http_requests_in_flight",
			Help: "HTTP requests currently being served, including metrics scrapes.",
		}),
	}
	pm.registry.MustRegister(m.requests, m.duration, m.inFlight)
	return m
}

func (m *httpMetrics) observe(mux *http.ServeMux, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.inFlight.Inc()
		defer m.inFlight.Dec()
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, r)
		elapsed := time.Since(start)
		route := metricRoute(mux, r)
		status := sw.status()
		m.requests.WithLabelValues(route, metricMethod(r.Method), strconv.Itoa(status)).Inc()
		m.duration.WithLabelValues(route).Observe(elapsed.Seconds())
		recordQueryRejection(m.pm.queryRejected, route, status, sw.reason)
		switch route {
		case "/api/v1/ingest", "/api/v1/ingest/raw":
			m.pm.observeIngestDuration("native", elapsed)
		case "/_bulk", "/{index}/_bulk", "/_data_stream/{data_stream}/_bulk", "/{index}/_doc":
			m.pm.observeIngestDuration("bulk", elapsed)
		case "/services/collector", "/services/collector/event", "/services/collector/event/1.0", "/services/collector/raw":
			if r.Method == http.MethodPost {
				m.pm.observeIngestDuration("hec", elapsed)
			}
		case "/v1/logs":
			m.pm.observeIngestDuration("otlp", elapsed)
		}
	})
}

// The OTLP listener owns a separate mux with one route. On the API
// listener, auth and rate limits can answer before the mux or pass it a
// copy of the request. Look up the pattern in those cases as well.
func metricRoute(mux *http.ServeMux, r *http.Request) string {
	if mux == nil {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/logs" {
			return "/v1/logs"
		}
		return "unmatched"
	}
	if r.Method == http.MethodHead && isESIndexHeadProbe(r.URL.Path) {
		return "/{index}"
	}
	pattern := r.Pattern
	if pattern == "" {
		_, pattern = mux.Handler(r)
	}
	// Only method-qualified patterns are registered. Never label by a
	// request path, including redirect paths synthesized by net/http.
	if pattern == "" || pattern[0] == '/' {
		return "unmatched"
	}
	_, route, ok := strings.Cut(pattern, " ")
	if !ok {
		return "unmatched"
	}
	if route == "/{$}" {
		return "/"
	}
	return route
}

func metricMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	default:
		return "OTHER"
	}
}
