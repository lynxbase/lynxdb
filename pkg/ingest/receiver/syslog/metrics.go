package syslog

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics records syslog receiver counters in the server Prometheus registry.
type Metrics struct {
	// ObserveBatch measures processing and writing a nonempty batch.
	ObserveBatch func(elapsed time.Duration)
	// RecordRefused counts messages discarded before reaching the sink.
	RecordRefused func(index string, count int)
	// RecordDroppedRecords forwards dropped record counts to the server-wide
	// lynxdb_ingest_dropped_records_total counter.
	RecordDroppedRecords func(source, reason string, count int)

	received          *prometheus.CounterVec
	dropped           *prometheus.CounterVec
	activeConnections prometheus.Gauge
	parseErrors       *prometheus.CounterVec
}

func NewMetrics(reg *prometheus.Registry) *Metrics {
	m := &Metrics{
		received: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_syslog_messages_received_total",
			Help: "Total syslog messages received.",
		}, []string{"transport", "dialect"}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_syslog_messages_dropped_total",
			Help: "Total syslog messages dropped.",
		}, []string{"transport", "reason"}),
		activeConnections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lynxdb_syslog_active_connections",
			Help: "Current active syslog TCP connections.",
			ConstLabels: prometheus.Labels{
				"transport": "tcp",
			},
		}),
		parseErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_syslog_parse_errors_total",
			Help: "Total syslog parse errors.",
		}, []string{"dialect"}),
	}
	reg.MustRegister(m.received, m.dropped, m.activeConnections, m.parseErrors)
	return m
}

func (m *Metrics) IncReceived(transport, dialect string) {
	if m != nil {
		m.received.WithLabelValues(transport, dialect).Inc()
	}
}

func (m *Metrics) IncDropped(transport, reason string) {
	m.AddDropped(transport, reason, 1)
}

func (m *Metrics) AddDropped(transport, reason string, count int) {
	if m == nil || count <= 0 {
		return
	}
	m.dropped.WithLabelValues(transport, reason).Add(float64(count))
	if m.RecordDroppedRecords != nil {
		m.RecordDroppedRecords("syslog", reason, count)
	}
}

func (m *Metrics) refused(transport, index, reason string) {
	m.IncDropped(transport, reason)
	if m != nil && m.RecordRefused != nil {
		m.RecordRefused(index, 1)
	}
}

func (m *Metrics) IncParseError(dialect string) {
	if m != nil {
		m.parseErrors.WithLabelValues(dialect).Inc()
	}
}

func (m *Metrics) SetActiveConnections(n int64) {
	if m != nil {
		m.activeConnections.Set(float64(n))
	}
}
