package indexer

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// EventOutcome values emitted under lynxdb_lake_indexer_events_total{indexer,outcome}.
const (
	OutcomeIndexed  = "indexed"
	OutcomeSkipped  = "skipped"
	OutcomeRaced412 = "raced_412"
	OutcomeIgnored  = "ignored"
	OutcomeMissing  = "missing"
	OutcomeDLQ      = "dlq"
	OutcomeError    = "error"
)

var allEventOutcomes = []string{
	OutcomeIndexed,
	OutcomeSkipped,
	OutcomeRaced412,
	OutcomeIgnored,
	OutcomeMissing,
	OutcomeDLQ,
	OutcomeError,
}

// WorkerState identifies the explicit runtime state of an event-driven Lake Indexer worker.
type WorkerState string

const (
	StateStarting   WorkerState = "starting"
	StateRunning    WorkerState = "running"
	StateDegraded   WorkerState = "degraded"
	StateRecovering WorkerState = "recovering"
	StatePaused     WorkerState = "paused"
	StateStopping   WorkerState = "stopping"
	StateStopped    WorkerState = "stopped"
)

// AllWorkerStates lists every state exported by lynxdb_lake_indexer_state{indexer,state}.
var AllWorkerStates = []WorkerState{
	StateStarting,
	StateRunning,
	StateDegraded,
	StateRecovering,
	StatePaused,
	StateStopping,
	StateStopped,
}

// IndexerMetrics exports per-indexer Prometheus gauges, counters, and histograms.
type IndexerMetrics struct {
	eventsTotal   *prometheus.CounterVec
	manifestFlush *prometheus.HistogramVec
	stateDesc     *prometheus.Desc
	inflightDesc  *prometheus.Desc
	lagDesc       *prometheus.Desc
	epochDesc     *prometheus.Desc
	snapshotFn    func() []WorkerSnapshot
}

// NewIndexerMetrics constructs an IndexerMetrics collector pulling live gauges
// from snapshotFn and pushing event counters and manifest flush histograms.
func NewIndexerMetrics(snapshotFn func() []WorkerSnapshot) *IndexerMetrics {
	return &IndexerMetrics{
		eventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_lake_indexer_events_total",
			Help: "Total lake object events processed per indexer and outcome.",
		}, []string{"indexer", "outcome"}),
		manifestFlush: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "lynxdb_lake_indexer_manifest_flush_seconds",
			Help:    "Duration of LXSM v1 sidecar manifest compactions per indexer.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2, 14),
		}, []string{"indexer"}),
		stateDesc: prometheus.NewDesc(
			"lynxdb_lake_indexer_state",
			"Current state of each lake indexer worker (1 for active state, 0 otherwise).",
			[]string{"indexer", "state"},
			nil,
		),
		inflightDesc: prometheus.NewDesc(
			"lynxdb_lake_indexer_inflight",
			"Number of Parquet indexing tasks currently in flight for each lake indexer.",
			[]string{"indexer"},
			nil,
		),
		lagDesc: prometheus.NewDesc(
			"lynxdb_lake_indexer_lag",
			"Queue or partition lag for each lake indexer worker.",
			[]string{"indexer", "partition"},
			nil,
		),
		epochDesc: prometheus.NewDesc(
			"lynxdb_lake_indexer_manifest_epoch",
			"Current LXSM v1 sidecar manifest epoch for each lake indexer.",
			[]string{"indexer"},
			nil,
		),
		snapshotFn: snapshotFn,
	}
}

// Describe implements prometheus.Collector.
func (m *IndexerMetrics) Describe(ch chan<- *prometheus.Desc) {
	if m == nil {
		return
	}
	m.eventsTotal.Describe(ch)
	m.manifestFlush.Describe(ch)
	ch <- m.stateDesc
	ch <- m.inflightDesc
	ch <- m.lagDesc
	ch <- m.epochDesc
}

// Collect implements prometheus.Collector.
func (m *IndexerMetrics) Collect(ch chan<- prometheus.Metric) {
	if m == nil {
		return
	}
	m.eventsTotal.Collect(ch)
	m.manifestFlush.Collect(ch)

	if m.snapshotFn == nil {
		return
	}
	for _, snap := range m.snapshotFn() {
		for _, st := range AllWorkerStates {
			val := 0.0
			if snap.State == st {
				val = 1.0
			}
			ch <- prometheus.MustNewConstMetric(m.stateDesc, prometheus.GaugeValue, val, snap.Name, string(st))
		}
		ch <- prometheus.MustNewConstMetric(m.inflightDesc, prometheus.GaugeValue, float64(snap.Runtime.InFlight), snap.Name)
		ch <- prometheus.MustNewConstMetric(m.epochDesc, prometheus.GaugeValue, float64(snap.Runtime.ManifestEpoch), snap.Name)

		if len(snap.Runtime.Partitions) > 0 {
			for _, p := range snap.Runtime.Partitions {
				ch <- prometheus.MustNewConstMetric(
					m.lagDesc,
					prometheus.GaugeValue,
					float64(p.Lag),
					snap.Name,
					strconv.FormatInt(int64(p.Partition), 10),
				)
			}
		} else {
			ch <- prometheus.MustNewConstMetric(
				m.lagDesc,
				prometheus.GaugeValue,
				float64(snap.Runtime.TotalLag),
				snap.Name,
				"queue",
			)
		}
	}
}

// InitIndexer pre-initializes all outcome counters for indexerName.
func (m *IndexerMetrics) InitIndexer(indexerName string) {
	if m == nil || indexerName == "" {
		return
	}
	for _, outcome := range allEventOutcomes {
		m.eventsTotal.WithLabelValues(indexerName, outcome)
	}
	m.manifestFlush.WithLabelValues(indexerName)
}

// RemoveIndexer deletes counter and histogram series for a removed dynamic indexer.
func (m *IndexerMetrics) RemoveIndexer(indexerName string) {
	if m == nil || indexerName == "" {
		return
	}
	for _, outcome := range allEventOutcomes {
		m.eventsTotal.DeleteLabelValues(indexerName, outcome)
	}
	m.manifestFlush.DeleteLabelValues(indexerName)
}

// AddEvents increments lynxdb_lake_indexer_events_total{indexer,outcome} by n.
func (m *IndexerMetrics) AddEvents(indexerName, outcome string, n int) {
	if m == nil || n <= 0 {
		return
	}
	m.eventsTotal.WithLabelValues(indexerName, outcome).Add(float64(n))
}

// ObserveManifestFlush records a manifest flush duration.
func (m *IndexerMetrics) ObserveManifestFlush(indexerName string, d time.Duration) {
	if m == nil {
		return
	}
	m.manifestFlush.WithLabelValues(indexerName).Observe(d.Seconds())
}
