package rest

import (
	"math"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/database"
)

// Keep index names out of the public registry when authentication is on.
// Anonymous scrapes skip per-index merge planning.
func (s *Server) metricsHandler() http.Handler {
	public := s.promMetrics.Handler()
	if !s.authEnabled() {
		s.indexRegistry = s.promMetrics.registry
		return public
	}
	s.indexRegistry = prometheus.NewRegistry()
	full := promhttp.HandlerFor(prometheus.Gatherers{s.promMetrics.registry, s.indexRegistry}, promhttp.HandlerOpts{})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Authorization")
		w.Header().Set("Cache-Control", "no-store")
		p := auth.PrincipalFromContext(r.Context())
		if p == nil {
			public.ServeHTTP(w, r)
			return
		}
		if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
			return
		}
		if p.HasReadRestriction() {
			public.ServeHTTP(w, r)
			return
		}
		full.ServeHTTP(w, r)
	})
}

func (pm *PrometheusMetrics) registerStorage(db *database.DB) {
	pm.registry.MustRegister(retentionCollector{db})
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_storage_pending_write_bytes",
		Help: "Input bytes awaiting a committed flush across all indexes.",
	}, func() float64 { return float64(db.BufferedBytes()) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_storage_free_bytes",
		Help: "Bytes available to the server on the index volume.",
	}, func() float64 {
		free, err := db.FreeSpace()
		if err != nil {
			return math.NaN()
		}
		return float64(free)
	}))
	if db.ColdLocalDir() != "" {
		pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "lynxdb_storage_cold_free_bytes",
			Help: "Bytes available to the server on the cold local storage volume.",
		}, func() float64 {
			free, err := db.ColdFreeSpace()
			if err != nil {
				return math.NaN()
			}
			return float64(free)
		}))
	}
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_merge_workers_active",
		Help: "Background merge workers currently holding a server-wide merge worker permit.",
	}, func() float64 { return float64(db.MergeWorkersActive()) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_merge_runs_backlog",
		Help: "Committed runs due for merge across open indexes, including inputs of active merges.",
	}, func() float64 { return float64(db.MergeRunsBacklog()) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_query_workers_cap",
		Help: "Current effective per-query scan worker ceiling.",
	}, func() float64 { return float64(db.QueryWorkersCap()) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_spill_disk_used_bytes",
		Help: "Disk bytes currently reserved by out-of-core spill scratch files.",
	}, func() float64 { return float64(db.SpillQuota().Used()) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_spill_disk_limit_bytes",
		Help: "Effective disk byte quota for out-of-core spill scratch files.",
	}, func() float64 { return float64(db.SpillQuota().Limit()) }))
	pm.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "lynxdb_tier_emergency_offloads_total",
		Help: "Total partitions offloaded to S3 due to hot local volume disk pressure.",
	}, func() float64 { return float64(db.EmergencyOffloads()) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_s3_staging_backlog_bytes",
		Help: "Local NVMe staging bytes awaiting FIFO upload to S3 in s3_primary mode.",
	}, func() float64 { return float64(db.StagingBacklogBytes()) }))
	if cb := db.CircuitBreaker(); cb != nil {
		pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "lynxdb_objstore_circuit_state",
			Help: "Object store circuit breaker state (0=closed, 1=open, 2=half_open).",
		}, func() float64 { return float64(cb.State()) }))
	}
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_indexes_unavailable",
		Help: "Number of indexes set aside because they could not be opened.",
	}, func() float64 { return float64(db.UnavailableIndexCount()) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_parts_damaged",
		Help: "Number of live parts that turned unreadable at runtime.",
	}, func() float64 { return float64(db.DamagedPartCount()) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_storage_part_pool_mapped_parts",
		Help: "Active local mapped parts and .lxblob sidecars across all indexes.",
	}, func() float64 { return float64(db.PartPoolStats().MappedParts) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_storage_part_pool_pinned_parts",
		Help: "Actively pinned local parts currently held by queries or merges.",
	}, func() float64 { return float64(db.PartPoolStats().PinnedParts) }))
	pm.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_storage_part_pool_max_mapped_parts",
		Help: "Configured admission target for active local mapped parts and sidecars (0 = unlimited).",
	}, func() float64 { return float64(db.PartPoolStats().MaxMappedParts) }))
	pm.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "lynxdb_storage_part_pool_evictions_total",
		Help: "Total local part mappings evicted by the part pool LRU.",
	}, func() float64 { return float64(db.PartPoolStats().Evictions) }))
	pm.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "lynxdb_storage_part_pool_soft_limit_overshoots_total",
		Help: "Total temporary mappings admitted above max_mapped_parts for multi-part merges or sidecars.",
	}, func() float64 { return float64(db.PartPoolStats().SoftLimitOvershoots) }))
	pm.registry.MustRegister(spillBytesCollector{db})
}

var spillBytesTotal = prometheus.NewDesc(
	"lynxdb_spill_bytes_total",
	"Cumulative bytes written to out-of-core spill files by operator.",
	[]string{"op"},
	nil,
)

type spillBytesCollector struct{ db *database.DB }

func (c spillBytesCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- spillBytesTotal
}

func (c spillBytesCollector) Collect(ch chan<- prometheus.Metric) {
	for _, entry := range c.db.SpillStore().BytesByOp() {
		ch <- prometheus.MustNewConstMetric(spillBytesTotal, prometheus.CounterValue, float64(entry.Bytes), entry.Op)
	}
}

var (
	retentionPasses     = prometheus.NewDesc("lynxdb_retention_passes_total", "Completed retention passes, including failures.", nil, nil)
	retentionFailed     = prometheus.NewDesc("lynxdb_retention_passes_failed_total", "Passes that failed on at least one index.", nil, nil)
	retentionFinished   = prometheus.NewDesc("lynxdb_retention_last_pass_timestamp_seconds", "Unix time of the last completed retention pass, or zero before the first.", nil, nil)
	retentionEvents     = prometheus.NewDesc("lynxdb_retention_events_removed_total", "Events removed by retention.", nil, nil)
	retentionPartitions = prometheus.NewDesc("lynxdb_retention_partitions_removed_total", "Partitions removed by retention.", nil, nil)
	retentionBytes      = prometheus.NewDesc("lynxdb_retention_bytes_removed_total", "Committed part bytes removed by retention.", nil, nil)
)

type retentionCollector struct{ db *database.DB }

func (c retentionCollector) Describe(ch chan<- *prometheus.Desc) {
	prometheus.DescribeByCollect(c, ch)
}

func (c retentionCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.db.RetentionStats()
	var finished int64
	if !st.LastFinished.IsZero() {
		finished = st.LastFinished.Unix()
	}
	ch <- prometheus.MustNewConstMetric(retentionPasses, prometheus.CounterValue, float64(st.Passes))
	ch <- prometheus.MustNewConstMetric(retentionFailed, prometheus.CounterValue, float64(st.FailedPasses))
	ch <- prometheus.MustNewConstMetric(retentionFinished, prometheus.GaugeValue, float64(finished))
	ch <- prometheus.MustNewConstMetric(retentionEvents, prometheus.CounterValue, float64(st.Events))
	ch <- prometheus.MustNewConstMetric(retentionPartitions, prometheus.CounterValue, float64(st.Partitions))
	ch <- prometheus.MustNewConstMetric(retentionBytes, prometheus.CounterValue, float64(st.Bytes))
}

const maxMetricIndexes = 100

func indexDesc(name, help string) *prometheus.Desc {
	return prometheus.NewDesc("lynxdb_"+name, help, []string{"index"}, nil)
}

var (
	indexesOmitted         = prometheus.NewDesc("lynxdb_storage_indexes_omitted", "Indexes outside the per-scrape limit.", nil, nil)
	indexEvents            = indexDesc("storage_events", "Events visible to queries, including buffered rows.")
	indexBytes             = indexDesc("storage_bytes", "Bytes of committed parts.")
	indexLocalHotBytes     = indexDesc("storage_local_hot_bytes", "Bytes of committed parts on the hot local volume.")
	indexLocalColdBytes    = indexDesc("storage_local_cold_bytes", "Bytes of committed parts on the cold local volume.")
	indexS3Bytes           = indexDesc("storage_s3_bytes", "Bytes of committed parts stored on S3 object storage.")
	indexParts             = indexDesc("storage_parts", "Committed parts.")
	indexMerges            = indexDesc("storage_merges_running", "Merges in progress.")
	indexRuns              = indexDesc("storage_runs_to_merge", "Sorted runs waiting to merge.")
	indexBuffered          = indexDesc("storage_buffered_bytes", "Input bytes of accepted rows awaiting a committed flush.")
	indexIngestEvents      = indexDesc("ingest_index_events_total", "Events accepted by this index.")
	indexIngestBytes       = indexDesc("ingest_index_bytes_total", "NDJSON input bytes and successfully loaded Parquet file bytes for this index.")
	indexIngestRefused     = indexDesc("ingest_index_refused_total", "Refused events attributed to this index.")
	indexRestSpilled       = indexDesc("ingest_rest_spilled_fields_total", "Fields spilled into _rest because the index hit max_columns.")
	indexRemovedEvents     = indexDesc("retention_index_events_removed_total", "Events removed by retention from this index.")
	indexRemovedPartitions = indexDesc("retention_index_partitions_removed_total", "Partitions removed by retention from this index.")
	indexRemovedBytes      = indexDesc("retention_index_bytes_removed_total", "Committed part bytes removed by retention from this index.")
)

// Each scrape owns its slice and labels. Dropped indexes leave no series
// behind in the server, even if clients keep creating new names.
type indexCollector struct{ db *database.DB }

func (c indexCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		indexesOmitted, indexEvents, indexBytes, indexLocalHotBytes, indexLocalColdBytes, indexS3Bytes, indexParts, indexMerges, indexRuns, indexBuffered,
		indexIngestEvents, indexIngestBytes, indexIngestRefused, indexRestSpilled,
		indexRemovedEvents, indexRemovedPartitions, indexRemovedBytes,
	} {
		ch <- d
	}
}

func (c indexCollector) Collect(ch chan<- prometheus.Metric) {
	stats, omitted := c.db.LargestIndexMetrics(maxMetricIndexes)
	ch <- prometheus.MustNewConstMetric(indexesOmitted, prometheus.GaugeValue, float64(omitted))
	for _, st := range stats {
		ch <- prometheus.MustNewConstMetric(indexEvents, prometheus.GaugeValue, float64(st.Rows), st.Name)
		ch <- prometheus.MustNewConstMetric(indexBytes, prometheus.GaugeValue, float64(st.Bytes), st.Name)
		ch <- prometheus.MustNewConstMetric(indexLocalHotBytes, prometheus.GaugeValue, float64(st.LocalHotBytes), st.Name)
		ch <- prometheus.MustNewConstMetric(indexLocalColdBytes, prometheus.GaugeValue, float64(st.LocalColdBytes), st.Name)
		ch <- prometheus.MustNewConstMetric(indexS3Bytes, prometheus.GaugeValue, float64(st.S3Bytes), st.Name)
		ch <- prometheus.MustNewConstMetric(indexParts, prometheus.GaugeValue, float64(st.Parts), st.Name)
		ch <- prometheus.MustNewConstMetric(indexMerges, prometheus.GaugeValue, float64(st.Merges), st.Name)
		ch <- prometheus.MustNewConstMetric(indexRuns, prometheus.GaugeValue, float64(st.RunsToMerge), st.Name)
		ch <- prometheus.MustNewConstMetric(indexBuffered, prometheus.GaugeValue, float64(st.BufferedBytes), st.Name)
		ch <- prometheus.MustNewConstMetric(indexIngestEvents, prometheus.CounterValue, float64(st.Ingested.Events), st.Name)
		ch <- prometheus.MustNewConstMetric(indexIngestBytes, prometheus.CounterValue, float64(st.Ingested.Bytes), st.Name)
		ch <- prometheus.MustNewConstMetric(indexIngestRefused, prometheus.CounterValue, float64(st.Ingested.Refused), st.Name)
		ch <- prometheus.MustNewConstMetric(indexRestSpilled, prometheus.CounterValue, float64(st.Ingested.RestSpilled), st.Name)
		ch <- prometheus.MustNewConstMetric(indexRemovedEvents, prometheus.CounterValue, float64(st.Removed.Events), st.Name)
		ch <- prometheus.MustNewConstMetric(indexRemovedPartitions, prometheus.CounterValue, float64(st.Removed.Partitions), st.Name)
		ch <- prometheus.MustNewConstMetric(indexRemovedBytes, prometheus.CounterValue, float64(st.Removed.Bytes), st.Name)
	}
}
