package rest

import (
	"net/http"
	"sort"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/sysdb"
)

// PrometheusMetrics holds the Prometheus collectors of the server.
type PrometheusMetrics struct {
	registry *prometheus.Registry

	flushDuration              prometheus.Histogram
	mergeDuration              prometheus.Histogram
	mergeInputBytes            prometheus.Counter
	mergeOutputBytes           prometheus.Counter
	coldCompactionsTotal       prometheus.Counter
	coldCompactionPartsSkipped prometheus.Counter
	coldCompactionBytesRead    prometheus.Counter
	tierMovesTotal             *prometheus.CounterVec
	tierMoveBytes              *prometheus.CounterVec
	tierMoveDuration           *prometheus.HistogramVec

	queryDuration          *prometheus.HistogramVec
	queryErrorsTotal       *prometheus.CounterVec
	queryRejected          *prometheus.CounterVec
	queryQueueWait         prometheus.Histogram
	queryAdmissionRejected *prometheus.CounterVec
	ingestDuration         *prometheus.HistogramVec
	protocolEvents         *prometheus.CounterVec
	protocolBytes          *prometheus.CounterVec
	protocolRefused        *prometheus.CounterVec

	ingestEventsTotal          prometheus.Counter
	ingestBatchesTotal         prometheus.Counter
	ingestBytesTotal           prometheus.Counter
	ingestErrorsTotal          prometheus.Counter
	ingestBufferWait           prometheus.Histogram
	ingestBackpressureWait     prometheus.Histogram
	ingestRejectedTotal        *prometheus.CounterVec
	ingestESBulkRequestsTotal  *prometheus.CounterVec
	ingestESBulkItemsTotal     *prometheus.CounterVec
	ingestESHandshakeTotal     *prometheus.CounterVec
	ingestESBulkDuration       prometheus.Histogram
	ingestOTLPRequestsTotal    *prometheus.CounterVec
	ingestOTLPRecordsTotal     *prometheus.CounterVec
	ingestDroppedRecordsTotal  *prometheus.CounterVec
	ingestOTLPRequestBytes     prometheus.Histogram
	ingestListenerUp           *prometheus.GaugeVec
	decompressionRejectedTotal *prometheus.CounterVec

	walCommitDuration    *prometheus.HistogramVec
	walCommitRecords     *prometheus.HistogramVec
	walBytesWritten      *prometheus.CounterVec
	walRawBytes          *prometheus.CounterVec
	walS3PutsTotal       prometheus.Counter
	walErrorsTotal       *prometheus.CounterVec
	walSegmentsTruncated *prometheus.CounterVec

	backupsTotal      *prometheus.CounterVec
	backupBytesCopied prometheus.Counter
	backupBytesReused prometheus.Counter
	backupDuration    prometheus.Histogram
	restoresTotal     *prometheus.CounterVec
	restoreBytesTotal prometheus.Counter
	restoreDuration   prometheus.Histogram

	lakeIndexFilesTotal        *prometheus.CounterVec
	lakeIndexSourceBytesTotal  prometheus.Counter
	lakeIndexSidecarBytesTotal prometheus.Counter
	lakeIndexDurationSeconds   prometheus.Histogram
}

// NewPrometheusMetrics creates and registers all LynxDB Prometheus metrics.
func NewPrometheusMetrics() *PrometheusMetrics {
	reg := prometheus.NewRegistry()

	// Include Go runtime and process metrics alongside LynxDB metrics.
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	pm := &PrometheusMetrics{
		registry: reg,
		flushDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_storage_flush_duration_seconds",
			Help:    "Wall time to write and commit a nonempty buffer flush.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 20),
		}),
		mergeDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_storage_merge_duration_seconds",
			Help:    "Wall time to merge live runs and commit their replacement.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 20),
		}),
		mergeInputBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_storage_merge_input_bytes_total",
			Help: "Part bytes replaced by committed merges.",
		}),
		mergeOutputBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_storage_merge_output_bytes_total",
			Help: "Part bytes produced by committed merges.",
		}),
		coldCompactionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_cold_compactions_total",
			Help: "Committed range-scoped cold partition compactions.",
		}),
		coldCompactionPartsSkipped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_cold_compaction_parts_skipped_total",
			Help: "Untouched cold parts skipped by range-scoped cold compactions.",
		}),
		coldCompactionBytesRead: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_cold_compaction_bytes_read_total",
			Help: "Bytes of overlapping cold parts read by range-scoped cold compactions.",
		}),
		tierMovesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_tier_moves_total",
			Help: "Total partition tier moves by direction and result.",
		}, []string{"direction", "result"}),
		tierMoveBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_tier_move_bytes_total",
			Help: "Committed part bytes moved between storage tiers by direction.",
		}, []string{"direction"}),
		tierMoveDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "lynxdb_tier_move_duration_seconds",
			Help:    "Wall time to move a partition between storage tiers.",
			Buckets: prometheus.ExponentialBuckets(0.01, 2, 16),
		}, []string{"direction"}),
		queryDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "lynxdb_query_duration_seconds",
			Help:    "Query execution duration in seconds.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 15), // 1ms to 32s
		}, []string{"result_type"}),
		queryErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_query_errors_total",
			Help: "Total query errors by type.",
		}, []string{"type"}),
		queryRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_query_rejections_total",
			Help: "Query requests rejected with a 4xx response by reason.",
		}, []string{"reason"}),
		queryQueueWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_query_queue_wait_seconds",
			Help:    "Time spent waiting in the query admission queue in seconds.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 15), // 1ms to 16.384s
		}),
		queryAdmissionRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_query_rejected_total",
			Help: "Queries rejected by the admission scheduler by reason.",
		}, []string{"reason"}),
		ingestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "lynxdb_ingest_request_duration_seconds",
			Help:    "Time to serve an ingest request or process a syslog batch.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 20),
		}, []string{"protocol"}),
		protocolEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_protocol_events_total",
			Help: "Events accepted by the database by ingest protocol.",
		}, []string{"protocol"}),
		protocolBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_protocol_bytes_total",
			Help: "NDJSON input bytes and successfully loaded Parquet file bytes by ingest protocol.",
		}, []string{"protocol"}),
		protocolRefused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_protocol_refused_total",
			Help: "Events refused by a receiver or the database by ingest protocol.",
		}, []string{"protocol"}),
		ingestEventsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_ingest_events_total",
			Help: "Total events ingested.",
		}),
		ingestBatchesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_ingest_batches_total",
			Help: "Total ingest batches processed.",
		}),
		ingestBytesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_ingest_bytes_total",
			Help: "Total NDJSON bytes ingested.",
		}),
		ingestErrorsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_ingest_errors_total",
			Help: "Total ingest errors.",
		}),
		ingestBackpressureWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_ingest_backpressure_wait_seconds",
			Help:    "Time spent waiting for committed parts or merge runs to drain.",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 19),
		}),
		ingestBufferWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_ingest_buffer_wait_seconds",
			Help:    "Time spent waiting for shared ingest buffer headroom in seconds.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 15), // 1ms to 16.384s
		}),
		ingestRejectedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_rejected_total",
			Help: "Ingest requests rejected by memory governance or guardrails by reason.",
		}, []string{"reason"}),
		ingestESBulkRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_es_bulk_requests_total",
			Help: "Total Elasticsearch bulk requests by result.",
		}, []string{"result"}),
		ingestESBulkItemsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_es_bulk_items_total",
			Help: "Total Elasticsearch bulk action items by action and result.",
		}, []string{"action", "result"}),
		ingestESHandshakeTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_es_handshake_total",
			Help: "Total Elasticsearch compatibility handshake and management probe requests.",
		}, []string{"kind"}),
		ingestESBulkDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_ingest_es_bulk_duration_seconds",
			Help:    "Wall time per Elasticsearch bulk request.",
			Buckets: prometheus.DefBuckets,
		}),
		ingestOTLPRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_otlp_requests_total",
			Help: "Total OTLP HTTP requests by signal, encoding, and result.",
		}, []string{"signal", "encoding", "result"}),
		ingestOTLPRecordsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_otlp_records_total",
			Help: "Total OTLP records by signal and result.",
		}, []string{"signal", "result"}),
		ingestDroppedRecordsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_dropped_records_total",
			Help: "Total ingest records dropped by source and reason.",
		}, []string{"source", "reason"}),
		ingestOTLPRequestBytes: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_ingest_otlp_request_bytes",
			Help:    "Decompressed OTLP HTTP request body size in bytes.",
			Buckets: prometheus.ExponentialBuckets(1024, 2, 19),
		}),
		ingestListenerUp: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lynxdb_ingest_listener_up",
			Help: "Whether an ingest listener is bound.",
		}, []string{"listener"}),
		decompressionRejectedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_ingest_decompression_rejected_total",
			Help: "Total shipper ingest requests rejected by compressed or decompressed body limits.",
		}, []string{"stage", "encoding"}),
		walCommitDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "lynxdb_wal_commit_duration_seconds",
			Help:    "Group-commit latency for durable WAL frames by mode.",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16), // 0.5ms to 16s
		}, []string{"mode"}),
		walCommitRecords: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "lynxdb_wal_commit_records",
			Help:    "Number of ingest records coalesced per WAL group-commit frame.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12), // 1 to 2048
		}, []string{"mode"}),
		walBytesWritten: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_wal_bytes_written_total",
			Help: "Total compressed LXWL frame bytes written to WAL storage by mode.",
		}, []string{"mode"}),
		walRawBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_wal_raw_bytes_total",
			Help: "Total uncompressed WAL payload bytes written by mode.",
		}, []string{"mode"}),
		walS3PutsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_wal_s3_puts_total",
			Help: "Total S3 PutIfNoneMatch requests issued by the shared S3 WAL.",
		}),
		walErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_wal_errors_total",
			Help: "Total failed WAL group-commit attempts by mode.",
		}, []string{"mode"}),
		walSegmentsTruncated: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_wal_segments_truncated_total",
			Help: "Total WAL segments deleted after watermark advancement by mode.",
		}, []string{"mode"}),
		backupsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_backups_total",
			Help: "Total completed or failed online backups.",
		}, []string{"result"}),
		backupBytesCopied: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_backup_bytes_copied_total",
			Help: "Total part bytes copied by online backups.",
		}),
		backupBytesReused: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_backup_bytes_reused_total",
			Help: "Total part bytes reused incrementally by online backups.",
		}),
		backupDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_backup_duration_seconds",
			Help:    "Wall time of online backup operations.",
			Buckets: prometheus.ExponentialBuckets(0.05, 2, 16),
		}),
		restoresTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_restores_total",
			Help: "Total completed or failed online restores.",
		}, []string{"result"}),
		restoreBytesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_restore_bytes_total",
			Help: "Total part bytes restored into live indexes.",
		}),
		restoreDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_restore_duration_seconds",
			Help:    "Wall time of online restore operations.",
			Buckets: prometheus.ExponentialBuckets(0.05, 2, 16),
		}),
		lakeIndexFilesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_lake_index_files_total",
			Help: "Total external lake Parquet files processed by result.",
		}, []string{"result"}),
		lakeIndexSourceBytesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_lake_index_source_bytes_total",
			Help: "Total source Parquet bytes indexed into .lxidx sidecars.",
		}),
		lakeIndexSidecarBytesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lynxdb_lake_index_sidecar_bytes_total",
			Help: "Total .lxidx sidecar bytes produced by lake indexing.",
		}),
		lakeIndexDurationSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lynxdb_lake_index_duration_seconds",
			Help:    "Wall time to index one external lake Parquet file into a .lxidx sidecar.",
			Buckets: prometheus.ExponentialBuckets(0.01, 2, 16),
		}),
	}

	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "lynxdb_build_info",
			Help:        "Running LynxDB version.",
			ConstLabels: prometheus.Labels{"version": buildinfo.Version, "edition": buildinfo.Edition},
		}, func() float64 { return 1 }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "lynxdb_panics_recovered_total",
			Help: "Panics recovered by the server since process start.",
		}, func() float64 { return float64(panicerr.Total()) }),
		pm.flushDuration,
		pm.mergeDuration,
		pm.mergeInputBytes,
		pm.mergeOutputBytes,
		pm.coldCompactionsTotal,
		pm.coldCompactionPartsSkipped,
		pm.coldCompactionBytesRead,
		pm.tierMovesTotal,
		pm.tierMoveBytes,
		pm.tierMoveDuration,
		pm.queryDuration,
		pm.queryErrorsTotal,
		pm.queryRejected,
		pm.queryQueueWait,
		pm.queryAdmissionRejected,
		pm.ingestDuration,
		pm.protocolEvents, pm.protocolBytes, pm.protocolRefused,
		pm.ingestEventsTotal,
		pm.ingestBatchesTotal,
		pm.ingestBytesTotal,
		pm.ingestErrorsTotal,
		pm.ingestBufferWait,
		pm.ingestBackpressureWait,
		pm.ingestRejectedTotal,
		pm.ingestESBulkRequestsTotal,
		pm.ingestESBulkItemsTotal,
		pm.ingestESHandshakeTotal,
		pm.ingestESBulkDuration,
		pm.ingestOTLPRequestsTotal,
		pm.ingestOTLPRecordsTotal,
		pm.ingestDroppedRecordsTotal,
		pm.ingestOTLPRequestBytes,
		pm.ingestListenerUp,
		pm.decompressionRejectedTotal,
		pm.walCommitDuration,
		pm.walCommitRecords,
		pm.walBytesWritten,
		pm.walRawBytes,
		pm.walS3PutsTotal,
		pm.walErrorsTotal,
		pm.walSegmentsTruncated,
		pm.backupsTotal,
		pm.backupBytesCopied,
		pm.backupBytesReused,
		pm.backupDuration,
		pm.restoresTotal,
		pm.restoreBytesTotal,
		pm.restoreDuration,
		pm.lakeIndexFilesTotal,
		pm.lakeIndexSourceBytesTotal,
		pm.lakeIndexSidecarBytesTotal,
		pm.lakeIndexDurationSeconds,
	)

	return pm
}

// ObserveFile implements indexer.MetricsObserver to record per-file lake
// indexing outcomes, bytes, and latency.
func (pm *PrometheusMetrics) ObserveFile(result indexer.FileResult, sourceBytes, sidecarBytes int64, duration time.Duration) {
	if pm == nil {
		return
	}
	pm.lakeIndexFilesTotal.WithLabelValues(string(result)).Inc()
	if result == indexer.ResultIndexed || result == indexer.ResultRaced412 {
		if sourceBytes > 0 {
			pm.lakeIndexSourceBytesTotal.Add(float64(sourceBytes))
		}
		if sidecarBytes > 0 {
			pm.lakeIndexSidecarBytesTotal.Add(float64(sidecarBytes))
		}
		pm.lakeIndexDurationSeconds.Observe(duration.Seconds())
	}
}

// ObserveFlush records a committed buffer flush.
func (pm *PrometheusMetrics) ObserveFlush(elapsed time.Duration) {
	pm.flushDuration.Observe(elapsed.Seconds())
}

// ObserveMerge records a committed merge, counting each input and output part once.
func (pm *PrometheusMetrics) ObserveMerge(elapsed time.Duration, inputBytes, outputBytes int64) {
	pm.mergeDuration.Observe(elapsed.Seconds())
	pm.mergeInputBytes.Add(float64(inputBytes))
	pm.mergeOutputBytes.Add(float64(outputBytes))
}

// ObserveColdCompaction records a committed range-scoped cold compaction.
func (pm *PrometheusMetrics) ObserveColdCompaction(partsSkipped int, coldBytesRead int64) {
	pm.coldCompactionsTotal.Inc()
	if partsSkipped > 0 {
		pm.coldCompactionPartsSkipped.Add(float64(partsSkipped))
	}
	if coldBytesRead > 0 {
		pm.coldCompactionBytesRead.Add(float64(coldBytesRead))
	}
}

// ObserveTierMove records a partition move between storage tiers.
func (pm *PrometheusMetrics) ObserveTierMove(direction string, elapsed time.Duration, bytes int64, err error) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	pm.tierMovesTotal.WithLabelValues(direction, result).Inc()
	pm.tierMoveDuration.WithLabelValues(direction).Observe(elapsed.Seconds())
	if err == nil && bytes > 0 {
		pm.tierMoveBytes.WithLabelValues(direction).Add(float64(bytes))
	}
}

// ObserveAdmissionWait records time a query waited in the admission queue.
func (pm *PrometheusMetrics) ObserveAdmissionWait(wait time.Duration) {
	pm.queryQueueWait.Observe(wait.Seconds())
}

// ObserveAdmissionReject counts a query rejected by the admission scheduler.
func (pm *PrometheusMetrics) ObserveAdmissionReject(reason string) {
	pm.queryAdmissionRejected.WithLabelValues(reason).Inc()
}

// ObserveIngestBufferWait records time spent waiting for ingest buffer headroom.
func (pm *PrometheusMetrics) ObserveIngestBufferWait(wait time.Duration) {
	pm.ingestBufferWait.Observe(wait.Seconds())
}

// ObserveIngestBackpressureWait records both soft pacing and hard admission waits.
func (pm *PrometheusMetrics) ObserveIngestBackpressureWait(wait time.Duration) {
	pm.ingestBackpressureWait.Observe(wait.Seconds())
}

// ObserveIngestRejected counts an ingest request rejected for reason (such as "buffer_full").
func (pm *PrometheusMetrics) ObserveIngestRejected(reason string) {
	pm.ingestRejectedTotal.WithLabelValues(reason).Inc()
}

// ObserveWALCommit records one durable WAL group-commit frame.
func (pm *PrometheusMetrics) ObserveWALCommit(mode string, elapsed time.Duration, records int, rawBytes, compressedBytes int64, s3Puts int) {
	pm.walCommitDuration.WithLabelValues(mode).Observe(elapsed.Seconds())
	if records > 0 {
		pm.walCommitRecords.WithLabelValues(mode).Observe(float64(records))
	}
	if rawBytes > 0 {
		pm.walRawBytes.WithLabelValues(mode).Add(float64(rawBytes))
	}
	if compressedBytes > 0 {
		pm.walBytesWritten.WithLabelValues(mode).Add(float64(compressedBytes))
	}
	if s3Puts > 0 {
		pm.walS3PutsTotal.Add(float64(s3Puts))
	}
}

// ObserveWALError counts one failed WAL commit attempt.
func (pm *PrometheusMetrics) ObserveWALError(mode string) {
	pm.walErrorsTotal.WithLabelValues(mode).Inc()
}

// ObserveWALTruncate counts deleted WAL segments after watermark advancement.
func (pm *PrometheusMetrics) ObserveWALTruncate(mode string, segments int) {
	if segments > 0 {
		pm.walSegmentsTruncated.WithLabelValues(mode).Add(float64(segments))
	}
}

// ObserveBackup records metrics for one completed or failed online backup.
func (pm *PrometheusMetrics) ObserveBackup(elapsed time.Duration, copiedBytes, reusedBytes int64, err error) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	pm.backupsTotal.WithLabelValues(result).Inc()
	pm.backupDuration.Observe(elapsed.Seconds())
	if err == nil {
		if copiedBytes > 0 {
			pm.backupBytesCopied.Add(float64(copiedBytes))
		}
		if reusedBytes > 0 {
			pm.backupBytesReused.Add(float64(reusedBytes))
		}
	}
}

// ObserveRestore records metrics for one completed or failed online restore.
func (pm *PrometheusMetrics) ObserveRestore(elapsed time.Duration, restoredBytes int64, err error) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	pm.restoresTotal.WithLabelValues(result).Inc()
	pm.restoreDuration.Observe(elapsed.Seconds())
	if err == nil && restoredBytes > 0 {
		pm.restoreBytesTotal.Add(float64(restoredBytes))
	}
}

// RecordQuery records the duration of a finished query and, when it failed,
// the error code it failed with.
func (pm *PrometheusMetrics) RecordQuery(resultType string, d time.Duration, errType string) {
	pm.queryDuration.WithLabelValues(resultType).Observe(d.Seconds())
	if errType != "" {
		pm.queryErrorsTotal.WithLabelValues(errType).Inc()
	}
}

func (pm *PrometheusMetrics) observeIngestDuration(protocol string, elapsed time.Duration) {
	pm.ingestDuration.WithLabelValues(protocol).Observe(elapsed.Seconds())
}

func (pm *PrometheusMetrics) recordProtocol(protocol string, t colstore.IngestTotals) {
	pm.protocolEvents.WithLabelValues(protocol).Add(float64(t.Events))
	pm.protocolBytes.WithLabelValues(protocol).Add(float64(t.Bytes))
	pm.protocolRefused.WithLabelValues(protocol).Add(float64(t.Refused))
}

// RecordIngest counts one ingested batch of events and its bytes.
func (pm *PrometheusMetrics) RecordIngest(events, bytes int) {
	pm.ingestBatchesTotal.Inc()
	pm.ingestEventsTotal.Add(float64(events))
	pm.ingestBytesTotal.Add(float64(bytes))
}

// CountExpired exposes the events that ingest refused for being older than
// the retention, as total gives them.
func (pm *PrometheusMetrics) CountExpired(total func() int64) {
	pm.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "lynxdb_ingest_events_expired_total",
		Help: "Total events refused at ingest for being older than the retention.",
	}, func() float64 { return float64(total()) }))
}

// CountRemovedBySize exposes committed deletions under either size limit.
func (pm *PrometheusMetrics) CountRemovedBySize(total func() (uint64, int64)) {
	pm.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "lynxdb_retention_size_events_total",
		Help: "Events removed by index or server size limits.",
	}, func() float64 {
		events, _ := total()
		return float64(events)
	}))
	pm.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "lynxdb_retention_size_bytes_total",
		Help: "Part bytes removed by index or server size limits.",
	}, func() float64 {
		_, bytes := total()
		return float64(bytes)
	}))
}

// RecordIngestError counts a batch the database refused.
func (pm *PrometheusMetrics) RecordIngestError() {
	pm.ingestErrorsTotal.Inc()
}

func (pm *PrometheusMetrics) RecordESHandshake(kind string) {
	if kind == "" {
		kind = "unknown"
	}
	pm.ingestESHandshakeTotal.WithLabelValues(kind).Inc()
}

func (pm *PrometheusMetrics) RecordESBulkRequest(result string, durationSeconds float64) {
	pm.ingestESBulkRequestsTotal.WithLabelValues(result).Inc()
	pm.ingestESBulkDuration.Observe(durationSeconds)
}

func (pm *PrometheusMetrics) RecordESBulkItem(action, result string) {
	pm.ingestESBulkItemsTotal.WithLabelValues(action, result).Inc()
}

func (pm *PrometheusMetrics) RecordOTLPRequest(signal, encoding, result string, bytes int) {
	pm.ingestOTLPRequestsTotal.WithLabelValues(signal, encoding, result).Inc()
	pm.ingestOTLPRequestBytes.Observe(float64(bytes))
}

func (pm *PrometheusMetrics) RecordOTLPRecords(signal, result string, count int) {
	if count <= 0 {
		return
	}
	pm.ingestOTLPRecordsTotal.WithLabelValues(signal, result).Add(float64(count))
}

func (pm *PrometheusMetrics) RecordDroppedRecords(source, reason string, count int) {
	if count <= 0 {
		return
	}
	pm.ingestDroppedRecordsTotal.WithLabelValues(source, reason).Add(float64(count))
}

func (pm *PrometheusMetrics) SetListenerUp(listener string, up bool) {
	value := 0.0
	if up {
		value = 1
	}
	pm.ingestListenerUp.WithLabelValues(listener).Set(value)
}

func (pm *PrometheusMetrics) OnReject(stage, encoding string) {
	if encoding == "" {
		encoding = "identity"
	}
	pm.decompressionRejectedTotal.WithLabelValues(stage, encoding).Inc()
}

// Handler returns the HTTP handler that serves the Prometheus metrics endpoint.
func (pm *PrometheusMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(pm.registry, promhttp.HandlerOpts{})
}

// Registry returns the underlying Prometheus registry for testing.
func (pm *PrometheusMetrics) Registry() *prometheus.Registry {
	return pm.registry
}

var (
	memEffectiveLimitDesc = prometheus.NewDesc(
		"lynxdb_memory_effective_limit_bytes",
		"Effective process memory ceiling in bytes.",
		nil, nil,
	)
	memPoolLimitDesc = prometheus.NewDesc(
		"lynxdb_memory_pool_limit_bytes",
		"Configured byte limit of a server memory pool.",
		[]string{"pool"}, nil,
	)
	memPoolUsedDesc = prometheus.NewDesc(
		"lynxdb_memory_pool_used_bytes",
		"Bytes currently reserved in a server memory pool.",
		[]string{"pool"}, nil,
	)
	memPoolPeakDesc = prometheus.NewDesc(
		"lynxdb_memory_pool_peak_bytes",
		"Peak bytes reserved in a server memory pool since startup.",
		[]string{"pool"}, nil,
	)
	memPoolRejectionsDesc = prometheus.NewDesc(
		"lynxdb_memory_pool_rejections_total",
		"Total failed memory reservation attempts in a server memory pool.",
		[]string{"pool"}, nil,
	)
	cacheEvictedForQueryDesc = prometheus.NewDesc(
		"lynxdb_cache_evicted_for_query_bytes_total",
		"Total L1 cache bytes evicted on demand to satisfy query memory pressure.",
		nil, nil,
	)
	queryMemoryUsedDesc = prometheus.NewDesc(
		"lynxdb_query_memory_used_bytes",
		"Bytes currently held by all running queries and retained job results.",
		nil, nil,
	)
	queryMemoryLimitDesc = prometheus.NewDesc(
		"lynxdb_query_memory_limit_bytes",
		"Configured or auto-sized total memory limit for running queries in bytes.",
		nil, nil,
	)
	queryMemoryElasticLimitDesc = prometheus.NewDesc(
		"lynxdb_query_memory_elastic_limit_bytes",
		"Elastic total memory ceiling for running queries including evictable cache headroom in bytes.",
		nil, nil,
	)
	ingestBufferUsedDesc = prometheus.NewDesc(
		"lynxdb_ingest_buffer_used_bytes",
		"Bytes currently reserved by buffered, unwritten, in-flight, and spare ingest buffers across all indexes.",
		nil, nil,
	)
	ingestBufferLimitDesc = prometheus.NewDesc(
		"lynxdb_ingest_buffer_limit_bytes",
		"Configured or auto-sized shared ingest buffer memory ceiling in bytes.",
		nil, nil,
	)
)

// RegisterMemoryPools exposes the effective memory ceiling, per-pool limits,
// live usage, peak usage, and query-driven cache evictions on /metrics.
func (pm *PrometheusMetrics) RegisterMemoryPools(root *mem.RootPool) {
	if pm == nil || root == nil {
		return
	}
	pm.registry.MustRegister(memoryPoolCollector{root: root})
}

type memoryPoolCollector struct{ root *mem.RootPool }

func (c memoryPoolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- memEffectiveLimitDesc
	ch <- memPoolLimitDesc
	ch <- memPoolUsedDesc
	ch <- memPoolPeakDesc
	ch <- memPoolRejectionsDesc
	ch <- cacheEvictedForQueryDesc
	ch <- queryMemoryUsedDesc
	ch <- queryMemoryLimitDesc
	ch <- queryMemoryElasticLimitDesc
	ch <- ingestBufferUsedDesc
	ch <- ingestBufferLimitDesc
}

func (c memoryPoolCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(memEffectiveLimitDesc, prometheus.GaugeValue, float64(c.root.EffectiveLimit))
	for _, p := range c.root.Pools() {
		name := p.Name()
		ch <- prometheus.MustNewConstMetric(memPoolLimitDesc, prometheus.GaugeValue, float64(p.Limit()), name)
		ch <- prometheus.MustNewConstMetric(memPoolUsedDesc, prometheus.GaugeValue, float64(p.Used()), name)
		ch <- prometheus.MustNewConstMetric(memPoolPeakDesc, prometheus.GaugeValue, float64(p.Peak()), name)
		ch <- prometheus.MustNewConstMetric(memPoolRejectionsDesc, prometheus.CounterValue, float64(p.Rejections()), name)
	}
	ch <- prometheus.MustNewConstMetric(cacheEvictedForQueryDesc, prometheus.CounterValue, float64(c.root.EvictedForQueryBytes()))
	ch <- prometheus.MustNewConstMetric(queryMemoryUsedDesc, prometheus.GaugeValue, float64(c.root.Query.Used()))
	ch <- prometheus.MustNewConstMetric(queryMemoryLimitDesc, prometheus.GaugeValue, float64(c.root.Query.Limit()))
	ch <- prometheus.MustNewConstMetric(queryMemoryElasticLimitDesc, prometheus.GaugeValue, float64(c.root.Query.ElasticLimit()))
	ch <- prometheus.MustNewConstMetric(ingestBufferUsedDesc, prometheus.GaugeValue, float64(c.root.Ingest.Used()))
	ch <- prometheus.MustNewConstMetric(ingestBufferLimitDesc, prometheus.GaugeValue, float64(c.root.Ingest.Limit()))
}

var (
	resultCacheBytesDesc = prometheus.NewDesc(
		"lynxdb_query_result_cache_bytes",
		"Current bytes held in the query partial-aggregate result cache.",
		nil, nil,
	)
	resultCacheLimitDesc = prometheus.NewDesc(
		"lynxdb_query_result_cache_limit_bytes",
		"Configured byte cap for the query partial-aggregate result cache (0 = disabled).",
		nil, nil,
	)
	resultCacheHitsDesc = prometheus.NewDesc(
		"lynxdb_query_result_cache_hits_total",
		"Total part/chunk lookups satisfied by the query result cache.",
		nil, nil,
	)
	resultCacheMissesDesc = prometheus.NewDesc(
		"lynxdb_query_result_cache_misses_total",
		"Total part/chunk lookups that missed the query result cache.",
		nil, nil,
	)
	resultCacheEvictionsDesc = prometheus.NewDesc(
		"lynxdb_query_result_cache_evictions_total",
		"Total entries evicted from the query result cache.",
		nil, nil,
	)
	resultCacheReusedBlocksDesc = prometheus.NewDesc(
		"lynxdb_query_result_cache_reused_blocks_total",
		"Total blocks answered from cached partial aggregates without opening.",
		nil, nil,
	)
)

func (pm *PrometheusMetrics) registerResultCache(db *database.DB) {
	if pm == nil || db == nil {
		return
	}
	pm.registry.MustRegister(resultCacheCollector{db: db})
}

var systemTableDroppedDesc = prometheus.NewDesc(
	"lynxdb_system_table_dropped_rows_total",
	"Total system.* log table rows dropped due to full buffers.",
	[]string{"table"}, nil,
)

func (pm *PrometheusMetrics) registerSystemTables(db *database.DB) {
	if pm == nil || db == nil {
		return
	}
	pm.registry.MustRegister(systemTableCollector{db: db})
}

type systemTableCollector struct{ db *database.DB }

func (c systemTableCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- systemTableDroppedDesc
}

func (c systemTableCollector) Collect(ch chan<- prometheus.Metric) {
	mgr := c.db.SystemTables()
	if mgr == nil {
		return
	}
	for _, st := range mgr.TableStatuses() {
		if st.Mode == sysdb.ModeVirtual {
			continue
		}
		ch <- prometheus.MustNewConstMetric(systemTableDroppedDesc, prometheus.CounterValue, float64(st.DroppedRows), st.Name)
	}
}

type resultCacheCollector struct{ db *database.DB }

func (c resultCacheCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- resultCacheBytesDesc
	ch <- resultCacheLimitDesc
	ch <- resultCacheHitsDesc
	ch <- resultCacheMissesDesc
	ch <- resultCacheEvictionsDesc
	ch <- resultCacheReusedBlocksDesc
}

func (c resultCacheCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.db.ResultCacheStats()
	ch <- prometheus.MustNewConstMetric(resultCacheBytesDesc, prometheus.GaugeValue, float64(st.Bytes))
	ch <- prometheus.MustNewConstMetric(resultCacheLimitDesc, prometheus.GaugeValue, float64(st.MaxBytes))
	ch <- prometheus.MustNewConstMetric(resultCacheHitsDesc, prometheus.CounterValue, float64(st.Hits))
	ch <- prometheus.MustNewConstMetric(resultCacheMissesDesc, prometheus.CounterValue, float64(st.Misses))
	ch <- prometheus.MustNewConstMetric(resultCacheEvictionsDesc, prometheus.CounterValue, float64(st.Evictions))
	ch <- prometheus.MustNewConstMetric(resultCacheReusedBlocksDesc, prometheus.CounterValue, float64(st.ReusedBlocks))
}

const maxMetricActiveKeys = 50

var queryActiveByKeyDesc = prometheus.NewDesc(
	"lynxdb_query_active_by_key",
	"Active queries holding execution slots per API key (top active keys).",
	[]string{"key"}, nil,
)

type activeByKeyCollector struct{ db *database.DB }

func (c activeByKeyCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- queryActiveByKeyDesc
}

func (c activeByKeyCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.db.AdmissionStats()
	if len(st.ActiveByKey) == 0 {
		return
	}
	type kv struct {
		key    string
		active int
	}
	items := make([]kv, 0, len(st.ActiveByKey))
	for k, v := range st.ActiveByKey {
		if v > 0 {
			items = append(items, kv{key: k, active: v})
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].active != items[j].active {
			return items[i].active > items[j].active
		}
		return items[i].key < items[j].key
	})
	if len(items) > maxMetricActiveKeys {
		items = items[:maxMetricActiveKeys]
	}
	for _, it := range items {
		ch <- prometheus.MustNewConstMetric(queryActiveByKeyDesc, prometheus.GaugeValue, float64(it.active), it.key)
	}
}
