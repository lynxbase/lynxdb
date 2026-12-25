package sysdb

import (
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// RegisterBuiltinTables registers all 20 core virtual and persisted system.*
// tables onto reg using src for live introspection.
func RegisterBuiltinTables(reg *Registry, src *DataSources) {
	if reg == nil {
		return
	}
	// 15 live virtual tables.
	reg.MustRegister(tablesSpec(src))
	reg.MustRegister(columnsSpec(src))
	reg.MustRegister(partsSpec(src))
	reg.MustRegister(processesSpec(src))
	reg.MustRegister(memorySpec(src))
	reg.MustRegister(cachesSpec(src))
	reg.MustRegister(disksSpec(src))
	reg.MustRegister(settingsSpec(src))
	reg.MustRegister(metricsSpec(src))
	reg.MustRegister(functionsSpec())
	reg.MustRegister(buildInfoSpec(src))
	reg.MustRegister(systemTablesSpec(src))
	reg.MustRegister(lakeIndexersSpec(src))
	reg.MustRegister(lakeIndexerOffsetsSpec(src))
	reg.MustRegister(lakeIndexerErrorsSpec(src))

	// 5 operational persisted/ring log tables.
	reg.MustRegister(QueryLogSpec())
	reg.MustRegister(PartLogSpec())
	reg.MustRegister(IngestLogSpec())
	reg.MustRegister(MetricLogSpec())
	reg.MustRegister(ErrorLogSpec())
}

// QueryLogSpec returns the declarative TableSpec for system.query_log.
func QueryLogSpec() TableSpec {
	return TableSpec{
		Name:          "query_log",
		SchemaVersion: 1,
		DefaultMode:   ModePersisted,
		MinScope:      auth.ScopeQuery,
		Description:   "Query execution lifecycle and resource consumption log",
		Columns: []ColumnSpec{
			{Name: "_time", Kind: vec.KindInt, Timestamp: true, Description: "Event timestamp"},
			{Name: "event_type", Kind: vec.KindString, Description: "Lifecycle event (start, finish, exception, canceled)"},
			{Name: "query_id", Kind: vec.KindString, Description: "Query execution identifier"},
			{Name: "dialect", Kind: vec.KindString, Description: "Query frontend dialect (ppl, sql)"},
			{Name: "key_id", Kind: vec.KindString, Description: "Authenticated API key ID"},
			{Name: "query", Kind: vec.KindString, Description: "Raw query text"},
			{Name: "query_hash", Kind: vec.KindString, Description: "Normalized 64-bit hex query fingerprint"},
			{Name: "tables", Kind: vec.KindString, Description: "Comma-separated source tables referenced"},
			{Name: "duration_ms", Kind: vec.KindInt, Description: "Total query duration in milliseconds"},
			{Name: "queue_wait_ms", Kind: vec.KindInt, Description: "Admission queue wait in milliseconds"},
			{Name: "rows_read", Kind: vec.KindInt, Description: "Rows read or matched across blocks"},
			{Name: "bytes_read", Kind: vec.KindInt, Description: "Bytes read across blocks and object storage"},
			{Name: "rows_returned", Kind: vec.KindInt, Description: "Result rows returned"},
			{Name: "blocks_scanned", Kind: vec.KindInt, Description: "Columnar blocks opened"},
			{Name: "blocks_pruned", Kind: vec.KindInt, Description: "Columnar blocks skipped via key, time, stats, or token pruning"},
			{Name: "s3_gets", Kind: vec.KindInt, Description: "Remote object store GET requests issued"},
			{Name: "s3_bytes", Kind: vec.KindInt, Description: "Remote object store bytes fetched"},
			{Name: "peak_memory_bytes", Kind: vec.KindInt, Description: "Peak query memory budget reservation in bytes"},
			{Name: "spill_bytes", Kind: vec.KindInt, Description: "Bytes spilled to external disk operators"},
			{Name: "error_code", Kind: vec.KindString, Description: "Error classification code on failure"},
			{Name: "error_message", Kind: vec.KindString, Description: "Error message on exception or cancellation"},
		},
		Profile: &PersistedProfile{
			Partition:    24 * time.Hour,
			Retention:    14 * 24 * time.Hour,
			MaxBytes:     int64(2 * config.GB),
			SortKey:      []string{"_time", "query_hash"},
			WordIndex:    true,
			NgramFilter:  true,
			RingCapacity: 10000,
		},
	}
}

// QueryLogRow holds one structured row for system.query_log.
type QueryLogRow struct {
	Time            time.Time
	EventType       string // "start", "finish", "exception", "canceled"
	QueryID         string
	Dialect         string // "ppl", "sql"
	KeyID           string
	Query           string
	QueryHash       string
	Tables          string
	DurationMs      int64
	QueueWaitMs     int64
	RowsRead        int64
	BytesRead       int64
	RowsReturned    int64
	BlocksScanned   int64
	BlocksPruned    int64
	S3Gets          int64
	S3Bytes         int64
	PeakMemoryBytes int64
	SpillBytes      int64
	ErrorCode       string
	ErrorMessage    string
}

// WriteSysRow implements LogRow.
func (r *QueryLogRow) WriteSysRow(w *RowWriter) {
	w.PutTimestamp(0, r.Time)
	w.PutString(1, r.EventType)
	w.PutString(2, r.QueryID)
	w.PutString(3, r.Dialect)
	w.PutString(4, r.KeyID)
	w.PutString(5, r.Query)
	w.PutString(6, r.QueryHash)
	w.PutString(7, r.Tables)
	w.PutInt(8, r.DurationMs)
	w.PutInt(9, r.QueueWaitMs)
	w.PutInt(10, r.RowsRead)
	w.PutInt(11, r.BytesRead)
	w.PutInt(12, r.RowsReturned)
	w.PutInt(13, r.BlocksScanned)
	w.PutInt(14, r.BlocksPruned)
	w.PutInt(15, r.S3Gets)
	w.PutInt(16, r.S3Bytes)
	w.PutInt(17, r.PeakMemoryBytes)
	w.PutInt(18, r.SpillBytes)
	w.PutString(19, r.ErrorCode)
	w.PutString(20, r.ErrorMessage)
}

// AppendQueryLog appends r to sink with zero interface boxing allocations.
func AppendQueryLog(sink *LogSink, r *QueryLogRow) bool {
	if sink == nil || r == nil || !sink.Enabled() {
		return false
	}
	w, ok := sink.BeginRow()
	if !ok {
		return false
	}
	r.WriteSysRow(w)
	sink.CommitRow(w)

	return true
}

// PartLogSpec returns the declarative TableSpec for system.part_log.
func PartLogSpec() TableSpec {
	return TableSpec{
		Name:          "part_log",
		SchemaVersion: 1,
		DefaultMode:   ModePersisted,
		MinScope:      auth.ScopeAdmin,
		Description:   "Columnar part flush, merge, tiering, retention, and bulk load lifecycle log",
		Columns: []ColumnSpec{
			{Name: "_time", Kind: vec.KindInt, Timestamp: true, Description: "Event timestamp"},
			{Name: "event_type", Kind: vec.KindString, Description: "Storage event (flush, merge, cold_recompact, tier_move, retention_drop, load)"},
			{Name: "table", Kind: vec.KindString, Description: "Index name"},
			{Name: "partition", Kind: vec.KindString, Description: "Partition identifier"},
			{Name: "part_id", Kind: vec.KindString, Description: "Output or affected part ID"},
			{Name: "merged_from", Kind: vec.KindString, Description: "Comma-separated source part IDs"},
			{Name: "rows", Kind: vec.KindInt, Description: "Rows written, moved, or dropped"},
			{Name: "bytes_on_disk", Kind: vec.KindInt, Description: "Compressed part bytes"},
			{Name: "duration_ms", Kind: vec.KindInt, Description: "Operation duration in milliseconds"},
			{Name: "peak_memory_bytes", Kind: vec.KindInt, Description: "Peak memory reserved during operation"},
			{Name: "error", Kind: vec.KindString, Description: "Error message when operation failed"},
		},
		Profile: &PersistedProfile{
			Partition:    24 * time.Hour,
			Retention:    14 * 24 * time.Hour,
			MaxBytes:     int64(config.GB),
			SortKey:      []string{"table", "_time"},
			WordIndex:    false,
			NgramFilter:  false,
			RingCapacity: 10000,
		},
	}
}

// PartLogRow holds one structured row for system.part_log.
type PartLogRow struct {
	Time            time.Time
	EventType       string // "flush", "merge", "cold_recompact", "tier_move", "retention_drop", "load"
	Table           string
	Partition       string
	PartID          string
	MergedFrom      string
	Rows            int64
	BytesOnDisk     int64
	DurationMs      int64
	PeakMemoryBytes int64
	Error           string
}

// WriteSysRow implements LogRow.
func (r *PartLogRow) WriteSysRow(w *RowWriter) {
	w.PutTimestamp(0, r.Time)
	w.PutString(1, r.EventType)
	w.PutString(2, r.Table)
	w.PutString(3, r.Partition)
	w.PutString(4, r.PartID)
	w.PutString(5, r.MergedFrom)
	w.PutInt(6, r.Rows)
	w.PutInt(7, r.BytesOnDisk)
	w.PutInt(8, r.DurationMs)
	w.PutInt(9, r.PeakMemoryBytes)
	w.PutString(10, r.Error)
}

// AppendPartLog appends r to sink with zero interface boxing allocations.
func AppendPartLog(sink *LogSink, r *PartLogRow) bool {
	if sink == nil || r == nil || !sink.Enabled() {
		return false
	}
	w, ok := sink.BeginRow()
	if !ok {
		return false
	}
	r.WriteSysRow(w)
	sink.CommitRow(w)

	return true
}

// IngestLogSpec returns the declarative TableSpec for system.ingest_log.
func IngestLogSpec() TableSpec {
	return TableSpec{
		Name:          "ingest_log",
		SchemaVersion: 1,
		DefaultMode:   ModePersisted,
		MinScope:      auth.ScopeAdmin,
		Description:   "Batch ingestion outcome and throughput log across protocols",
		Columns: []ColumnSpec{
			{Name: "_time", Kind: vec.KindInt, Timestamp: true, Description: "Event timestamp"},
			{Name: "protocol", Kind: vec.KindString, Description: "Ingest protocol (native, otlp_logs, otlp_traces, hec, syslog, parquet_load)"},
			{Name: "table", Kind: vec.KindString, Description: "Target index name"},
			{Name: "key_id", Kind: vec.KindString, Description: "Authenticated API key ID"},
			{Name: "rows", Kind: vec.KindInt, Description: "Accepted row count"},
			{Name: "bytes", Kind: vec.KindInt, Description: "Payload byte count"},
			{Name: "rejected_rows", Kind: vec.KindInt, Description: "Rejected or expired row count"},
			{Name: "duration_ms", Kind: vec.KindInt, Description: "Batch ingest duration in milliseconds"},
			{Name: "error", Kind: vec.KindString, Description: "Error message if batch failed"},
		},
		Profile: &PersistedProfile{
			Partition:    24 * time.Hour,
			Retention:    7 * 24 * time.Hour,
			MaxBytes:     int64(config.GB),
			SortKey:      []string{"table", "_time"},
			WordIndex:    false,
			NgramFilter:  false,
			RingCapacity: 10000,
		},
	}
}

// IngestLogRow holds one structured row for system.ingest_log.
type IngestLogRow struct {
	Time         time.Time
	Protocol     string // "native", "otlp_logs", "otlp_traces", "hec", "syslog", "parquet_load"
	Table        string
	KeyID        string
	Rows         int64
	Bytes        int64
	RejectedRows int64
	DurationMs   int64
	Error        string
}

// WriteSysRow implements LogRow.
func (r *IngestLogRow) WriteSysRow(w *RowWriter) {
	w.PutTimestamp(0, r.Time)
	w.PutString(1, r.Protocol)
	w.PutString(2, r.Table)
	w.PutString(3, r.KeyID)
	w.PutInt(4, r.Rows)
	w.PutInt(5, r.Bytes)
	w.PutInt(6, r.RejectedRows)
	w.PutInt(7, r.DurationMs)
	w.PutString(8, r.Error)
}

// AppendIngestLog appends r to sink with zero interface boxing allocations.
func AppendIngestLog(sink *LogSink, r *IngestLogRow) bool {
	if sink == nil || r == nil || !sink.Enabled() {
		return false
	}
	w, ok := sink.BeginRow()
	if !ok {
		return false
	}
	r.WriteSysRow(w)
	sink.CommitRow(w)

	return true
}

// MetricLogSpec returns the declarative TableSpec for system.metric_log.
func MetricLogSpec() TableSpec {
	return TableSpec{
		Name:          "metric_log",
		SchemaVersion: 1,
		DefaultMode:   ModePersisted,
		MinScope:      auth.ScopeAdmin,
		Description:   "Periodic time-series samples of server memory, cache, query, ingest, and S3 health",
		Columns: []ColumnSpec{
			{Name: "_time", Kind: vec.KindInt, Timestamp: true, Description: "Sample timestamp"},
			{Name: "rss_bytes", Kind: vec.KindInt, Description: "Process runtime system memory footprint in bytes"},
			{Name: "heap_bytes", Kind: vec.KindInt, Description: "Go live heap allocation in bytes"},
			{Name: "ingest_mem_bytes", Kind: vec.KindInt, Description: "Ingest memory pool used bytes"},
			{Name: "merge_mem_bytes", Kind: vec.KindInt, Description: "Merge memory pool used bytes"},
			{Name: "cache_mem_bytes", Kind: vec.KindInt, Description: "Cache memory pool used bytes"},
			{Name: "query_mem_bytes", Kind: vec.KindInt, Description: "Query memory pool used bytes"},
			{Name: "cache_hit_ratio", Kind: vec.KindFloat, Description: "Combined cache hit ratio in [0.0, 1.0]"},
			{Name: "active_queries", Kind: vec.KindInt, Description: "Currently running queries"},
			{Name: "queued_queries", Kind: vec.KindInt, Description: "Queries waiting in admission queue"},
			{Name: "ingest_rows_delta", Kind: vec.KindInt, Description: "Rows ingested since previous sample"},
			{Name: "s3_gets_delta", Kind: vec.KindInt, Description: "S3 GET operations since previous sample"},
			{Name: "s3_puts_delta", Kind: vec.KindInt, Description: "S3 PUT operations since previous sample"},
		},
		Profile: &PersistedProfile{
			Partition:    24 * time.Hour,
			Retention:    7 * 24 * time.Hour,
			MaxBytes:     int64(512 * config.MB),
			SortKey:      []string{"_time"},
			WordIndex:    false,
			NgramFilter:  false,
			RingCapacity: 8640,
		},
	}
}

// MetricLogRow holds one structured row for system.metric_log.
type MetricLogRow struct {
	Time            time.Time
	RSSBytes        int64
	HeapBytes       int64
	IngestMemBytes  int64
	MergeMemBytes   int64
	CacheMemBytes   int64
	QueryMemBytes   int64
	CacheHitRatio   float64
	ActiveQueries   int64
	QueuedQueries   int64
	IngestRowsDelta int64
	S3GetsDelta     int64
	S3PutsDelta     int64
}

// WriteSysRow implements LogRow.
func (r *MetricLogRow) WriteSysRow(w *RowWriter) {
	w.PutTimestamp(0, r.Time)
	w.PutInt(1, r.RSSBytes)
	w.PutInt(2, r.HeapBytes)
	w.PutInt(3, r.IngestMemBytes)
	w.PutInt(4, r.MergeMemBytes)
	w.PutInt(5, r.CacheMemBytes)
	w.PutInt(6, r.QueryMemBytes)
	w.PutFloat(7, r.CacheHitRatio)
	w.PutInt(8, r.ActiveQueries)
	w.PutInt(9, r.QueuedQueries)
	w.PutInt(10, r.IngestRowsDelta)
	w.PutInt(11, r.S3GetsDelta)
	w.PutInt(12, r.S3PutsDelta)
}

// AppendMetricLog appends r to sink with zero interface boxing allocations.
func AppendMetricLog(sink *LogSink, r *MetricLogRow) bool {
	if sink == nil || r == nil || !sink.Enabled() {
		return false
	}
	w, ok := sink.BeginRow()
	if !ok {
		return false
	}
	r.WriteSysRow(w)
	sink.CommitRow(w)

	return true
}

// ErrorLogSpec returns the declarative TableSpec for system.error_log.
func ErrorLogSpec() TableSpec {
	return TableSpec{
		Name:          "error_log",
		SchemaVersion: 1,
		DefaultMode:   ModePersisted,
		MinScope:      auth.ScopeAdmin,
		Description:   "Structured server operational errors and recovered panics",
		Columns: []ColumnSpec{
			{Name: "_time", Kind: vec.KindInt, Timestamp: true, Description: "Error timestamp"},
			{Name: "level", Kind: vec.KindString, Description: "Severity level (error, panic)"},
			{Name: "component", Kind: vec.KindString, Description: "Subsystem component name"},
			{Name: "error_code", Kind: vec.KindString, Description: "Structured error classification code"},
			{Name: "message", Kind: vec.KindString, Description: "Error or panic description"},
			{Name: "stack_hash", Kind: vec.KindString, Description: "64-bit hex hash of recovered panic stack trace"},
		},
		Profile: &PersistedProfile{
			Partition:    24 * time.Hour,
			Retention:    30 * 24 * time.Hour,
			MaxBytes:     int64(512 * config.MB),
			SortKey:      []string{"component", "_time"},
			WordIndex:    true,
			NgramFilter:  true,
			RingCapacity: 5000,
		},
	}
}

// ErrorLogRow holds one structured row for system.error_log.
type ErrorLogRow struct {
	Time      time.Time
	Level     string // "error", "panic"
	Component string
	ErrorCode string
	Message   string
	StackHash string
}

// WriteSysRow implements LogRow.
func (r *ErrorLogRow) WriteSysRow(w *RowWriter) {
	w.PutTimestamp(0, r.Time)
	w.PutString(1, r.Level)
	w.PutString(2, r.Component)
	w.PutString(3, r.ErrorCode)
	w.PutString(4, r.Message)
	w.PutString(5, r.StackHash)
}

// AppendErrorLog appends r to sink with zero interface boxing allocations.
func AppendErrorLog(sink *LogSink, r *ErrorLogRow) bool {
	if sink == nil || r == nil || !sink.Enabled() {
		return false
	}
	w, ok := sink.BeginRow()
	if !ok {
		return false
	}
	r.WriteSysRow(w)
	sink.CommitRow(w)

	return true
}

const (
	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

// QueryHash computes a deterministic 16-hex-character FNV-1a 64-bit fingerprint
// over whitespace-normalized, literal-masked query text so queries differing
// only in string/number literals or whitespace group under one query_hash.
func QueryHash(q string) string {
	q = strings.TrimSpace(q)
	sum := fnvOffset64

	inSpace := true
	n := len(q)
	for i := 0; i < n; {
		c := q[i]
		// Collapse whitespace.
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			if !inSpace {
				sum = (sum ^ uint64(' ')) * fnvPrime64
				inSpace = true
			}
			i++

			continue
		}
		// Mask single-quoted or double-quoted string literals -> '?'
		if c == '\'' || c == '"' {
			quote := c
			i++
			for i < n {
				if q[i] == '\\' && i+1 < n {
					i += 2

					continue
				}
				if q[i] == quote {
					i++
					if i < n && q[i] == quote {
						i++

						continue
					}

					break
				}
				i++
			}
			sum = (sum ^ uint64('?')) * fnvPrime64
			inSpace = false

			continue
		}
		// Mask standalone numeric literals -> '#'
		if c >= '0' && c <= '9' && (i == 0 || !isIdentChar(q[i-1])) {
			for i < n && ((q[i] >= '0' && q[i] <= '9') || q[i] == '.' || q[i] == '_' ||
				(q[i] >= 'a' && q[i] <= 'z') || (q[i] >= 'A' && q[i] <= 'Z')) {
				i++
			}
			sum = (sum ^ uint64('#')) * fnvPrime64
			inSpace = false

			continue
		}
		// Normalize ASCII keywords/identifiers to lowercase.
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		sum = (sum ^ uint64(c)) * fnvPrime64
		inSpace = false
		i++
	}

	return formatHex64(sum)
}

func isIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
}

// StackHash computes a 16-hex-character FNV-1a 64-bit hash over a panic stack
// trace (or returns "" when stack is empty).
func StackHash(stack []byte) string {
	if len(stack) == 0 {
		return ""
	}
	sum := fnvOffset64
	for _, b := range stack {
		sum = (sum ^ uint64(b)) * fnvPrime64
	}

	return formatHex64(sum)
}

func formatHex64(sum uint64) string {
	const digits = "0123456789abcdef"
	var hexBuf [16]byte
	for i := 15; i >= 0; i-- {
		hexBuf[i] = digits[sum&0xf]
		sum >>= 4
	}

	return string(hexBuf[:])
}

// MetricSampler samples server health counters and memory/cache telemetry into
// system.metric_log on a periodic interval.
type MetricSampler struct {
	src  *DataSources
	mu   sync.Mutex
	init bool
	prev HealthTotals
}

// NewMetricSampler creates a MetricSampler reading from src.
func NewMetricSampler(src *DataSources) *MetricSampler {
	return &MetricSampler{src: src}
}

// SampleOnce collects one point-in-time MetricLogRow and appends it to sink.
func (ms *MetricSampler) SampleOnce(now time.Time, sink *LogSink) bool {
	if ms == nil || sink == nil || !sink.Enabled() {
		return false
	}
	var mstats runtime.MemStats
	runtime.ReadMemStats(&mstats)

	var ingestMem, mergeMem, cacheMem, queryMem int64
	if ms.src != nil && ms.src.RootPool != nil {
		rp := ms.src.RootPool
		ingestMem = rp.Ingest.Used()
		mergeMem = rp.Merge.Used()
		cacheMem = rp.Cache.Used()
		queryMem = rp.Query.Used()
	}

	var hits, misses int64
	if ms.src != nil {
		if ms.src.L1Cache != nil {
			st := ms.src.L1Cache.Stats()
			for i := range st.Hits {
				hits += st.Hits[i]
				misses += st.Misses[i]
			}
		}
		if ms.src.NVMeCache != nil {
			st := ms.src.NVMeCache.Stats()
			for i := range st.Hits {
				hits += st.Hits[i]
				misses += st.Misses[i]
			}
		}
		if ms.src.ResultCacheStats != nil {
			st := ms.src.ResultCacheStats()
			hits += st.Hits
			misses += st.Misses
		}
	}
	var hitRatio float64
	if hits+misses > 0 {
		hitRatio = float64(hits) / float64(hits+misses)
	}

	var cur HealthTotals
	if ms.src != nil && ms.src.HealthTotals != nil {
		cur = ms.src.HealthTotals()
	}

	ms.mu.Lock()
	var rowsDelta, getsDelta, putsDelta int64
	if ms.init {
		rowsDelta = max(0, cur.IngestRowsTotal-ms.prev.IngestRowsTotal)
		getsDelta = max(0, cur.S3GetsTotal-ms.prev.S3GetsTotal)
		putsDelta = max(0, cur.S3PutsTotal-ms.prev.S3PutsTotal)
	}
	ms.prev = cur
	ms.init = true
	ms.mu.Unlock()

	row := MetricLogRow{
		Time:            now,
		RSSBytes:        int64(mstats.Sys - mstats.HeapReleased),
		HeapBytes:       int64(mstats.HeapAlloc),
		IngestMemBytes:  ingestMem,
		MergeMemBytes:   mergeMem,
		CacheMemBytes:   cacheMem,
		QueryMemBytes:   queryMem,
		CacheHitRatio:   hitRatio,
		ActiveQueries:   cur.ActiveQueries,
		QueuedQueries:   cur.QueuedQueries,
		IngestRowsDelta: rowsDelta,
		S3GetsDelta:     getsDelta,
		S3PutsDelta:     putsDelta,
	}

	return AppendMetricLog(sink, &row)
}
