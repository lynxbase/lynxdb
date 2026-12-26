package client

import (
	"encoding/json"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// Meta contains response metadata returned by the server.
type Meta struct {
	TookMS  float64 `json:"took_ms,omitempty"`
	QueryID string  `json:"query_id,omitempty"`
	// Rows is the number of rows a query returned.
	Rows      int   `json:"rows,omitempty"`
	RowsExact *bool `json:"rows_exact,omitempty"`
	// IO carries per-query object-store and tiered-cache I/O counters when
	// remote storage I/O occurred.
	IO *objstore.IOStatsSnapshot `json:"io,omitempty"`
	// Warnings tells what a query could not know to be an error, such as a
	// field that none of the indexes it reads holds.
	Warnings []string `json:"warnings,omitempty"`
}

// QueryResultType identifies the kind of query result.
type QueryResultType string

const (
	ResultTypeParquet   QueryResultType = "parquet" // QueryParquet delivered a native response.
	ResultTypeEvents    QueryResultType = "events"
	ResultTypeAggregate QueryResultType = "aggregate"
	ResultTypeJob       QueryResultType = "job"
)

// Restriction filters each index read before hiding fields.
type Restriction struct {
	Filter string   `json:"filter,omitempty"`
	Hide   []string `json:"hide,omitempty"`
}

// QueryRequest is the request body for POST /api/v1/query and POST /api/v1/sql.
type QueryRequest struct {
	Restrict   *Restriction `json:"restrict,omitempty"`
	Q          string       `json:"q"`
	Lang       string       `json:"lang,omitempty"`
	From       string       `json:"from,omitempty"`
	To         string       `json:"to,omitempty"`
	Limit      int          `json:"limit,omitempty"`
	ExactTotal bool         `json:"exact_total,omitempty"`
	Offset     int          `json:"offset,omitempty"`
	Format     string       `json:"format,omitempty"`
	Timeout    string       `json:"timeout,omitempty"`
	Wait       *float64     `json:"wait,omitempty"`
}

// QueryResult is the polymorphic response from Query().
// Events, Aggregate and Job correspond to Type. QueryParquet returns only
// metadata when the native payload has already been consumed.
type QueryResult struct {
	Type      QueryResultType
	Events    *EventsResult
	Aggregate *AggregateResult
	Job       *JobHandle
	Meta      Meta
}

// EventsResult holds event query results.
type EventsResult struct {
	Events     []map[string]interface{} `json:"events"`
	Total      int                      `json:"total"`
	TotalExact *bool                    `json:"total_exact,omitempty"`
	HasMore    bool                     `json:"has_more"`
}

// AggregateResult holds aggregate query results.
type AggregateResult struct {
	Type      string          `json:"type"`
	Columns   []string        `json:"columns"`
	Rows      [][]interface{} `json:"rows"`
	TotalRows int             `json:"total_rows,omitempty"`
	HasMore   bool            `json:"has_more"`
}

// CancelJobResult reports the state after the server's bounded wait.
type CancelJobResult struct {
	JobID       string `json:"job_id"`
	Status      string `json:"status"`
	Canceled    bool   `json:"canceled"`
	CompletedAt string `json:"completed_at,omitempty"`
}

// JobHandle is returned for async/hybrid queries (HTTP 202).
type JobHandle struct {
	JobID    string       `json:"job_id"`
	Status   string       `json:"status"`
	Progress *JobProgress `json:"progress,omitempty"`
}

// JobProgress is what is known of a running or queued job.
type JobProgress struct {
	Status      string `json:"status"`
	ElapsedMS   int64  `json:"elapsed_ms"`
	QueueWaitMS int64  `json:"queue_wait_ms,omitempty"`
}

// JobResult is the full response from GetJob().
type JobResult struct {
	Type        string           `json:"type"`
	JobID       string           `json:"job_id"`
	KeyID       string           `json:"key_id,omitempty"`
	KeyName     string           `json:"key_name,omitempty"`
	Status      string           `json:"status"`
	Query       string           `json:"query,omitempty"`
	CreatedAt   string           `json:"created_at,omitempty"`
	CompletedAt string           `json:"completed_at,omitempty"`
	QueueWaitMS int64            `json:"queue_wait_ms,omitempty"`
	Progress    *JobProgress     `json:"progress,omitempty"`
	Results     *json.RawMessage `json:"results,omitempty"`
	Error       *JobError        `json:"error,omitempty"`
	Meta        Meta             `json:"-"`
}

// JobError is the error detail for a failed job.
type JobError struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	Suggestion string `json:"suggestion,omitempty"`
}

// JobListResult is the response from ListJobs().
type JobListResult struct {
	Jobs []JobSummary `json:"jobs"`
}

// JobSummary is a brief job entry from ListJobs().
type JobSummary struct {
	JobID       string `json:"job_id"`
	KeyID       string `json:"key_id,omitempty"`
	KeyName     string `json:"key_name,omitempty"`
	Status      string `json:"status"`
	Query       string `json:"query"`
	CreatedAt   string `json:"created_at,omitempty"`
	QueueWaitMS int64  `json:"queue_wait_ms,omitempty"`
}

// ExplainResult is the response from Explain() and ExplainSQL().
type ExplainResult struct {
	IsValid   bool              `json:"is_valid"`
	Parsed    *ExplainParsed    `json:"parsed,omitempty"`
	Execution *ExplainExecution `json:"execution,omitempty"`
	Errors    []ExplainError    `json:"errors"`
}

// ExplainExecution reports execution timing and row count when analyze=true.
type ExplainExecution struct {
	TookMS float64 `json:"took_ms"`
	Rows   int     `json:"rows"`
}

// ExplainParsed describes a compiled query: its IR plans and scan hints.
type ExplainParsed struct {
	ResultType     string              `json:"result_type"`
	EstimatedCost  string              `json:"estimated_cost"`
	UsesFullScan   bool                `json:"uses_full_scan"`
	FieldsRead     []string            `json:"fields_read"`
	SearchTerms    []string            `json:"search_terms,omitempty"`
	HasTimeBounds  bool                `json:"has_time_bounds,omitempty"`
	LogicalPlan    string              `json:"logical_plan"`
	OptimizedPlan  string              `json:"optimized_plan"`
	CompileMS      float64             `json:"compile_ms,omitempty"`
	OptimizerRules []ExplainRuleDetail `json:"optimizer_rules,omitempty"`
	SourceScope    *ExplainSourceScope `json:"source_scope,omitempty"`
}

// ExplainRuleDetail is an optimizer rule and the number of times it fired.
type ExplainRuleDetail struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

// ExplainSourceScope describes the resolved source scope.
type ExplainSourceScope struct {
	Type                  string   `json:"type"`
	Sources               []string `json:"sources,omitempty"`
	Pattern               string   `json:"pattern,omitempty"`
	TotalSourcesAvailable int      `json:"total_sources_available,omitempty"`
}

// ExplainError is a compile error returned by Explain().
type ExplainError struct {
	Kind       string         `json:"kind,omitempty"`
	Position   *ErrorPosition `json:"position,omitempty"`
	Expected   []string       `json:"expected,omitempty"`
	Message    string         `json:"message"`
	Suggestion string         `json:"suggestion,omitempty"`
}

// ErrorPosition is the line and column of a compile error, both 1-based.
type ErrorPosition struct {
	Line   int `json:"line"`
	Column int `json:"column"`
}

// IngestEvent is one event for IngestEvents: its text, time in seconds
// since the epoch, origin, index and fields.
type IngestEvent struct {
	Event      string                 `json:"event"`
	Time       *float64               `json:"time,omitempty"`
	Source     string                 `json:"source,omitempty"`
	Sourcetype string                 `json:"sourcetype,omitempty"`
	Host       string                 `json:"host,omitempty"`
	Index      string                 `json:"index,omitempty"`
	Fields     map[string]interface{} `json:"fields,omitempty"`
}

// IngestResult is the response from the ingest endpoints.
type IngestResult struct {
	Accepted int `json:"accepted"`
	Failed   int `json:"failed"`
	// Expired counts the events older than the server's retention, which
	// it did not store.
	Expired   int    `json:"expired"`
	Truncated bool   `json:"truncated,omitempty"`
	Warning   string `json:"warning,omitempty"`
	// CombinedFields lists, for a Parquet file, the fields for which a row
	// had values under a dotted name and a nested path, kept as an array.
	CombinedFields []string `json:"combined_fields,omitempty"`
	// FoldedIntoTime lists, for a Parquet file, the timestamp and date
	// columns whose every value is the event time cut to one unit.
	FoldedIntoTime []string `json:"folded_into_time,omitempty"`
}

// IngestOpts configures IngestRaw().
type IngestOpts struct {
	Source      string
	Sourcetype  string
	Index       string
	ContentType string
}

// FieldInfo describes a field and the indexes that hold it.
type FieldInfo struct {
	Name    string   `json:"name"`
	Indexes []string `json:"indexes,omitempty"`
}

// FieldValuesResult is the response from FieldValues().
type FieldValuesResult struct {
	Field  string       `json:"field"`
	Values []FieldValue `json:"values"`
	Meta   Meta         `json:"-"`
}

// FieldValue is a value of a field and the number of events that hold it.
type FieldValue struct {
	Value interface{} `json:"value"`
	Count int64       `json:"count"`
}

// ServerStatus is the response from Status().
type ServerStatus struct {
	Version               string           `json:"version"`
	UptimeSeconds         int              `json:"uptime_seconds"`
	Health                string           `json:"health"`
	Reasons               []string         `json:"reasons"`
	Storage               StatusStorage    `json:"storage"`
	Events                StatusEvents     `json:"events"`
	Queries               StatusQueries    `json:"queries"`
	QueryMemoryUsedBytes  int64            `json:"query_memory_used_bytes,omitempty"`
	QueryMemoryLimitBytes int64            `json:"query_memory_limit_bytes,omitempty"`
	Retention             *StatusRetention `json:"retention,omitempty"`
}

// StatusStorage holds storage usage info.
type StatusStorage struct {
	UsedBytes      int64 `json:"used_bytes"`
	LocalHotBytes  int64 `json:"local_hot_bytes"`
	LocalColdBytes int64 `json:"local_cold_bytes"`
	S3Bytes        int64 `json:"s3_bytes"`
}

// StatusEvents holds event counts.
type StatusEvents struct {
	Total int64 `json:"total"`
}

// StatusQueries holds query stats.
type StatusQueries struct {
	Active      int            `json:"active"`
	MaxActive   int            `json:"max_active,omitempty"`
	Queued      int            `json:"queued"`
	MaxQueued   int            `json:"max_queued,omitempty"`
	ActiveByKey map[string]int `json:"active_by_key,omitempty"`
	QueuedByKey map[string]int `json:"queued_by_key,omitempty"`
}

// StatusRetention holds retention policy info.
type StatusRetention struct {
	Policy      string `json:"policy,omitempty"`
	OldestEvent string `json:"oldest_event,omitempty"`
}

// HealthResult is the response from Health().
type HealthResult struct {
	Status                string   `json:"status"`
	Reasons               []string `json:"reasons"`
	Version               string   `json:"version,omitempty"`
	S3Unreachable         bool     `json:"s3_unreachable,omitempty"`
	S3StagingBacklogBytes int64    `json:"s3_staging_backlog_bytes,omitempty"`
}

// ReadyResult is the response from Ready().
type ReadyResult struct {
	Ready   bool     `json:"ready"`
	Reasons []string `json:"reasons"`
}

// StatsResult is the response from Stats().
type StatsResult struct {
	UptimeSeconds         int            `json:"uptime_seconds"`
	StorageBytes          int64          `json:"storage_bytes"`
	LocalHotBytes         int64          `json:"local_hot_bytes"`
	LocalColdBytes        int64          `json:"local_cold_bytes"`
	S3Bytes               int64          `json:"s3_bytes"`
	TotalEvents           int64          `json:"total_events"`
	IndexCount            int            `json:"index_count"`
	UnavailableIndexCount int            `json:"unavailable_index_count"`
	PartCount             int            `json:"part_count"`
	QueryMemoryUsedBytes  int64          `json:"query_memory_used_bytes,omitempty"`
	QueryMemoryLimitBytes int64          `json:"query_memory_limit_bytes,omitempty"`
	OldestEvent           string         `json:"oldest_event,omitempty"`
	NewestEvent           string         `json:"newest_event,omitempty"`
	Indexes               []IndexInfo    `json:"indexes,omitempty"`
	Jobs                  map[string]int `json:"jobs,omitempty"`
}

// IndexInfo describes an index from the server.
type IndexInfo struct {
	Name                 string `json:"name"`
	State                string `json:"state,omitempty"`
	Error                string `json:"error,omitempty"`
	Events               int64  `json:"events"`
	Bytes                int64  `json:"bytes"`
	LocalHotBytes        int64  `json:"local_hot_bytes"`
	LocalColdBytes       int64  `json:"local_cold_bytes"`
	S3Bytes              int64  `json:"s3_bytes"`
	Parts                int    `json:"parts"`
	Retention            string `json:"retention,omitempty"`
	RetentionOverride    string `json:"retention_override,omitempty"`
	MaxTimeRangeOverride string `json:"max_time_range_override,omitempty"`
	FirstEvent           string `json:"first_event,omitempty"`
	LastEvent            string `json:"last_event,omitempty"`

	FoldedIntoTime []string `json:"folded_into_time,omitempty"`
}

// DeleteIndexResult describes the events and committed part bytes removed.
type DeleteIndexResult struct {
	Index  string `json:"index"`
	Events uint64 `json:"events"`
	Bytes  int64  `json:"bytes"`
}

// HistogramResult is the response from Histogram().
type HistogramResult struct {
	Interval string            `json:"interval"`
	Buckets  []HistogramBucket `json:"buckets"`
	Total    int64             `json:"total"`
	Meta     Meta              `json:"-"`
}

// HistogramBucket is a single time bucket.
type HistogramBucket struct {
	Time  time.Time `json:"time"`
	Count int64     `json:"count"`
}

// StreamError is an error carried in a terminal __meta frame after rows were
// already streamed over HTTP 200.
type StreamError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// StreamMeta is the __meta line from NDJSON streaming.
type StreamMeta struct {
	Total    int                       `json:"total"`
	TookMS   int64                     `json:"took_ms"`
	Warnings []string                  `json:"warnings,omitempty"`
	Stats    json.RawMessage           `json:"stats,omitempty"`
	IO       *objstore.IOStatsSnapshot `json:"io,omitempty"`
	Error    *StreamError              `json:"error,omitempty"`
}

// ConfigResult is the response from GetConfig().
type ConfigResult map[string]interface{}

// ConfigPatch is the request body for PatchConfig().
type ConfigPatch struct {
	Retention *string `json:"retention,omitempty"`
	Listen    *string `json:"listen,omitempty"`
}

// ESBulkResult is the response from ESBulk().
type ESBulkResult struct {
	Took   int          `json:"took"`
	Errors bool         `json:"errors"`
	Items  []ESBulkItem `json:"items"`
}

// ESBulkItem is the result of one action of a bulk request, under the name
// of the action.
type ESBulkItem struct {
	Index  ESBulkItemDetail `json:"index"`
	Create ESBulkItemDetail `json:"create"`
}

// Status returns the HTTP status of the action.
func (it ESBulkItem) Status() int {
	if it.Create.Status != 0 {
		return it.Create.Status
	}

	return it.Index.Status
}

// ESBulkItemDetail is the detail of a bulk item result.
type ESBulkItemDetail struct {
	ID     string `json:"_id"`
	Status int    `json:"status"`
}

// ESClusterInfoResult is the response from ESClusterInfo().
type ESClusterInfoResult struct {
	Name        string `json:"name"`
	ClusterName string `json:"cluster_name"`
	Version     struct {
		Number string `json:"number"`
	} `json:"version"`
}
