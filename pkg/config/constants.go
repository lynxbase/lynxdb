package config

// Environment variable names for LynxDB configuration.
// Defined here so they can be referenced in envBindings, Entries, and elsewhere.
const (
	// LYNXDB_AUTH_ENABLED is the enable or disable API key authentication.
	// YAML key: auth.enabled. Default: false.
	LYNXDB_AUTH_ENABLED = "LYNXDB_AUTH_ENABLED"
	// LYNXDB_AUTH_ROOT_KEY supplies the initial root API key directly.
	// YAML key: auth.root_key. Default: "".
	LYNXDB_AUTH_ROOT_KEY = "LYNXDB_AUTH_ROOT_KEY"
	// LYNXDB_AUTH_ROOT_KEY_FILE is the path to a file containing the initial root API key.
	// YAML key: auth.root_key_file. Default: "".
	LYNXDB_AUTH_ROOT_KEY_FILE = "LYNXDB_AUTH_ROOT_KEY_FILE"
	// LYNXDB_ROOT_KEY is a shorthand alias for LYNXDB_AUTH_ROOT_KEY.
	// YAML key: auth.root_key. Default: "".
	LYNXDB_ROOT_KEY = "LYNXDB_ROOT_KEY"
	// LYNXDB_ROOT_KEY_FILE is a shorthand alias for LYNXDB_AUTH_ROOT_KEY_FILE.
	// YAML key: auth.root_key_file. Default: "".
	LYNXDB_ROOT_KEY_FILE = "LYNXDB_ROOT_KEY_FILE"
	// LYNXDB_CONFIG is the path to the YAML config file (overrides auto-discovery).
	LYNXDB_CONFIG = "LYNXDB_CONFIG"
	// LYNXDB_DATA_DIR is the root data directory for persistent storage.
	// YAML key: data_dir. Default: ~/.local/share/lynxdb.
	LYNXDB_DATA_DIR = "LYNXDB_DATA_DIR"
	// LYNXDB_HTTP_CH_LISTEN is the optional dedicated ClickHouse HTTP listen address.
	// YAML key: http.ch_listen. Default: "".
	LYNXDB_HTTP_CH_LISTEN = "LYNXDB_HTTP_CH_LISTEN"
	// LYNXDB_HTTP_IDLE_TIMEOUT is the HTTP keep-alive idle timeout.
	// YAML key: http.idle_timeout. Default: 120s.
	LYNXDB_HTTP_IDLE_TIMEOUT = "LYNXDB_HTTP_IDLE_TIMEOUT"
	// LYNXDB_HTTP_RATE_LIMIT is the requests per second per IP (0 = unlimited).
	// YAML key: http.rate_limit. Default: 0.
	LYNXDB_HTTP_RATE_LIMIT = "LYNXDB_HTTP_RATE_LIMIT"
	// LYNXDB_HTTP_SHUTDOWN_TIMEOUT is the graceful shutdown timeout.
	// YAML key: http.shutdown_timeout. Default: 30s.
	LYNXDB_HTTP_SHUTDOWN_TIMEOUT = "LYNXDB_HTTP_SHUTDOWN_TIMEOUT"
	// LYNXDB_INGEST_BUFFER_WAIT_TIMEOUT is the max wait for ingest buffer headroom before 429.
	// YAML key: ingest.buffer_wait_timeout. Default: 5s.
	LYNXDB_INGEST_BUFFER_WAIT_TIMEOUT = "LYNXDB_INGEST_BUFFER_WAIT_TIMEOUT"
	// LYNXDB_INGEST_THROTTLE_RUNS_TO_MERGE sets ingest.throttle_runs_to_merge. Default: 0.
	LYNXDB_INGEST_THROTTLE_RUNS_TO_MERGE = "LYNXDB_INGEST_THROTTLE_RUNS_TO_MERGE"
	// LYNXDB_INGEST_MAX_RUNS_TO_MERGE sets ingest.max_runs_to_merge. Default: 0.
	LYNXDB_INGEST_MAX_RUNS_TO_MERGE = "LYNXDB_INGEST_MAX_RUNS_TO_MERGE"
	// LYNXDB_INGEST_THROTTLE_PARTS sets ingest.throttle_parts. Default: 0.
	LYNXDB_INGEST_THROTTLE_PARTS = "LYNXDB_INGEST_THROTTLE_PARTS"
	// LYNXDB_INGEST_MAX_PARTS sets ingest.max_parts. Default: 0.
	LYNXDB_INGEST_MAX_PARTS = "LYNXDB_INGEST_MAX_PARTS"
	// LYNXDB_INGEST_BACKPRESSURE_WAIT_TIMEOUT sets ingest.backpressure_wait_timeout. Default: 5s.
	LYNXDB_INGEST_BACKPRESSURE_WAIT_TIMEOUT = "LYNXDB_INGEST_BACKPRESSURE_WAIT_TIMEOUT"
	// LYNXDB_INGEST_DURABILITY is the default ingest durability mode: memory, local_wal, or s3_durable.
	// YAML key: ingest.durability. Default: memory.
	LYNXDB_INGEST_DURABILITY = "LYNXDB_INGEST_DURABILITY"
	// LYNXDB_INGEST_ES_COMPAT_ADVERTISED_VERSION is the version shown to Elasticsearch shippers.
	// YAML key: ingest.es_compat.advertised_version. Default: 8.15.0.
	LYNXDB_INGEST_ES_COMPAT_ADVERTISED_VERSION = "LYNXDB_INGEST_ES_COMPAT_ADVERTISED_VERSION"
	// LYNXDB_INGEST_ES_COMPAT_CLUSTER_NAME is the cluster name in Elasticsearch handshake.
	// YAML key: ingest.es_compat.cluster_name. Default: lynxdb.
	LYNXDB_INGEST_ES_COMPAT_CLUSTER_NAME = "LYNXDB_INGEST_ES_COMPAT_CLUSTER_NAME"
	// LYNXDB_INGEST_ES_COMPAT_ENABLED is the enable drop-in Elasticsearch shipper endpoints.
	// YAML key: ingest.es_compat.enabled. Default: true.
	LYNXDB_INGEST_ES_COMPAT_ENABLED = "LYNXDB_INGEST_ES_COMPAT_ENABLED"
	// LYNXDB_INGEST_LIMITS_MAX_COMPRESSED_BODY_BYTES is the max compressed shipper request body.
	// YAML key: ingest.limits.max_compressed_body_bytes. Default: 32mb.
	LYNXDB_INGEST_LIMITS_MAX_COMPRESSED_BODY_BYTES = "LYNXDB_INGEST_LIMITS_MAX_COMPRESSED_BODY_BYTES"
	// LYNXDB_INGEST_LIMITS_MAX_DECOMPRESSED_BODY_BYTES is the max decoded shipper request body.
	// YAML key: ingest.limits.max_decompressed_body_bytes. Default: 256mb.
	LYNXDB_INGEST_LIMITS_MAX_DECOMPRESSED_BODY_BYTES = "LYNXDB_INGEST_LIMITS_MAX_DECOMPRESSED_BODY_BYTES"
	// LYNXDB_INGEST_MAX_BATCH_SIZE is the max events per streaming batch.
	// YAML key: ingest.max_batch_size. Default: 1000.
	LYNXDB_INGEST_MAX_BATCH_SIZE = "LYNXDB_INGEST_MAX_BATCH_SIZE"
	// LYNXDB_INGEST_MAX_BODY_SIZE is the max HTTP request body size.
	// YAML key: ingest.max_body_size. Default: 100mb.
	LYNXDB_INGEST_MAX_BODY_SIZE = "LYNXDB_INGEST_MAX_BODY_SIZE"
	// LYNXDB_INGEST_MAX_BUFFER_BYTES caps combined ingest buffer memory across all indexes (0 = auto 15% RAM).
	// YAML key: ingest.max_buffer_bytes. Default: 0.
	LYNXDB_INGEST_MAX_BUFFER_BYTES = "LYNXDB_INGEST_MAX_BUFFER_BYTES"
	// LYNXDB_INGEST_MAX_INDEXES caps total open indexes (0 = unlimited).
	// YAML key: ingest.max_indexes. Default: 0.
	LYNXDB_INGEST_MAX_INDEXES = "LYNXDB_INGEST_MAX_INDEXES"
	// LYNXDB_INGEST_MAX_LINE_BYTES is the max bytes per single line in streaming ingest.
	// YAML key: ingest.max_line_bytes. Default: 1048576.
	LYNXDB_INGEST_MAX_LINE_BYTES = "LYNXDB_INGEST_MAX_LINE_BYTES"
	// LYNXDB_INGEST_MODE is the ingest mode (empty = auto).
	// YAML key: ingest.mode. Default: "".
	LYNXDB_INGEST_MODE = "LYNXDB_INGEST_MODE"
	// LYNXDB_INGEST_OTLP_GRPC_LISTEN is the OTLP/gRPC listen address (empty = disabled).
	// YAML key: ingest.otlp.grpc_listen. Default: "".
	LYNXDB_INGEST_OTLP_GRPC_LISTEN = "LYNXDB_INGEST_OTLP_GRPC_LISTEN"
	// LYNXDB_INGEST_OTLP_GRPC_MAX_RECV_BYTES is the OTLP/gRPC max receive message size.
	// YAML key: ingest.otlp.grpc_max_recv_bytes. Default: 64mb.
	LYNXDB_INGEST_OTLP_GRPC_MAX_RECV_BYTES = "LYNXDB_INGEST_OTLP_GRPC_MAX_RECV_BYTES"
	// LYNXDB_INGEST_OTLP_HTTP_LISTEN is the OTLP/HTTP listen address (empty = disabled).
	// YAML key: ingest.otlp.http_listen. Default: "".
	LYNXDB_INGEST_OTLP_HTTP_LISTEN = "LYNXDB_INGEST_OTLP_HTTP_LISTEN"
	// LYNXDB_INGEST_OTLP_MAX_SPAN_BYTES caps a single OTLP trace span payload size.
	// YAML key: ingest.otlp.max_span_bytes. Default: 16mb.
	LYNXDB_INGEST_OTLP_MAX_SPAN_BYTES = "LYNXDB_INGEST_OTLP_MAX_SPAN_BYTES"
	// LYNXDB_INGEST_OTLP_ROUTING_ALLOW_ATTRIBUTE_ROUTING enables resource attribute OTLP routing.
	// YAML key: ingest.otlp.routing.allow_attribute_routing. Default: true.
	LYNXDB_INGEST_OTLP_ROUTING_ALLOW_ATTRIBUTE_ROUTING = "LYNXDB_INGEST_OTLP_ROUTING_ALLOW_ATTRIBUTE_ROUTING"
	// LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_LOGS_INDEX is the fallback index for OTLP logs.
	// YAML key: ingest.otlp.routing.default_logs_index. Default: "main".
	LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_LOGS_INDEX = "LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_LOGS_INDEX"
	// LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_TRACES_INDEX is the fallback index for OTLP traces.
	// YAML key: ingest.otlp.routing.default_traces_index. Default: "traces".
	LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_TRACES_INDEX = "LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_TRACES_INDEX"
	// LYNXDB_INGEST_OTLP_ROUTING_HEADER_NAME is the OTLP routing header name.
	// YAML key: ingest.otlp.routing.header_name. Default: "X-Lynx-Index".
	LYNXDB_INGEST_OTLP_ROUTING_HEADER_NAME = "LYNXDB_INGEST_OTLP_ROUTING_HEADER_NAME"
	// LYNXDB_INGEST_OTLP_ROUTING_RESOURCE_ATTR_KEY is the resource attribute key for OTLP routing.
	// YAML key: ingest.otlp.routing.resource_attr_key. Default: "lynx.index".
	LYNXDB_INGEST_OTLP_ROUTING_RESOURCE_ATTR_KEY = "LYNXDB_INGEST_OTLP_ROUTING_RESOURCE_ATTR_KEY"
	// LYNXDB_INGEST_SPLUNK_HEC_ENABLED is the enable Splunk HEC-compatible routes.
	// YAML key: ingest.splunk_hec.enabled. Default: true.
	LYNXDB_INGEST_SPLUNK_HEC_ENABLED = "LYNXDB_INGEST_SPLUNK_HEC_ENABLED"
	// LYNXDB_INGEST_WAL_BATCH_BYTES sets the WAL group-commit byte threshold (0 = mode default).
	// YAML key: ingest.wal.batch_bytes. Default: 0.
	LYNXDB_INGEST_WAL_BATCH_BYTES = "LYNXDB_INGEST_WAL_BATCH_BYTES"
	// LYNXDB_INGEST_WAL_COMMIT_INTERVAL sets the WAL group-commit wait interval (0 = mode default).
	// YAML key: ingest.wal.commit_interval. Default: 0s.
	LYNXDB_INGEST_WAL_COMMIT_INTERVAL = "LYNXDB_INGEST_WAL_COMMIT_INTERVAL"
	// LYNXDB_INGEST_WAL_S3_BUCKET sets the optional S3 / S3 Express One Zone bucket for s3_durable WAL.
	// YAML key: ingest.wal.s3_bucket. Default: "".
	LYNXDB_INGEST_WAL_S3_BUCKET = "LYNXDB_INGEST_WAL_S3_BUCKET"
	// LYNXDB_INGEST_WAL_S3_ENDPOINT sets the optional S3 endpoint for s3_durable WAL.
	// YAML key: ingest.wal.s3_endpoint. Default: "".
	LYNXDB_INGEST_WAL_S3_ENDPOINT = "LYNXDB_INGEST_WAL_S3_ENDPOINT"
	// LYNXDB_INGEST_WAL_S3_PREFIX sets the optional S3 key prefix for s3_durable WAL.
	// YAML key: ingest.wal.s3_prefix. Default: "".
	LYNXDB_INGEST_WAL_S3_PREFIX = "LYNXDB_INGEST_WAL_S3_PREFIX"
	// LYNXDB_INGEST_WAL_S3_REGION sets the optional AWS region for s3_durable WAL.
	// YAML key: ingest.wal.s3_region. Default: "".
	LYNXDB_INGEST_WAL_S3_REGION = "LYNXDB_INGEST_WAL_S3_REGION"
	// LYNXDB_INGEST_WAL_SEGMENT_BYTES sets the local WAL segment rotation size.
	// YAML key: ingest.wal.segment_bytes. Default: 64mb.
	LYNXDB_INGEST_WAL_SEGMENT_BYTES = "LYNXDB_INGEST_WAL_SEGMENT_BYTES"
	// LYNXDB_INGEST_LOAD_ALLOWED_S3_BUCKETS sets comma-separated allowlisted S3 bucket/prefix patterns.
	// YAML key: ingest.load.allowed_s3_buckets. Default: [].
	LYNXDB_INGEST_LOAD_ALLOWED_S3_BUCKETS = "LYNXDB_INGEST_LOAD_ALLOWED_S3_BUCKETS"
	// LYNXDB_INGEST_LOAD_ALLOWED_LOCAL_PATHS sets comma-separated allowlisted local directories.
	// YAML key: ingest.load.allowed_local_paths. Default: [].
	LYNXDB_INGEST_LOAD_ALLOWED_LOCAL_PATHS = "LYNXDB_INGEST_LOAD_ALLOWED_LOCAL_PATHS"
	// LYNXDB_INGEST_LOAD_ALLOWED_HTTP_PREFIXES sets comma-separated allowlisted HTTP(S) URL prefixes.
	// YAML key: ingest.load.allowed_http_prefixes. Default: [].
	LYNXDB_INGEST_LOAD_ALLOWED_HTTP_PREFIXES = "LYNXDB_INGEST_LOAD_ALLOWED_HTTP_PREFIXES"
	// LYNXDB_INGEST_LOAD_MAX_PREFETCH_BYTES caps remote Parquet prefetch memory (0 = auto).
	// YAML key: ingest.load.max_prefetch_bytes. Default: 0.
	LYNXDB_INGEST_LOAD_MAX_PREFETCH_BYTES = "LYNXDB_INGEST_LOAD_MAX_PREFETCH_BYTES"
	// LYNXDB_INGEST_LOAD_CHECKPOINT_ROW_GROUPS sets row groups per checkpoint slice for >= 4 GiB Parquet files.
	// YAML key: ingest.load.checkpoint_row_groups. Default: 15.
	LYNXDB_INGEST_LOAD_CHECKPOINT_ROW_GROUPS = "LYNXDB_INGEST_LOAD_CHECKPOINT_ROW_GROUPS"
	// LYNXDB_INGEST_LOAD_LEDGER_RETENTION sets retention duration for LXMF v1 load ledger entries.
	// YAML key: ingest.load.ledger_retention. Default: 30d.
	LYNXDB_INGEST_LOAD_LEDGER_RETENTION = "LYNXDB_INGEST_LOAD_LEDGER_RETENTION"
	// LYNXDB_INGEST_LOAD_MAX_CONCURRENT_JOBS caps concurrent server-side load jobs.
	// YAML key: ingest.load.max_concurrent_jobs. Default: 4.
	LYNXDB_INGEST_LOAD_MAX_CONCURRENT_JOBS = "LYNXDB_INGEST_LOAD_MAX_CONCURRENT_JOBS"
	// LYNXDB_INGEST_LOAD_JOB_TTL sets retention duration for completed load job status entries.
	// YAML key: ingest.load.job_ttl. Default: 24h.
	LYNXDB_INGEST_LOAD_JOB_TTL = "LYNXDB_INGEST_LOAD_JOB_TTL"
	// LYNXDB_EXPORT_ALLOWED_S3_BUCKETS sets comma-separated allowlisted S3 bucket/prefix patterns for export.
	// YAML key: export.allowed_s3_buckets. Default: [].
	LYNXDB_EXPORT_ALLOWED_S3_BUCKETS = "LYNXDB_EXPORT_ALLOWED_S3_BUCKETS"
	// LYNXDB_EXPORT_ALLOWED_LOCAL_PATHS sets comma-separated allowlisted local directories for export.
	// YAML key: export.allowed_local_paths. Default: [].
	LYNXDB_EXPORT_ALLOWED_LOCAL_PATHS = "LYNXDB_EXPORT_ALLOWED_LOCAL_PATHS"
	// LYNXDB_EXPORT_MAX_CONCURRENT_JOBS caps concurrent server-side export jobs.
	// YAML key: export.max_concurrent_jobs. Default: 4.
	LYNXDB_EXPORT_MAX_CONCURRENT_JOBS = "LYNXDB_EXPORT_MAX_CONCURRENT_JOBS"
	// LYNXDB_EXPORT_JOB_TTL sets retention duration for completed export job status entries.
	// YAML key: export.job_ttl. Default: 24h.
	LYNXDB_EXPORT_JOB_TTL = "LYNXDB_EXPORT_JOB_TTL"
	// LYNXDB_EXPORT_MAX_MEMORY_BYTES caps memory reserved by one streaming export job (0 = auto).
	// YAML key: export.max_memory_bytes. Default: 0.
	LYNXDB_EXPORT_MAX_MEMORY_BYTES = "LYNXDB_EXPORT_MAX_MEMORY_BYTES"
	// LYNXDB_LISTEN is the listen address for the HTTP API server.
	// YAML key: listen. Default: localhost:3100.
	LYNXDB_LISTEN = "LYNXDB_LISTEN"
	// LYNXDB_LOG_LEVEL is the log level: debug, info, warn, error.
	// YAML key: log_level. Default: info.
	LYNXDB_LOG_LEVEL = "LYNXDB_LOG_LEVEL"
	// LYNXDB_QUERY_DEFAULT_RESULT_LIMIT is the default result row limit.
	// YAML key: query.default_result_limit. Default: 1000.
	LYNXDB_QUERY_DEFAULT_RESULT_LIMIT = "LYNXDB_QUERY_DEFAULT_RESULT_LIMIT"
	// LYNXDB_QUERY_JOB_TTL is the completed job retention time.
	// YAML key: query.job_ttl. Default: 5m.
	LYNXDB_QUERY_JOB_TTL = "LYNXDB_QUERY_JOB_TTL"
	// LYNXDB_QUERY_MAX_CONCURRENT is the max concurrent queries.
	// YAML key: query.max_concurrent. Default: 32.
	LYNXDB_QUERY_MAX_CONCURRENT = "LYNXDB_QUERY_MAX_CONCURRENT"
	// LYNXDB_QUERY_MAX_CONCURRENT_PER_KEY is the default per-key concurrent query soft cap (0 = auto).
	// YAML key: query.max_concurrent_per_key. Default: 0.
	LYNXDB_QUERY_MAX_CONCURRENT_PER_KEY = "LYNXDB_QUERY_MAX_CONCURRENT_PER_KEY"
	// LYNXDB_QUERY_MAX_QUEUED is the max queued queries waiting for a slot (0 = reject immediately).
	// YAML key: query.max_queued. Default: 128.
	LYNXDB_QUERY_MAX_QUEUED = "LYNXDB_QUERY_MAX_QUEUED"
	// LYNXDB_QUERY_QUEUE_TIMEOUT is the max time a query waits in queue (0 = reject immediately).
	// YAML key: query.queue_timeout. Default: 10s.
	LYNXDB_QUERY_QUEUE_TIMEOUT = "LYNXDB_QUERY_QUEUE_TIMEOUT"
	// LYNXDB_QUERY_MAX_MEMORY is the max memory one query may hold (0 = auto).
	// YAML key: query.max_memory. Default: 0 (auto).
	LYNXDB_QUERY_MAX_MEMORY = "LYNXDB_QUERY_MAX_MEMORY"
	// LYNXDB_QUERY_MAX_TOTAL_MEMORY is the max memory all running queries hold together (0 = auto).
	// YAML key: query.max_total_memory. Default: 0 (auto).
	LYNXDB_QUERY_MAX_TOTAL_MEMORY = "LYNXDB_QUERY_MAX_TOTAL_MEMORY"
	// LYNXDB_QUERY_MAX_WORKERS caps per-query scan parallelism (0 = auto).
	// YAML key: query.max_workers. Default: 0 (auto).
	LYNXDB_QUERY_MAX_WORKERS = "LYNXDB_QUERY_MAX_WORKERS"
	// LYNXDB_QUERY_RESULT_CACHE_BYTES is the max memory reused query results may hold (0 = disabled).
	// YAML key: query.result_cache_bytes. Default: 128mb.
	LYNXDB_QUERY_RESULT_CACHE_BYTES = "LYNXDB_QUERY_RESULT_CACHE_BYTES"
	// LYNXDB_QUERY_MAX_RESULT_LIMIT is the maximum allowed result row limit.
	// YAML key: query.max_result_limit. Default: 50000.
	LYNXDB_QUERY_MAX_RESULT_LIMIT = "LYNXDB_QUERY_MAX_RESULT_LIMIT"
	// LYNXDB_QUERY_SYNC_TIMEOUT is the max wait for synchronous query completion.
	// YAML key: query.sync_timeout. Default: 30s.
	LYNXDB_QUERY_SYNC_TIMEOUT = "LYNXDB_QUERY_SYNC_TIMEOUT"
	// LYNXDB_QUERY_MAX_TIME_RANGE limits the widest time range a query may cover (0 = unlimited).
	// YAML key: query.max_time_range. Default: 0s.
	LYNXDB_QUERY_MAX_TIME_RANGE = "LYNXDB_QUERY_MAX_TIME_RANGE"
	// LYNXDB_QUERY_TIMEOUT limits query execution time (0 = unlimited).
	// YAML key: query.timeout. Default: 5m.
	LYNXDB_QUERY_TIMEOUT = "LYNXDB_QUERY_TIMEOUT"
	// LYNXDB_RETENTION is the global data retention period; events older than this are deleted.
	// YAML key: retention. Default: 7d.
	LYNXDB_RETENTION = "LYNXDB_RETENTION"
	// LYNXDB_STORAGE_CACHE_DIR sets the local NVMe L2 segment cache directory (empty = disabled in local mode, <data_dir>/cache in S3 mode).
	// YAML key: storage.cache.dir. Default: "".
	LYNXDB_STORAGE_CACHE_DIR = "LYNXDB_STORAGE_CACHE_DIR"
	// LYNXDB_STORAGE_CACHE_DIRECT_IO enables Linux O_DIRECT for L2 NVMe segment I/O with automatic fallback on EINVAL.
	// YAML key: storage.cache.direct_io. Default: true.
	LYNXDB_STORAGE_CACHE_DIRECT_IO = "LYNXDB_STORAGE_CACHE_DIRECT_IO"
	// LYNXDB_STORAGE_CACHE_DISK_BYTES caps the L2 NVMe segment pool size in bytes (0 = bounded by volume free-space headroom).
	// YAML key: storage.cache.disk_bytes. Default: 0.
	LYNXDB_STORAGE_CACHE_DISK_BYTES = "LYNXDB_STORAGE_CACHE_DISK_BYTES"
	// LYNXDB_STORAGE_CACHE_RAM_BYTES caps the L1 RAM slab cache size in bytes (0 = auto min(20% RAM, 4 GiB) when object_store is set; 0 in local mode).
	// YAML key: storage.cache.ram_bytes. Default: 0.
	LYNXDB_STORAGE_CACHE_RAM_BYTES = "LYNXDB_STORAGE_CACHE_RAM_BYTES"
	// LYNXDB_STORAGE_CACHE_SEGMENT_BYTES sets the fixed pre-allocated O_DIRECT segment file size.
	// YAML key: storage.cache.segment_bytes. Default: 64mb.
	LYNXDB_STORAGE_CACHE_SEGMENT_BYTES = "LYNXDB_STORAGE_CACHE_SEGMENT_BYTES"
	// LYNXDB_STORAGE_CACHE_WRITE_THROUGH enables non-blocking L1/L2 cache warming during flush and merge S3 uploads.
	// YAML key: storage.cache.write_through. Default: true.
	LYNXDB_STORAGE_CACHE_WRITE_THROUGH = "LYNXDB_STORAGE_CACHE_WRITE_THROUGH"
	// LYNXDB_STORAGE_COLD_LOCAL_AFTER moves closed partitions older than this duration to cold_local_dir (0 = disabled).
	// YAML key: storage.cold_local_after. Default: 0s.
	LYNXDB_STORAGE_COLD_LOCAL_AFTER = "LYNXDB_STORAGE_COLD_LOCAL_AFTER"
	// LYNXDB_STORAGE_COLD_LOCAL_DIR sets the second local storage volume for older partitions (empty = disabled).
	// YAML key: storage.cold_local_dir. Default: "".
	LYNXDB_STORAGE_COLD_LOCAL_DIR = "LYNXDB_STORAGE_COLD_LOCAL_DIR"
	// LYNXDB_STORAGE_COLD_LOCAL_ON_MISSING sets startup behavior when cold_local_dir is missing: fail or set_aside.
	// YAML key: storage.cold_local_on_missing. Default: fail.
	LYNXDB_STORAGE_COLD_LOCAL_ON_MISSING = "LYNXDB_STORAGE_COLD_LOCAL_ON_MISSING"
	// LYNXDB_STORAGE_COLD_RECOMPACT_AFTER coalesces late stragglers into cold partitions after this quiet duration.
	// YAML key: storage.cold_recompact_after. Default: 24h.
	LYNXDB_STORAGE_COLD_RECOMPACT_AFTER = "LYNXDB_STORAGE_COLD_RECOMPACT_AFTER"
	// LYNXDB_STORAGE_COLD_RECOMPACT_MAX_DELTAS triggers cold range re-compaction above this many delta runs.
	// YAML key: storage.cold_recompact_max_deltas. Default: 8.
	LYNXDB_STORAGE_COLD_RECOMPACT_MAX_DELTAS = "LYNXDB_STORAGE_COLD_RECOMPACT_MAX_DELTAS"
	// LYNXDB_STORAGE_COLD_RECOMPACT_RATIO triggers cold range re-compaction when delta rows exceed this fraction of cold rows.
	// YAML key: storage.cold_recompact_ratio. Default: 0.125.
	LYNXDB_STORAGE_COLD_RECOMPACT_RATIO = "LYNXDB_STORAGE_COLD_RECOMPACT_RATIO"
	// LYNXDB_STORAGE_FLUSH_INTERVAL is the longest wait before ingested events are written (0 = store default).
	// YAML key: storage.flush_interval. Default: 0s.
	LYNXDB_STORAGE_FLUSH_INTERVAL = "LYNXDB_STORAGE_FLUSH_INTERVAL"
	// LYNXDB_STORAGE_FLUSH_BYTES sets the buffered input byte threshold triggering an async flush (0 = follow buffer_bytes).
	// YAML key: storage.flush_bytes. Default: 0.
	LYNXDB_STORAGE_FLUSH_BYTES = "LYNXDB_STORAGE_FLUSH_BYTES"
	// LYNXDB_STORAGE_BUFFER_BYTES sets the per-index buffered input cap before backpressure (0 = 8 * flush_bytes, clamped to ingest pool).
	// YAML key: storage.buffer_bytes. Default: 0.
	LYNXDB_STORAGE_BUFFER_BYTES = "LYNXDB_STORAGE_BUFFER_BYTES"
	// LYNXDB_STORAGE_FLUSH_PART_MIN_ROWS sets the minimum rows per Tier-0 part cut from a flushed run (0 = 65536).
	// YAML key: storage.flush_part_min_rows. Default: 0.
	LYNXDB_STORAGE_FLUSH_PART_MIN_ROWS = "LYNXDB_STORAGE_FLUSH_PART_MIN_ROWS"
	// LYNXDB_STORAGE_FLUSH_MAX_PARTS caps the maximum Tier-0 parts cut from one flushed partition run (0 = 4 * GOMAXPROCS).
	// YAML key: storage.flush_max_parts. Default: 0.
	LYNXDB_STORAGE_FLUSH_MAX_PARTS = "LYNXDB_STORAGE_FLUSH_MAX_PARTS"
	// LYNXDB_STORAGE_HOT_MAX_BYTES triggers hot-to-cold offload when hot bytes exceed hot_max_bytes*(1-move_factor).
	// YAML key: storage.hot_max_bytes. Default: 0.
	LYNXDB_STORAGE_HOT_MAX_BYTES = "LYNXDB_STORAGE_HOT_MAX_BYTES"
	// LYNXDB_STORAGE_MAX_BYTES limits the combined size of committed index parts.
	// YAML key: storage.max_bytes. Default: 0.
	LYNXDB_STORAGE_MAX_BYTES = "LYNXDB_STORAGE_MAX_BYTES"
	// LYNXDB_STORAGE_MAX_SPILL_BYTES caps disk bytes used by out-of-core spill files (0 = auto).
	// YAML key: storage.max_spill_bytes. Default: 0 (automatic).
	LYNXDB_STORAGE_MAX_SPILL_BYTES = "LYNXDB_STORAGE_MAX_SPILL_BYTES"
	// LYNXDB_STORAGE_MERGE_MEMORY sets the byte budget shared by merges across all indexes.
	// YAML key: storage.merge_memory. Default: 0 (automatic).
	LYNXDB_STORAGE_MERGE_MEMORY = "LYNXDB_STORAGE_MERGE_MEMORY"
	// LYNXDB_STORAGE_MERGE_WORKERS sets the server-wide concurrent merge worker cap (0 = auto).
	// YAML key: storage.merge_workers. Default: 0 (automatic).
	LYNXDB_STORAGE_MERGE_WORKERS = "LYNXDB_STORAGE_MERGE_WORKERS"
	// LYNXDB_STORAGE_MERGE_FAN_IN sets runs per tiered merge (0 = 16, otherwise 2..64).
	// YAML key: storage.merge_fan_in. Default: 0 (16).
	LYNXDB_STORAGE_MERGE_FAN_IN = "LYNXDB_STORAGE_MERGE_FAN_IN"
	// LYNXDB_STORAGE_MERGE_MAX_CONCURRENT sets max concurrent merge jobs per index and per partition.
	// YAML key: storage.merge_max_concurrent. Default: 0 (automatic).
	LYNXDB_STORAGE_MERGE_MAX_CONCURRENT = "LYNXDB_STORAGE_MERGE_MAX_CONCURRENT"
	// LYNXDB_STORAGE_MERGE_BACKLOG sets the schedulable run watermark for full merge boost.
	// YAML key: storage.merge_backlog. Default: 0 (64).
	LYNXDB_STORAGE_MERGE_BACKLOG = "LYNXDB_STORAGE_MERGE_BACKLOG"
	// LYNXDB_STORAGE_MERGE_BOOST_WORKERS sets the busy worker ceiling under merge backlog in auto mode.
	// YAML key: storage.merge_boost_workers. Default: 0 (half of CPUs).
	LYNXDB_STORAGE_MERGE_BOOST_WORKERS = "LYNXDB_STORAGE_MERGE_BOOST_WORKERS"
	// LYNXDB_STORAGE_LONE_REWRITE_WORKERS caps concurrent single-run rewrites across indexes.
	// YAML key: storage.lone_rewrite_workers. Default: 0 (up to 2).
	LYNXDB_STORAGE_LONE_REWRITE_WORKERS = "LYNXDB_STORAGE_LONE_REWRITE_WORKERS"
	// LYNXDB_STORAGE_MERGE_DEFER_WORD_INDEX_TIER defers shallow tier indexes below this output tier.
	// YAML key: storage.merge_defer_word_index_tier. Default: 0 (always build).
	LYNXDB_STORAGE_MERGE_DEFER_WORD_INDEX_TIER = "LYNXDB_STORAGE_MERGE_DEFER_WORD_INDEX_TIER"
	// LYNXDB_STORAGE_MAX_OPEN_FDS bounds open local part and sidecar file descriptors across all indexes.
	// YAML key: storage.max_open_fds. Default: 0 (unlimited).
	LYNXDB_STORAGE_MAX_OPEN_FDS = "LYNXDB_STORAGE_MAX_OPEN_FDS"
	// LYNXDB_STORAGE_MAX_MAPPED_PARTS bounds active local mapped parts and sidecars across all indexes.
	// YAML key: storage.max_mapped_parts. Default: 0 (unlimited).
	LYNXDB_STORAGE_MAX_MAPPED_PARTS = "LYNXDB_STORAGE_MAX_MAPPED_PARTS"
	// LYNXDB_STORAGE_MODE selects the storage engine mode: local, hybrid, or s3_primary.
	// YAML key: storage.mode. Default: local.
	LYNXDB_STORAGE_MODE = "LYNXDB_STORAGE_MODE"
	// LYNXDB_STORAGE_MIN_FREE_SPACE is the free space below which ingest pauses.
	// YAML key: storage.min_free_space. Default: 0.
	LYNXDB_STORAGE_MIN_FREE_SPACE = "LYNXDB_STORAGE_MIN_FREE_SPACE"
	// LYNXDB_STORAGE_MOVE_FACTOR sets the free-space headroom fraction on hot_max_bytes (0.0 <= move_factor < 1.0).
	// YAML key: storage.move_factor. Default: 0.2.
	LYNXDB_STORAGE_MOVE_FACTOR = "LYNXDB_STORAGE_MOVE_FACTOR"
	// LYNXDB_STORAGE_PARTITION is the span of time whose events are kept apart.
	// YAML key: storage.partition. Default: 24h.
	LYNXDB_STORAGE_PARTITION = "LYNXDB_STORAGE_PARTITION"
	// LYNXDB_STORAGE_SPILL_DIR sets the scratch directory for out-of-core spill files (empty = <data_dir>/spill).
	// YAML key: storage.spill_dir. Default: "".
	LYNXDB_STORAGE_SPILL_DIR = "LYNXDB_STORAGE_SPILL_DIR"
	// LYNXDB_STORAGE_STAGING_MAX_BYTES caps local NVMe outage staging backlog in s3_primary mode.
	// YAML key: storage.staging_max_bytes. Default: 100gb.
	LYNXDB_STORAGE_STAGING_MAX_BYTES = "LYNXDB_STORAGE_STAGING_MAX_BYTES"
	// LYNXDB_STORAGE_S3_BUCKET sets the S3 bucket name for hybrid or s3_primary storage.
	// YAML key: storage.s3.bucket. Default: "".
	LYNXDB_STORAGE_S3_BUCKET = "LYNXDB_STORAGE_S3_BUCKET"
	// LYNXDB_STORAGE_S3_COLD_AFTER offloads quiet closed partitions older than this duration to S3 in hybrid mode.
	// YAML key: storage.s3.cold_after. Default: 0s.
	LYNXDB_STORAGE_S3_COLD_AFTER = "LYNXDB_STORAGE_S3_COLD_AFTER"
	// LYNXDB_STORAGE_S3_ENDPOINT overrides the S3 endpoint URL for R2, MinIO, or GCS.
	// YAML key: storage.s3.endpoint. Default: "".
	LYNXDB_STORAGE_S3_ENDPOINT = "LYNXDB_STORAGE_S3_ENDPOINT"
	// LYNXDB_STORAGE_S3_FORCE_TAKEOVER overrides an unexpired advisory writer lease on startup.
	// YAML key: storage.s3.force_takeover. Default: false.
	LYNXDB_STORAGE_S3_FORCE_TAKEOVER = "LYNXDB_STORAGE_S3_FORCE_TAKEOVER"
	// LYNXDB_STORAGE_S3_GC_GRACE_PERIOD sets the deferred S3 GC grace period.
	// YAML key: storage.s3.gc_grace_period. Default: 1h.
	LYNXDB_STORAGE_S3_GC_GRACE_PERIOD = "LYNXDB_STORAGE_S3_GC_GRACE_PERIOD"
	// LYNXDB_STORAGE_S3_ON_UNAVAILABLE sets query behavior when S3 is unreachable: fail or partial.
	// YAML key: storage.s3.on_unavailable. Default: fail.
	LYNXDB_STORAGE_S3_ON_UNAVAILABLE = "LYNXDB_STORAGE_S3_ON_UNAVAILABLE"
	// LYNXDB_STORAGE_S3_PREFIX sets the optional S3 key prefix.
	// YAML key: storage.s3.prefix. Default: "".
	LYNXDB_STORAGE_S3_PREFIX = "LYNXDB_STORAGE_S3_PREFIX"
	// LYNXDB_STORAGE_S3_REGION sets the AWS region for S3 storage.
	// YAML key: storage.s3.region. Default: "".
	LYNXDB_STORAGE_S3_REGION = "LYNXDB_STORAGE_S3_REGION"
	// LYNXDB_STORAGE_S3_UPLOAD_CONCURRENCY sets concurrent multipart upload workers per part.
	// YAML key: storage.s3.upload_concurrency. Default: 4.
	LYNXDB_STORAGE_S3_UPLOAD_CONCURRENCY = "LYNXDB_STORAGE_S3_UPLOAD_CONCURRENCY"
	// LYNXDB_STORAGE_S3_UPLOAD_PART_BYTES sets the multipart upload chunk size and single-PUT threshold.
	// YAML key: storage.s3.upload_part_bytes. Default: 16mb.
	LYNXDB_STORAGE_S3_UPLOAD_PART_BYTES = "LYNXDB_STORAGE_S3_UPLOAD_PART_BYTES"
	// LYNXDB_STORAGE_TIER_BANDWIDTH_LIMIT optionally caps partition move copy throughput in bytes/sec (0 = unlimited).
	// YAML key: storage.tier_bandwidth_limit. Default: 0.
	LYNXDB_STORAGE_TIER_BANDWIDTH_LIMIT = "LYNXDB_STORAGE_TIER_BANDWIDTH_LIMIT"
	// LYNXDB_STORAGE_TIME_FIELDS is the comma-separated list of fields that set the event time, in order.
	// YAML key: storage.time_fields. Default: _time,timestamp,@timestamp,time,ts.
	LYNXDB_STORAGE_TIME_FIELDS = "LYNXDB_STORAGE_TIME_FIELDS"
	// LYNXDB_STORAGE_SORT_KEY is the comma-separated list of fields that order the rows of each part.
	// YAML key: storage.sort_key. Default: empty (time order).
	LYNXDB_STORAGE_SORT_KEY = "LYNXDB_STORAGE_SORT_KEY"
	// LYNXDB_STORAGE_PART_DICTIONARY gives the parts of new indexes a dictionary for string columns that repeat across blocks.
	// YAML key: storage.part_dictionary. Default: false.
	LYNXDB_STORAGE_PART_DICTIONARY = "LYNXDB_STORAGE_PART_DICTIONARY"
	// LYNXDB_STORAGE_ZSTD_DICT enables trained Zstd dictionaries during compaction.
	LYNXDB_STORAGE_ZSTD_DICT = "LYNXDB_STORAGE_ZSTD_DICT"
	// LYNXDB_STORAGE_ZSTD_DICT_SIZE sets the target size (32 to 112 KiB).
	LYNXDB_STORAGE_ZSTD_DICT_SIZE = "LYNXDB_STORAGE_ZSTD_DICT_SIZE"
	// LYNXDB_STORAGE_WORD_INDEX gives the large text columns of new indexes lists of their frequent words.
	// YAML key: storage.word_index. Default: true.
	LYNXDB_STORAGE_WORD_INDEX = "LYNXDB_STORAGE_WORD_INDEX"
	// LYNXDB_STORAGE_NGRAM_FILTER gives the blocks of new indexes bounded 4-gram filters for substring searches.
	// YAML key: storage.ngram_filter. Default: true.
	LYNXDB_STORAGE_NGRAM_FILTER = "LYNXDB_STORAGE_NGRAM_FILTER"
	// LYNXDB_STORAGE_MAX_COLUMNS bounds the physical columns per batch (256..65536).
	// YAML key: storage.max_columns. Default: 8192.
	LYNXDB_STORAGE_MAX_COLUMNS = "LYNXDB_STORAGE_MAX_COLUMNS"
	// LYNXDB_STORAGE_FOLD_INDEXED_ATTRIBUTES folds numbered-array keys into KindVariant arrays.
	// YAML key: storage.fold_indexed_attributes. Default: false.
	LYNXDB_STORAGE_FOLD_INDEXED_ATTRIBUTES = "LYNXDB_STORAGE_FOLD_INDEXED_ATTRIBUTES"
	// LYNXDB_STORAGE_OBJECT_STORE_ACCESS_KEY_ID sets the static S3 access key ID.
	// YAML key: storage.object_store.access_key_id. Default: "".
	LYNXDB_STORAGE_OBJECT_STORE_ACCESS_KEY_ID = "LYNXDB_STORAGE_OBJECT_STORE_ACCESS_KEY_ID"
	// LYNXDB_STORAGE_OBJECT_STORE_ANONYMOUS enables unsigned requests for public S3 buckets.
	// YAML key: storage.object_store.anonymous. Default: false.
	LYNXDB_STORAGE_OBJECT_STORE_ANONYMOUS = "LYNXDB_STORAGE_OBJECT_STORE_ANONYMOUS"
	// LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_DATA sets the max read-hole gap bridged for columnar and text-blob ranges.
	// YAML key: storage.object_store.coalesce_gap_data. Default: 256kb.
	LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_DATA = "LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_DATA"
	// LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_METADATA sets the max read-hole gap bridged for metadata and index ranges.
	// YAML key: storage.object_store.coalesce_gap_metadata. Default: 128kb.
	LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_METADATA = "LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_METADATA"
	// LYNXDB_STORAGE_OBJECT_STORE_ENDPOINT overrides the S3 endpoint URL for R2, MinIO, or S3-compatible stores.
	// YAML key: storage.object_store.endpoint. Default: "".
	LYNXDB_STORAGE_OBJECT_STORE_ENDPOINT = "LYNXDB_STORAGE_OBJECT_STORE_ENDPOINT"
	// LYNXDB_STORAGE_OBJECT_STORE_FORCE_PATH_STYLE forces path-style S3 addressing.
	// YAML key: storage.object_store.force_path_style. Default: false.
	LYNXDB_STORAGE_OBJECT_STORE_FORCE_PATH_STYLE = "LYNXDB_STORAGE_OBJECT_STORE_FORCE_PATH_STYLE"
	// LYNXDB_STORAGE_OBJECT_STORE_HEDGE_ENABLED enables adaptive p95 tail-latency hedging across S3 IPs.
	// YAML key: storage.object_store.hedge_enabled. Default: true.
	LYNXDB_STORAGE_OBJECT_STORE_HEDGE_ENABLED = "LYNXDB_STORAGE_OBJECT_STORE_HEDGE_ENABLED"
	// LYNXDB_STORAGE_OBJECT_STORE_HEDGE_MIN_DELAY sets the minimum TTFB delay before dispatching a hedged S3 GET.
	// YAML key: storage.object_store.hedge_min_delay. Default: 150ms.
	LYNXDB_STORAGE_OBJECT_STORE_HEDGE_MIN_DELAY = "LYNXDB_STORAGE_OBJECT_STORE_HEDGE_MIN_DELAY"
	// LYNXDB_STORAGE_OBJECT_STORE_MAX_COALESCED_RANGE sets the maximum byte length of a single coalesced S3 range GET.
	// YAML key: storage.object_store.max_coalesced_range. Default: 8mb.
	LYNXDB_STORAGE_OBJECT_STORE_MAX_COALESCED_RANGE = "LYNXDB_STORAGE_OBJECT_STORE_MAX_COALESCED_RANGE"
	// LYNXDB_STORAGE_OBJECT_STORE_MAX_INFLIGHT_GETS caps global concurrent S3 range GETs (0 = max(64, 8*GOMAXPROCS)).
	// YAML key: storage.object_store.max_inflight_gets. Default: 0.
	LYNXDB_STORAGE_OBJECT_STORE_MAX_INFLIGHT_GETS = "LYNXDB_STORAGE_OBJECT_STORE_MAX_INFLIGHT_GETS"
	// LYNXDB_STORAGE_OBJECT_STORE_PER_QUERY_MAX_INFLIGHT_GETS caps concurrent S3 range GETs per query.
	// YAML key: storage.object_store.per_query_max_inflight_gets. Default: 64.
	LYNXDB_STORAGE_OBJECT_STORE_PER_QUERY_MAX_INFLIGHT_GETS = "LYNXDB_STORAGE_OBJECT_STORE_PER_QUERY_MAX_INFLIGHT_GETS"
	// LYNXDB_STORAGE_OBJECT_STORE_REGION sets the S3 bucket region (empty = auto-discover via HEAD x-amz-bucket-region).
	// YAML key: storage.object_store.region. Default: "".
	LYNXDB_STORAGE_OBJECT_STORE_REGION = "LYNXDB_STORAGE_OBJECT_STORE_REGION"
	// LYNXDB_STORAGE_OBJECT_STORE_SECRET_ACCESS_KEY sets the static S3 secret access key (redacted in config output).
	// YAML key: storage.object_store.secret_access_key. Default: "".
	LYNXDB_STORAGE_OBJECT_STORE_SECRET_ACCESS_KEY = "LYNXDB_STORAGE_OBJECT_STORE_SECRET_ACCESS_KEY"
	// LYNXDB_STORAGE_OBJECT_STORE_URI sets the root S3 URI, e.g. s3://my-bucket/lynxdb/ (empty = local disk only).
	// YAML key: storage.object_store.uri. Default: "".
	LYNXDB_STORAGE_OBJECT_STORE_URI = "LYNXDB_STORAGE_OBJECT_STORE_URI"
	// LYNXDB_SYSLOG_BATCH_SIZE is the flush after this many events.
	// YAML key: syslog.batch_size. Default: 1000.
	LYNXDB_SYSLOG_BATCH_SIZE = "LYNXDB_SYSLOG_BATCH_SIZE"
	// LYNXDB_SYSLOG_BATCH_TIMEOUT is the flush after this much idle time.
	// YAML key: syslog.batch_timeout. Default: 200ms.
	LYNXDB_SYSLOG_BATCH_TIMEOUT = "LYNXDB_SYSLOG_BATCH_TIMEOUT"
	// LYNXDB_SYSLOG_DEFAULT_HOSTNAME is the hostname used when wire value is missing.
	// YAML key: syslog.default_hostname. Default: "".
	LYNXDB_SYSLOG_DEFAULT_HOSTNAME = "LYNXDB_SYSLOG_DEFAULT_HOSTNAME"
	// LYNXDB_SYSLOG_DEFAULT_TIMEZONE is the timezone for RFC 3164 timestamps.
	// YAML key: syslog.default_timezone. Default: Local.
	LYNXDB_SYSLOG_DEFAULT_TIMEZONE = "LYNXDB_SYSLOG_DEFAULT_TIMEZONE"
	// LYNXDB_SYSLOG_FRAMING is the syslog framing: auto, octet-counting, non-transparent.
	// YAML key: syslog.framing. Default: auto.
	LYNXDB_SYSLOG_FRAMING = "LYNXDB_SYSLOG_FRAMING"
	// LYNXDB_SYSLOG_INDEX is the target index for syslog events.
	// YAML key: syslog.index. Default: main.
	LYNXDB_SYSLOG_INDEX = "LYNXDB_SYSLOG_INDEX"
	// LYNXDB_SYSLOG_MAX_MESSAGE_BYTES is the hard cap for a single syslog message.
	// YAML key: syslog.max_message_bytes. Default: 65536.
	LYNXDB_SYSLOG_MAX_MESSAGE_BYTES = "LYNXDB_SYSLOG_MAX_MESSAGE_BYTES"
	// LYNXDB_SYSLOG_PARSER is the syslog parser: auto, rfc5424, rfc3164, raw.
	// YAML key: syslog.parser. Default: auto.
	LYNXDB_SYSLOG_PARSER = "LYNXDB_SYSLOG_PARSER"
	// LYNXDB_SYSLOG_SOURCETYPE is the base sourcetype, suffixed by parsed dialect.
	// YAML key: syslog.sourcetype. Default: syslog.
	LYNXDB_SYSLOG_SOURCETYPE = "LYNXDB_SYSLOG_SOURCETYPE"
	// LYNXDB_SYSLOG_TCP is the TCP syslog listen address (empty = disabled).
	// YAML key: syslog.tcp. Default: "".
	LYNXDB_SYSLOG_TCP = "LYNXDB_SYSLOG_TCP"
	// LYNXDB_SYSLOG_TCP_IDLE_TIMEOUT is the TCP connection idle timeout.
	// YAML key: syslog.tcp_idle_timeout. Default: 5m.
	LYNXDB_SYSLOG_TCP_IDLE_TIMEOUT = "LYNXDB_SYSLOG_TCP_IDLE_TIMEOUT"
	// LYNXDB_SYSLOG_TCP_MAX_CONNECTIONS is the max concurrent TCP syslog connections.
	// YAML key: syslog.tcp_max_connections. Default: 1000.
	LYNXDB_SYSLOG_TCP_MAX_CONNECTIONS = "LYNXDB_SYSLOG_TCP_MAX_CONNECTIONS"
	// LYNXDB_SYSLOG_TLS is the wrap TCP syslog with server TLS config.
	// YAML key: syslog.tls. Default: false.
	LYNXDB_SYSLOG_TLS = "LYNXDB_SYSLOG_TLS"
	// LYNXDB_SYSLOG_TRAILER is the syslog trailer: auto, lf, nul, crlf.
	// YAML key: syslog.trailer. Default: auto.
	LYNXDB_SYSLOG_TRAILER = "LYNXDB_SYSLOG_TRAILER"
	// LYNXDB_SYSLOG_UDP is the UDP syslog listen address (empty = disabled).
	// YAML key: syslog.udp. Default: "".
	LYNXDB_SYSLOG_UDP = "LYNXDB_SYSLOG_UDP"
	// LYNXDB_SYSLOG_UDP_READ_BUFFER is the UDP socket receive buffer.
	// YAML key: syslog.udp_read_buffer. Default: 2mb.
	LYNXDB_SYSLOG_UDP_READ_BUFFER = "LYNXDB_SYSLOG_UDP_READ_BUFFER"
	// LYNXDB_SYSLOG_USE_PEER_AS_SOURCE is the set source to udp://peer or tcp://peer.
	// YAML key: syslog.use_peer_as_source. Default: true.
	LYNXDB_SYSLOG_USE_PEER_AS_SOURCE = "LYNXDB_SYSLOG_USE_PEER_AS_SOURCE"
	// LYNXDB_SYSTEM_TABLES_DEFAULT_LOG_MODE is the default backing mode for operational system log tables (persisted, ring, disabled).
	// YAML key: system_tables.default_log_mode. Default: persisted.
	LYNXDB_SYSTEM_TABLES_DEFAULT_LOG_MODE = "LYNXDB_SYSTEM_TABLES_DEFAULT_LOG_MODE"
	// LYNXDB_SYSTEM_TABLES_ENABLED enables the system.* tables subsystem.
	// YAML key: system_tables.enabled. Default: true.
	LYNXDB_SYSTEM_TABLES_ENABLED = "LYNXDB_SYSTEM_TABLES_ENABLED"
	// LYNXDB_SYSTEM_TABLES_FLUSH_BATCH_ROWS is the batch row threshold triggering an asynchronous system log flush.
	// YAML key: system_tables.flush_batch_rows. Default: 4096.
	LYNXDB_SYSTEM_TABLES_FLUSH_BATCH_ROWS = "LYNXDB_SYSTEM_TABLES_FLUSH_BATCH_ROWS"
	// LYNXDB_SYSTEM_TABLES_FLUSH_INTERVAL is the background flush interval for persisted system log buffers.
	// YAML key: system_tables.flush_interval. Default: 5s.
	LYNXDB_SYSTEM_TABLES_FLUSH_INTERVAL = "LYNXDB_SYSTEM_TABLES_FLUSH_INTERVAL"
	// LYNXDB_SYSTEM_TABLES_MAX_BUFFER_ROWS is the bounded non-blocking in-memory buffer capacity per persisted system log table.
	// YAML key: system_tables.max_buffer_rows. Default: 65536.
	LYNXDB_SYSTEM_TABLES_MAX_BUFFER_ROWS = "LYNXDB_SYSTEM_TABLES_MAX_BUFFER_ROWS"
	// LYNXDB_LAKE_MAX_TOTAL_MEMORY caps aggregate memory across all Lake Indexer workers (0 = bounded by per-indexer max_memory).
	// YAML key: lake.max_total_memory. Default: 0.
	LYNXDB_LAKE_MAX_TOTAL_MEMORY = "LYNXDB_LAKE_MAX_TOTAL_MEMORY"
	// LYNXDB_LAKE_SHUTDOWN_TIMEOUT sets the graceful drain and manifest flush timeout for Lake Indexer workers on shutdown.
	// YAML key: lake.shutdown_timeout. Default: 30s.
	LYNXDB_LAKE_SHUTDOWN_TIMEOUT = "LYNXDB_LAKE_SHUTDOWN_TIMEOUT"
	// LYNXDB_TLS_CERT_FILE is the path to PEM certificate file.
	// YAML key: tls.cert_file. Default: "".
	LYNXDB_TLS_CERT_FILE = "LYNXDB_TLS_CERT_FILE"
	// LYNXDB_TLS_ENABLED is the enable TLS (auto self-signed if no cert/key).
	// YAML key: tls.enabled. Default: false.
	LYNXDB_TLS_ENABLED = "LYNXDB_TLS_ENABLED"
	// LYNXDB_TLS_KEY_FILE is the path to PEM private key file.
	// YAML key: tls.key_file. Default: "".
	LYNXDB_TLS_KEY_FILE = "LYNXDB_TLS_KEY_FILE"
)
