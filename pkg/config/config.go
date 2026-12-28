// Package config manages LynxDB configuration with a precedence cascade:
// CLI flags > env vars > config file > defaults.
package config

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
)

// defaultMaxConcurrent is the default ceiling on concurrent queries. It is a
// protective limit, not a target — most queries are short and I/O-bound, so a
// generous ceiling avoids spurious 429s under normal interactive/dashboard load
// while still bounding worst-case resource use. Kept a fixed value so
// DefaultConfig() stays deterministic and mirrors defaults.yaml.
const (
	defaultMaxConcurrent = 32
	defaultMaxQueued     = 128
	defaultQueueTimeout  = 10 * time.Second
)

// RedactedSecret masks non-empty secret credentials in config display and API output.
const RedactedSecret = "****"

// Config holds all LynxDB configuration values.
type Config struct {
	Listen    string   `yaml:"listen"    json:"listen"`
	DataDir   string   `yaml:"data_dir"  json:"data_dir"`
	Retention Duration `yaml:"retention" json:"retention"`
	LogLevel  string   `yaml:"log_level" json:"log_level"`

	Storage      StorageConfig      `yaml:"storage"  json:"storage"`
	Query        QueryConfig        `yaml:"query"    json:"query"`
	Ingest       IngestConfig       `yaml:"ingest"   json:"ingest"`
	Export       ExportConfig       `yaml:"export"   json:"export"`
	HTTP         HTTPConfig         `yaml:"http"     json:"http"`
	Syslog       SyslogConfig       `yaml:"syslog"        json:"syslog"`
	TLS          TLSConfig          `yaml:"tls"           json:"tls"`
	Auth         AuthConfig         `yaml:"auth"          json:"auth"`
	SystemTables SystemTablesConfig `yaml:"system_tables" json:"system_tables"`
	Lake         LakeConfig         `yaml:"lake"          json:"lake"`
	Profiles     map[string]Profile `yaml:"profiles"      json:"profiles"`
}

// TLSConfig holds TLS/HTTPS parameters for the server.
type TLSConfig struct {
	// Enabled turns on TLS. When true without CertFile/KeyFile, a self-signed cert is auto-generated.
	Enabled bool `yaml:"enabled" json:"enabled"`
	// CertFile is the path to a PEM-encoded TLS certificate. Implies Enabled=true.
	CertFile string `yaml:"cert_file" json:"cert_file,omitempty"`
	// KeyFile is the path to a PEM-encoded TLS private key. Implies Enabled=true.
	KeyFile string `yaml:"key_file" json:"key_file,omitempty"`
}

// AuthConfig holds authentication parameters for the server.
type AuthConfig struct {
	// Enabled turns on API key authentication.
	Enabled bool `yaml:"enabled" json:"enabled"`
	// RootKey supplies the initial root API key directly instead of generating
	// one on first start. Redacted by Config.Redacted() and config displays.
	RootKey string `yaml:"root_key" json:"root_key,omitempty"`
	// RootKeyFile is the path to a file containing the initial root API key
	// (a single trailing newline is ignored). Mutually exclusive with RootKey.
	RootKeyFile string `yaml:"root_key_file" json:"root_key_file,omitempty"`
}

// Profile holds connection parameters for a named server.
type Profile struct {
	URL   string `yaml:"url"   json:"url"`
	Token string `yaml:"token" json:"token,omitempty"`
}

// StorageConfig holds storage engine parameters.
type StorageConfig struct {
	// Mode selects the storage architecture: "local" (default), "hybrid", or "s3_primary".
	Mode string `yaml:"mode" json:"mode"`
	// MaxBytes limits the combined size of committed index parts. Zero keeps all sizes.
	MaxBytes ByteSize `yaml:"max_bytes" json:"max_bytes"`
	// MinFreeSpace pauses ingest below this many available bytes. Zero disables the threshold.
	MinFreeSpace ByteSize `yaml:"min_free_space" json:"min_free_space"`
	// MergeMemory sets the byte budget shared by merges across all indexes. Zero selects it automatically.
	MergeMemory ByteSize `yaml:"merge_memory" json:"merge_memory"`
	// MergeWorkers sets the server-wide concurrent merge worker cap across all indexes. Zero enables automatic adaptive pacing.
	MergeWorkers int `yaml:"merge_workers" json:"merge_workers"`
	// MergeFanIn sets how many runs per tier combine in one tiered merge (0 = 16, otherwise 2..64).
	MergeFanIn int `yaml:"merge_fan_in" json:"merge_fan_in"`
	// MergeMaxConcurrent caps concurrent background and explicit merge jobs per index and per partition (0 = auto per-partition cap, uncapped across partitions).
	MergeMaxConcurrent int `yaml:"merge_max_concurrent" json:"merge_max_concurrent"`
	// MergeBacklog sets the schedulable run watermark where merge workers reach full boost (0 = 64; boost ramps from half).
	MergeBacklog int `yaml:"merge_backlog" json:"merge_backlog"`
	// MergeBoostWorkers sets the busy-backlog merge worker ceiling in auto mode (0 = half of CPUs).
	MergeBoostWorkers int `yaml:"merge_boost_workers" json:"merge_boost_workers"`
	// LoneRewriteWorkers caps concurrent single-run flush and deferred-index rewrites across indexes (0 = up to 2).
	LoneRewriteWorkers int `yaml:"lone_rewrite_workers" json:"lone_rewrite_workers"`
	// MergeDeferWordIndexTier defers word index, n-gram filter, and dictionary construction on local intermediate tiers below this output tier (0 = always build).
	MergeDeferWordIndexTier int `yaml:"merge_defer_word_index_tier" json:"merge_defer_word_index_tier"`
	// MaxOpenFDs bounds open local part and sidecar file descriptors across all indexes (0 = unlimited).
	MaxOpenFDs int `yaml:"max_open_fds" json:"max_open_fds"`
	// MaxMappedParts bounds active local mapped parts and sidecars across all indexes via bounded query window admission and refcounted LRU eviction; multi-part merges and dependent sidecars may temporarily overshoot under the observable soft-limit contract (0 = unlimited).
	MaxMappedParts int `yaml:"max_mapped_parts" json:"max_mapped_parts"`
	// SpillDir holds out-of-core spill scratch files. Empty defaults to <data_dir>/spill.
	SpillDir string `yaml:"spill_dir" json:"spill_dir"`
	// MaxSpillBytes caps disk bytes used by out-of-core spill files. Zero auto-sizes to min(64gb, 50% of free space on spill_dir).
	MaxSpillBytes ByteSize `yaml:"max_spill_bytes" json:"max_spill_bytes"`
	// ColdLocalDir is an optional second local volume for older partitions (empty = disabled).
	ColdLocalDir string `yaml:"cold_local_dir" json:"cold_local_dir"`
	// ColdLocalAfter moves closed partitions older than this duration to ColdLocalDir (0 = disabled).
	ColdLocalAfter Duration `yaml:"cold_local_after" json:"cold_local_after"`
	// ColdLocalOnMissing controls startup behavior when ColdLocalDir is missing: "fail" (default) or "set_aside".
	ColdLocalOnMissing string `yaml:"cold_local_on_missing" json:"cold_local_on_missing"`
	// HotMaxBytes triggers automatic hot-to-cold moves when hot volume usage exceeds HotMaxBytes*(1-MoveFactor) (0 = disabled).
	HotMaxBytes ByteSize `yaml:"hot_max_bytes" json:"hot_max_bytes"`
	// MoveFactor sets the free-space headroom fraction on HotMaxBytes before hot-to-cold moves start (default 0.2).
	MoveFactor float64 `yaml:"move_factor" json:"move_factor"`
	// StagingMaxBytes caps local NVMe outage staging backlog in s3_primary mode (default 100gb).
	StagingMaxBytes ByteSize `yaml:"staging_max_bytes" json:"staging_max_bytes"`
	// TierBandwidthLimit optionally caps partition copy throughput in bytes/sec (0 = unlimited).
	TierBandwidthLimit ByteSize `yaml:"tier_bandwidth_limit" json:"tier_bandwidth_limit"`
	// ColdRecompactRatio triggers range-scoped cold re-compaction when delta rows
	// exceed this fraction of a cold base run's rows (default 0.125).
	ColdRecompactRatio float64 `yaml:"cold_recompact_ratio" json:"cold_recompact_ratio"`
	// ColdRecompactMaxDeltas triggers range-scoped cold re-compaction when a cold
	// partition accumulates more than this many delta runs (default 8).
	ColdRecompactMaxDeltas int `yaml:"cold_recompact_max_deltas" json:"cold_recompact_max_deltas"`
	// ColdRecompactAfter triggers range-scoped cold re-compaction after this much
	// quiet time since the last arrival on a cold partition (default 24h).
	ColdRecompactAfter Duration `yaml:"cold_recompact_after" json:"cold_recompact_after"`
	// Partition is the span of time whose events are kept apart; retention drops whole spans.
	Partition Duration `yaml:"partition" json:"partition"`
	// FlushInterval bounds how long ingested events wait in memory before a timed flush; zero means 1s.
	// Widening flush_interval or flush_bytes does not add query visibility lag, but widens the
	// un-flushed crash window under ingest.durability=memory and retains more WAL segments on disk
	// (increasing recovery replay time) under local_wal and s3_durable until each flush commits.
	FlushInterval Duration `yaml:"flush_interval" json:"flush_interval"`
	// FlushBytes sets the buffered input byte threshold triggering an asynchronous flush (clamped to effective buffer_bytes). Zero follows effective buffer_bytes (128mb shred target).
	FlushBytes ByteSize `yaml:"flush_bytes" json:"flush_bytes"`
	// BufferBytes caps buffered input bytes per index store before backpressure (clamped to RootPool.Ingest headroom). Zero derives 8 * flush_bytes (1gb default).
	BufferBytes ByteSize `yaml:"buffer_bytes" json:"buffer_bytes"`
	// FlushPartMinRows sets the minimum rows per Tier-0 part cut from a flushed partition run (0 = 4 * BlockRows = 65536).
	FlushPartMinRows int `yaml:"flush_part_min_rows" json:"flush_part_min_rows"`
	// FlushMaxParts caps the maximum Tier-0 parts cut from one flushed partition run (0 = 4 * GOMAXPROCS).
	FlushMaxParts int `yaml:"flush_max_parts" json:"flush_max_parts"`
	// TimeFields name the fields whose value becomes the event time, tried in order.
	TimeFields []string `yaml:"time_fields" json:"time_fields"`
	// SortKey names the fields that order the rows of each part written
	// after it is set; empty keeps the order of time.
	SortKey []string `yaml:"sort_key" json:"sort_key"`
	// PartDictionary gives the parts of an index created after it is set a
	// dictionary of their own for the string columns whose values repeat
	// across their blocks.
	PartDictionary bool `yaml:"part_dictionary" json:"part_dictionary"`
	// ZstdDict enables compaction-time Zstd dictionaries for new indexes.
	ZstdDict     *bool    `yaml:"zstd_dict" json:"zstd_dict"`
	ZstdDictSize ByteSize `yaml:"zstd_dict_size" json:"zstd_dict_size"`
	// WordIndex gives the large text columns of the parts that merges write,
	// in an index created after it is set, lists of their frequent words;
	// nil gives them lists, as true does.
	WordIndex *bool `yaml:"word_index" json:"word_index"`
	// NgramFilter gives the blocks of an index created after it is set bounded
	// 4-gram filters for substring searches; nil gives them filters, as true does.
	NgramFilter *bool `yaml:"ngram_filter" json:"ngram_filter"`
	// MaxColumns bounds the physical columns per batch for new indexes
	// (default 8192, valid range 256..65536); fields beyond it spill to _rest.
	MaxColumns int `yaml:"max_columns" json:"max_columns"`
	// FoldIndexedAttributes folds flattened numbered-array keys
	// (<prefix>.<uint>.<suffix>) into KindVariant arrays on JSON/OTLP ingest.
	FoldIndexedAttributes bool `yaml:"fold_indexed_attributes" json:"fold_indexed_attributes"`
	// ObjectStore configures optional S3-compatible object storage; an empty URI
	// keeps local-disk mmap storage unchanged.
	ObjectStore ObjectStoreConfig `yaml:"object_store" json:"object_store"`
	// S3 configures tiered hybrid and s3_primary object storage lifecycle,
	// bucket/prefix shorthand, upload tuning, and outage policy.
	S3 S3StorageConfig `yaml:"s3" json:"s3"`
	// Cache configures Tier-1 RAM slab and Tier-2 local NVMe segment caching for
	// remote object storage; disabled with zero overhead in local-disk mode.
	Cache CacheConfig `yaml:"cache" json:"cache"`
}

// S3StorageConfig configures tiered S3 storage policy and upload parameters.
type S3StorageConfig struct {
	Bucket            string   `yaml:"bucket"             json:"bucket"`
	Prefix            string   `yaml:"prefix"             json:"prefix"`
	Endpoint          string   `yaml:"endpoint"           json:"endpoint"`
	Region            string   `yaml:"region"             json:"region"`
	ColdAfter         Duration `yaml:"cold_after"         json:"cold_after"`
	OnUnavailable     string   `yaml:"on_unavailable"     json:"on_unavailable"`
	UploadConcurrency int      `yaml:"upload_concurrency" json:"upload_concurrency"`
	UploadPartBytes   ByteSize `yaml:"upload_part_bytes"  json:"upload_part_bytes"`
	GCGracePeriod     Duration `yaml:"gc_grace_period"    json:"gc_grace_period"`
	ForceTakeover     bool     `yaml:"force_takeover"     json:"force_takeover"`
}

// EffectiveMode returns the resolved storage mode: "local", "hybrid", or "s3_primary".
func (s StorageConfig) EffectiveMode() string {
	if m := strings.ToLower(strings.TrimSpace(s.Mode)); m != "" {
		return m
	}
	if strings.TrimSpace(s.S3.Bucket) != "" {
		return "hybrid"
	}
	return "local"
}

// EffectiveObjectStore merges storage.s3 shorthand fields into storage.object_store
// so callers can configure either section seamlessly.
func (s StorageConfig) EffectiveObjectStore() ObjectStoreConfig {
	oc := s.ObjectStore
	if strings.TrimSpace(oc.URI) == "" && strings.TrimSpace(s.S3.Bucket) != "" {
		bucket := strings.TrimSpace(s.S3.Bucket)
		prefix := strings.TrimLeft(strings.TrimSpace(s.S3.Prefix), "/")
		if prefix != "" {
			oc.URI = "s3://" + bucket + "/" + prefix
		} else {
			oc.URI = "s3://" + bucket
		}
	}
	if strings.TrimSpace(oc.Endpoint) == "" && strings.TrimSpace(s.S3.Endpoint) != "" {
		oc.Endpoint = strings.TrimSpace(s.S3.Endpoint)
	}
	if strings.TrimSpace(oc.Region) == "" && strings.TrimSpace(s.S3.Region) != "" {
		oc.Region = strings.TrimSpace(s.S3.Region)
	}
	return oc
}

// EffectiveOnUnavailable returns "fail" (default) or "partial".
func (s StorageConfig) EffectiveOnUnavailable() string {
	if v := strings.ToLower(strings.TrimSpace(s.S3.OnUnavailable)); v != "" {
		return v
	}
	return "fail"
}

// CacheConfig holds Tier-1 RAM slab and Tier-2 local NVMe segment cache parameters.
type CacheConfig struct {
	RAMBytes     ByteSize `yaml:"ram_bytes"     json:"ram_bytes"`
	Dir          string   `yaml:"dir"           json:"dir"`
	DiskBytes    ByteSize `yaml:"disk_bytes"    json:"disk_bytes"`
	SegmentBytes ByteSize `yaml:"segment_bytes" json:"segment_bytes"`
	DirectIO     bool     `yaml:"direct_io"     json:"direct_io"`
	WriteThrough bool     `yaml:"write_through" json:"write_through"`
}

// ObjectStoreConfig holds S3-compatible object storage client parameters.
type ObjectStoreConfig struct {
	URI                     string   `yaml:"uri"                         json:"uri"`
	Endpoint                string   `yaml:"endpoint"                    json:"endpoint"`
	Region                  string   `yaml:"region"                      json:"region"`
	ForcePathStyle          bool     `yaml:"force_path_style"            json:"force_path_style"`
	Anonymous               bool     `yaml:"anonymous"                   json:"anonymous"`
	AccessKeyID             string   `yaml:"access_key_id"               json:"access_key_id"`
	SecretAccessKey         string   `yaml:"secret_access_key"           json:"secret_access_key"`
	MaxInflightGets         int      `yaml:"max_inflight_gets"           json:"max_inflight_gets"`
	PerQueryMaxInflightGets int      `yaml:"per_query_max_inflight_gets" json:"per_query_max_inflight_gets"`
	HedgeEnabled            bool     `yaml:"hedge_enabled"               json:"hedge_enabled"`
	HedgeMinDelay           Duration `yaml:"hedge_min_delay"             json:"hedge_min_delay"`
	CoalesceGapMetadata     ByteSize `yaml:"coalesce_gap_metadata"       json:"coalesce_gap_metadata"`
	CoalesceGapData         ByteSize `yaml:"coalesce_gap_data"           json:"coalesce_gap_data"`
	MaxCoalescedRange       ByteSize `yaml:"max_coalesced_range"         json:"max_coalesced_range"`
}

// Redacted returns a copy of c with non-empty secrets masked for CLI or REST output.
func (c *Config) Redacted() *Config {
	if c == nil || (c.Storage.ObjectStore.SecretAccessKey == "" && c.Auth.RootKey == "" && !c.Lake.HasSecrets()) {
		return c
	}
	cp := *c
	if cp.Storage.ObjectStore.SecretAccessKey != "" {
		cp.Storage.ObjectStore.SecretAccessKey = RedactedSecret
	}
	if cp.Auth.RootKey != "" {
		cp.Auth.RootKey = RedactedSecret
	}
	if cp.Lake.HasSecrets() {
		cp.Lake = cp.Lake.Redacted()
	}

	return &cp
}

// ZstdDictOn is the server default for new indexes without a preset.
func (s StorageConfig) ZstdDictOn() bool { return s.ZstdDict != nil && *s.ZstdDict }

// WordIndexOn reports whether new indexes keep lists of the words of their
// large text columns.
func (s StorageConfig) WordIndexOn() bool { return s.WordIndex == nil || *s.WordIndex }

// NgramFilterOn reports whether new indexes keep per-block 4-gram filters for
// substring searches.
func (s StorageConfig) NgramFilterOn() bool { return s.NgramFilter == nil || *s.NgramFilter }

// QueryConfig holds query execution parameters.
type QueryConfig struct {
	// Timeout bounds execution, including background jobs. Zero disables it.
	Timeout       Duration      `yaml:"timeout" json:"timeout"`
	SyncTimeout   time.Duration `yaml:"sync_timeout"         json:"sync_timeout"`
	JobTTL        time.Duration `yaml:"job_ttl"              json:"job_ttl"`
	MaxConcurrent int           `yaml:"max_concurrent"         json:"max_concurrent"`
	// MaxConcurrentPerKey sets the server-wide per-key concurrent query cap.
	MaxConcurrentPerKey int `yaml:"max_concurrent_per_key" json:"max_concurrent_per_key"`
	// MaxWorkers caps per-query scan worker parallelism. Set to 0 for automatic
	// sizing (GOMAXPROCS when idle, 3/4 of GOMAXPROCS under active ingest pressure).
	MaxWorkers         int      `yaml:"max_workers" json:"max_workers"`
	MaxQueued          int      `yaml:"max_queued"             json:"max_queued"`
	QueueTimeout       Duration `yaml:"queue_timeout"        json:"queue_timeout"`
	DefaultResultLimit int      `yaml:"default_result_limit" json:"default_result_limit"`
	MaxResultLimit     int      `yaml:"max_result_limit"     json:"max_result_limit"`

	// MaxQueryLength is the maximum allowed length of a query string in bytes.
	// Requests exceeding this limit are rejected with HTTP 400.
	// Default: 1048576 (1MB). Set to 0 to disable the limit.
	MaxQueryLength int `yaml:"max_query_length" json:"max_query_length"`

	// MaxMemory caps the memory a single query (including subqueries and
	// retained job results) may hold. Set to 0 to auto-size to
	// min(32gb, 80% of query.max_total_memory).
	MaxMemory ByteSize `yaml:"max_memory" json:"max_memory"`

	// MaxTotalMemory caps the combined memory held by all running queries and
	// retained job results. Set to 0 to auto-size to 45% of effective host or
	// cgroup memory (elastic up to 60% by evicting cold cache entries).
	MaxTotalMemory ByteSize `yaml:"max_total_memory" json:"max_total_memory"`

	// ResultCacheBytes caps the memory reused partial aggregate results may
	// hold across repeated queries. Set to 0 to disable result reuse.
	ResultCacheBytes ByteSize `yaml:"result_cache_bytes" json:"result_cache_bytes"`

	// MaxTimeRange limits the widest time range any scan of a query may cover.
	// Queries covering a wider span or lacking a lower time bound are rejected
	// with HTTP 400 TIME_RANGE_TOO_WIDE before opening data blocks.
	// Set to 0 to disable the server-wide limit.
	MaxTimeRange Duration `yaml:"max_time_range" json:"max_time_range"`
}

// IngestConfig holds ingestion parameters.
type IngestConfig struct {
	MaxBodySize             ByteSize           `yaml:"max_body_size"       json:"max_body_size"`
	MaxBatchSize            int                `yaml:"max_batch_size"      json:"max_batch_size"`
	MaxLineBytes            int                `yaml:"max_line_bytes"      json:"max_line_bytes"`
	MaxBufferBytes          ByteSize           `yaml:"max_buffer_bytes"    json:"max_buffer_bytes"`
	BufferWaitTimeout       Duration           `yaml:"buffer_wait_timeout" json:"buffer_wait_timeout"`
	ThrottleRunsToMerge     int                `yaml:"throttle_runs_to_merge" json:"throttle_runs_to_merge"`
	MaxRunsToMerge          int                `yaml:"max_runs_to_merge" json:"max_runs_to_merge"`
	ThrottleParts           int                `yaml:"throttle_parts" json:"throttle_parts"`
	MaxParts                int                `yaml:"max_parts" json:"max_parts"`
	BackpressureWaitTimeout Duration           `yaml:"backpressure_wait_timeout" json:"backpressure_wait_timeout"`
	MaxIndexes              int                `yaml:"max_indexes"         json:"max_indexes"`
	Durability              string             `yaml:"durability"          json:"durability"`
	WAL                     WALConfig          `yaml:"wal"                 json:"wal"`
	Load                    LoadConfig         `yaml:"load"                json:"load"`
	ESCompat                ESCompatConfig     `yaml:"es_compat" json:"es_compat"`
	OTLP                    OTLPConfig         `yaml:"otlp" json:"otlp"`
	SplunkHEC               SplunkHECConfig    `yaml:"splunk_hec" json:"splunk_hec"`
	Limits                  IngestLimitsConfig `yaml:"limits" json:"limits"`

	// Mode controls how much parsing happens at ingest time.
	// "full" (default): extract all JSON fields into columns.
	// "lightweight": extract only well-known metadata fields (_time, host, source,
	// sourcetype, level, index), leaving all other data in _raw for query-time
	// extraction via rex or spath. Reduces ingest CPU by ~30-40%.
	Mode string `yaml:"mode" json:"mode"`
}

// WALConfig holds group-committed Write-Ahead Log parameters for local_wal
// and s3_durable ingest durability modes.
type WALConfig struct {
	BatchBytes     ByteSize `yaml:"batch_bytes"     json:"batch_bytes"`
	CommitInterval Duration `yaml:"commit_interval" json:"commit_interval"`
	SegmentBytes   ByteSize `yaml:"segment_bytes"   json:"segment_bytes"`
	S3Bucket       string   `yaml:"s3_bucket"       json:"s3_bucket"`
	S3Endpoint     string   `yaml:"s3_endpoint"     json:"s3_endpoint"`
	S3Region       string   `yaml:"s3_region"       json:"s3_region"`
	S3Prefix       string   `yaml:"s3_prefix"       json:"s3_prefix"`
}

// LoadConfig holds server-side file load allowlists, memory caps, and checkpoint
// ledger settings for POST /api/v1/load and `lynxdb load`.
type LoadConfig struct {
	AllowedS3Buckets    []string `yaml:"allowed_s3_buckets"    json:"allowed_s3_buckets"`
	AllowedLocalPaths   []string `yaml:"allowed_local_paths"   json:"allowed_local_paths"`
	AllowedHTTPPrefixes []string `yaml:"allowed_http_prefixes" json:"allowed_http_prefixes"`
	MaxPrefetchBytes    ByteSize `yaml:"max_prefetch_bytes"    json:"max_prefetch_bytes"`
	CheckpointRowGroups int      `yaml:"checkpoint_row_groups" json:"checkpoint_row_groups"`
	LedgerRetention     Duration `yaml:"ledger_retention"      json:"ledger_retention"`
	MaxConcurrentJobs   int      `yaml:"max_concurrent_jobs"   json:"max_concurrent_jobs"`
	JobTTL              Duration `yaml:"job_ttl"               json:"job_ttl"`
}

// ExportConfig holds server-side streaming export allowlists and job limits
// for POST /api/v1/export and PPL `into "<uri>"`.
type ExportConfig struct {
	AllowedS3Buckets  []string `yaml:"allowed_s3_buckets"  json:"allowed_s3_buckets"`
	AllowedLocalPaths []string `yaml:"allowed_local_paths" json:"allowed_local_paths"`
	MaxConcurrentJobs int      `yaml:"max_concurrent_jobs" json:"max_concurrent_jobs"`
	JobTTL            Duration `yaml:"job_ttl"             json:"job_ttl"`
	MaxMemoryBytes    ByteSize `yaml:"max_memory_bytes"    json:"max_memory_bytes"`
}

type IngestLimitsConfig struct {
	MaxCompressedBodyBytes   ByteSize `yaml:"max_compressed_body_bytes" json:"max_compressed_body_bytes"`
	MaxDecompressedBodyBytes ByteSize `yaml:"max_decompressed_body_bytes" json:"max_decompressed_body_bytes"`
}

type ESCompatConfig struct {
	Enabled           bool   `yaml:"enabled" json:"enabled"`
	AdvertisedVersion string `yaml:"advertised_version" json:"advertised_version"`
	ClusterName       string `yaml:"cluster_name" json:"cluster_name"`
}

type OTLPConfig struct {
	HTTPListen       string                   `yaml:"http_listen" json:"http_listen"`
	GRPCListen       string                   `yaml:"grpc_listen" json:"grpc_listen"`
	GRPCMaxRecvBytes ByteSize                 `yaml:"grpc_max_recv_bytes" json:"grpc_max_recv_bytes"`
	MaxSpanBytes     ByteSize                 `yaml:"max_span_bytes" json:"max_span_bytes"`
	Routing          otlpcommon.RoutingConfig `yaml:"routing" json:"routing"`
}

type SplunkHECConfig struct {
	Enabled bool `yaml:"enabled" json:"enabled"`
}

// SyslogConfig configures the native syslog TCP/UDP receiver.
type SyslogConfig struct {
	UDP             string   `yaml:"udp"                 json:"udp"`
	TCP             string   `yaml:"tcp"                 json:"tcp"`
	TLS             bool     `yaml:"tls"                 json:"tls"`
	Parser          string   `yaml:"parser"              json:"parser"`
	Framing         string   `yaml:"framing"             json:"framing"`
	Trailer         string   `yaml:"trailer"             json:"trailer"`
	DefaultTimezone string   `yaml:"default_timezone"    json:"default_timezone"`
	DefaultHostname string   `yaml:"default_hostname"    json:"default_hostname"`
	Index           string   `yaml:"index"               json:"index"`
	SourceType      string   `yaml:"sourcetype"          json:"sourcetype"`
	UsePeerAsSource bool     `yaml:"use_peer_as_source"  json:"use_peer_as_source"`
	MaxMessageBytes int      `yaml:"max_message_bytes"   json:"max_message_bytes"`
	UDPReadBuffer   ByteSize `yaml:"udp_read_buffer"     json:"udp_read_buffer"`
	TCPIdleTimeout  Duration `yaml:"tcp_idle_timeout"    json:"tcp_idle_timeout"`
	TCPMaxConns     int      `yaml:"tcp_max_connections" json:"tcp_max_connections"`
	BatchSize       int      `yaml:"batch_size"          json:"batch_size"`
	BatchTimeout    Duration `yaml:"batch_timeout"       json:"batch_timeout"`
}

// Enabled reports whether any syslog listener is configured.
func (s SyslogConfig) Enabled() bool {
	return s.UDP != "" || s.TCP != ""
}

// HTTPConfig holds HTTP server parameters.
type HTTPConfig struct {
	IdleTimeout       time.Duration `yaml:"idle_timeout"              json:"idle_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"          json:"shutdown_timeout"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"       json:"read_header_timeout"`
	RateLimit         float64       `yaml:"rate_limit"                json:"rate_limit"` // requests per second; 0 = unlimited
	CHListen          string        `yaml:"ch_listen"                 json:"ch_listen"`  // optional dedicated ClickHouse HTTP listen address
}

// DefaultConfig returns a Config populated with all compiled defaults.
func DefaultConfig() *Config {
	wordIndex := true
	ngramFilter := true

	return &Config{
		Listen:    "localhost:3100",
		DataDir:   defaultDataDir(),
		Retention: Duration(7 * 24 * time.Hour),
		LogLevel:  "info",

		Storage: StorageConfig{
			Mode:                   "local",
			ColdLocalOnMissing:     "fail",
			MoveFactor:             0.2,
			StagingMaxBytes:        100 * GB,
			ColdRecompactRatio:     0.125,
			ColdRecompactMaxDeltas: 8,
			ColdRecompactAfter:     Duration(24 * time.Hour),
			Partition:              Duration(24 * time.Hour),
			TimeFields:             []string{"_time", "timestamp", "@timestamp", "time", "ts"},
			SortKey:                []string{},
			WordIndex:              &wordIndex,
			NgramFilter:            &ngramFilter,
			MaxColumns:             8192,
			ObjectStore: ObjectStoreConfig{
				PerQueryMaxInflightGets: 64,
				HedgeEnabled:            true,
				HedgeMinDelay:           Duration(150 * time.Millisecond),
				CoalesceGapMetadata:     128 * KB,
				CoalesceGapData:         256 * KB,
				MaxCoalescedRange:       8 * MB,
			},
			S3: S3StorageConfig{
				OnUnavailable:     "fail",
				UploadConcurrency: 4,
				UploadPartBytes:   16 * MB,
				GCGracePeriod:     Duration(time.Hour),
			},
			Cache: CacheConfig{
				SegmentBytes: 64 * MB,
				DirectIO:     true,
				WriteThrough: true,
			},
		},

		Query: QueryConfig{
			Timeout:            Duration(5 * time.Minute),
			SyncTimeout:        30 * time.Second,
			JobTTL:             5 * time.Minute,
			MaxConcurrent:      defaultMaxConcurrent,
			MaxQueued:          defaultMaxQueued,
			QueueTimeout:       Duration(defaultQueueTimeout),
			DefaultResultLimit: 1000,
			MaxResultLimit:     50000,
			MaxQueryLength:     1 << 20, // 1 MB
			MaxMemory:          0,       // auto: min(32 GiB, 80% of QueryPool)
			MaxTotalMemory:     0,       // auto: 45% of effective memory (elastic 60%)
			ResultCacheBytes:   128 * MB,
		},

		Ingest: IngestConfig{
			MaxBodySize:             100 * MB,
			MaxBatchSize:            1000,
			MaxLineBytes:            1 << 20, // 1 MB
			MaxBufferBytes:          0,       // auto: 15% of effective memory
			BufferWaitTimeout:       Duration(5 * time.Second),
			BackpressureWaitTimeout: Duration(5 * time.Second),
			MaxIndexes:              0,        // unlimited
			Durability:              "memory", // zero WAL overhead unless opted in
			WAL: WALConfig{
				SegmentBytes: 64 * MB,
			},
			Load: LoadConfig{
				AllowedS3Buckets:    []string{},
				AllowedLocalPaths:   []string{},
				AllowedHTTPPrefixes: []string{},
				MaxPrefetchBytes:    0, // auto: min(1.6 GiB, GOMEMLIMIT * 0.20)
				CheckpointRowGroups: 15,
				LedgerRetention:     Duration(30 * 24 * time.Hour),
				MaxConcurrentJobs:   4,
				JobTTL:              Duration(24 * time.Hour),
			},
			ESCompat: ESCompatConfig{
				Enabled:           true,
				AdvertisedVersion: "8.15.0",
				ClusterName:       "lynxdb",
			},
			OTLP: OTLPConfig{
				HTTPListen:       "",
				GRPCListen:       "",
				GRPCMaxRecvBytes: 64 * MB,
				MaxSpanBytes:     16 * MB,
				Routing:          otlpcommon.DefaultRoutingConfig(),
			},
			SplunkHEC: SplunkHECConfig{
				Enabled: true,
			},
			Limits: IngestLimitsConfig{
				MaxCompressedBodyBytes:   32 * MB,
				MaxDecompressedBodyBytes: 256 * MB,
			},
		},

		HTTP: HTTPConfig{
			IdleTimeout:       120 * time.Second,
			ShutdownTimeout:   30 * time.Second,
			ReadHeaderTimeout: 10 * time.Second,
			RateLimit:         0, // unlimited by default; opt-in per deployment
		},

		Syslog: SyslogConfig{
			Parser:          "auto",
			Framing:         "auto",
			Trailer:         "auto",
			DefaultTimezone: "Local",
			Index:           "main",
			SourceType:      "syslog",
			UsePeerAsSource: true,
			MaxMessageBytes: 65536,
			UDPReadBuffer:   2 * MB,
			TCPIdleTimeout:  Duration(5 * time.Minute),
			TCPMaxConns:     1000,
			BatchSize:       1000,
			BatchTimeout:    Duration(200 * time.Millisecond),
		},

		SystemTables: SystemTablesConfig{
			Enabled:        true,
			DefaultLogMode: "persisted",
			FlushInterval:  Duration(5 * time.Second),
			FlushBatchRows: 4096,
			MaxBufferRows:  65536,
		},

		Lake: LakeConfig{
			MaxTotalMemory:  0,
			ShutdownTimeout: Duration(DefaultLakeShutdownTimeout),
		},
	}
}

// SystemTablesConfig holds settings for the system.* catalog and operational log tables.
type SystemTablesConfig struct {
	Enabled        bool                            `yaml:"enabled"          json:"enabled"`
	DefaultLogMode string                          `yaml:"default_log_mode" json:"default_log_mode"`
	FlushInterval  Duration                        `yaml:"flush_interval"   json:"flush_interval"`
	FlushBatchRows int                             `yaml:"flush_batch_rows" json:"flush_batch_rows"`
	MaxBufferRows  int                             `yaml:"max_buffer_rows"  json:"max_buffer_rows"`
	Tables         map[string]SystemTableLogConfig `yaml:"tables,omitempty" json:"tables,omitempty"`
}

// SystemTableLogConfig holds per-table overrides for persisted or ring-backed system log tables.
type SystemTableLogConfig struct {
	Mode            string   `yaml:"mode,omitempty"               json:"mode,omitempty"`
	Partition       Duration `yaml:"partition,omitempty"          json:"partition,omitempty"`
	Retention       Duration `yaml:"retention,omitempty"          json:"retention,omitempty"`
	MaxBytes        ByteSize `yaml:"max_bytes,omitempty"          json:"max_bytes,omitempty"`
	RingCapacity    int      `yaml:"ring_capacity,omitempty"      json:"ring_capacity,omitempty"`
	LogQueriesMinMs int64    `yaml:"log_queries_min_ms,omitempty" json:"log_queries_min_ms,omitempty"`
	CollectInterval Duration `yaml:"collect_interval,omitempty"   json:"collect_interval,omitempty"`
}

func defaultDataDir() string {
	// XDG-compliant default.
	if dataHome := os.Getenv("XDG_DATA_HOME"); dataHome != "" {
		return filepath.Join(dataHome, "lynxdb")
	}
	home, _ := os.UserHomeDir()
	if home != "" {
		return filepath.Join(home, ".local", "share", "lynxdb")
	}

	return ".lynxdb/data"
}
