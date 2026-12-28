package config

import (
	"fmt"
	"math"
	"net"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
)

// ValidationError describes a single config validation failure with context.
type ValidationError struct {
	Section string // "storage", "query", "ingest", "http", or "" for top-level
	Field   string // "partition", "log_level", etc.
	Value   string // the actual invalid value
	Message string // "must not be negative"
}

func (e *ValidationError) Error() string {
	if e.Section != "" {
		return fmt.Sprintf("%s.%s: %s", e.Section, e.Field, e.Message)
	}

	return fmt.Sprintf("%s: %s", e.Field, e.Message)
}

func validationErr(section, field, value, message string) *ValidationError {
	return &ValidationError{
		Section: section,
		Field:   field,
		Value:   value,
		Message: message,
	}
}

// Validate checks the configuration for invalid values.
func (c *Config) Validate() error {
	if c.Listen == "" {
		return validationErr("", "listen", c.Listen, "must not be empty")
	}
	if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		return validationErr("", "listen", c.Listen, "must be a valid host:port address")
	}

	if c.Retention.Duration() < 0 {
		return validationErr("", "retention", c.Retention.String(), "must not be negative")
	}

	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
		// ok
	default:
		return validationErr("", "log_level", c.LogLevel, "must be debug, info, warn, or error")
	}

	if err := c.Storage.validate(c.DataDir, c.Query.Timeout.Duration()); err != nil {
		return err
	}
	if err := c.Query.validate(); err != nil {
		return err
	}
	if err := c.Ingest.validate(c.Storage.EffectiveObjectStore()); err != nil {
		return err
	}

	if err := c.HTTP.validate(); err != nil {
		return err
	}
	if err := c.Syslog.validate(); err != nil {
		return err
	}
	if err := c.Auth.validate(c.DataDir); err != nil {
		return err
	}
	if err := c.SystemTables.validate(); err != nil {
		return err
	}
	if err := c.Lake.validate(c.DataDir); err != nil {
		return err
	}

	return c.TLS.validate()
}

func (s *SystemTablesConfig) validate() error {
	switch strings.ToLower(strings.TrimSpace(s.DefaultLogMode)) {
	case "", "persisted", "ring", "disabled":
	default:
		return validationErr("system_tables", "default_log_mode", s.DefaultLogMode, "must be persisted, ring, or disabled")
	}
	if s.FlushInterval.Duration() < 0 {
		return validationErr("system_tables", "flush_interval", s.FlushInterval.String(), "must not be negative")
	}
	if s.FlushBatchRows < 0 {
		return validationErr("system_tables", "flush_batch_rows", fmt.Sprintf("%d", s.FlushBatchRows), "must not be negative")
	}
	if s.MaxBufferRows < 0 {
		return validationErr("system_tables", "max_buffer_rows", fmt.Sprintf("%d", s.MaxBufferRows), "must not be negative")
	}
	if s.FlushBatchRows > 0 && s.MaxBufferRows > 0 && s.FlushBatchRows > s.MaxBufferRows {
		return validationErr("system_tables", "flush_batch_rows", fmt.Sprintf("%d", s.FlushBatchRows), "must not exceed max_buffer_rows")
	}
	for name, tbl := range s.Tables {
		if strings.TrimSpace(name) == "" {
			return validationErr("system_tables", "tables", name, "table name must not be empty")
		}
		switch strings.ToLower(strings.TrimSpace(tbl.Mode)) {
		case "", "persisted", "ring", "disabled":
		default:
			return validationErr("system_tables.tables."+name, "mode", tbl.Mode, "must be persisted, ring, or disabled")
		}
		if tbl.Partition.Duration() < 0 {
			return validationErr("system_tables.tables."+name, "partition", tbl.Partition.String(), "must not be negative")
		}
		if tbl.Retention.Duration() < 0 {
			return validationErr("system_tables.tables."+name, "retention", tbl.Retention.String(), "must not be negative")
		}
		if tbl.MaxBytes < 0 {
			return validationErr("system_tables.tables."+name, "max_bytes", tbl.MaxBytes.String(), "must not be negative")
		}
		if tbl.RingCapacity < 0 {
			return validationErr("system_tables.tables."+name, "ring_capacity", fmt.Sprintf("%d", tbl.RingCapacity), "must not be negative")
		}
		if tbl.LogQueriesMinMs < 0 {
			return validationErr("system_tables.tables."+name, "log_queries_min_ms", fmt.Sprintf("%d", tbl.LogQueriesMinMs), "must not be negative")
		}
		if tbl.CollectInterval.Duration() < 0 {
			return validationErr("system_tables.tables."+name, "collect_interval", tbl.CollectInterval.String(), "must not be negative")
		}
	}

	return nil
}

func (a *AuthConfig) validate(dataDir string) error {
	// The keys live under data_dir; without one the server would run open.
	if a.Enabled && dataDir == "" {
		return validationErr("auth", "enabled", "true", "requires data_dir, which holds the API keys")
	}
	if a.RootKey != "" && a.RootKeyFile != "" {
		return validationErr("auth", "root_key", RedactedSecret, "cannot be set together with auth.root_key_file")
	}
	if a.RootKey != "" {
		if _, ok := auth.ValidateRootToken(a.RootKey); !ok {
			return validationErr("auth", "root_key", RedactedSecret, "must be a valid root key (format lynx_rk_<12 alnum>_<32 alnum>)")
		}
	}
	return nil
}

// ValidateWarnings returns non-fatal validation warnings against the host's
// effective memory limit (such as storage.merge_memory exceeding it).
func (c *Config) ValidateWarnings(effectiveMemory int64) []string {
	var warnings []string
	if effectiveMemory > 0 && c.Storage.MergeMemory > 0 && int64(c.Storage.MergeMemory) > effectiveMemory {
		warnings = append(warnings, fmt.Sprintf(
			"storage.merge_memory (%s) exceeds effective memory limit (%s); clamping to effective memory limit",
			c.Storage.MergeMemory.String(), ByteSize(effectiveMemory).String(),
		))
	}
	if c.Storage.FlushBytes > 0 && c.Storage.BufferBytes > 0 && c.Storage.FlushBytes > c.Storage.BufferBytes {
		warnings = append(warnings, fmt.Sprintf(
			"storage.flush_bytes (%s) exceeds storage.buffer_bytes (%s); clamping flush threshold to storage.buffer_bytes",
			c.Storage.FlushBytes.String(), c.Storage.BufferBytes.String(),
		))
	}
	return warnings
}

func (s *StorageConfig) validate(dataDir string, queryTimeout time.Duration) error {
	switch strings.ToLower(strings.TrimSpace(s.Mode)) {
	case "", "local", "hybrid", "s3_primary":
	default:
		return validationErr("storage", "mode", s.Mode, "must be local, hybrid, or s3_primary")
	}
	if s.StagingMaxBytes < 0 {
		return validationErr("storage", "staging_max_bytes", s.StagingMaxBytes.String(), "must not be negative")
	}
	if s.MaxBytes < 0 {
		return validationErr("storage", "max_bytes", s.MaxBytes.String(), "must not be negative")
	}
	if s.MinFreeSpace < 0 {
		return validationErr("storage", "min_free_space", s.MinFreeSpace.String(), "must not be negative")
	}
	if s.MergeMemory < 0 {
		return validationErr("storage", "merge_memory", s.MergeMemory.String(), "must not be negative")
	}
	if s.MergeFanIn < 0 || s.MergeFanIn == 1 || s.MergeFanIn > 64 {
		return validationErr("storage", "merge_fan_in", fmt.Sprintf("%d", s.MergeFanIn), "must be 0 or between 2 and 64")
	}
	if s.MergeBacklog < 0 {
		return validationErr("storage", "merge_backlog", fmt.Sprintf("%d", s.MergeBacklog), "must not be negative")
	}
	if s.MergeDeferWordIndexTier < 0 || s.MergeDeferWordIndexTier > 64 {
		return validationErr("storage", "merge_defer_word_index_tier", fmt.Sprintf("%d", s.MergeDeferWordIndexTier), "must be between 0 and 64")
	}
	if s.MaxOpenFDs < 0 {
		return validationErr("storage", "max_open_fds", fmt.Sprintf("%d", s.MaxOpenFDs), "must not be negative")
	}
	if s.MaxMappedParts < 0 {
		return validationErr("storage", "max_mapped_parts", fmt.Sprintf("%d", s.MaxMappedParts), "must not be negative")
	}
	for _, field := range []struct {
		name string
		val  int
	}{
		{"merge_workers", s.MergeWorkers},
		{"merge_max_concurrent", s.MergeMaxConcurrent},
		{"merge_boost_workers", s.MergeBoostWorkers},
		{"lone_rewrite_workers", s.LoneRewriteWorkers},
	} {
		if field.val < 0 || field.val > 65536 {
			return validationErr("storage", field.name, fmt.Sprintf("%d", field.val), "must be between 0 and 65536")
		}
	}
	if s.MaxSpillBytes < 0 {
		return validationErr("storage", "max_spill_bytes", s.MaxSpillBytes.String(), "must not be negative (0 = automatic)")
	}
	if s.ColdLocalAfter < 0 {
		return validationErr("storage", "cold_local_after", s.ColdLocalAfter.String(), "must not be negative")
	}
	switch strings.ToLower(strings.TrimSpace(s.ColdLocalOnMissing)) {
	case "", "fail", "set_aside":
	default:
		return validationErr("storage", "cold_local_on_missing", s.ColdLocalOnMissing, "must be fail or set_aside")
	}
	if s.HotMaxBytes < 0 {
		return validationErr("storage", "hot_max_bytes", s.HotMaxBytes.String(), "must not be negative")
	}
	if math.IsNaN(s.MoveFactor) || math.IsInf(s.MoveFactor, 0) || s.MoveFactor < 0 || s.MoveFactor >= 1 {
		return validationErr("storage", "move_factor", fmt.Sprintf("%g", s.MoveFactor), "must be >= 0 and < 1")
	}
	if s.TierBandwidthLimit < 0 {
		return validationErr("storage", "tier_bandwidth_limit", s.TierBandwidthLimit.String(), "must not be negative")
	}
	if math.IsNaN(s.ColdRecompactRatio) || math.IsInf(s.ColdRecompactRatio, 0) || s.ColdRecompactRatio < 0 || s.ColdRecompactRatio > 1 {
		return validationErr("storage", "cold_recompact_ratio", fmt.Sprintf("%g", s.ColdRecompactRatio), "must be >= 0 and <= 1")
	}
	if s.ColdRecompactMaxDeltas < 0 {
		return validationErr("storage", "cold_recompact_max_deltas", fmt.Sprintf("%d", s.ColdRecompactMaxDeltas), "must not be negative")
	}
	if s.ColdRecompactAfter < 0 {
		return validationErr("storage", "cold_recompact_after", s.ColdRecompactAfter.String(), "must not be negative")
	}
	if coldDir := strings.TrimSpace(s.ColdLocalDir); coldDir != "" && strings.TrimSpace(dataDir) != "" {
		if pathsOverlap(dataDir, coldDir) {
			return validationErr("storage", "cold_local_dir", s.ColdLocalDir, "must not overlap or nest with data_dir")
		}
	}
	if s.Partition < 0 {
		return validationErr("storage", "partition", s.Partition.String(), "must not be negative")
	}
	if s.FlushInterval < 0 {
		return validationErr("storage", "flush_interval", s.FlushInterval.String(), "must not be negative")
	}
	if s.FlushBytes < 0 {
		return validationErr("storage", "flush_bytes", s.FlushBytes.String(), "must not be negative")
	}
	if s.BufferBytes < 0 {
		return validationErr("storage", "buffer_bytes", s.BufferBytes.String(), "must not be negative")
	}
	if s.FlushPartMinRows < 0 {
		return validationErr("storage", "flush_part_min_rows", fmt.Sprintf("%d", s.FlushPartMinRows), "must not be negative")
	}
	if s.FlushMaxParts < 0 || s.FlushMaxParts > 65536 {
		return validationErr("storage", "flush_max_parts", fmt.Sprintf("%d", s.FlushMaxParts), "must be between 0 and 65536")
	}
	if s.ZstdDictSize != 0 && (s.ZstdDictSize < 32<<10 || s.ZstdDictSize > 112<<10) {
		return validationErr("storage", "zstd_dict_size", s.ZstdDictSize.String(), "must be 32 to 112 KiB (or 0 for default 64 KiB)")
	}
	if s.MaxColumns != 0 && (s.MaxColumns < 256 || s.MaxColumns > 65536) {
		return validationErr("storage", "max_columns", fmt.Sprintf("%d", s.MaxColumns), "must be between 256 and 65536 (or 0 for default 8192)")
	}
	for _, f := range s.TimeFields {
		if f == "" {
			return validationErr("storage", "time_fields", strings.Join(s.TimeFields, ","), "must not name an empty field")
		}
	}
	for _, f := range s.SortKey {
		if f == "" {
			return validationErr("storage", "sort_key", strings.Join(s.SortKey, ","), "must not name an empty field")
		}
	}

	if err := s.ObjectStore.validate(); err != nil {
		return err
	}
	if err := s.S3.validate(s.EffectiveMode(), s.EffectiveObjectStore(), queryTimeout); err != nil {
		return err
	}

	return s.Cache.validate()
}

func (s3 *S3StorageConfig) validate(mode string, eff ObjectStoreConfig, queryTimeout time.Duration) error {
	if s3.ColdAfter < 0 {
		return validationErr("storage", "s3.cold_after", s3.ColdAfter.String(), "must not be negative")
	}
	switch strings.ToLower(strings.TrimSpace(s3.OnUnavailable)) {
	case "", "fail", "partial":
	default:
		return validationErr("storage", "s3.on_unavailable", s3.OnUnavailable, "must be fail or partial")
	}
	if s3.UploadConcurrency < 0 {
		return validationErr("storage", "s3.upload_concurrency", fmt.Sprintf("%d", s3.UploadConcurrency), "must not be negative")
	}
	if s3.UploadPartBytes < 0 {
		return validationErr("storage", "s3.upload_part_bytes", s3.UploadPartBytes.String(), "must not be negative")
	}
	if s3.UploadPartBytes > 0 && s3.UploadPartBytes < 5*MB {
		return validationErr("storage", "s3.upload_part_bytes", s3.UploadPartBytes.String(), "must be 0 or at least 5mb")
	}
	if s3.Endpoint != "" {
		rawEP := strings.TrimSpace(s3.Endpoint)
		if !strings.Contains(rawEP, "://") {
			rawEP = "https://" + rawEP
		}
		u, err := url.Parse(rawEP)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" {
			return validationErr("storage", "s3.endpoint", s3.Endpoint, "must be a valid http(s)://host[:port] URL")
		}
	}
	if s3.GCGracePeriod < 0 {
		return validationErr("storage", "s3.gc_grace_period", s3.GCGracePeriod.String(), "must not be negative")
	}
	if s3.GCGracePeriod > 0 {
		if s3.GCGracePeriod.Duration() < 10*time.Minute {
			return validationErr("storage", "s3.gc_grace_period", s3.GCGracePeriod.String(), "must be at least 10m")
		}
		if queryTimeout > 0 && s3.GCGracePeriod.Duration() < queryTimeout {
			return validationErr("storage", "s3.gc_grace_period", s3.GCGracePeriod.String(),
				fmt.Sprintf("must be >= query.timeout (%s)", queryTimeout))
		}
	}
	if (mode == "hybrid" || mode == "s3_primary") && strings.TrimSpace(eff.URI) == "" {
		return validationErr("storage", "mode", mode, "requires storage.s3.bucket or storage.object_store.uri")
	}
	return nil
}

func (c *CacheConfig) validate() error {
	if c.RAMBytes < 0 {
		return validationErr("storage", "cache.ram_bytes", c.RAMBytes.String(), "must not be negative (0 = automatic)")
	}
	if c.RAMBytes > 0 && c.RAMBytes < 4*MB {
		return validationErr("storage", "cache.ram_bytes", c.RAMBytes.String(), "must be 0 or at least 4mb")
	}
	if c.DiskBytes < 0 {
		return validationErr("storage", "cache.disk_bytes", c.DiskBytes.String(), "must not be negative")
	}
	if c.SegmentBytes < 4*MB || c.SegmentBytes > 256*MB || c.SegmentBytes%(4*KB) != 0 {
		return validationErr("storage", "cache.segment_bytes", c.SegmentBytes.String(), "must be a 4kb-aligned size between 4mb and 256mb")
	}
	if c.DiskBytes > 0 && c.DiskBytes < c.SegmentBytes {
		return validationErr("storage", "cache.disk_bytes", c.DiskBytes.String(),
			fmt.Sprintf("must be 0 or >= cache.segment_bytes (%s)", c.SegmentBytes.String()))
	}

	return nil
}

func (o *ObjectStoreConfig) validate() error {
	if o.URI != "" {
		u, err := url.Parse(strings.TrimSpace(o.URI))
		if err != nil || !strings.EqualFold(u.Scheme, "s3") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
			return validationErr("storage", "object_store.uri", o.URI, "must be a valid s3://<bucket>[/<prefix>] URI")
		}
	}
	if o.Endpoint != "" {
		rawEP := strings.TrimSpace(o.Endpoint)
		if !strings.Contains(rawEP, "://") {
			rawEP = "https://" + rawEP
		}
		u, err := url.Parse(rawEP)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" {
			return validationErr("storage", "object_store.endpoint", o.Endpoint, "must be a valid http(s)://host[:port] URL")
		}
	}
	if o.AccessKeyID != "" && o.SecretAccessKey == "" {
		return validationErr("storage", "object_store.secret_access_key", "", "must be set when access_key_id is provided")
	}
	if o.SecretAccessKey != "" && o.AccessKeyID == "" {
		return validationErr("storage", "object_store.access_key_id", "", "must be set when secret_access_key is provided")
	}
	if o.Anonymous && (o.AccessKeyID != "" || o.SecretAccessKey != "") {
		return validationErr("storage", "object_store.anonymous", "true", "must not be combined with static access_key_id or secret_access_key")
	}
	if o.MaxInflightGets < 0 {
		return validationErr("storage", "object_store.max_inflight_gets", fmt.Sprintf("%d", o.MaxInflightGets), "must not be negative (0 = automatic)")
	}
	if o.PerQueryMaxInflightGets < 0 {
		return validationErr("storage", "object_store.per_query_max_inflight_gets", fmt.Sprintf("%d", o.PerQueryMaxInflightGets), "must not be negative")
	}
	if o.HedgeMinDelay < 0 {
		return validationErr("storage", "object_store.hedge_min_delay", o.HedgeMinDelay.String(), "must not be negative")
	}
	if o.CoalesceGapMetadata < 0 {
		return validationErr("storage", "object_store.coalesce_gap_metadata", o.CoalesceGapMetadata.String(), "must not be negative")
	}
	if o.CoalesceGapData < 0 {
		return validationErr("storage", "object_store.coalesce_gap_data", o.CoalesceGapData.String(), "must not be negative")
	}
	if o.MaxCoalescedRange < 64*KB {
		return validationErr("storage", "object_store.max_coalesced_range", o.MaxCoalescedRange.String(), "must be at least 64kb")
	}
	if o.CoalesceGapMetadata > o.MaxCoalescedRange {
		return validationErr("storage", "object_store.coalesce_gap_metadata", o.CoalesceGapMetadata.String(),
			fmt.Sprintf("must be <= object_store.max_coalesced_range (%s)", o.MaxCoalescedRange.String()))
	}
	if o.CoalesceGapData > o.MaxCoalescedRange {
		return validationErr("storage", "object_store.coalesce_gap_data", o.CoalesceGapData.String(),
			fmt.Sprintf("must be <= object_store.max_coalesced_range (%s)", o.MaxCoalescedRange.String()))
	}

	return nil
}

func (q *QueryConfig) validate() error {
	if q.Timeout < 0 {
		return validationErr("query", "timeout", q.Timeout.String(), "must not be negative (0 = unlimited)")
	}
	if q.SyncTimeout < time.Second {
		return validationErr("query", "sync_timeout", q.SyncTimeout.String(), "must be at least 1s")
	}
	if q.JobTTL < time.Second {
		return validationErr("query", "job_ttl", q.JobTTL.String(), "must be at least 1s")
	}
	if q.MaxConcurrent < 1 {
		return validationErr("query", "max_concurrent", fmt.Sprintf("%d", q.MaxConcurrent), "must be at least 1")
	}
	if q.MaxConcurrentPerKey < 0 {
		return validationErr("query", "max_concurrent_per_key", fmt.Sprintf("%d", q.MaxConcurrentPerKey), "must not be negative (0 = automatic)")
	}
	if q.MaxWorkers < 0 {
		return validationErr("query", "max_workers", fmt.Sprintf("%d", q.MaxWorkers), "must not be negative (0 = automatic)")
	}
	if q.MaxQueued < 0 {
		return validationErr("query", "max_queued", fmt.Sprintf("%d", q.MaxQueued), "must not be negative (0 = reject immediately)")
	}
	if q.QueueTimeout < 0 {
		return validationErr("query", "queue_timeout", q.QueueTimeout.String(), "must not be negative (0 = reject immediately)")
	}
	if q.DefaultResultLimit < 1 {
		return validationErr("query", "default_result_limit", fmt.Sprintf("%d", q.DefaultResultLimit), "must be at least 1")
	}
	if q.MaxResultLimit < q.DefaultResultLimit {
		return validationErr("query", "max_result_limit", fmt.Sprintf("%d", q.MaxResultLimit), "must be >= default_result_limit")
	}
	if q.MaxQueryLength < 0 {
		return validationErr("query", "max_query_length", fmt.Sprintf("%d", q.MaxQueryLength), "must not be negative (0 = unlimited)")
	}
	if q.MaxMemory < 0 {
		return validationErr("query", "max_memory", q.MaxMemory.String(), "must not be negative (0 = automatic)")
	}
	if q.MaxTotalMemory < 0 {
		return validationErr("query", "max_total_memory", q.MaxTotalMemory.String(), "must not be negative (0 = automatic)")
	}
	if q.ResultCacheBytes < 0 {
		return validationErr("query", "result_cache_bytes", q.ResultCacheBytes.String(), "must not be negative (0 = disabled)")
	}
	if q.MaxTimeRange < 0 {
		return validationErr("query", "max_time_range", q.MaxTimeRange.String(), "must not be negative (0 = unlimited)")
	}

	return nil
}

func (i *IngestConfig) validate(effObjStore ObjectStoreConfig) error {
	if i.MaxBodySize < 1*KB {
		return validationErr("ingest", "max_body_size", i.MaxBodySize.String(), "must be at least 1kb")
	}
	if i.MaxBatchSize < 1 {
		return validationErr("ingest", "max_batch_size", fmt.Sprintf("%d", i.MaxBatchSize), "must be at least 1")
	}
	if i.MaxLineBytes < 1024 {
		return validationErr("ingest", "max_line_bytes", fmt.Sprintf("%d", i.MaxLineBytes), "must be at least 1024 bytes")
	}
	if i.MaxBufferBytes < 0 {
		return validationErr("ingest", "max_buffer_bytes", i.MaxBufferBytes.String(), "must not be negative (0 = automatic)")
	}
	if i.BufferWaitTimeout < 0 {
		return validationErr("ingest", "buffer_wait_timeout", i.BufferWaitTimeout.String(), "must not be negative (0 = reject immediately)")
	}
	if i.ThrottleRunsToMerge < 0 {
		return validationErr("ingest", "throttle_runs_to_merge", fmt.Sprintf("%d", i.ThrottleRunsToMerge), "must not be negative (0 = disabled)")
	}
	if i.MaxRunsToMerge < 0 {
		return validationErr("ingest", "max_runs_to_merge", fmt.Sprintf("%d", i.MaxRunsToMerge), "must not be negative (0 = disabled)")
	}
	if i.ThrottleParts < 0 {
		return validationErr("ingest", "throttle_parts", fmt.Sprintf("%d", i.ThrottleParts), "must not be negative (0 = disabled)")
	}
	if i.MaxParts < 0 {
		return validationErr("ingest", "max_parts", fmt.Sprintf("%d", i.MaxParts), "must not be negative (0 = disabled)")
	}
	if i.MaxParts > 0 && i.ThrottleParts > i.MaxParts {
		return validationErr("ingest", "throttle_parts", fmt.Sprintf("%d", i.ThrottleParts), "must not exceed max_parts")
	}
	if i.MaxRunsToMerge > 0 && i.ThrottleRunsToMerge > i.MaxRunsToMerge {
		return validationErr("ingest", "throttle_runs_to_merge", fmt.Sprintf("%d", i.ThrottleRunsToMerge), "must not exceed max_runs_to_merge")
	}
	if i.BackpressureWaitTimeout < 0 {
		return validationErr("ingest", "backpressure_wait_timeout", i.BackpressureWaitTimeout.String(), "must not be negative (0 = reject immediately)")
	}
	if i.MaxIndexes < 0 {
		return validationErr("ingest", "max_indexes", fmt.Sprintf("%d", i.MaxIndexes), "must not be negative (0 = unlimited)")
	}
	dur := strings.ToLower(strings.TrimSpace(i.Durability))
	switch dur {
	case "", "memory", "local_wal", "s3_durable":
	default:
		return validationErr("ingest", "durability", i.Durability, "must be memory, local_wal, or s3_durable")
	}
	if i.WAL.BatchBytes < 0 {
		return validationErr("ingest", "wal.batch_bytes", i.WAL.BatchBytes.String(), "must not be negative (0 = automatic)")
	}
	if i.WAL.BatchBytes > 0 && i.WAL.BatchBytes < 1*KB {
		return validationErr("ingest", "wal.batch_bytes", i.WAL.BatchBytes.String(), "must be 0 or at least 1kb")
	}
	if i.WAL.CommitInterval < 0 {
		return validationErr("ingest", "wal.commit_interval", i.WAL.CommitInterval.String(), "must not be negative (0 = automatic)")
	}
	if i.WAL.SegmentBytes < 0 {
		return validationErr("ingest", "wal.segment_bytes", i.WAL.SegmentBytes.String(), "must not be negative (0 = 64mb)")
	}
	if i.WAL.SegmentBytes > 0 && i.WAL.SegmentBytes < 64*KB {
		return validationErr("ingest", "wal.segment_bytes", i.WAL.SegmentBytes.String(), "must be 0 or at least 64kb")
	}
	if i.WAL.S3Endpoint != "" {
		rawEP := strings.TrimSpace(i.WAL.S3Endpoint)
		if !strings.Contains(rawEP, "://") {
			rawEP = "https://" + rawEP
		}
		u, err := url.Parse(rawEP)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" {
			return validationErr("ingest", "wal.s3_endpoint", i.WAL.S3Endpoint, "must be a valid http(s)://host[:port] URL")
		}
	}
	if dur == "s3_durable" && strings.TrimSpace(i.WAL.S3Bucket) == "" && strings.TrimSpace(effObjStore.URI) == "" {
		return validationErr("ingest", "durability", i.Durability, "s3_durable requires ingest.wal.s3_bucket, storage.s3.bucket, or storage.object_store.uri")
	}
	if i.Load.MaxPrefetchBytes < 0 {
		return validationErr("ingest", "load.max_prefetch_bytes", i.Load.MaxPrefetchBytes.String(), "must not be negative")
	}
	if i.Load.CheckpointRowGroups < 0 {
		return validationErr("ingest", "load.checkpoint_row_groups", fmt.Sprintf("%d", i.Load.CheckpointRowGroups), "must not be negative")
	}
	if i.Load.LedgerRetention < 0 {
		return validationErr("ingest", "load.ledger_retention", i.Load.LedgerRetention.String(), "must not be negative")
	}
	if i.Load.MaxConcurrentJobs < 1 {
		return validationErr("ingest", "load.max_concurrent_jobs", fmt.Sprintf("%d", i.Load.MaxConcurrentJobs), "must be at least 1")
	}
	if i.Load.JobTTL < 0 {
		return validationErr("ingest", "load.job_ttl", i.Load.JobTTL.String(), "must not be negative")
	}
	for _, p := range i.Load.AllowedHTTPPrefixes {
		u, err := url.Parse(strings.TrimSpace(p))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return validationErr("ingest", "load.allowed_http_prefixes", p, "must be a valid http(s):// URL prefix")
		}
	}
	if i.Limits.MaxCompressedBodyBytes < 1*KB {
		return validationErr("ingest", "limits.max_compressed_body_bytes", i.Limits.MaxCompressedBodyBytes.String(), "must be at least 1kb")
	}
	if i.Limits.MaxDecompressedBodyBytes < 1*KB {
		return validationErr("ingest", "limits.max_decompressed_body_bytes", i.Limits.MaxDecompressedBodyBytes.String(), "must be at least 1kb")
	}
	if i.Limits.MaxDecompressedBodyBytes < i.Limits.MaxCompressedBodyBytes {
		return validationErr("ingest", "limits.max_decompressed_body_bytes", i.Limits.MaxDecompressedBodyBytes.String(),
			fmt.Sprintf("must be >= limits.max_compressed_body_bytes (%s)", i.Limits.MaxCompressedBodyBytes.String()))
	}
	if i.ESCompat.AdvertisedVersion != "" && !esVersionRE.MatchString(i.ESCompat.AdvertisedVersion) {
		return validationErr("ingest", "es_compat.advertised_version", i.ESCompat.AdvertisedVersion, "must match X.Y.Z")
	}
	if i.ESCompat.Enabled && i.ESCompat.ClusterName == "" {
		return validationErr("ingest", "es_compat.cluster_name", "", "must not be empty when es_compat is enabled")
	}
	if i.OTLP.HTTPListen != "" {
		if _, _, err := net.SplitHostPort(i.OTLP.HTTPListen); err != nil {
			return validationErr("ingest", "otlp.http_listen", i.OTLP.HTTPListen, "must be a valid host:port address")
		}
	}
	if i.OTLP.GRPCListen != "" {
		if _, _, err := net.SplitHostPort(i.OTLP.GRPCListen); err != nil {
			return validationErr("ingest", "otlp.grpc_listen", i.OTLP.GRPCListen, "must be a valid host:port address")
		}
	}
	if i.OTLP.GRPCMaxRecvBytes < 1*MB {
		return validationErr("ingest", "otlp.grpc_max_recv_bytes", i.OTLP.GRPCMaxRecvBytes.String(), "must be at least 1mb")
	}
	if i.OTLP.MaxSpanBytes < 0 {
		return validationErr("ingest", "otlp.max_span_bytes", i.OTLP.MaxSpanBytes.String(), "must not be negative (0 = 16mb)")
	}
	if i.OTLP.MaxSpanBytes > 0 && i.OTLP.MaxSpanBytes < 1*KB {
		return validationErr("ingest", "otlp.max_span_bytes", i.OTLP.MaxSpanBytes.String(), "must be 0 or at least 1kb")
	}
	if err := otlpcommon.ValidateRoutingConfig(i.OTLP.Routing); err != nil {
		return validationErr("ingest", "otlp.routing", "", err.Error())
	}

	switch i.Mode {
	case "", "full", "lightweight":
		// ok ("" uses default)
	default:
		return validationErr("ingest", "mode", i.Mode, "must be full or lightweight")
	}

	return nil
}

var esVersionRE = regexp.MustCompile(`^\d+\.\d+\.\d+$`)

func (s *SyslogConfig) validate() error {
	if s.UDP != "" {
		if _, _, err := net.SplitHostPort(s.UDP); err != nil {
			return validationErr("syslog", "udp", s.UDP, "must be a valid host:port address")
		}
	}
	if s.TCP != "" {
		if _, _, err := net.SplitHostPort(s.TCP); err != nil {
			return validationErr("syslog", "tcp", s.TCP, "must be a valid host:port address")
		}
	}

	switch strings.ToLower(s.Parser) {
	case "", "auto", "rfc5424", "rfc3164", "raw":
	default:
		return validationErr("syslog", "parser", s.Parser, "must be auto, rfc5424, rfc3164, or raw")
	}
	switch strings.ToLower(s.Framing) {
	case "", "auto", "octet-counting", "non-transparent":
	default:
		return validationErr("syslog", "framing", s.Framing, "must be auto, octet-counting, or non-transparent")
	}
	switch strings.ToLower(s.Trailer) {
	case "", "auto", "lf", "nul", "crlf":
	default:
		return validationErr("syslog", "trailer", s.Trailer, "must be auto, lf, nul, or crlf")
	}
	if s.DefaultTimezone != "" && s.DefaultTimezone != "Local" {
		if _, err := time.LoadLocation(s.DefaultTimezone); err != nil {
			return validationErr("syslog", "default_timezone", s.DefaultTimezone, "must be Local or a valid IANA timezone")
		}
	}
	if s.MaxMessageBytes != 0 && s.MaxMessageBytes < 1024 {
		return validationErr("syslog", "max_message_bytes", fmt.Sprintf("%d", s.MaxMessageBytes), "must be at least 1024 bytes")
	}
	if s.UDPReadBuffer < 0 {
		return validationErr("syslog", "udp_read_buffer", s.UDPReadBuffer.String(), "must not be negative")
	}
	if s.TCPIdleTimeout.Duration() < 0 {
		return validationErr("syslog", "tcp_idle_timeout", s.TCPIdleTimeout.String(), "must not be negative")
	}
	if s.TCPMaxConns < 0 {
		return validationErr("syslog", "tcp_max_connections", fmt.Sprintf("%d", s.TCPMaxConns), "must not be negative")
	}
	if auth.IsSystemIndex(strings.TrimSpace(s.Index)) {
		return validationErr("syslog", "index", s.Index, "must not target reserved system.* namespace")
	}
	if s.BatchSize < 0 {
		return validationErr("syslog", "batch_size", fmt.Sprintf("%d", s.BatchSize), "must not be negative")
	}
	if s.BatchTimeout.Duration() < 0 {
		return validationErr("syslog", "batch_timeout", s.BatchTimeout.String(), "must not be negative")
	}

	return nil
}

func (t *TLSConfig) validate() error {
	// If cert_file is set, key_file must also be set (and vice versa).
	if t.CertFile != "" && t.KeyFile == "" {
		return validationErr("tls", "key_file", "", "must be set when cert_file is provided")
	}
	if t.KeyFile != "" && t.CertFile == "" {
		return validationErr("tls", "cert_file", "", "must be set when key_file is provided")
	}

	return nil
}

func (h *HTTPConfig) validate() error {
	if h.IdleTimeout < time.Second {
		return validationErr("http", "idle_timeout", h.IdleTimeout.String(), "must be at least 1s")
	}
	if h.ShutdownTimeout < time.Second {
		return validationErr("http", "shutdown_timeout", h.ShutdownTimeout.String(), "must be at least 1s")
	}
	if h.ReadHeaderTimeout < 0 {
		return validationErr("http", "read_header_timeout", h.ReadHeaderTimeout.String(), "must not be negative")
	}
	if h.RateLimit < 0 {
		return validationErr("http", "rate_limit", fmt.Sprintf("%.2f", h.RateLimit), "must not be negative")
	}
	if h.CHListen != "" {
		if _, _, err := net.SplitHostPort(h.CHListen); err != nil {
			return validationErr("http", "ch_listen", h.CHListen, "must be a valid host:port address")
		}
	}

	return nil
}

// pathsOverlap reports whether a and b refer to the same directory or one is
// nested inside the other. Resolves symlinks for any existing prefix so
// symlinked aliases (e.g. /var -> /private/var) are caught reliably.
func pathsOverlap(a, b string) bool {
	ca := canonicalPath(a)
	cb := canonicalPath(b)
	if ca == "" || cb == "" {
		return false
	}
	if ca == cb {
		return true
	}
	return isSubpath(ca, cb) || isSubpath(cb, ca)
}

func canonicalPath(p string) string {
	abs, err := filepath.Abs(strings.TrimSpace(p))
	if err != nil {
		return filepath.Clean(p)
	}
	// Resolve existing prefix symlinks even when the leaf directory does not exist yet.
	cur := abs
	var tail []string
	for {
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(abs)
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func isSubpath(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}
