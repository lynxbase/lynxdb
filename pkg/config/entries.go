package config

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	"gopkg.in/yaml.v3"
)

// Entry describes a single config value with its source and catalog metadata.
type Entry struct {
	Key          string
	Value        string
	DefaultValue string
	Source       string // "default", "config file", "env var", or a CLI flag like "--addr"
	Changed      bool
	Secret       bool
	Description  string
}

// NormalizedSource maps Source to the canonical system.settings enum:
// "default", "file", "env", or "flag".
func (e Entry) NormalizedSource() string {
	switch e.Source {
	case "", "default":
		return "default"
	case "config file", "file":
		return "file"
	case "env var", "env":
		return "env"
	default:
		return "flag"
	}
}

// CLIOverride represents a CLI flag that was explicitly set.
type CLIOverride struct {
	Key   string // config key, e.g. "listen", "data_dir"
	Value string // display value
	Flag  string // the flag name, e.g. "--addr", "--data-dir"
}

// Entries returns all config entries with their sources for display.
// ConfigPath is the explicit --config flag value (empty = auto-discover).
func Entries(configPath string) []Entry {
	return EntriesWithCLI(configPath, nil)
}

// EntriesWithCLI returns all config entries with sources, including CLI flag overrides.
// CLI overrides take highest precedence: CLI > env > config file > default.
func EntriesWithCLI(configPath string, cli []CLIOverride) []Entry {
	cfg, resolvedPath, _ := Load(configPath)

	return EntriesForRuntime(cfg, resolvedPath, cli)
}

// EntriesForRuntime returns all config entries resolved against an active
// runtime Config (reflecting in-memory programmatic settings or hot reloads)
// while tracking file, environment, and CLI override sources.
func EntriesForRuntime(runtimeCfg *Config, configPath string, cli []CLIOverride) []Entry {
	dflt := DefaultConfig()
	cfg := runtimeCfg
	path := configPath
	if cfg == nil {
		cfg, path, _ = Load(configPath)
	} else if configPath != "" {
		path, _ = resolveConfigPath(configPath)
	}
	if cfg == nil {
		cfg = DefaultConfig()
	}

	cliMap := make(map[string]CLIOverride, len(cli))
	for _, o := range cli {
		cliMap[o.Key] = o
	}

	// Load file-only config (without env overlays) when an explicit or loaded
	// config file path was supplied.
	fileCfg := DefaultConfig()
	hasFile := false
	if path != "" {
		if data, err := os.ReadFile(path); err == nil {
			if err := yaml.Unmarshal(data, fileCfg); err == nil {
				hasFile = true
			}
		}
	}

	descs := settingDescriptions()
	var entries []Entry
	add := func(key, value, dfltValue, fileValue, envVar string) {
		secret := IsSecretSettingKey(key)
		desc := descs[key]
		// CLI flag takes highest precedence.
		if o, ok := cliMap[key]; ok {
			rawVal := o.Value
			val := rawVal
			if secret {
				val = redactSecret(val)
			}
			entries = append(entries, Entry{
				Key:          key,
				Value:        val,
				DefaultValue: dfltValue,
				Source:       o.Flag,
				Changed:      rawVal != dfltValue,
				Secret:       secret,
				Description:  desc,
			})

			return
		}
		rawVal := value
		if secret {
			// For secret keys, callers pass redactSecret(raw); check underlying cfg for Changed.
			switch key {
			case "storage.object_store.secret_access_key":
				rawVal = cfg.Storage.ObjectStore.SecretAccessKey
			case "auth.root_key":
				rawVal = cfg.Auth.RootKey
			}
			value = redactSecret(rawVal)
		}
		source := "default"
		if envVar != "" && os.Getenv(envVar) != "" {
			source = "env var"
		} else if hasFile && fileValue != "" && fileValue != dfltValue {
			source = "config file"
		} else if runtimeCfg != nil && configPath != "" && rawVal != dfltValue {
			source = "config file"
		} else if runtimeCfg != nil && configPath == "" && !hasFile && rawVal != dfltValue {
			// Programmatically overridden runtime config (e.g. server Config struct).
			source = "flag"
		}
		entries = append(entries, Entry{
			Key:          key,
			Value:        value,
			DefaultValue: dfltValue,
			Source:       source,
			Changed:      rawVal != dfltValue,
			Secret:       secret,
			Description:  desc,
		})
	}

	// Top-level.
	add("listen", cfg.Listen, dflt.Listen, fileCfg.Listen, LYNXDB_LISTEN)
	add("data_dir", cfg.DataDir, dflt.DataDir, fileCfg.DataDir, LYNXDB_DATA_DIR)
	add("retention", cfg.Retention.String(), dflt.Retention.String(), fileCfg.Retention.String(), LYNXDB_RETENTION)
	add("log_level", cfg.LogLevel, dflt.LogLevel, fileCfg.LogLevel, LYNXDB_LOG_LEVEL)

	// Storage.
	add("storage.mode", cfg.Storage.Mode, dflt.Storage.Mode, fileCfg.Storage.Mode, LYNXDB_STORAGE_MODE)
	add("storage.max_bytes", cfg.Storage.MaxBytes.String(), dflt.Storage.MaxBytes.String(), fileCfg.Storage.MaxBytes.String(), LYNXDB_STORAGE_MAX_BYTES)
	add("storage.min_free_space", cfg.Storage.MinFreeSpace.String(), dflt.Storage.MinFreeSpace.String(), fileCfg.Storage.MinFreeSpace.String(), LYNXDB_STORAGE_MIN_FREE_SPACE)
	add("storage.merge_memory", cfg.Storage.MergeMemory.String(), dflt.Storage.MergeMemory.String(), fileCfg.Storage.MergeMemory.String(), LYNXDB_STORAGE_MERGE_MEMORY)
	add("storage.merge_workers", strconv.Itoa(cfg.Storage.MergeWorkers), strconv.Itoa(dflt.Storage.MergeWorkers), strconv.Itoa(fileCfg.Storage.MergeWorkers), LYNXDB_STORAGE_MERGE_WORKERS)
	add("storage.merge_fan_in", strconv.Itoa(cfg.Storage.MergeFanIn), strconv.Itoa(dflt.Storage.MergeFanIn), strconv.Itoa(fileCfg.Storage.MergeFanIn), LYNXDB_STORAGE_MERGE_FAN_IN)
	add("storage.merge_max_concurrent", strconv.Itoa(cfg.Storage.MergeMaxConcurrent), strconv.Itoa(dflt.Storage.MergeMaxConcurrent), strconv.Itoa(fileCfg.Storage.MergeMaxConcurrent), LYNXDB_STORAGE_MERGE_MAX_CONCURRENT)
	add("storage.merge_backlog", strconv.Itoa(cfg.Storage.MergeBacklog), strconv.Itoa(dflt.Storage.MergeBacklog), strconv.Itoa(fileCfg.Storage.MergeBacklog), LYNXDB_STORAGE_MERGE_BACKLOG)
	add("storage.merge_boost_workers", strconv.Itoa(cfg.Storage.MergeBoostWorkers), strconv.Itoa(dflt.Storage.MergeBoostWorkers), strconv.Itoa(fileCfg.Storage.MergeBoostWorkers), LYNXDB_STORAGE_MERGE_BOOST_WORKERS)
	add("storage.lone_rewrite_workers", strconv.Itoa(cfg.Storage.LoneRewriteWorkers), strconv.Itoa(dflt.Storage.LoneRewriteWorkers), strconv.Itoa(fileCfg.Storage.LoneRewriteWorkers), LYNXDB_STORAGE_LONE_REWRITE_WORKERS)
	add("storage.merge_defer_word_index_tier", strconv.Itoa(cfg.Storage.MergeDeferWordIndexTier), strconv.Itoa(dflt.Storage.MergeDeferWordIndexTier), strconv.Itoa(fileCfg.Storage.MergeDeferWordIndexTier), LYNXDB_STORAGE_MERGE_DEFER_WORD_INDEX_TIER)
	add("storage.max_open_fds", strconv.Itoa(cfg.Storage.MaxOpenFDs), strconv.Itoa(dflt.Storage.MaxOpenFDs), strconv.Itoa(fileCfg.Storage.MaxOpenFDs), LYNXDB_STORAGE_MAX_OPEN_FDS)
	add("storage.max_mapped_parts", strconv.Itoa(cfg.Storage.MaxMappedParts), strconv.Itoa(dflt.Storage.MaxMappedParts), strconv.Itoa(fileCfg.Storage.MaxMappedParts), LYNXDB_STORAGE_MAX_MAPPED_PARTS)
	add("storage.spill_dir", cfg.Storage.SpillDir, dflt.Storage.SpillDir, fileCfg.Storage.SpillDir, LYNXDB_STORAGE_SPILL_DIR)
	add("storage.max_spill_bytes", cfg.Storage.MaxSpillBytes.String(), dflt.Storage.MaxSpillBytes.String(), fileCfg.Storage.MaxSpillBytes.String(), LYNXDB_STORAGE_MAX_SPILL_BYTES)
	add("storage.cold_local_dir", cfg.Storage.ColdLocalDir, dflt.Storage.ColdLocalDir, fileCfg.Storage.ColdLocalDir, LYNXDB_STORAGE_COLD_LOCAL_DIR)
	add("storage.cold_local_after", cfg.Storage.ColdLocalAfter.String(), dflt.Storage.ColdLocalAfter.String(), fileCfg.Storage.ColdLocalAfter.String(), LYNXDB_STORAGE_COLD_LOCAL_AFTER)
	add("storage.cold_local_on_missing", cfg.Storage.ColdLocalOnMissing, dflt.Storage.ColdLocalOnMissing, fileCfg.Storage.ColdLocalOnMissing, LYNXDB_STORAGE_COLD_LOCAL_ON_MISSING)
	add("storage.hot_max_bytes", cfg.Storage.HotMaxBytes.String(), dflt.Storage.HotMaxBytes.String(), fileCfg.Storage.HotMaxBytes.String(), LYNXDB_STORAGE_HOT_MAX_BYTES)
	add("storage.move_factor", strconv.FormatFloat(cfg.Storage.MoveFactor, 'f', -1, 64), strconv.FormatFloat(dflt.Storage.MoveFactor, 'f', -1, 64), strconv.FormatFloat(fileCfg.Storage.MoveFactor, 'f', -1, 64), LYNXDB_STORAGE_MOVE_FACTOR)
	add("storage.staging_max_bytes", cfg.Storage.StagingMaxBytes.String(), dflt.Storage.StagingMaxBytes.String(), fileCfg.Storage.StagingMaxBytes.String(), LYNXDB_STORAGE_STAGING_MAX_BYTES)
	add("storage.tier_bandwidth_limit", cfg.Storage.TierBandwidthLimit.String(), dflt.Storage.TierBandwidthLimit.String(), fileCfg.Storage.TierBandwidthLimit.String(), LYNXDB_STORAGE_TIER_BANDWIDTH_LIMIT)
	add("storage.cold_recompact_ratio", strconv.FormatFloat(cfg.Storage.ColdRecompactRatio, 'f', -1, 64), strconv.FormatFloat(dflt.Storage.ColdRecompactRatio, 'f', -1, 64), strconv.FormatFloat(fileCfg.Storage.ColdRecompactRatio, 'f', -1, 64), LYNXDB_STORAGE_COLD_RECOMPACT_RATIO)
	add("storage.cold_recompact_max_deltas", strconv.Itoa(cfg.Storage.ColdRecompactMaxDeltas), strconv.Itoa(dflt.Storage.ColdRecompactMaxDeltas), strconv.Itoa(fileCfg.Storage.ColdRecompactMaxDeltas), LYNXDB_STORAGE_COLD_RECOMPACT_MAX_DELTAS)
	add("storage.cold_recompact_after", cfg.Storage.ColdRecompactAfter.String(), dflt.Storage.ColdRecompactAfter.String(), fileCfg.Storage.ColdRecompactAfter.String(), LYNXDB_STORAGE_COLD_RECOMPACT_AFTER)
	add("storage.partition", cfg.Storage.Partition.String(), dflt.Storage.Partition.String(), fileCfg.Storage.Partition.String(), LYNXDB_STORAGE_PARTITION)
	add("storage.flush_interval", cfg.Storage.FlushInterval.String(), dflt.Storage.FlushInterval.String(), fileCfg.Storage.FlushInterval.String(), LYNXDB_STORAGE_FLUSH_INTERVAL)
	add("storage.flush_bytes", cfg.Storage.FlushBytes.String(), dflt.Storage.FlushBytes.String(), fileCfg.Storage.FlushBytes.String(), LYNXDB_STORAGE_FLUSH_BYTES)
	add("storage.buffer_bytes", cfg.Storage.BufferBytes.String(), dflt.Storage.BufferBytes.String(), fileCfg.Storage.BufferBytes.String(), LYNXDB_STORAGE_BUFFER_BYTES)
	add("storage.flush_part_min_rows", strconv.Itoa(cfg.Storage.FlushPartMinRows), strconv.Itoa(dflt.Storage.FlushPartMinRows), strconv.Itoa(fileCfg.Storage.FlushPartMinRows), LYNXDB_STORAGE_FLUSH_PART_MIN_ROWS)
	add("storage.flush_max_parts", strconv.Itoa(cfg.Storage.FlushMaxParts), strconv.Itoa(dflt.Storage.FlushMaxParts), strconv.Itoa(fileCfg.Storage.FlushMaxParts), LYNXDB_STORAGE_FLUSH_MAX_PARTS)
	add("storage.time_fields", strings.Join(cfg.Storage.TimeFields, ","), strings.Join(dflt.Storage.TimeFields, ","), strings.Join(fileCfg.Storage.TimeFields, ","), LYNXDB_STORAGE_TIME_FIELDS)
	add("storage.sort_key", strings.Join(cfg.Storage.SortKey, ","), strings.Join(dflt.Storage.SortKey, ","), strings.Join(fileCfg.Storage.SortKey, ","), LYNXDB_STORAGE_SORT_KEY)
	add("storage.part_dictionary", strconv.FormatBool(cfg.Storage.PartDictionary), strconv.FormatBool(dflt.Storage.PartDictionary), strconv.FormatBool(fileCfg.Storage.PartDictionary), LYNXDB_STORAGE_PART_DICTIONARY)
	fileZstdDict := ""
	if fileCfg.Storage.ZstdDict != nil {
		fileZstdDict = strconv.FormatBool(*fileCfg.Storage.ZstdDict)
	}
	add("storage.zstd_dict", strconv.FormatBool(cfg.Storage.ZstdDictOn()), strconv.FormatBool(dflt.Storage.ZstdDictOn()), fileZstdDict, LYNXDB_STORAGE_ZSTD_DICT)
	add("storage.zstd_dict_size", cfg.Storage.ZstdDictSize.String(), dflt.Storage.ZstdDictSize.String(), fileCfg.Storage.ZstdDictSize.String(), LYNXDB_STORAGE_ZSTD_DICT_SIZE)
	fileWordIndex := ""
	if fileCfg.Storage.WordIndex != nil {
		fileWordIndex = strconv.FormatBool(*fileCfg.Storage.WordIndex)
	}
	add("storage.word_index", strconv.FormatBool(cfg.Storage.WordIndexOn()), strconv.FormatBool(dflt.Storage.WordIndexOn()), fileWordIndex, LYNXDB_STORAGE_WORD_INDEX)
	fileNgramFilter := ""
	if fileCfg.Storage.NgramFilter != nil {
		fileNgramFilter = strconv.FormatBool(*fileCfg.Storage.NgramFilter)
	}
	add("storage.ngram_filter", strconv.FormatBool(cfg.Storage.NgramFilterOn()), strconv.FormatBool(dflt.Storage.NgramFilterOn()), fileNgramFilter, LYNXDB_STORAGE_NGRAM_FILTER)
	add("storage.max_columns", strconv.Itoa(cfg.Storage.MaxColumns), strconv.Itoa(dflt.Storage.MaxColumns), strconv.Itoa(fileCfg.Storage.MaxColumns), LYNXDB_STORAGE_MAX_COLUMNS)
	add("storage.fold_indexed_attributes", strconv.FormatBool(cfg.Storage.FoldIndexedAttributes), strconv.FormatBool(dflt.Storage.FoldIndexedAttributes), strconv.FormatBool(fileCfg.Storage.FoldIndexedAttributes), LYNXDB_STORAGE_FOLD_INDEXED_ATTRIBUTES)
	add("storage.object_store.uri", cfg.Storage.ObjectStore.URI, dflt.Storage.ObjectStore.URI, fileCfg.Storage.ObjectStore.URI, LYNXDB_STORAGE_OBJECT_STORE_URI)
	add("storage.object_store.endpoint", cfg.Storage.ObjectStore.Endpoint, dflt.Storage.ObjectStore.Endpoint, fileCfg.Storage.ObjectStore.Endpoint, LYNXDB_STORAGE_OBJECT_STORE_ENDPOINT)
	add("storage.object_store.region", cfg.Storage.ObjectStore.Region, dflt.Storage.ObjectStore.Region, fileCfg.Storage.ObjectStore.Region, LYNXDB_STORAGE_OBJECT_STORE_REGION)
	add("storage.object_store.force_path_style", strconv.FormatBool(cfg.Storage.ObjectStore.ForcePathStyle), strconv.FormatBool(dflt.Storage.ObjectStore.ForcePathStyle), strconv.FormatBool(fileCfg.Storage.ObjectStore.ForcePathStyle), LYNXDB_STORAGE_OBJECT_STORE_FORCE_PATH_STYLE)
	add("storage.object_store.anonymous", strconv.FormatBool(cfg.Storage.ObjectStore.Anonymous), strconv.FormatBool(dflt.Storage.ObjectStore.Anonymous), strconv.FormatBool(fileCfg.Storage.ObjectStore.Anonymous), LYNXDB_STORAGE_OBJECT_STORE_ANONYMOUS)
	add("storage.object_store.access_key_id", cfg.Storage.ObjectStore.AccessKeyID, dflt.Storage.ObjectStore.AccessKeyID, fileCfg.Storage.ObjectStore.AccessKeyID, LYNXDB_STORAGE_OBJECT_STORE_ACCESS_KEY_ID)
	add("storage.object_store.secret_access_key", redactSecret(cfg.Storage.ObjectStore.SecretAccessKey), dflt.Storage.ObjectStore.SecretAccessKey, fileCfg.Storage.ObjectStore.SecretAccessKey, LYNXDB_STORAGE_OBJECT_STORE_SECRET_ACCESS_KEY)
	add("storage.object_store.max_inflight_gets", strconv.Itoa(cfg.Storage.ObjectStore.MaxInflightGets), strconv.Itoa(dflt.Storage.ObjectStore.MaxInflightGets), strconv.Itoa(fileCfg.Storage.ObjectStore.MaxInflightGets), LYNXDB_STORAGE_OBJECT_STORE_MAX_INFLIGHT_GETS)
	add("storage.object_store.per_query_max_inflight_gets", strconv.Itoa(cfg.Storage.ObjectStore.PerQueryMaxInflightGets), strconv.Itoa(dflt.Storage.ObjectStore.PerQueryMaxInflightGets), strconv.Itoa(fileCfg.Storage.ObjectStore.PerQueryMaxInflightGets), LYNXDB_STORAGE_OBJECT_STORE_PER_QUERY_MAX_INFLIGHT_GETS)
	add("storage.object_store.hedge_enabled", strconv.FormatBool(cfg.Storage.ObjectStore.HedgeEnabled), strconv.FormatBool(dflt.Storage.ObjectStore.HedgeEnabled), strconv.FormatBool(fileCfg.Storage.ObjectStore.HedgeEnabled), LYNXDB_STORAGE_OBJECT_STORE_HEDGE_ENABLED)
	add("storage.object_store.hedge_min_delay", cfg.Storage.ObjectStore.HedgeMinDelay.String(), dflt.Storage.ObjectStore.HedgeMinDelay.String(), fileCfg.Storage.ObjectStore.HedgeMinDelay.String(), LYNXDB_STORAGE_OBJECT_STORE_HEDGE_MIN_DELAY)
	add("storage.object_store.coalesce_gap_metadata", cfg.Storage.ObjectStore.CoalesceGapMetadata.String(), dflt.Storage.ObjectStore.CoalesceGapMetadata.String(), fileCfg.Storage.ObjectStore.CoalesceGapMetadata.String(), LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_METADATA)
	add("storage.object_store.coalesce_gap_data", cfg.Storage.ObjectStore.CoalesceGapData.String(), dflt.Storage.ObjectStore.CoalesceGapData.String(), fileCfg.Storage.ObjectStore.CoalesceGapData.String(), LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_DATA)
	add("storage.object_store.max_coalesced_range", cfg.Storage.ObjectStore.MaxCoalescedRange.String(), dflt.Storage.ObjectStore.MaxCoalescedRange.String(), fileCfg.Storage.ObjectStore.MaxCoalescedRange.String(), LYNXDB_STORAGE_OBJECT_STORE_MAX_COALESCED_RANGE)
	add("storage.s3.bucket", cfg.Storage.S3.Bucket, dflt.Storage.S3.Bucket, fileCfg.Storage.S3.Bucket, LYNXDB_STORAGE_S3_BUCKET)
	add("storage.s3.prefix", cfg.Storage.S3.Prefix, dflt.Storage.S3.Prefix, fileCfg.Storage.S3.Prefix, LYNXDB_STORAGE_S3_PREFIX)
	add("storage.s3.endpoint", cfg.Storage.S3.Endpoint, dflt.Storage.S3.Endpoint, fileCfg.Storage.S3.Endpoint, LYNXDB_STORAGE_S3_ENDPOINT)
	add("storage.s3.region", cfg.Storage.S3.Region, dflt.Storage.S3.Region, fileCfg.Storage.S3.Region, LYNXDB_STORAGE_S3_REGION)
	add("storage.s3.cold_after", cfg.Storage.S3.ColdAfter.String(), dflt.Storage.S3.ColdAfter.String(), fileCfg.Storage.S3.ColdAfter.String(), LYNXDB_STORAGE_S3_COLD_AFTER)
	add("storage.s3.on_unavailable", cfg.Storage.S3.OnUnavailable, dflt.Storage.S3.OnUnavailable, fileCfg.Storage.S3.OnUnavailable, LYNXDB_STORAGE_S3_ON_UNAVAILABLE)
	add("storage.s3.upload_concurrency", strconv.Itoa(cfg.Storage.S3.UploadConcurrency), strconv.Itoa(dflt.Storage.S3.UploadConcurrency), strconv.Itoa(fileCfg.Storage.S3.UploadConcurrency), LYNXDB_STORAGE_S3_UPLOAD_CONCURRENCY)
	add("storage.s3.upload_part_bytes", cfg.Storage.S3.UploadPartBytes.String(), dflt.Storage.S3.UploadPartBytes.String(), fileCfg.Storage.S3.UploadPartBytes.String(), LYNXDB_STORAGE_S3_UPLOAD_PART_BYTES)
	add("storage.s3.gc_grace_period", cfg.Storage.S3.GCGracePeriod.String(), dflt.Storage.S3.GCGracePeriod.String(), fileCfg.Storage.S3.GCGracePeriod.String(), LYNXDB_STORAGE_S3_GC_GRACE_PERIOD)
	add("storage.s3.force_takeover", strconv.FormatBool(cfg.Storage.S3.ForceTakeover), strconv.FormatBool(dflt.Storage.S3.ForceTakeover), strconv.FormatBool(fileCfg.Storage.S3.ForceTakeover), LYNXDB_STORAGE_S3_FORCE_TAKEOVER)
	add("storage.cache.ram_bytes", cfg.Storage.Cache.RAMBytes.String(), dflt.Storage.Cache.RAMBytes.String(), fileCfg.Storage.Cache.RAMBytes.String(), LYNXDB_STORAGE_CACHE_RAM_BYTES)
	add("storage.cache.dir", cfg.Storage.Cache.Dir, dflt.Storage.Cache.Dir, fileCfg.Storage.Cache.Dir, LYNXDB_STORAGE_CACHE_DIR)
	add("storage.cache.disk_bytes", cfg.Storage.Cache.DiskBytes.String(), dflt.Storage.Cache.DiskBytes.String(), fileCfg.Storage.Cache.DiskBytes.String(), LYNXDB_STORAGE_CACHE_DISK_BYTES)
	add("storage.cache.segment_bytes", cfg.Storage.Cache.SegmentBytes.String(), dflt.Storage.Cache.SegmentBytes.String(), fileCfg.Storage.Cache.SegmentBytes.String(), LYNXDB_STORAGE_CACHE_SEGMENT_BYTES)
	add("storage.cache.direct_io", strconv.FormatBool(cfg.Storage.Cache.DirectIO), strconv.FormatBool(dflt.Storage.Cache.DirectIO), strconv.FormatBool(fileCfg.Storage.Cache.DirectIO), LYNXDB_STORAGE_CACHE_DIRECT_IO)
	add("storage.cache.write_through", strconv.FormatBool(cfg.Storage.Cache.WriteThrough), strconv.FormatBool(dflt.Storage.Cache.WriteThrough), strconv.FormatBool(fileCfg.Storage.Cache.WriteThrough), LYNXDB_STORAGE_CACHE_WRITE_THROUGH)

	// Helper for duration fields.
	durationEntry := func(key string, val, dfltVal, fileVal time.Duration, envVar string) {
		add(key, val.String(), dfltVal.String(), fileVal.String(), envVar)
	}

	// Query.
	add("query.timeout", cfg.Query.Timeout.String(), dflt.Query.Timeout.String(), fileCfg.Query.Timeout.String(), LYNXDB_QUERY_TIMEOUT)
	durationEntry("query.sync_timeout", cfg.Query.SyncTimeout, dflt.Query.SyncTimeout, fileCfg.Query.SyncTimeout, LYNXDB_QUERY_SYNC_TIMEOUT)
	durationEntry("query.job_ttl", cfg.Query.JobTTL, dflt.Query.JobTTL, fileCfg.Query.JobTTL, LYNXDB_QUERY_JOB_TTL)
	add("query.max_concurrent", fmt.Sprintf("%d", cfg.Query.MaxConcurrent), fmt.Sprintf("%d", dflt.Query.MaxConcurrent), fmt.Sprintf("%d", fileCfg.Query.MaxConcurrent), LYNXDB_QUERY_MAX_CONCURRENT)
	add("query.max_concurrent_per_key", fmt.Sprintf("%d", cfg.Query.MaxConcurrentPerKey), fmt.Sprintf("%d", dflt.Query.MaxConcurrentPerKey), fmt.Sprintf("%d", fileCfg.Query.MaxConcurrentPerKey), LYNXDB_QUERY_MAX_CONCURRENT_PER_KEY)
	add("query.max_workers", strconv.Itoa(cfg.Query.MaxWorkers), strconv.Itoa(dflt.Query.MaxWorkers), strconv.Itoa(fileCfg.Query.MaxWorkers), LYNXDB_QUERY_MAX_WORKERS)
	add("query.max_queued", fmt.Sprintf("%d", cfg.Query.MaxQueued), fmt.Sprintf("%d", dflt.Query.MaxQueued), fmt.Sprintf("%d", fileCfg.Query.MaxQueued), LYNXDB_QUERY_MAX_QUEUED)
	add("query.queue_timeout", cfg.Query.QueueTimeout.String(), dflt.Query.QueueTimeout.String(), fileCfg.Query.QueueTimeout.String(), LYNXDB_QUERY_QUEUE_TIMEOUT)
	add("query.default_result_limit", fmt.Sprintf("%d", cfg.Query.DefaultResultLimit), fmt.Sprintf("%d", dflt.Query.DefaultResultLimit), fmt.Sprintf("%d", fileCfg.Query.DefaultResultLimit), LYNXDB_QUERY_DEFAULT_RESULT_LIMIT)
	add("query.max_result_limit", fmt.Sprintf("%d", cfg.Query.MaxResultLimit), fmt.Sprintf("%d", dflt.Query.MaxResultLimit), fmt.Sprintf("%d", fileCfg.Query.MaxResultLimit), LYNXDB_QUERY_MAX_RESULT_LIMIT)
	add("query.max_query_length", strconv.Itoa(cfg.Query.MaxQueryLength), strconv.Itoa(dflt.Query.MaxQueryLength), strconv.Itoa(fileCfg.Query.MaxQueryLength), "")
	add("query.max_memory", cfg.Query.MaxMemory.String(), dflt.Query.MaxMemory.String(), fileCfg.Query.MaxMemory.String(), LYNXDB_QUERY_MAX_MEMORY)
	add("query.max_total_memory", cfg.Query.MaxTotalMemory.String(), dflt.Query.MaxTotalMemory.String(), fileCfg.Query.MaxTotalMemory.String(), LYNXDB_QUERY_MAX_TOTAL_MEMORY)
	add("query.result_cache_bytes", cfg.Query.ResultCacheBytes.String(), dflt.Query.ResultCacheBytes.String(), fileCfg.Query.ResultCacheBytes.String(), LYNXDB_QUERY_RESULT_CACHE_BYTES)
	add("query.max_time_range", cfg.Query.MaxTimeRange.String(), dflt.Query.MaxTimeRange.String(), fileCfg.Query.MaxTimeRange.String(), LYNXDB_QUERY_MAX_TIME_RANGE)

	// Ingest.
	add("ingest.max_body_size", cfg.Ingest.MaxBodySize.String(), dflt.Ingest.MaxBodySize.String(), fileCfg.Ingest.MaxBodySize.String(), LYNXDB_INGEST_MAX_BODY_SIZE)
	add("ingest.max_batch_size", fmt.Sprintf("%d", cfg.Ingest.MaxBatchSize), fmt.Sprintf("%d", dflt.Ingest.MaxBatchSize), fmt.Sprintf("%d", fileCfg.Ingest.MaxBatchSize), LYNXDB_INGEST_MAX_BATCH_SIZE)
	add("ingest.max_line_bytes", fmt.Sprintf("%d", cfg.Ingest.MaxLineBytes), fmt.Sprintf("%d", dflt.Ingest.MaxLineBytes), fmt.Sprintf("%d", fileCfg.Ingest.MaxLineBytes), LYNXDB_INGEST_MAX_LINE_BYTES)
	add("ingest.max_buffer_bytes", cfg.Ingest.MaxBufferBytes.String(), dflt.Ingest.MaxBufferBytes.String(), fileCfg.Ingest.MaxBufferBytes.String(), LYNXDB_INGEST_MAX_BUFFER_BYTES)
	add("ingest.buffer_wait_timeout", cfg.Ingest.BufferWaitTimeout.String(), dflt.Ingest.BufferWaitTimeout.String(), fileCfg.Ingest.BufferWaitTimeout.String(), LYNXDB_INGEST_BUFFER_WAIT_TIMEOUT)
	add("ingest.throttle_runs_to_merge", fmt.Sprintf("%d", cfg.Ingest.ThrottleRunsToMerge), fmt.Sprintf("%d", dflt.Ingest.ThrottleRunsToMerge), fmt.Sprintf("%d", fileCfg.Ingest.ThrottleRunsToMerge), LYNXDB_INGEST_THROTTLE_RUNS_TO_MERGE)
	add("ingest.max_runs_to_merge", fmt.Sprintf("%d", cfg.Ingest.MaxRunsToMerge), fmt.Sprintf("%d", dflt.Ingest.MaxRunsToMerge), fmt.Sprintf("%d", fileCfg.Ingest.MaxRunsToMerge), LYNXDB_INGEST_MAX_RUNS_TO_MERGE)
	add("ingest.throttle_parts", fmt.Sprintf("%d", cfg.Ingest.ThrottleParts), fmt.Sprintf("%d", dflt.Ingest.ThrottleParts), fmt.Sprintf("%d", fileCfg.Ingest.ThrottleParts), LYNXDB_INGEST_THROTTLE_PARTS)
	add("ingest.max_parts", fmt.Sprintf("%d", cfg.Ingest.MaxParts), fmt.Sprintf("%d", dflt.Ingest.MaxParts), fmt.Sprintf("%d", fileCfg.Ingest.MaxParts), LYNXDB_INGEST_MAX_PARTS)
	add("ingest.backpressure_wait_timeout", cfg.Ingest.BackpressureWaitTimeout.String(), dflt.Ingest.BackpressureWaitTimeout.String(), fileCfg.Ingest.BackpressureWaitTimeout.String(), LYNXDB_INGEST_BACKPRESSURE_WAIT_TIMEOUT)
	add("ingest.max_indexes", fmt.Sprintf("%d", cfg.Ingest.MaxIndexes), fmt.Sprintf("%d", dflt.Ingest.MaxIndexes), fmt.Sprintf("%d", fileCfg.Ingest.MaxIndexes), LYNXDB_INGEST_MAX_INDEXES)
	add("ingest.durability", cfg.Ingest.Durability, dflt.Ingest.Durability, fileCfg.Ingest.Durability, LYNXDB_INGEST_DURABILITY)
	add("ingest.wal.batch_bytes", cfg.Ingest.WAL.BatchBytes.String(), dflt.Ingest.WAL.BatchBytes.String(), fileCfg.Ingest.WAL.BatchBytes.String(), LYNXDB_INGEST_WAL_BATCH_BYTES)
	add("ingest.wal.commit_interval", cfg.Ingest.WAL.CommitInterval.String(), dflt.Ingest.WAL.CommitInterval.String(), fileCfg.Ingest.WAL.CommitInterval.String(), LYNXDB_INGEST_WAL_COMMIT_INTERVAL)
	add("ingest.wal.segment_bytes", cfg.Ingest.WAL.SegmentBytes.String(), dflt.Ingest.WAL.SegmentBytes.String(), fileCfg.Ingest.WAL.SegmentBytes.String(), LYNXDB_INGEST_WAL_SEGMENT_BYTES)
	add("ingest.wal.s3_bucket", cfg.Ingest.WAL.S3Bucket, dflt.Ingest.WAL.S3Bucket, fileCfg.Ingest.WAL.S3Bucket, LYNXDB_INGEST_WAL_S3_BUCKET)
	add("ingest.wal.s3_endpoint", cfg.Ingest.WAL.S3Endpoint, dflt.Ingest.WAL.S3Endpoint, fileCfg.Ingest.WAL.S3Endpoint, LYNXDB_INGEST_WAL_S3_ENDPOINT)
	add("ingest.wal.s3_region", cfg.Ingest.WAL.S3Region, dflt.Ingest.WAL.S3Region, fileCfg.Ingest.WAL.S3Region, LYNXDB_INGEST_WAL_S3_REGION)
	add("ingest.wal.s3_prefix", cfg.Ingest.WAL.S3Prefix, dflt.Ingest.WAL.S3Prefix, fileCfg.Ingest.WAL.S3Prefix, LYNXDB_INGEST_WAL_S3_PREFIX)
	add("ingest.load.allowed_s3_buckets", strings.Join(cfg.Ingest.Load.AllowedS3Buckets, ","), strings.Join(dflt.Ingest.Load.AllowedS3Buckets, ","), strings.Join(fileCfg.Ingest.Load.AllowedS3Buckets, ","), LYNXDB_INGEST_LOAD_ALLOWED_S3_BUCKETS)
	add("ingest.load.allowed_local_paths", strings.Join(cfg.Ingest.Load.AllowedLocalPaths, ","), strings.Join(dflt.Ingest.Load.AllowedLocalPaths, ","), strings.Join(fileCfg.Ingest.Load.AllowedLocalPaths, ","), LYNXDB_INGEST_LOAD_ALLOWED_LOCAL_PATHS)
	add("ingest.load.allowed_http_prefixes", strings.Join(cfg.Ingest.Load.AllowedHTTPPrefixes, ","), strings.Join(dflt.Ingest.Load.AllowedHTTPPrefixes, ","), strings.Join(fileCfg.Ingest.Load.AllowedHTTPPrefixes, ","), LYNXDB_INGEST_LOAD_ALLOWED_HTTP_PREFIXES)
	add("ingest.load.max_prefetch_bytes", cfg.Ingest.Load.MaxPrefetchBytes.String(), dflt.Ingest.Load.MaxPrefetchBytes.String(), fileCfg.Ingest.Load.MaxPrefetchBytes.String(), LYNXDB_INGEST_LOAD_MAX_PREFETCH_BYTES)
	add("ingest.load.checkpoint_row_groups", strconv.Itoa(cfg.Ingest.Load.CheckpointRowGroups), strconv.Itoa(dflt.Ingest.Load.CheckpointRowGroups), strconv.Itoa(fileCfg.Ingest.Load.CheckpointRowGroups), LYNXDB_INGEST_LOAD_CHECKPOINT_ROW_GROUPS)
	add("ingest.load.ledger_retention", cfg.Ingest.Load.LedgerRetention.String(), dflt.Ingest.Load.LedgerRetention.String(), fileCfg.Ingest.Load.LedgerRetention.String(), LYNXDB_INGEST_LOAD_LEDGER_RETENTION)
	add("ingest.load.max_concurrent_jobs", strconv.Itoa(cfg.Ingest.Load.MaxConcurrentJobs), strconv.Itoa(dflt.Ingest.Load.MaxConcurrentJobs), strconv.Itoa(fileCfg.Ingest.Load.MaxConcurrentJobs), LYNXDB_INGEST_LOAD_MAX_CONCURRENT_JOBS)
	add("ingest.load.job_ttl", cfg.Ingest.Load.JobTTL.String(), dflt.Ingest.Load.JobTTL.String(), fileCfg.Ingest.Load.JobTTL.String(), LYNXDB_INGEST_LOAD_JOB_TTL)
	add("export.allowed_s3_buckets", strings.Join(cfg.Export.AllowedS3Buckets, ","), strings.Join(dflt.Export.AllowedS3Buckets, ","), strings.Join(fileCfg.Export.AllowedS3Buckets, ","), LYNXDB_EXPORT_ALLOWED_S3_BUCKETS)
	add("export.allowed_local_paths", strings.Join(cfg.Export.AllowedLocalPaths, ","), strings.Join(dflt.Export.AllowedLocalPaths, ","), strings.Join(fileCfg.Export.AllowedLocalPaths, ","), LYNXDB_EXPORT_ALLOWED_LOCAL_PATHS)
	add("export.max_concurrent_jobs", strconv.Itoa(cfg.Export.MaxConcurrentJobs), strconv.Itoa(dflt.Export.MaxConcurrentJobs), strconv.Itoa(fileCfg.Export.MaxConcurrentJobs), LYNXDB_EXPORT_MAX_CONCURRENT_JOBS)
	add("export.job_ttl", cfg.Export.JobTTL.String(), dflt.Export.JobTTL.String(), fileCfg.Export.JobTTL.String(), LYNXDB_EXPORT_JOB_TTL)
	add("export.max_memory_bytes", cfg.Export.MaxMemoryBytes.String(), dflt.Export.MaxMemoryBytes.String(), fileCfg.Export.MaxMemoryBytes.String(), LYNXDB_EXPORT_MAX_MEMORY_BYTES)
	add("ingest.es_compat.enabled", strconv.FormatBool(cfg.Ingest.ESCompat.Enabled), strconv.FormatBool(dflt.Ingest.ESCompat.Enabled), strconv.FormatBool(fileCfg.Ingest.ESCompat.Enabled), LYNXDB_INGEST_ES_COMPAT_ENABLED)
	add("ingest.es_compat.advertised_version", cfg.Ingest.ESCompat.AdvertisedVersion, dflt.Ingest.ESCompat.AdvertisedVersion, fileCfg.Ingest.ESCompat.AdvertisedVersion, LYNXDB_INGEST_ES_COMPAT_ADVERTISED_VERSION)
	add("ingest.es_compat.cluster_name", cfg.Ingest.ESCompat.ClusterName, dflt.Ingest.ESCompat.ClusterName, fileCfg.Ingest.ESCompat.ClusterName, LYNXDB_INGEST_ES_COMPAT_CLUSTER_NAME)
	add("ingest.otlp.http_listen", cfg.Ingest.OTLP.HTTPListen, dflt.Ingest.OTLP.HTTPListen, fileCfg.Ingest.OTLP.HTTPListen, LYNXDB_INGEST_OTLP_HTTP_LISTEN)
	add("ingest.otlp.grpc_listen", cfg.Ingest.OTLP.GRPCListen, dflt.Ingest.OTLP.GRPCListen, fileCfg.Ingest.OTLP.GRPCListen, LYNXDB_INGEST_OTLP_GRPC_LISTEN)
	add("ingest.otlp.grpc_max_recv_bytes", cfg.Ingest.OTLP.GRPCMaxRecvBytes.String(), dflt.Ingest.OTLP.GRPCMaxRecvBytes.String(), fileCfg.Ingest.OTLP.GRPCMaxRecvBytes.String(), LYNXDB_INGEST_OTLP_GRPC_MAX_RECV_BYTES)
	add("ingest.otlp.max_span_bytes", cfg.Ingest.OTLP.MaxSpanBytes.String(), dflt.Ingest.OTLP.MaxSpanBytes.String(), fileCfg.Ingest.OTLP.MaxSpanBytes.String(), LYNXDB_INGEST_OTLP_MAX_SPAN_BYTES)
	add("ingest.otlp.routing.default_logs_index", cfg.Ingest.OTLP.Routing.DefaultLogsIndex, dflt.Ingest.OTLP.Routing.DefaultLogsIndex, fileCfg.Ingest.OTLP.Routing.DefaultLogsIndex, LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_LOGS_INDEX)
	add("ingest.otlp.routing.default_traces_index", cfg.Ingest.OTLP.Routing.DefaultTracesIndex, dflt.Ingest.OTLP.Routing.DefaultTracesIndex, fileCfg.Ingest.OTLP.Routing.DefaultTracesIndex, LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_TRACES_INDEX)
	add("ingest.otlp.routing.header_name", cfg.Ingest.OTLP.Routing.HeaderName, dflt.Ingest.OTLP.Routing.HeaderName, fileCfg.Ingest.OTLP.Routing.HeaderName, LYNXDB_INGEST_OTLP_ROUTING_HEADER_NAME)
	add("ingest.otlp.routing.allow_attribute_routing", strconv.FormatBool(cfg.Ingest.OTLP.Routing.AllowAttributeRouting), strconv.FormatBool(dflt.Ingest.OTLP.Routing.AllowAttributeRouting), strconv.FormatBool(fileCfg.Ingest.OTLP.Routing.AllowAttributeRouting), LYNXDB_INGEST_OTLP_ROUTING_ALLOW_ATTRIBUTE_ROUTING)
	add("ingest.otlp.routing.resource_attr_key", cfg.Ingest.OTLP.Routing.ResourceAttrKey, dflt.Ingest.OTLP.Routing.ResourceAttrKey, fileCfg.Ingest.OTLP.Routing.ResourceAttrKey, LYNXDB_INGEST_OTLP_ROUTING_RESOURCE_ATTR_KEY)
	add("ingest.otlp.routing.rules", formatOTLPRoutingRules(cfg.Ingest.OTLP.Routing.Rules), formatOTLPRoutingRules(dflt.Ingest.OTLP.Routing.Rules), formatOTLPRoutingRules(fileCfg.Ingest.OTLP.Routing.Rules), "")
	add("ingest.splunk_hec.enabled", strconv.FormatBool(cfg.Ingest.SplunkHEC.Enabled), strconv.FormatBool(dflt.Ingest.SplunkHEC.Enabled), strconv.FormatBool(fileCfg.Ingest.SplunkHEC.Enabled), LYNXDB_INGEST_SPLUNK_HEC_ENABLED)
	add("ingest.limits.max_compressed_body_bytes", cfg.Ingest.Limits.MaxCompressedBodyBytes.String(), dflt.Ingest.Limits.MaxCompressedBodyBytes.String(), fileCfg.Ingest.Limits.MaxCompressedBodyBytes.String(), LYNXDB_INGEST_LIMITS_MAX_COMPRESSED_BODY_BYTES)
	add("ingest.limits.max_decompressed_body_bytes", cfg.Ingest.Limits.MaxDecompressedBodyBytes.String(), dflt.Ingest.Limits.MaxDecompressedBodyBytes.String(), fileCfg.Ingest.Limits.MaxDecompressedBodyBytes.String(), LYNXDB_INGEST_LIMITS_MAX_DECOMPRESSED_BODY_BYTES)
	add("ingest.mode", cfg.Ingest.Mode, dflt.Ingest.Mode, fileCfg.Ingest.Mode, LYNXDB_INGEST_MODE)

	// HTTP.
	durationEntry("http.idle_timeout", cfg.HTTP.IdleTimeout, dflt.HTTP.IdleTimeout, fileCfg.HTTP.IdleTimeout, LYNXDB_HTTP_IDLE_TIMEOUT)
	durationEntry("http.shutdown_timeout", cfg.HTTP.ShutdownTimeout, dflt.HTTP.ShutdownTimeout, fileCfg.HTTP.ShutdownTimeout, LYNXDB_HTTP_SHUTDOWN_TIMEOUT)
	durationEntry("http.read_header_timeout", cfg.HTTP.ReadHeaderTimeout, dflt.HTTP.ReadHeaderTimeout, fileCfg.HTTP.ReadHeaderTimeout, "")
	add("http.rate_limit", fmt.Sprintf("%.2f", cfg.HTTP.RateLimit), fmt.Sprintf("%.2f", dflt.HTTP.RateLimit), fmt.Sprintf("%.2f", fileCfg.HTTP.RateLimit), LYNXDB_HTTP_RATE_LIMIT)
	add("http.ch_listen", cfg.HTTP.CHListen, dflt.HTTP.CHListen, fileCfg.HTTP.CHListen, LYNXDB_HTTP_CH_LISTEN)

	// Syslog.
	add("syslog.udp", cfg.Syslog.UDP, dflt.Syslog.UDP, fileCfg.Syslog.UDP, LYNXDB_SYSLOG_UDP)
	add("syslog.tcp", cfg.Syslog.TCP, dflt.Syslog.TCP, fileCfg.Syslog.TCP, LYNXDB_SYSLOG_TCP)
	add("syslog.tls", strconv.FormatBool(cfg.Syslog.TLS), strconv.FormatBool(dflt.Syslog.TLS), strconv.FormatBool(fileCfg.Syslog.TLS), LYNXDB_SYSLOG_TLS)
	add("syslog.parser", cfg.Syslog.Parser, dflt.Syslog.Parser, fileCfg.Syslog.Parser, LYNXDB_SYSLOG_PARSER)
	add("syslog.framing", cfg.Syslog.Framing, dflt.Syslog.Framing, fileCfg.Syslog.Framing, LYNXDB_SYSLOG_FRAMING)
	add("syslog.trailer", cfg.Syslog.Trailer, dflt.Syslog.Trailer, fileCfg.Syslog.Trailer, LYNXDB_SYSLOG_TRAILER)
	add("syslog.default_timezone", cfg.Syslog.DefaultTimezone, dflt.Syslog.DefaultTimezone, fileCfg.Syslog.DefaultTimezone, LYNXDB_SYSLOG_DEFAULT_TIMEZONE)
	add("syslog.default_hostname", cfg.Syslog.DefaultHostname, dflt.Syslog.DefaultHostname, fileCfg.Syslog.DefaultHostname, LYNXDB_SYSLOG_DEFAULT_HOSTNAME)
	add("syslog.index", cfg.Syslog.Index, dflt.Syslog.Index, fileCfg.Syslog.Index, LYNXDB_SYSLOG_INDEX)
	add("syslog.sourcetype", cfg.Syslog.SourceType, dflt.Syslog.SourceType, fileCfg.Syslog.SourceType, LYNXDB_SYSLOG_SOURCETYPE)
	add("syslog.use_peer_as_source", strconv.FormatBool(cfg.Syslog.UsePeerAsSource), strconv.FormatBool(dflt.Syslog.UsePeerAsSource), strconv.FormatBool(fileCfg.Syslog.UsePeerAsSource), LYNXDB_SYSLOG_USE_PEER_AS_SOURCE)
	add("syslog.max_message_bytes", strconv.Itoa(cfg.Syslog.MaxMessageBytes), strconv.Itoa(dflt.Syslog.MaxMessageBytes), strconv.Itoa(fileCfg.Syslog.MaxMessageBytes), LYNXDB_SYSLOG_MAX_MESSAGE_BYTES)
	add("syslog.udp_read_buffer", cfg.Syslog.UDPReadBuffer.String(), dflt.Syslog.UDPReadBuffer.String(), fileCfg.Syslog.UDPReadBuffer.String(), LYNXDB_SYSLOG_UDP_READ_BUFFER)
	add("syslog.tcp_idle_timeout", cfg.Syslog.TCPIdleTimeout.String(), dflt.Syslog.TCPIdleTimeout.String(), fileCfg.Syslog.TCPIdleTimeout.String(), LYNXDB_SYSLOG_TCP_IDLE_TIMEOUT)
	add("syslog.tcp_max_connections", strconv.Itoa(cfg.Syslog.TCPMaxConns), strconv.Itoa(dflt.Syslog.TCPMaxConns), strconv.Itoa(fileCfg.Syslog.TCPMaxConns), LYNXDB_SYSLOG_TCP_MAX_CONNECTIONS)
	add("syslog.batch_size", strconv.Itoa(cfg.Syslog.BatchSize), strconv.Itoa(dflt.Syslog.BatchSize), strconv.Itoa(fileCfg.Syslog.BatchSize), LYNXDB_SYSLOG_BATCH_SIZE)
	add("syslog.batch_timeout", cfg.Syslog.BatchTimeout.String(), dflt.Syslog.BatchTimeout.String(), fileCfg.Syslog.BatchTimeout.String(), LYNXDB_SYSLOG_BATCH_TIMEOUT)

	// TLS.
	add("tls.enabled", strconv.FormatBool(cfg.TLS.Enabled), strconv.FormatBool(dflt.TLS.Enabled), strconv.FormatBool(fileCfg.TLS.Enabled), LYNXDB_TLS_ENABLED)
	add("tls.cert_file", cfg.TLS.CertFile, dflt.TLS.CertFile, fileCfg.TLS.CertFile, LYNXDB_TLS_CERT_FILE)
	add("tls.key_file", cfg.TLS.KeyFile, dflt.TLS.KeyFile, fileCfg.TLS.KeyFile, LYNXDB_TLS_KEY_FILE)

	// Auth.
	add("auth.enabled", strconv.FormatBool(cfg.Auth.Enabled), strconv.FormatBool(dflt.Auth.Enabled), strconv.FormatBool(fileCfg.Auth.Enabled), LYNXDB_AUTH_ENABLED)
	rootKeyEnv := LYNXDB_AUTH_ROOT_KEY
	if os.Getenv(rootKeyEnv) == "" && os.Getenv(LYNXDB_ROOT_KEY) != "" {
		rootKeyEnv = LYNXDB_ROOT_KEY
	}
	add("auth.root_key", redactSecret(cfg.Auth.RootKey), dflt.Auth.RootKey, fileCfg.Auth.RootKey, rootKeyEnv)
	rootKeyFileEnv := LYNXDB_AUTH_ROOT_KEY_FILE
	if os.Getenv(rootKeyFileEnv) == "" && os.Getenv(LYNXDB_ROOT_KEY_FILE) != "" {
		rootKeyFileEnv = LYNXDB_ROOT_KEY_FILE
	}
	add("auth.root_key_file", cfg.Auth.RootKeyFile, dflt.Auth.RootKeyFile, fileCfg.Auth.RootKeyFile, rootKeyFileEnv)

	// System tables.
	add("system_tables.enabled", strconv.FormatBool(cfg.SystemTables.Enabled), strconv.FormatBool(dflt.SystemTables.Enabled), strconv.FormatBool(fileCfg.SystemTables.Enabled), LYNXDB_SYSTEM_TABLES_ENABLED)
	add("system_tables.default_log_mode", cfg.SystemTables.DefaultLogMode, dflt.SystemTables.DefaultLogMode, fileCfg.SystemTables.DefaultLogMode, LYNXDB_SYSTEM_TABLES_DEFAULT_LOG_MODE)
	add("system_tables.flush_interval", cfg.SystemTables.FlushInterval.String(), dflt.SystemTables.FlushInterval.String(), fileCfg.SystemTables.FlushInterval.String(), LYNXDB_SYSTEM_TABLES_FLUSH_INTERVAL)
	add("system_tables.flush_batch_rows", strconv.Itoa(cfg.SystemTables.FlushBatchRows), strconv.Itoa(dflt.SystemTables.FlushBatchRows), strconv.Itoa(fileCfg.SystemTables.FlushBatchRows), LYNXDB_SYSTEM_TABLES_FLUSH_BATCH_ROWS)
	add("system_tables.max_buffer_rows", strconv.Itoa(cfg.SystemTables.MaxBufferRows), strconv.Itoa(dflt.SystemTables.MaxBufferRows), strconv.Itoa(fileCfg.SystemTables.MaxBufferRows), LYNXDB_SYSTEM_TABLES_MAX_BUFFER_ROWS)

	// Lake.
	add("lake.max_total_memory", cfg.Lake.MaxTotalMemory.String(), dflt.Lake.MaxTotalMemory.String(), fileCfg.Lake.MaxTotalMemory.String(), LYNXDB_LAKE_MAX_TOTAL_MEMORY)
	add("lake.shutdown_timeout", cfg.Lake.ShutdownTimeout.String(), dflt.Lake.ShutdownTimeout.String(), fileCfg.Lake.ShutdownTimeout.String(), LYNXDB_LAKE_SHUTDOWN_TIMEOUT)
	add("lake.indexers", formatLakeIndexersSummary(cfg.Lake.Indexers), formatLakeIndexersSummary(dflt.Lake.Indexers), formatLakeIndexersSummary(fileCfg.Lake.Indexers), "")

	if len(cfg.Lake.Credentials) > 0 {
		names := make([]string, 0, len(cfg.Lake.Credentials))
		for name := range cfg.Lake.Credentials {
			names = append(names, name)
		}
		sort.Strings(names)
		src := "flag"
		if hasFile || configPath != "" {
			src = "config file"
		}
		for _, name := range names {
			cred := cfg.Lake.Credentials[name]
			prefix := "lake.credentials." + name + "."
			if cred.Region != "" {
				entries = append(entries, Entry{Key: prefix + "region", Value: cred.Region, Source: src, Changed: true, Description: "Lake credential profile AWS region"})
			}
			if cred.AccessKeyID != "" {
				entries = append(entries, Entry{Key: prefix + "access_key_id", Value: cred.AccessKeyID, Source: src, Changed: true, Description: "Lake credential profile AWS access key ID"})
			}
			if cred.SecretAccessKey != "" {
				entries = append(entries, Entry{Key: prefix + "secret_access_key", Value: RedactedSecret, Source: src, Changed: true, Secret: true, Description: "Lake credential profile AWS secret access key (redacted)"})
			}
			if cred.SessionToken != "" {
				entries = append(entries, Entry{Key: prefix + "session_token", Value: RedactedSecret, Source: src, Changed: true, Secret: true, Description: "Lake credential profile AWS session token (redacted)"})
			}
			if cred.SASLMechanism != "" {
				entries = append(entries, Entry{Key: prefix + "sasl_mechanism", Value: cred.SASLMechanism, Source: src, Changed: true, Description: "Lake credential profile Kafka SASL mechanism"})
			}
			if cred.SASLUsername != "" {
				entries = append(entries, Entry{Key: prefix + "sasl_username", Value: cred.SASLUsername, Source: src, Changed: true, Description: "Lake credential profile Kafka SASL username"})
			}
			if cred.SASLPassword != "" {
				entries = append(entries, Entry{Key: prefix + "sasl_password", Value: RedactedSecret, Source: src, Changed: true, Secret: true, Description: "Lake credential profile Kafka SASL password (redacted)"})
			}
			if cred.TLSEnabled {
				entries = append(entries, Entry{Key: prefix + "tls_enabled", Value: "true", Source: src, Changed: true, Description: "Lake credential profile TLS enabled"})
			}
			if cred.TLSCAFile != "" {
				entries = append(entries, Entry{Key: prefix + "tls_ca_file", Value: cred.TLSCAFile, Source: src, Changed: true, Description: "Lake credential profile TLS CA certificate file"})
			}
			if cred.TLSKeyPEM != "" {
				entries = append(entries, Entry{Key: prefix + "tls_key_pem", Value: RedactedSecret, Source: src, Changed: true, Secret: true, Description: "Lake credential profile inline TLS private key (redacted)"})
			}
		}
	}

	if len(cfg.SystemTables.Tables) > 0 {
		names := make([]string, 0, len(cfg.SystemTables.Tables))
		for name := range cfg.SystemTables.Tables {
			names = append(names, name)
		}
		sort.Strings(names)
		src := "flag"
		if hasFile || configPath != "" {
			src = "config file"
		}
		for _, name := range names {
			t := cfg.SystemTables.Tables[name]
			prefix := "system_tables.tables." + name + "."
			if t.Mode != "" {
				entries = append(entries, Entry{Key: prefix + "mode", Value: t.Mode, Source: src, Changed: true, Description: "System log table backing mode override"})
			}
			if t.Partition != 0 {
				entries = append(entries, Entry{Key: prefix + "partition", Value: t.Partition.String(), Source: src, Changed: true, Description: "System log table partition duration override"})
			}
			if t.Retention != 0 {
				entries = append(entries, Entry{Key: prefix + "retention", Value: t.Retention.String(), Source: src, Changed: true, Description: "System log table retention duration override"})
			}
			if t.MaxBytes != 0 {
				entries = append(entries, Entry{Key: prefix + "max_bytes", Value: t.MaxBytes.String(), Source: src, Changed: true, Description: "System log table maximum byte budget override"})
			}
			if t.RingCapacity != 0 {
				entries = append(entries, Entry{Key: prefix + "ring_capacity", Value: strconv.Itoa(t.RingCapacity), Source: src, Changed: true, Description: "System log table ring buffer row capacity override"})
			}
			if t.LogQueriesMinMs != 0 {
				entries = append(entries, Entry{Key: prefix + "log_queries_min_ms", Value: strconv.FormatInt(t.LogQueriesMinMs, 10), Source: src, Changed: true, Description: "Minimum query duration in milliseconds required for query_log recording"})
			}
			if t.CollectInterval != 0 {
				entries = append(entries, Entry{Key: prefix + "collect_interval", Value: t.CollectInterval.String(), Source: src, Changed: true, Description: "Sampling interval for metric_log"})
			}
		}
	}

	return entries
}

// IsSecretSettingKey reports whether key holds a credential or secret token
// that must be redacted as config.RedactedSecret in settings views.
func IsSecretSettingKey(key string) bool {
	if key == "storage.object_store.secret_access_key" || key == "auth.root_key" {
		return true
	}
	lower := strings.ToLower(key)
	for _, seg := range strings.Split(lower, ".") {
		if seg == "secret" || seg == "password" || seg == "token" ||
			strings.HasPrefix(seg, "secret_") || strings.HasSuffix(seg, "_secret") ||
			strings.HasSuffix(seg, "_password") || strings.HasSuffix(seg, "_token") ||
			seg == "tls_key_pem" || strings.HasSuffix(seg, "_key_pem") {
			return true
		}
	}

	return false
}

var (
	settingDescOnce sync.Once
	settingDescMap  map[string]string
)

func settingDescriptions() map[string]string {
	settingDescOnce.Do(func() {
		m := map[string]string{
			"listen":             "HTTP server listen address (host:port)",
			"data_dir":           "Root data directory for indexes, WAL, and persisted system tables",
			"retention":          "Default partition retention duration across indexes",
			"log_level":          "Structured server log level (debug, info, warn, error)",
			"tls.enabled":        "Enable TLS/HTTPS on the HTTP listener",
			"tls.cert_file":      "Path to PEM-encoded TLS certificate file",
			"tls.key_file":       "Path to PEM-encoded TLS private key file",
			"auth.enabled":       "Enable API key authentication and RBAC",
			"auth.root_key":      "Initial root API key (redacted)",
			"auth.root_key_file": "Path to file containing the initial root API key",
		}
		var pathStack []struct {
			indent int
			name   string
		}
		for _, rawLine := range strings.Split(string(DefaultsTemplate), "\n") {
			if !strings.HasPrefix(rawLine, "#") {
				continue
			}
			rest := strings.TrimPrefix(rawLine, "#")
			rest = strings.TrimPrefix(rest, " ")
			trimmed := strings.TrimSpace(rest)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			colonIdx := strings.IndexByte(rest, ':')
			if colonIdx <= 0 {
				continue
			}
			indent := len(rest) - len(strings.TrimLeft(rest, " "))
			keySeg := strings.TrimSpace(rest[:colonIdx])
			if keySeg == "" || strings.ContainsAny(keySeg, " \t#") {
				continue
			}
			afterColon := rest[colonIdx+1:]
			comment := ""
			if hashIdx := strings.IndexByte(afterColon, '#'); hashIdx >= 0 {
				comment = strings.TrimSpace(afterColon[hashIdx+1:])
			}
			for len(pathStack) > 0 && pathStack[len(pathStack)-1].indent >= indent {
				pathStack = pathStack[:len(pathStack)-1]
			}
			pathStack = append(pathStack, struct {
				indent int
				name   string
			}{indent: indent, name: keySeg})

			var full strings.Builder
			for i, seg := range pathStack {
				if i > 0 {
					full.WriteByte('.')
				}
				full.WriteString(seg.name)
			}
			if comment != "" {
				m[full.String()] = comment
			}
		}
		settingDescMap = m
	})

	return settingDescMap
}

func formatOTLPRoutingRules(rules []otlpcommon.RoutingRule) string {
	if len(rules) == 0 {
		return ""
	}
	parts := make([]string, len(rules))
	for i, r := range rules {
		if r.Signal != "" {
			parts[i] = fmt.Sprintf("%s:%s=%s->%s", r.Signal, r.AttrKey, r.AttrValue, r.Index)
		} else {
			parts[i] = fmt.Sprintf("%s=%s->%s", r.AttrKey, r.AttrValue, r.Index)
		}
	}
	return strings.Join(parts, ",")
}

func formatLakeIndexersSummary(indexers []LakeIndexerConfig) string {
	if len(indexers) == 0 {
		return ""
	}
	names := make([]string, len(indexers))
	for i := range indexers {
		names[i] = indexers[i].Name
	}

	return strings.Join(names, ",")
}

func redactSecret(s string) string {
	if s == "" {
		return ""
	}

	return RedactedSecret
}
