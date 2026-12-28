package config

import (
	_ "embed"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

//go:embed defaults.yaml
var DefaultsTemplate []byte

// Override describes a single env var or config file override that was applied.
type Override struct {
	Key    string // e.g. "listen", "storage.partition"
	Source string // e.g. "LYNXDB_LISTEN" or "config file"
	Value  string
}

// Load resolves the config path, reads the file, applies env vars, and returns
// the config along with the path that was used (empty if no file found).
// If configPath is non-empty, it is used directly.
func Load(configPath string) (*Config, string, error) {
	cfg, path, _, _, err := LoadWithOverrides(configPath)

	return cfg, path, err
}

// LoadWithOverrides is like Load but also returns the list of overrides applied
// and any warnings (e.g. unknown config keys).
func LoadWithOverrides(configPath string) (*Config, string, []Override, []string, error) {
	cfg := DefaultConfig()
	var overrides []Override
	var warnings []string

	path, explicit := resolveConfigPath(configPath)
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			if explicit {
				return nil, "", nil, nil, fmt.Errorf("read config %s: %w", path, err)
			}
			path = ""
		} else {
			if err := yaml.Unmarshal(data, cfg); err != nil {
				return nil, path, nil, nil, fmt.Errorf("parse config %s: %w", path, err)
			}
			cfg.Lake.ExpandEnvInPlace(os.Getenv)
			warnings = detectUnknownKeys(data, path)
		}
	}

	envOverrides, envWarnings := applyEnvOverrides(cfg)
	overrides = append(overrides, envOverrides...)
	warnings = append(warnings, envWarnings...)

	return cfg, path, overrides, warnings, nil
}

// resolveConfigPath finds the config file using the search hierarchy.
// Returns the path and whether it's an explicit path (flag or env var).
func resolveConfigPath(explicit string) (string, bool) {
	if explicit != "" {
		return explicit, true
	}

	if p := os.Getenv(LYNXDB_CONFIG); p != "" {
		return p, true
	}

	candidates := []string{
		"lynxdb.yaml",
	}

	home, _ := os.UserHomeDir()
	if home != "" {
		if xdg := os.Getenv("XDG_CONFIG_HOME"); xdg != "" {
			candidates = append(candidates, filepath.Join(xdg, "lynxdb", "config.yaml"))
		} else {
			candidates = append(candidates, filepath.Join(home, ".config", "lynxdb", "config.yaml"))
		}
		candidates = append(candidates, filepath.Join(home, ".lynxdb", "config.yaml"))
	}

	candidates = append(candidates, "/etc/lynxdb/config.yaml")

	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c, false
		}
	}

	return "", false
}

// envBinding maps an environment variable to a Config setter.
type envBinding struct {
	envVar   string
	key      string // config key, e.g. "listen", "storage.partition"
	apply    func(c *Config, v string) error
	valueStr func(c *Config) string // extract current value after apply
}

func storageIntBinding(envVar, key string, field func(*StorageConfig) *int) envBinding {
	return envBinding{
		envVar: envVar,
		key:    key,
		apply: func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			*field(&c.Storage) = n
			return nil
		},
		valueStr: func(c *Config) string { return strconv.Itoa(*field(&c.Storage)) },
	}
}

var envBindings = []envBinding{
	{LYNXDB_LISTEN, "listen",
		func(c *Config, v string) error {
			c.Listen = v

			return nil
		},
		func(c *Config) string { return c.Listen }},
	{LYNXDB_DATA_DIR, "data_dir",
		func(c *Config, v string) error {
			c.DataDir = v

			return nil
		},
		func(c *Config) string { return c.DataDir }},
	{LYNXDB_RETENTION, "retention",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Retention = d

			return nil
		},
		func(c *Config) string { return c.Retention.String() }},
	{LYNXDB_LOG_LEVEL, "log_level",
		func(c *Config, v string) error {
			c.LogLevel = v

			return nil
		},
		func(c *Config) string { return c.LogLevel }},

	// Storage
	{LYNXDB_STORAGE_MAX_BYTES, "storage.max_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.MaxBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.MaxBytes.String() }},
	{LYNXDB_STORAGE_MIN_FREE_SPACE, "storage.min_free_space",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.MinFreeSpace = b

			return nil
		},
		func(c *Config) string { return c.Storage.MinFreeSpace.String() }},
	{LYNXDB_STORAGE_MERGE_MEMORY, "storage.merge_memory",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.MergeMemory = b

			return nil
		},
		func(c *Config) string { return c.Storage.MergeMemory.String() }},
	storageIntBinding(LYNXDB_STORAGE_MERGE_WORKERS, "storage.merge_workers", func(s *StorageConfig) *int { return &s.MergeWorkers }),
	storageIntBinding(LYNXDB_STORAGE_MERGE_FAN_IN, "storage.merge_fan_in", func(s *StorageConfig) *int { return &s.MergeFanIn }),
	storageIntBinding(LYNXDB_STORAGE_MERGE_MAX_CONCURRENT, "storage.merge_max_concurrent", func(s *StorageConfig) *int { return &s.MergeMaxConcurrent }),
	storageIntBinding(LYNXDB_STORAGE_MERGE_BACKLOG, "storage.merge_backlog", func(s *StorageConfig) *int { return &s.MergeBacklog }),
	storageIntBinding(LYNXDB_STORAGE_MERGE_BOOST_WORKERS, "storage.merge_boost_workers", func(s *StorageConfig) *int { return &s.MergeBoostWorkers }),
	storageIntBinding(LYNXDB_STORAGE_LONE_REWRITE_WORKERS, "storage.lone_rewrite_workers", func(s *StorageConfig) *int { return &s.LoneRewriteWorkers }),
	storageIntBinding(LYNXDB_STORAGE_MERGE_DEFER_WORD_INDEX_TIER, "storage.merge_defer_word_index_tier", func(s *StorageConfig) *int { return &s.MergeDeferWordIndexTier }),
	storageIntBinding(LYNXDB_STORAGE_MAX_OPEN_FDS, "storage.max_open_fds", func(s *StorageConfig) *int { return &s.MaxOpenFDs }),
	storageIntBinding(LYNXDB_STORAGE_MAX_MAPPED_PARTS, "storage.max_mapped_parts", func(s *StorageConfig) *int { return &s.MaxMappedParts }),
	{LYNXDB_STORAGE_SPILL_DIR, "storage.spill_dir",
		func(c *Config, v string) error {
			c.Storage.SpillDir = v

			return nil
		},
		func(c *Config) string { return c.Storage.SpillDir }},
	{LYNXDB_STORAGE_MAX_SPILL_BYTES, "storage.max_spill_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.MaxSpillBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.MaxSpillBytes.String() }},
	{LYNXDB_STORAGE_COLD_LOCAL_DIR, "storage.cold_local_dir",
		func(c *Config, v string) error {
			c.Storage.ColdLocalDir = v

			return nil
		},
		func(c *Config) string { return c.Storage.ColdLocalDir }},
	{LYNXDB_STORAGE_COLD_LOCAL_AFTER, "storage.cold_local_after",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Storage.ColdLocalAfter = d

			return nil
		},
		func(c *Config) string { return c.Storage.ColdLocalAfter.String() }},
	{LYNXDB_STORAGE_COLD_LOCAL_ON_MISSING, "storage.cold_local_on_missing",
		func(c *Config, v string) error {
			c.Storage.ColdLocalOnMissing = v

			return nil
		},
		func(c *Config) string { return c.Storage.ColdLocalOnMissing }},
	{LYNXDB_STORAGE_HOT_MAX_BYTES, "storage.hot_max_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.HotMaxBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.HotMaxBytes.String() }},
	{LYNXDB_STORAGE_MOVE_FACTOR, "storage.move_factor",
		func(c *Config, v string) error {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return err
			}
			c.Storage.MoveFactor = f

			return nil
		},
		func(c *Config) string { return strconv.FormatFloat(c.Storage.MoveFactor, 'f', -1, 64) }},
	{LYNXDB_STORAGE_TIER_BANDWIDTH_LIMIT, "storage.tier_bandwidth_limit",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.TierBandwidthLimit = b

			return nil
		},
		func(c *Config) string { return c.Storage.TierBandwidthLimit.String() }},
	{LYNXDB_STORAGE_COLD_RECOMPACT_RATIO, "storage.cold_recompact_ratio",
		func(c *Config, v string) error {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return err
			}
			c.Storage.ColdRecompactRatio = f

			return nil
		},
		func(c *Config) string { return strconv.FormatFloat(c.Storage.ColdRecompactRatio, 'f', -1, 64) }},
	{LYNXDB_STORAGE_COLD_RECOMPACT_MAX_DELTAS, "storage.cold_recompact_max_deltas",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Storage.ColdRecompactMaxDeltas = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Storage.ColdRecompactMaxDeltas) }},
	{LYNXDB_STORAGE_COLD_RECOMPACT_AFTER, "storage.cold_recompact_after",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Storage.ColdRecompactAfter = d

			return nil
		},
		func(c *Config) string { return c.Storage.ColdRecompactAfter.String() }},
	{LYNXDB_STORAGE_PARTITION, "storage.partition",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Storage.Partition = d

			return nil
		},
		func(c *Config) string { return c.Storage.Partition.String() }},
	{LYNXDB_STORAGE_FLUSH_INTERVAL, "storage.flush_interval",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Storage.FlushInterval = d

			return nil
		},
		func(c *Config) string { return c.Storage.FlushInterval.String() }},
	{LYNXDB_STORAGE_FLUSH_BYTES, "storage.flush_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.FlushBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.FlushBytes.String() }},
	{LYNXDB_STORAGE_BUFFER_BYTES, "storage.buffer_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.BufferBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.BufferBytes.String() }},
	storageIntBinding(LYNXDB_STORAGE_FLUSH_PART_MIN_ROWS, "storage.flush_part_min_rows", func(s *StorageConfig) *int { return &s.FlushPartMinRows }),
	storageIntBinding(LYNXDB_STORAGE_FLUSH_MAX_PARTS, "storage.flush_max_parts", func(s *StorageConfig) *int { return &s.FlushMaxParts }),
	{LYNXDB_STORAGE_TIME_FIELDS, "storage.time_fields",
		func(c *Config, v string) error {
			fields := strings.Split(v, ",")
			for i := range fields {
				fields[i] = strings.TrimSpace(fields[i])
			}
			c.Storage.TimeFields = fields

			return nil
		},
		func(c *Config) string { return strings.Join(c.Storage.TimeFields, ",") }},
	{LYNXDB_STORAGE_SORT_KEY, "storage.sort_key",
		func(c *Config, v string) error {
			fields := []string{}
			for _, f := range strings.Split(v, ",") {
				if f = strings.TrimSpace(f); f != "" {
					fields = append(fields, f)
				}
			}
			c.Storage.SortKey = fields

			return nil
		},
		func(c *Config) string { return strings.Join(c.Storage.SortKey, ",") }},
	{LYNXDB_STORAGE_PART_DICTIONARY, "storage.part_dictionary",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.PartDictionary = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.PartDictionary) }},
	{LYNXDB_STORAGE_ZSTD_DICT, "storage.zstd_dict",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err == nil {
				c.Storage.ZstdDict = &b
			}
			return err
		}, func(c *Config) string { return strconv.FormatBool(c.Storage.ZstdDictOn()) }},
	{LYNXDB_STORAGE_ZSTD_DICT_SIZE, "storage.zstd_dict_size",
		func(c *Config, v string) error {
			size, err := ParseByteSize(v)
			if err == nil {
				c.Storage.ZstdDictSize = size
			}
			return err
		}, func(c *Config) string { return c.Storage.ZstdDictSize.String() }},
	{LYNXDB_STORAGE_WORD_INDEX, "storage.word_index",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.WordIndex = &b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.WordIndexOn()) }},
	{LYNXDB_STORAGE_NGRAM_FILTER, "storage.ngram_filter",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.NgramFilter = &b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.NgramFilterOn()) }},
	{LYNXDB_STORAGE_MAX_COLUMNS, "storage.max_columns",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Storage.MaxColumns = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Storage.MaxColumns) }},
	{LYNXDB_STORAGE_FOLD_INDEXED_ATTRIBUTES, "storage.fold_indexed_attributes",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.FoldIndexedAttributes = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.FoldIndexedAttributes) }},
	{LYNXDB_STORAGE_MODE, "storage.mode",
		func(c *Config, v string) error {
			c.Storage.Mode = v

			return nil
		},
		func(c *Config) string { return c.Storage.Mode }},
	{LYNXDB_STORAGE_STAGING_MAX_BYTES, "storage.staging_max_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.StagingMaxBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.StagingMaxBytes.String() }},
	{LYNXDB_STORAGE_S3_BUCKET, "storage.s3.bucket",
		func(c *Config, v string) error {
			c.Storage.S3.Bucket = v

			return nil
		},
		func(c *Config) string { return c.Storage.S3.Bucket }},
	{LYNXDB_STORAGE_S3_PREFIX, "storage.s3.prefix",
		func(c *Config, v string) error {
			c.Storage.S3.Prefix = v

			return nil
		},
		func(c *Config) string { return c.Storage.S3.Prefix }},
	{LYNXDB_STORAGE_S3_ENDPOINT, "storage.s3.endpoint",
		func(c *Config, v string) error {
			c.Storage.S3.Endpoint = v

			return nil
		},
		func(c *Config) string { return c.Storage.S3.Endpoint }},
	{LYNXDB_STORAGE_S3_REGION, "storage.s3.region",
		func(c *Config, v string) error {
			c.Storage.S3.Region = v

			return nil
		},
		func(c *Config) string { return c.Storage.S3.Region }},
	{LYNXDB_STORAGE_S3_COLD_AFTER, "storage.s3.cold_after",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Storage.S3.ColdAfter = d

			return nil
		},
		func(c *Config) string { return c.Storage.S3.ColdAfter.String() }},
	{LYNXDB_STORAGE_S3_ON_UNAVAILABLE, "storage.s3.on_unavailable",
		func(c *Config, v string) error {
			c.Storage.S3.OnUnavailable = v

			return nil
		},
		func(c *Config) string { return c.Storage.S3.OnUnavailable }},
	{LYNXDB_STORAGE_S3_UPLOAD_CONCURRENCY, "storage.s3.upload_concurrency",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Storage.S3.UploadConcurrency = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Storage.S3.UploadConcurrency) }},
	{LYNXDB_STORAGE_S3_UPLOAD_PART_BYTES, "storage.s3.upload_part_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.S3.UploadPartBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.S3.UploadPartBytes.String() }},
	{LYNXDB_STORAGE_S3_GC_GRACE_PERIOD, "storage.s3.gc_grace_period",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Storage.S3.GCGracePeriod = d

			return nil
		},
		func(c *Config) string { return c.Storage.S3.GCGracePeriod.String() }},
	{LYNXDB_STORAGE_S3_FORCE_TAKEOVER, "storage.s3.force_takeover",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.S3.ForceTakeover = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.S3.ForceTakeover) }},
	{LYNXDB_STORAGE_OBJECT_STORE_URI, "storage.object_store.uri",
		func(c *Config, v string) error {
			c.Storage.ObjectStore.URI = v

			return nil
		},
		func(c *Config) string { return c.Storage.ObjectStore.URI }},
	{LYNXDB_STORAGE_OBJECT_STORE_ENDPOINT, "storage.object_store.endpoint",
		func(c *Config, v string) error {
			c.Storage.ObjectStore.Endpoint = v

			return nil
		},
		func(c *Config) string { return c.Storage.ObjectStore.Endpoint }},
	{LYNXDB_STORAGE_OBJECT_STORE_REGION, "storage.object_store.region",
		func(c *Config, v string) error {
			c.Storage.ObjectStore.Region = v

			return nil
		},
		func(c *Config) string { return c.Storage.ObjectStore.Region }},
	{LYNXDB_STORAGE_OBJECT_STORE_FORCE_PATH_STYLE, "storage.object_store.force_path_style",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.ForcePathStyle = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.ObjectStore.ForcePathStyle) }},
	{LYNXDB_STORAGE_OBJECT_STORE_ANONYMOUS, "storage.object_store.anonymous",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.Anonymous = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.ObjectStore.Anonymous) }},
	{LYNXDB_STORAGE_OBJECT_STORE_ACCESS_KEY_ID, "storage.object_store.access_key_id",
		func(c *Config, v string) error {
			c.Storage.ObjectStore.AccessKeyID = v

			return nil
		},
		func(c *Config) string { return c.Storage.ObjectStore.AccessKeyID }},
	{LYNXDB_STORAGE_OBJECT_STORE_SECRET_ACCESS_KEY, "storage.object_store.secret_access_key",
		func(c *Config, v string) error {
			c.Storage.ObjectStore.SecretAccessKey = v

			return nil
		},
		func(c *Config) string { return redactSecret(c.Storage.ObjectStore.SecretAccessKey) }},
	{LYNXDB_STORAGE_OBJECT_STORE_MAX_INFLIGHT_GETS, "storage.object_store.max_inflight_gets",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.MaxInflightGets = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Storage.ObjectStore.MaxInflightGets) }},
	{LYNXDB_STORAGE_OBJECT_STORE_PER_QUERY_MAX_INFLIGHT_GETS, "storage.object_store.per_query_max_inflight_gets",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.PerQueryMaxInflightGets = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Storage.ObjectStore.PerQueryMaxInflightGets) }},
	{LYNXDB_STORAGE_OBJECT_STORE_HEDGE_ENABLED, "storage.object_store.hedge_enabled",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.HedgeEnabled = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.ObjectStore.HedgeEnabled) }},
	{LYNXDB_STORAGE_OBJECT_STORE_HEDGE_MIN_DELAY, "storage.object_store.hedge_min_delay",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.HedgeMinDelay = d

			return nil
		},
		func(c *Config) string { return c.Storage.ObjectStore.HedgeMinDelay.String() }},
	{LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_METADATA, "storage.object_store.coalesce_gap_metadata",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.CoalesceGapMetadata = b

			return nil
		},
		func(c *Config) string { return c.Storage.ObjectStore.CoalesceGapMetadata.String() }},
	{LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_DATA, "storage.object_store.coalesce_gap_data",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.CoalesceGapData = b

			return nil
		},
		func(c *Config) string { return c.Storage.ObjectStore.CoalesceGapData.String() }},
	{LYNXDB_STORAGE_OBJECT_STORE_MAX_COALESCED_RANGE, "storage.object_store.max_coalesced_range",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.ObjectStore.MaxCoalescedRange = b

			return nil
		},
		func(c *Config) string { return c.Storage.ObjectStore.MaxCoalescedRange.String() }},
	{LYNXDB_STORAGE_CACHE_RAM_BYTES, "storage.cache.ram_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.Cache.RAMBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.Cache.RAMBytes.String() }},
	{LYNXDB_STORAGE_CACHE_DIR, "storage.cache.dir",
		func(c *Config, v string) error {
			c.Storage.Cache.Dir = v

			return nil
		},
		func(c *Config) string { return c.Storage.Cache.Dir }},
	{LYNXDB_STORAGE_CACHE_DISK_BYTES, "storage.cache.disk_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.Cache.DiskBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.Cache.DiskBytes.String() }},
	{LYNXDB_STORAGE_CACHE_SEGMENT_BYTES, "storage.cache.segment_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Storage.Cache.SegmentBytes = b

			return nil
		},
		func(c *Config) string { return c.Storage.Cache.SegmentBytes.String() }},
	{LYNXDB_STORAGE_CACHE_DIRECT_IO, "storage.cache.direct_io",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.Cache.DirectIO = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.Cache.DirectIO) }},
	{LYNXDB_STORAGE_CACHE_WRITE_THROUGH, "storage.cache.write_through",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Storage.Cache.WriteThrough = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Storage.Cache.WriteThrough) }},

	// Query
	{LYNXDB_QUERY_TIMEOUT, "query.timeout",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Query.Timeout = d
			return nil
		},
		func(c *Config) string { return c.Query.Timeout.String() }},
	{LYNXDB_QUERY_MAX_TIME_RANGE, "query.max_time_range",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Query.MaxTimeRange = d
			return nil
		},
		func(c *Config) string { return c.Query.MaxTimeRange.String() }},
	{LYNXDB_QUERY_SYNC_TIMEOUT, "query.sync_timeout",
		func(c *Config, v string) error {
			d, err := time.ParseDuration(v)
			if err != nil {
				return err
			}
			c.Query.SyncTimeout = d

			return nil
		},
		func(c *Config) string { return c.Query.SyncTimeout.String() }},
	{LYNXDB_QUERY_JOB_TTL, "query.job_ttl",
		func(c *Config, v string) error {
			d, err := time.ParseDuration(v)
			if err != nil {
				return err
			}
			c.Query.JobTTL = d

			return nil
		},
		func(c *Config) string { return c.Query.JobTTL.String() }},
	{LYNXDB_QUERY_MAX_CONCURRENT, "query.max_concurrent",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Query.MaxConcurrent = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Query.MaxConcurrent) }},
	{LYNXDB_QUERY_MAX_CONCURRENT_PER_KEY, "query.max_concurrent_per_key",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Query.MaxConcurrentPerKey = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Query.MaxConcurrentPerKey) }},
	{LYNXDB_QUERY_MAX_QUEUED, "query.max_queued",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Query.MaxQueued = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Query.MaxQueued) }},
	{LYNXDB_QUERY_QUEUE_TIMEOUT, "query.queue_timeout",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Query.QueueTimeout = d

			return nil
		},
		func(c *Config) string { return c.Query.QueueTimeout.String() }},
	{LYNXDB_QUERY_DEFAULT_RESULT_LIMIT, "query.default_result_limit",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Query.DefaultResultLimit = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Query.DefaultResultLimit) }},
	{LYNXDB_QUERY_MAX_RESULT_LIMIT, "query.max_result_limit",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Query.MaxResultLimit = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Query.MaxResultLimit) }},
	{LYNXDB_QUERY_MAX_MEMORY, "query.max_memory",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Query.MaxMemory = b

			return nil
		},
		func(c *Config) string { return c.Query.MaxMemory.String() }},
	{LYNXDB_QUERY_MAX_TOTAL_MEMORY, "query.max_total_memory",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Query.MaxTotalMemory = b

			return nil
		},
		func(c *Config) string { return c.Query.MaxTotalMemory.String() }},
	{LYNXDB_QUERY_MAX_WORKERS, "query.max_workers",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Query.MaxWorkers = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Query.MaxWorkers) }},
	{LYNXDB_QUERY_RESULT_CACHE_BYTES, "query.result_cache_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Query.ResultCacheBytes = b

			return nil
		},
		func(c *Config) string { return c.Query.ResultCacheBytes.String() }},

	// Ingest
	{LYNXDB_INGEST_MAX_BODY_SIZE, "ingest.max_body_size",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.MaxBodySize = b

			return nil
		},
		func(c *Config) string { return c.Ingest.MaxBodySize.String() }},
	{LYNXDB_INGEST_MAX_BATCH_SIZE, "ingest.max_batch_size",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Ingest.MaxBatchSize = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.MaxBatchSize) }},
	{LYNXDB_INGEST_MAX_LINE_BYTES, "ingest.max_line_bytes",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Ingest.MaxLineBytes = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.MaxLineBytes) }},
	{LYNXDB_INGEST_MAX_BUFFER_BYTES, "ingest.max_buffer_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.MaxBufferBytes = b

			return nil
		},
		func(c *Config) string { return c.Ingest.MaxBufferBytes.String() }},
	{LYNXDB_INGEST_BUFFER_WAIT_TIMEOUT, "ingest.buffer_wait_timeout",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Ingest.BufferWaitTimeout = d

			return nil
		},
		func(c *Config) string { return c.Ingest.BufferWaitTimeout.String() }},
	{LYNXDB_INGEST_THROTTLE_RUNS_TO_MERGE, "ingest.throttle_runs_to_merge",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Ingest.ThrottleRunsToMerge = n
			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.ThrottleRunsToMerge) }},
	{LYNXDB_INGEST_MAX_RUNS_TO_MERGE, "ingest.max_runs_to_merge",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Ingest.MaxRunsToMerge = n
			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.MaxRunsToMerge) }},
	{LYNXDB_INGEST_THROTTLE_PARTS, "ingest.throttle_parts",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Ingest.ThrottleParts = n
			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.ThrottleParts) }},
	{LYNXDB_INGEST_MAX_PARTS, "ingest.max_parts",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Ingest.MaxParts = n
			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.MaxParts) }},
	{LYNXDB_INGEST_BACKPRESSURE_WAIT_TIMEOUT, "ingest.backpressure_wait_timeout",
		func(c *Config, v string) error {
			n, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Ingest.BackpressureWaitTimeout = n
			return nil
		},
		func(c *Config) string { return c.Ingest.BackpressureWaitTimeout.String() }},
	{LYNXDB_INGEST_MAX_INDEXES, "ingest.max_indexes",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Ingest.MaxIndexes = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.MaxIndexes) }},
	{LYNXDB_INGEST_DURABILITY, "ingest.durability",
		func(c *Config, v string) error {
			c.Ingest.Durability = v
			return nil
		},
		func(c *Config) string { return c.Ingest.Durability }},
	{LYNXDB_INGEST_WAL_BATCH_BYTES, "ingest.wal.batch_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.WAL.BatchBytes = b
			return nil
		},
		func(c *Config) string { return c.Ingest.WAL.BatchBytes.String() }},
	{LYNXDB_INGEST_WAL_COMMIT_INTERVAL, "ingest.wal.commit_interval",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Ingest.WAL.CommitInterval = d
			return nil
		},
		func(c *Config) string { return c.Ingest.WAL.CommitInterval.String() }},
	{LYNXDB_INGEST_WAL_SEGMENT_BYTES, "ingest.wal.segment_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.WAL.SegmentBytes = b
			return nil
		},
		func(c *Config) string { return c.Ingest.WAL.SegmentBytes.String() }},
	{LYNXDB_INGEST_WAL_S3_BUCKET, "ingest.wal.s3_bucket",
		func(c *Config, v string) error {
			c.Ingest.WAL.S3Bucket = v
			return nil
		},
		func(c *Config) string { return c.Ingest.WAL.S3Bucket }},
	{LYNXDB_INGEST_WAL_S3_ENDPOINT, "ingest.wal.s3_endpoint",
		func(c *Config, v string) error {
			c.Ingest.WAL.S3Endpoint = v
			return nil
		},
		func(c *Config) string { return c.Ingest.WAL.S3Endpoint }},
	{LYNXDB_INGEST_WAL_S3_REGION, "ingest.wal.s3_region",
		func(c *Config, v string) error {
			c.Ingest.WAL.S3Region = v
			return nil
		},
		func(c *Config) string { return c.Ingest.WAL.S3Region }},
	{LYNXDB_INGEST_WAL_S3_PREFIX, "ingest.wal.s3_prefix",
		func(c *Config, v string) error {
			c.Ingest.WAL.S3Prefix = v
			return nil
		},
		func(c *Config) string { return c.Ingest.WAL.S3Prefix }},
	{LYNXDB_INGEST_LOAD_ALLOWED_S3_BUCKETS, "ingest.load.allowed_s3_buckets",
		func(c *Config, v string) error {
			c.Ingest.Load.AllowedS3Buckets = splitNonEmptyCSV(v)
			return nil
		},
		func(c *Config) string { return strings.Join(c.Ingest.Load.AllowedS3Buckets, ",") }},
	{LYNXDB_INGEST_LOAD_ALLOWED_LOCAL_PATHS, "ingest.load.allowed_local_paths",
		func(c *Config, v string) error {
			c.Ingest.Load.AllowedLocalPaths = splitNonEmptyCSV(v)
			return nil
		},
		func(c *Config) string { return strings.Join(c.Ingest.Load.AllowedLocalPaths, ",") }},
	{LYNXDB_INGEST_LOAD_ALLOWED_HTTP_PREFIXES, "ingest.load.allowed_http_prefixes",
		func(c *Config, v string) error {
			c.Ingest.Load.AllowedHTTPPrefixes = splitNonEmptyCSV(v)
			return nil
		},
		func(c *Config) string { return strings.Join(c.Ingest.Load.AllowedHTTPPrefixes, ",") }},
	{LYNXDB_INGEST_LOAD_MAX_PREFETCH_BYTES, "ingest.load.max_prefetch_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.Load.MaxPrefetchBytes = b
			return nil
		},
		func(c *Config) string { return c.Ingest.Load.MaxPrefetchBytes.String() }},
	{LYNXDB_INGEST_LOAD_CHECKPOINT_ROW_GROUPS, "ingest.load.checkpoint_row_groups",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil {
				return err
			}
			c.Ingest.Load.CheckpointRowGroups = n
			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.Load.CheckpointRowGroups) }},
	{LYNXDB_INGEST_LOAD_LEDGER_RETENTION, "ingest.load.ledger_retention",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Ingest.Load.LedgerRetention = d
			return nil
		},
		func(c *Config) string { return c.Ingest.Load.LedgerRetention.String() }},
	{LYNXDB_INGEST_LOAD_MAX_CONCURRENT_JOBS, "ingest.load.max_concurrent_jobs",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil {
				return err
			}
			c.Ingest.Load.MaxConcurrentJobs = n
			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Ingest.Load.MaxConcurrentJobs) }},
	{LYNXDB_INGEST_LOAD_JOB_TTL, "ingest.load.job_ttl",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Ingest.Load.JobTTL = d
			return nil
		},
		func(c *Config) string { return c.Ingest.Load.JobTTL.String() }},
	{LYNXDB_EXPORT_ALLOWED_S3_BUCKETS, "export.allowed_s3_buckets",
		func(c *Config, v string) error {
			c.Export.AllowedS3Buckets = splitNonEmptyCSV(v)
			return nil
		},
		func(c *Config) string { return strings.Join(c.Export.AllowedS3Buckets, ",") }},
	{LYNXDB_EXPORT_ALLOWED_LOCAL_PATHS, "export.allowed_local_paths",
		func(c *Config, v string) error {
			c.Export.AllowedLocalPaths = splitNonEmptyCSV(v)
			return nil
		},
		func(c *Config) string { return strings.Join(c.Export.AllowedLocalPaths, ",") }},
	{LYNXDB_EXPORT_MAX_CONCURRENT_JOBS, "export.max_concurrent_jobs",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil {
				return err
			}
			c.Export.MaxConcurrentJobs = n
			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Export.MaxConcurrentJobs) }},
	{LYNXDB_EXPORT_JOB_TTL, "export.job_ttl",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Export.JobTTL = d
			return nil
		},
		func(c *Config) string { return c.Export.JobTTL.String() }},
	{LYNXDB_EXPORT_MAX_MEMORY_BYTES, "export.max_memory_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Export.MaxMemoryBytes = b
			return nil
		},
		func(c *Config) string { return c.Export.MaxMemoryBytes.String() }},
	{LYNXDB_INGEST_ES_COMPAT_ENABLED, "ingest.es_compat.enabled",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Ingest.ESCompat.Enabled = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Ingest.ESCompat.Enabled) }},
	{LYNXDB_INGEST_ES_COMPAT_ADVERTISED_VERSION, "ingest.es_compat.advertised_version",
		func(c *Config, v string) error {
			c.Ingest.ESCompat.AdvertisedVersion = v

			return nil
		},
		func(c *Config) string { return c.Ingest.ESCompat.AdvertisedVersion }},
	{LYNXDB_INGEST_ES_COMPAT_CLUSTER_NAME, "ingest.es_compat.cluster_name",
		func(c *Config, v string) error {
			c.Ingest.ESCompat.ClusterName = v

			return nil
		},
		func(c *Config) string { return c.Ingest.ESCompat.ClusterName }},
	{LYNXDB_INGEST_OTLP_HTTP_LISTEN, "ingest.otlp.http_listen",
		func(c *Config, v string) error {
			c.Ingest.OTLP.HTTPListen = v

			return nil
		},
		func(c *Config) string { return c.Ingest.OTLP.HTTPListen }},
	{LYNXDB_INGEST_OTLP_GRPC_LISTEN, "ingest.otlp.grpc_listen",
		func(c *Config, v string) error {
			c.Ingest.OTLP.GRPCListen = v

			return nil
		},
		func(c *Config) string { return c.Ingest.OTLP.GRPCListen }},
	{LYNXDB_INGEST_OTLP_GRPC_MAX_RECV_BYTES, "ingest.otlp.grpc_max_recv_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.OTLP.GRPCMaxRecvBytes = b

			return nil
		},
		func(c *Config) string { return c.Ingest.OTLP.GRPCMaxRecvBytes.String() }},
	{LYNXDB_INGEST_OTLP_MAX_SPAN_BYTES, "ingest.otlp.max_span_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.OTLP.MaxSpanBytes = b

			return nil
		},
		func(c *Config) string { return c.Ingest.OTLP.MaxSpanBytes.String() }},
	{LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_LOGS_INDEX, "ingest.otlp.routing.default_logs_index",
		func(c *Config, v string) error {
			c.Ingest.OTLP.Routing.DefaultLogsIndex = v

			return nil
		},
		func(c *Config) string { return c.Ingest.OTLP.Routing.DefaultLogsIndex }},
	{LYNXDB_INGEST_OTLP_ROUTING_DEFAULT_TRACES_INDEX, "ingest.otlp.routing.default_traces_index",
		func(c *Config, v string) error {
			c.Ingest.OTLP.Routing.DefaultTracesIndex = v

			return nil
		},
		func(c *Config) string { return c.Ingest.OTLP.Routing.DefaultTracesIndex }},
	{LYNXDB_INGEST_OTLP_ROUTING_HEADER_NAME, "ingest.otlp.routing.header_name",
		func(c *Config, v string) error {
			c.Ingest.OTLP.Routing.HeaderName = v

			return nil
		},
		func(c *Config) string { return c.Ingest.OTLP.Routing.HeaderName }},
	{LYNXDB_INGEST_OTLP_ROUTING_ALLOW_ATTRIBUTE_ROUTING, "ingest.otlp.routing.allow_attribute_routing",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Ingest.OTLP.Routing.AllowAttributeRouting = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Ingest.OTLP.Routing.AllowAttributeRouting) }},
	{LYNXDB_INGEST_OTLP_ROUTING_RESOURCE_ATTR_KEY, "ingest.otlp.routing.resource_attr_key",
		func(c *Config, v string) error {
			c.Ingest.OTLP.Routing.ResourceAttrKey = v

			return nil
		},
		func(c *Config) string { return c.Ingest.OTLP.Routing.ResourceAttrKey }},
	{LYNXDB_INGEST_SPLUNK_HEC_ENABLED, "ingest.splunk_hec.enabled",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Ingest.SplunkHEC.Enabled = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Ingest.SplunkHEC.Enabled) }},
	{LYNXDB_INGEST_LIMITS_MAX_COMPRESSED_BODY_BYTES, "ingest.limits.max_compressed_body_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.Limits.MaxCompressedBodyBytes = b

			return nil
		},
		func(c *Config) string { return c.Ingest.Limits.MaxCompressedBodyBytes.String() }},
	{LYNXDB_INGEST_LIMITS_MAX_DECOMPRESSED_BODY_BYTES, "ingest.limits.max_decompressed_body_bytes",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Ingest.Limits.MaxDecompressedBodyBytes = b

			return nil
		},
		func(c *Config) string { return c.Ingest.Limits.MaxDecompressedBodyBytes.String() }},
	{LYNXDB_INGEST_MODE, "ingest.mode",
		func(c *Config, v string) error {
			c.Ingest.Mode = v

			return nil
		},
		func(c *Config) string { return c.Ingest.Mode }},

	// HTTP
	{LYNXDB_HTTP_IDLE_TIMEOUT, "http.idle_timeout",
		func(c *Config, v string) error {
			d, err := time.ParseDuration(v)
			if err != nil {
				return err
			}
			c.HTTP.IdleTimeout = d

			return nil
		},
		func(c *Config) string { return c.HTTP.IdleTimeout.String() }},
	{LYNXDB_HTTP_SHUTDOWN_TIMEOUT, "http.shutdown_timeout",
		func(c *Config, v string) error {
			d, err := time.ParseDuration(v)
			if err != nil {
				return err
			}
			c.HTTP.ShutdownTimeout = d

			return nil
		},
		func(c *Config) string { return c.HTTP.ShutdownTimeout.String() }},
	{LYNXDB_HTTP_RATE_LIMIT, "http.rate_limit",
		func(c *Config, v string) error {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return err
			}
			c.HTTP.RateLimit = f

			return nil
		},
		func(c *Config) string { return fmt.Sprintf("%.2f", c.HTTP.RateLimit) }},
	{LYNXDB_HTTP_CH_LISTEN, "http.ch_listen",
		func(c *Config, v string) error {
			c.HTTP.CHListen = v

			return nil
		},
		func(c *Config) string { return c.HTTP.CHListen }},

	// Syslog
	{LYNXDB_SYSLOG_UDP, "syslog.udp",
		func(c *Config, v string) error {
			c.Syslog.UDP = v

			return nil
		},
		func(c *Config) string { return c.Syslog.UDP }},
	{LYNXDB_SYSLOG_TCP, "syslog.tcp",
		func(c *Config, v string) error {
			c.Syslog.TCP = v

			return nil
		},
		func(c *Config) string { return c.Syslog.TCP }},
	{LYNXDB_SYSLOG_TLS, "syslog.tls",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Syslog.TLS = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Syslog.TLS) }},
	{LYNXDB_SYSLOG_PARSER, "syslog.parser",
		func(c *Config, v string) error {
			c.Syslog.Parser = v

			return nil
		},
		func(c *Config) string { return c.Syslog.Parser }},
	{LYNXDB_SYSLOG_FRAMING, "syslog.framing",
		func(c *Config, v string) error {
			c.Syslog.Framing = v

			return nil
		},
		func(c *Config) string { return c.Syslog.Framing }},
	{LYNXDB_SYSLOG_TRAILER, "syslog.trailer",
		func(c *Config, v string) error {
			c.Syslog.Trailer = v

			return nil
		},
		func(c *Config) string { return c.Syslog.Trailer }},
	{LYNXDB_SYSLOG_DEFAULT_TIMEZONE, "syslog.default_timezone",
		func(c *Config, v string) error {
			c.Syslog.DefaultTimezone = v

			return nil
		},
		func(c *Config) string { return c.Syslog.DefaultTimezone }},
	{LYNXDB_SYSLOG_DEFAULT_HOSTNAME, "syslog.default_hostname",
		func(c *Config, v string) error {
			c.Syslog.DefaultHostname = v

			return nil
		},
		func(c *Config) string { return c.Syslog.DefaultHostname }},
	{LYNXDB_SYSLOG_INDEX, "syslog.index",
		func(c *Config, v string) error {
			c.Syslog.Index = v

			return nil
		},
		func(c *Config) string { return c.Syslog.Index }},
	{LYNXDB_SYSLOG_SOURCETYPE, "syslog.sourcetype",
		func(c *Config, v string) error {
			c.Syslog.SourceType = v

			return nil
		},
		func(c *Config) string { return c.Syslog.SourceType }},
	{LYNXDB_SYSLOG_USE_PEER_AS_SOURCE, "syslog.use_peer_as_source",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Syslog.UsePeerAsSource = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Syslog.UsePeerAsSource) }},
	{LYNXDB_SYSLOG_MAX_MESSAGE_BYTES, "syslog.max_message_bytes",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Syslog.MaxMessageBytes = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Syslog.MaxMessageBytes) }},
	{LYNXDB_SYSLOG_UDP_READ_BUFFER, "syslog.udp_read_buffer",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Syslog.UDPReadBuffer = b

			return nil
		},
		func(c *Config) string { return c.Syslog.UDPReadBuffer.String() }},
	{LYNXDB_SYSLOG_TCP_IDLE_TIMEOUT, "syslog.tcp_idle_timeout",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Syslog.TCPIdleTimeout = d

			return nil
		},
		func(c *Config) string { return c.Syslog.TCPIdleTimeout.String() }},
	{LYNXDB_SYSLOG_TCP_MAX_CONNECTIONS, "syslog.tcp_max_connections",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Syslog.TCPMaxConns = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Syslog.TCPMaxConns) }},
	{LYNXDB_SYSLOG_BATCH_SIZE, "syslog.batch_size",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.Syslog.BatchSize = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.Syslog.BatchSize) }},
	{LYNXDB_SYSLOG_BATCH_TIMEOUT, "syslog.batch_timeout",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Syslog.BatchTimeout = d

			return nil
		},
		func(c *Config) string { return c.Syslog.BatchTimeout.String() }},

	// TLS
	{LYNXDB_TLS_ENABLED, "tls.enabled",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.TLS.Enabled = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.TLS.Enabled) }},
	{LYNXDB_TLS_CERT_FILE, "tls.cert_file",
		func(c *Config, v string) error {
			c.TLS.CertFile = v

			return nil
		},
		func(c *Config) string { return c.TLS.CertFile }},
	{LYNXDB_TLS_KEY_FILE, "tls.key_file",
		func(c *Config, v string) error {
			c.TLS.KeyFile = v

			return nil
		},
		func(c *Config) string { return c.TLS.KeyFile }},

	// Auth
	{LYNXDB_AUTH_ENABLED, "auth.enabled",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.Auth.Enabled = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.Auth.Enabled) }},
	{LYNXDB_ROOT_KEY, "auth.root_key",
		func(c *Config, v string) error {
			c.Auth.RootKey = v

			return nil
		},
		func(c *Config) string { return redactSecret(c.Auth.RootKey) }},
	{LYNXDB_AUTH_ROOT_KEY, "auth.root_key",
		func(c *Config, v string) error {
			c.Auth.RootKey = v

			return nil
		},
		func(c *Config) string { return redactSecret(c.Auth.RootKey) }},
	{LYNXDB_ROOT_KEY_FILE, "auth.root_key_file",
		func(c *Config, v string) error {
			c.Auth.RootKeyFile = v

			return nil
		},
		func(c *Config) string { return c.Auth.RootKeyFile }},
	{LYNXDB_AUTH_ROOT_KEY_FILE, "auth.root_key_file",
		func(c *Config, v string) error {
			c.Auth.RootKeyFile = v

			return nil
		},
		func(c *Config) string { return c.Auth.RootKeyFile }},
	{LYNXDB_SYSTEM_TABLES_ENABLED, "system_tables.enabled",
		func(c *Config, v string) error {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			c.SystemTables.Enabled = b

			return nil
		},
		func(c *Config) string { return strconv.FormatBool(c.SystemTables.Enabled) }},
	{LYNXDB_SYSTEM_TABLES_DEFAULT_LOG_MODE, "system_tables.default_log_mode",
		func(c *Config, v string) error {
			c.SystemTables.DefaultLogMode = strings.ToLower(strings.TrimSpace(v))

			return nil
		},
		func(c *Config) string { return c.SystemTables.DefaultLogMode }},
	{LYNXDB_SYSTEM_TABLES_FLUSH_INTERVAL, "system_tables.flush_interval",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.SystemTables.FlushInterval = d

			return nil
		},
		func(c *Config) string { return c.SystemTables.FlushInterval.String() }},
	{LYNXDB_SYSTEM_TABLES_FLUSH_BATCH_ROWS, "system_tables.flush_batch_rows",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.SystemTables.FlushBatchRows = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.SystemTables.FlushBatchRows) }},
	{LYNXDB_SYSTEM_TABLES_MAX_BUFFER_ROWS, "system_tables.max_buffer_rows",
		func(c *Config, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			c.SystemTables.MaxBufferRows = n

			return nil
		},
		func(c *Config) string { return strconv.Itoa(c.SystemTables.MaxBufferRows) }},

	// Lake
	{LYNXDB_LAKE_MAX_TOTAL_MEMORY, "lake.max_total_memory",
		func(c *Config, v string) error {
			b, err := ParseByteSize(v)
			if err != nil {
				return err
			}
			c.Lake.MaxTotalMemory = b

			return nil
		},
		func(c *Config) string { return c.Lake.MaxTotalMemory.String() }},
	{LYNXDB_LAKE_SHUTDOWN_TIMEOUT, "lake.shutdown_timeout",
		func(c *Config, v string) error {
			d, err := ParseDuration(v)
			if err != nil {
				return err
			}
			c.Lake.ShutdownTimeout = d

			return nil
		},
		func(c *Config) string { return c.Lake.ShutdownTimeout.String() }},
}

func applyEnvOverrides(cfg *Config) ([]Override, []string) {
	var overrides []Override
	var warnings []string
	for _, b := range envBindings {
		if v := os.Getenv(b.envVar); v != "" {
			if err := b.apply(cfg, v); err != nil {
				warnings = append(warnings, fmt.Sprintf("env var %s=%q: %v (using default)", b.envVar, v, err))
			} else {
				overrides = append(overrides, Override{
					Key:    b.key,
					Source: b.envVar,
					Value:  b.valueStr(cfg),
				})
			}
		}
	}

	return overrides, warnings
}

var (
	knownKeysOnce sync.Once
	knownKeysMap  map[string]bool
)

// knownKeys returns the set of valid YAML keys (dotted paths) derived from struct tags.
func knownKeys() map[string]bool {
	knownKeysOnce.Do(func() {
		knownKeysMap = make(map[string]bool)
		collectYAMLKeys(reflect.TypeOf(Config{}), "", knownKeysMap)
	})

	return knownKeysMap
}

// mapPrefixes tracks YAML keys backed by map[string]T fields.
// Sub-keys under these prefixes are dynamic and should not trigger unknown-key warnings.
var mapPrefixes []string

func collectYAMLKeys(t reflect.Type, prefix string, keys map[string]bool) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("yaml")
		if tag == "" || tag == "-" {
			continue
		}
		// Strip options after comma.
		if idx := strings.IndexByte(tag, ','); idx >= 0 {
			tag = tag[:idx]
		}
		key := tag
		if prefix != "" {
			key = prefix + "." + tag
		}
		if f.Type.Kind() == reflect.Map {
			// Register the key but mark it as a dynamic-children prefix.
			keys[key] = true
			mapPrefixes = append(mapPrefixes, key+".")
		} else if f.Type.Kind() == reflect.Struct && f.Type != reflect.TypeOf(Duration(0)) && f.Type != reflect.TypeOf(ByteSize(0)) {
			// Recurse into nested struct, but also register the section key.
			keys[key] = true
			collectYAMLKeys(f.Type, key, keys)
		} else {
			keys[key] = true
		}
	}
}

// detectUnknownKeys decodes YAML into a raw map and reports keys not present in Config struct tags.
func detectUnknownKeys(data []byte, path string) []string {
	var raw map[string]interface{}
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil
	}

	known := knownKeys()
	var warnings []string

	flatKeys := flattenMap(raw, "")
	for _, key := range flatKeys {
		if known[key] {
			continue
		}
		// Skip keys under map-typed parents (e.g. profiles.staging.url).
		underMap := false
		for _, mp := range mapPrefixes {
			if strings.HasPrefix(key, mp) {
				underMap = true

				break
			}
		}
		if underMap {
			continue
		}
		w := fmt.Sprintf("unknown config key %q in %s", key, path)
		if suggestion := closestKey(key, known); suggestion != "" {
			w += fmt.Sprintf("\n  Did you mean %q?", suggestion)
		}
		warnings = append(warnings, w)
	}

	return warnings
}

// flattenMap returns all leaf-level dotted keys from a nested map.
func flattenMap(m map[string]interface{}, prefix string) []string {
	var keys []string
	for k, v := range m {
		full := k
		if prefix != "" {
			full = prefix + "." + k
		}
		if sub, ok := v.(map[string]interface{}); ok {
			keys = append(keys, flattenMap(sub, full)...)
		} else {
			keys = append(keys, full)
		}
	}
	sort.Strings(keys)

	return keys
}

// closestKey finds the closest known key by edit distance (Levenshtein).
// Returns empty string if no key is close enough (distance > 3).
func closestKey(input string, known map[string]bool) string {
	best := ""
	bestDist := 4 // threshold
	for k := range known {
		d := levenshtein(input, k)
		if d < bestDist {
			bestDist = d
			best = k
		}
	}

	return best
}

func levenshtein(a, b string) int {
	la, lb := len(a), len(b)
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}

	prev := make([]int, lb+1)
	curr := make([]int, lb+1)
	for j := range prev {
		prev[j] = j
	}

	for i := 1; i <= la; i++ {
		curr[0] = i
		for j := 1; j <= lb; j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			curr[j] = min(curr[j-1]+1, min(prev[j]+1, prev[j-1]+cost))
		}
		prev, curr = curr, prev
	}

	return prev[lb]
}

// Save writes the config to the given path (or the default config path).
func Save(cfg *Config, path string) error {
	if path == "" {
		path = DefaultConfigFilePath()
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}

	return os.WriteFile(path, data, 0o600)
}

// GetValue looks up a config key (dotted path like "storage.partition")
// and returns the effective value and its source.
// The configPath is the explicit --config flag value (empty = auto-discover).
func GetValue(configPath, key string) (value, source string, err error) {
	if !knownKeys()[key] {
		suggestion := closestKey(key, knownKeys())
		if suggestion != "" {
			return "", "", fmt.Errorf("unknown config key %q (did you mean %q?)", key, suggestion)
		}

		return "", "", fmt.Errorf("unknown config key %q", key)
	}

	entries := Entries(configPath)
	for _, e := range entries {
		if e.Key == key {
			return e.Value, e.Source, nil
		}
	}

	return "", "", fmt.Errorf("config key %q not found", key)
}

// SetValueInFile reads a YAML config file, sets one key, and writes it back.
// Uses yaml.Node to preserve existing comments and formatting.
// If the file doesn't exist, a new file is created with the single key.
func SetValueInFile(path, key, value string) error {
	if !knownKeys()[key] {
		suggestion := closestKey(key, knownKeys())
		if suggestion != "" {
			return fmt.Errorf("unknown config key %q (did you mean %q?)", key, suggestion)
		}

		return fmt.Errorf("unknown config key %q", key)
	}

	parts := strings.Split(key, ".")
	field := parts[len(parts)-1]

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}

	// Load existing YAML as a document node tree (preserves comments).
	var doc yaml.Node
	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("read config: %w", err)
		}
		// File doesn't exist — start with empty document.
		doc = yaml.Node{
			Kind: yaml.DocumentNode,
			Content: []*yaml.Node{
				{Kind: yaml.MappingNode},
			},
		}
	} else {
		if err := yaml.Unmarshal(data, &doc); err != nil {
			return fmt.Errorf("parse config: %w", err)
		}
	}

	targetNode := doc.Content[0] // root mapping node
	for _, section := range parts[:len(parts)-1] {
		targetNode = findOrCreateMapping(targetNode, section)
	}
	setYAMLKey(targetNode, field, value)

	// Marshal back and write.
	out, err := yaml.Marshal(&doc)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}

	return os.WriteFile(path, out, 0o600)
}

// KnownKeyNames returns all valid config key names (dotted paths).
func KnownKeyNames() []string {
	known := knownKeys()
	keys := make([]string, 0, len(known))
	for k := range known {
		// Skip section-only keys (e.g. "storage", "query") — only leaf keys.
		if isLeafKey(k, known) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	return keys
}

// isLeafKey returns true if no other key starts with key+".".
func isLeafKey(key string, known map[string]bool) bool {
	prefix := key + "."
	for k := range known {
		if strings.HasPrefix(k, prefix) {
			return false
		}
	}

	return true
}

// setYAMLKey sets a scalar value on a YAML mapping node, adding the key if absent.
func setYAMLKey(mapping *yaml.Node, key, value string) {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			mapping.Content[i+1].Value = value
			mapping.Content[i+1].Tag = "" // clear explicit tag so yaml.v3 infers type
			mapping.Content[i+1].Style = 0

			return
		}
	}

	// Key not found — append new key-value pair.
	mapping.Content = append(mapping.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Value: key},
		&yaml.Node{Kind: yaml.ScalarNode, Value: value},
	)
}

// findOrCreateMapping finds a sub-mapping under the given key, creating it if absent.
func findOrCreateMapping(parent *yaml.Node, key string) *yaml.Node {
	for i := 0; i+1 < len(parent.Content); i += 2 {
		if parent.Content[i].Value == key {
			return parent.Content[i+1]
		}
	}

	// Not found — create.
	child := &yaml.Node{Kind: yaml.MappingNode}
	parent.Content = append(parent.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Value: key},
		child,
	)

	return child
}

// AddProfile adds or updates a connection profile in the config file.
func AddProfile(configPath, name, profileURL, token string) error {
	path := configPath
	if path == "" {
		path = DefaultConfigFilePath()
	}

	cfg, _, err := Load(configPath)
	if err != nil {
		// If config doesn't exist yet, start fresh.
		cfg = DefaultConfig()
	}

	if cfg.Profiles == nil {
		cfg.Profiles = make(map[string]Profile)
	}

	cfg.Profiles[name] = Profile{URL: profileURL, Token: token}

	return Save(cfg, path)
}

// RemoveProfile removes a connection profile from the config file.
func RemoveProfile(configPath, name string) error {
	path := configPath
	if path == "" {
		path = DefaultConfigFilePath()
	}

	cfg, _, err := Load(configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	if _, ok := cfg.Profiles[name]; !ok {
		return fmt.Errorf("profile %q not found", name)
	}

	delete(cfg.Profiles, name)

	return Save(cfg, path)
}

// GetProfile returns the profile with the given name, or an error if not found.
func GetProfile(configPath, name string) (*Profile, error) {
	cfg, _, err := Load(configPath)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}

	p, ok := cfg.Profiles[name]
	if !ok {
		var names []string
		for k := range cfg.Profiles {
			names = append(names, k)
		}
		if len(names) > 0 {
			sort.Strings(names)

			return nil, fmt.Errorf("profile %q not found. Available: %s", name, strings.Join(names, ", "))
		}

		return nil, fmt.Errorf("profile %q not found. Add one with: lynxdb config add-profile %s --url <url>", name, name)
	}

	return &p, nil
}

// ListProfiles returns all configured profiles.
func ListProfiles(configPath string) (map[string]Profile, error) {
	cfg, _, err := Load(configPath)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}

	if cfg.Profiles == nil {
		return map[string]Profile{}, nil
	}

	return cfg.Profiles, nil
}

// DefaultConfigFilePath returns the default config file path using XDG conventions.
func DefaultConfigFilePath() string {
	home, _ := os.UserHomeDir()
	if xdg := os.Getenv("XDG_CONFIG_HOME"); xdg != "" {
		return filepath.Join(xdg, "lynxdb", "config.yaml")
	}
	if home != "" {
		return filepath.Join(home, ".config", "lynxdb", "config.yaml")
	}

	return "lynxdb.yaml"
}

// PIDFilePath returns the path for the server PID file.
// If dataDir is set, the PID file lives alongside the data.
// Otherwise it falls back to XDG_RUNTIME_DIR, then os.TempDir().
func PIDFilePath(dataDir string) string {
	const name = "lynxdb.pid"
	if dataDir != "" {
		return filepath.Join(dataDir, name)
	}
	if xdg := os.Getenv("XDG_RUNTIME_DIR"); xdg != "" {
		return filepath.Join(xdg, name)
	}

	return filepath.Join(os.TempDir(), name)
}

func splitNonEmptyCSV(v string) []string {
	out := []string{}
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}
