package config

import (
	"strings"
	"testing"
)

func TestResourcePacingConfigLoadValidateReload(t *testing.T) {
	t.Setenv(LYNXDB_STORAGE_MERGE_WORKERS, "4")
	t.Setenv(LYNXDB_STORAGE_SPILL_DIR, "/mnt/nvme/spill")
	t.Setenv(LYNXDB_STORAGE_MAX_SPILL_BYTES, "16gb")
	t.Setenv(LYNXDB_QUERY_MAX_WORKERS, "6")

	cfg, _, _, _, err := LoadWithOverrides("")
	if err != nil {
		t.Fatalf("LoadWithOverrides: %v", err)
	}
	if cfg.Storage.MergeWorkers != 4 {
		t.Fatalf("Storage.MergeWorkers = %d, want 4", cfg.Storage.MergeWorkers)
	}
	if cfg.Storage.SpillDir != "/mnt/nvme/spill" {
		t.Fatalf("Storage.SpillDir = %q, want /mnt/nvme/spill", cfg.Storage.SpillDir)
	}
	if cfg.Storage.MaxSpillBytes != 16*GB {
		t.Fatalf("Storage.MaxSpillBytes = %v, want 16gb", cfg.Storage.MaxSpillBytes)
	}
	if cfg.Query.MaxWorkers != 6 {
		t.Fatalf("Query.MaxWorkers = %d, want 6", cfg.Query.MaxWorkers)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	// Negative values fail validation.
	for _, tc := range []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"negative merge_workers", func(c *Config) { c.Storage.MergeWorkers = -1 }, "storage.merge_workers"},
		{"negative max_spill_bytes", func(c *Config) { c.Storage.MaxSpillBytes = -1 }, "storage.max_spill_bytes"},
		{"negative query.max_workers", func(c *Config) { c.Query.MaxWorkers = -1 }, "query.max_workers"},
	} {
		bad := DefaultConfig()
		tc.edit(bad)
		err := bad.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Validate() = %v, want %q", tc.name, err, tc.want)
		}
	}

	// ValidateWarnings reports storage.merge_memory exceeding effective memory limit.
	warnCfg := DefaultConfig()
	warnCfg.Storage.MergeMemory = 32 * GB
	warns := warnCfg.ValidateWarnings(int64(16 * GB))
	if len(warns) != 1 || !strings.Contains(warns[0], "storage.merge_memory") {
		t.Fatalf("ValidateWarnings(16 GiB) = %v, want storage.merge_memory warning", warns)
	}
	if warns := warnCfg.ValidateWarnings(int64(64 * GB)); len(warns) != 0 {
		t.Fatalf("ValidateWarnings(64 GiB) = %v, want none", warns)
	}

	// Reload classification: query.max_workers and storage.merge_workers hot-reload; spill settings require restart.
	changes := ClassifyReloadChanges(DefaultConfig(), cfg)
	assertContains(t, changes.HotReloaded, "query.max_workers")
	assertContains(t, changes.HotReloaded, "storage.merge_workers")
	for _, key := range []string{"storage.spill_dir", "storage.max_spill_bytes"} {
		assertContains(t, changes.RestartRequired, key)
	}
}

func TestMergePolicyEnvValidateAndReload(t *testing.T) {
	t.Setenv(LYNXDB_STORAGE_MERGE_MEMORY, "8gb")
	t.Setenv(LYNXDB_STORAGE_MERGE_WORKERS, "5")
	t.Setenv(LYNXDB_STORAGE_MERGE_FAN_IN, "8")
	t.Setenv(LYNXDB_STORAGE_MERGE_MAX_CONCURRENT, "4")
	t.Setenv(LYNXDB_STORAGE_MERGE_BACKLOG, "32")
	t.Setenv(LYNXDB_STORAGE_MERGE_BOOST_WORKERS, "6")
	t.Setenv(LYNXDB_STORAGE_LONE_REWRITE_WORKERS, "3")
	t.Setenv(LYNXDB_STORAGE_MERGE_DEFER_WORD_INDEX_TIER, "2")

	cfg, _, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	applied, changes := Reload(DefaultConfig(), cfg)
	s := applied.Storage
	if s.MergeMemory != 8*GB || s.MergeWorkers != 5 || s.MergeFanIn != 8 || s.MergeMaxConcurrent != 4 ||
		s.MergeBacklog != 32 || s.MergeBoostWorkers != 6 || s.LoneRewriteWorkers != 3 || s.MergeDeferWordIndexTier != 2 {
		t.Fatalf("unexpected reloaded storage config: %+v (changes=%+v)", s, changes)
	}
	for _, key := range []string{
		"storage.merge_memory", "storage.merge_workers", "storage.merge_fan_in",
		"storage.merge_max_concurrent", "storage.merge_backlog", "storage.merge_boost_workers",
		"storage.lone_rewrite_workers", "storage.merge_defer_word_index_tier",
	} {
		assertContains(t, changes.HotReloaded, key)
	}

	for _, tc := range []struct {
		name string
		edit func(*StorageConfig)
		want string
	}{
		{"negative merge_workers", func(s *StorageConfig) { s.MergeWorkers = -1 }, "storage.merge_workers"},
		{"fan_in=1", func(s *StorageConfig) { s.MergeFanIn = 1 }, "storage.merge_fan_in"},
		{"fan_in>64", func(s *StorageConfig) { s.MergeFanIn = 65 }, "storage.merge_fan_in"},
		{"negative max_concurrent", func(s *StorageConfig) { s.MergeMaxConcurrent = -1 }, "storage.merge_max_concurrent"},
		{"negative backlog", func(s *StorageConfig) { s.MergeBacklog = -1 }, "storage.merge_backlog"},
		{"negative boost_workers", func(s *StorageConfig) { s.MergeBoostWorkers = -1 }, "storage.merge_boost_workers"},
		{"negative lone_rewrite", func(s *StorageConfig) { s.LoneRewriteWorkers = -1 }, "storage.lone_rewrite_workers"},
		{"defer_tier>64", func(s *StorageConfig) { s.MergeDeferWordIndexTier = 65 }, "storage.merge_defer_word_index_tier"},
	} {
		bad := *applied
		tc.edit(&bad.Storage)
		err := bad.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Validate() = %v, want %q", tc.name, err, tc.want)
		}
	}
}

func TestPartPoolLimitsEnvValidateAndReload(t *testing.T) {
	t.Setenv(LYNXDB_STORAGE_MAX_OPEN_FDS, "64")
	t.Setenv(LYNXDB_STORAGE_MAX_MAPPED_PARTS, "128")

	cfg, _, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Storage.MaxOpenFDs != 64 || cfg.Storage.MaxMappedParts != 128 {
		t.Fatalf("loaded storage limits = (%d, %d), want (64, 128)", cfg.Storage.MaxOpenFDs, cfg.Storage.MaxMappedParts)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	applied, changes := Reload(DefaultConfig(), cfg)
	if applied.Storage.MaxOpenFDs != 64 || applied.Storage.MaxMappedParts != 128 {
		t.Fatalf("reloaded storage limits = (%d, %d), want (64, 128)", applied.Storage.MaxOpenFDs, applied.Storage.MaxMappedParts)
	}
	assertContains(t, changes.HotReloaded, "storage.max_open_fds")
	assertContains(t, changes.HotReloaded, "storage.max_mapped_parts")

	for _, tc := range []struct {
		name string
		edit func(*StorageConfig)
		want string
	}{
		{"negative max_open_fds", func(s *StorageConfig) { s.MaxOpenFDs = -1 }, "storage.max_open_fds"},
		{"negative max_mapped_parts", func(s *StorageConfig) { s.MaxMappedParts = -1 }, "storage.max_mapped_parts"},
	} {
		bad := *applied
		tc.edit(&bad.Storage)
		err := bad.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Validate() = %v, want %q", tc.name, err, tc.want)
		}
	}
}

func TestFlushSizingEnvValidateAndReload(t *testing.T) {
	t.Setenv(LYNXDB_STORAGE_FLUSH_INTERVAL, "5s")
	t.Setenv(LYNXDB_STORAGE_FLUSH_BYTES, "512mb")
	t.Setenv(LYNXDB_STORAGE_BUFFER_BYTES, "2gb")
	t.Setenv(LYNXDB_STORAGE_FLUSH_PART_MIN_ROWS, "262144")
	t.Setenv(LYNXDB_STORAGE_FLUSH_MAX_PARTS, "16")

	cfg, _, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Storage.FlushInterval != Duration(5_000_000_000) ||
		cfg.Storage.FlushBytes != 512*MB ||
		cfg.Storage.BufferBytes != 2*GB ||
		cfg.Storage.FlushPartMinRows != 262144 ||
		cfg.Storage.FlushMaxParts != 16 {
		t.Fatalf("unexpected loaded flush sizing config: %+v", cfg.Storage)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	applied, changes := Reload(DefaultConfig(), cfg)
	if applied.Storage.FlushInterval != cfg.Storage.FlushInterval ||
		applied.Storage.FlushBytes != 512*MB ||
		applied.Storage.BufferBytes != 2*GB ||
		applied.Storage.FlushPartMinRows != 262144 ||
		applied.Storage.FlushMaxParts != 16 {
		t.Fatalf("unexpected reloaded flush sizing config: %+v (changes=%+v)", applied.Storage, changes)
	}
	for _, key := range []string{
		"storage.flush_interval",
		"storage.flush_bytes",
		"storage.buffer_bytes",
		"storage.flush_part_min_rows",
		"storage.flush_max_parts",
	} {
		assertContains(t, changes.HotReloaded, key)
	}

	// Entries exposes all five flush sizing settings.
	entries := EntriesForRuntime(cfg, "", nil)
	found := map[string]string{}
	for _, e := range entries {
		found[e.Key] = e.Value
	}
	for _, key := range []string{
		"storage.flush_interval",
		"storage.flush_bytes",
		"storage.buffer_bytes",
		"storage.flush_part_min_rows",
		"storage.flush_max_parts",
	} {
		if _, ok := found[key]; !ok {
			t.Errorf("EntriesForRuntime missing %q", key)
		}
	}

	// ValidateWarnings reports flush_bytes > buffer_bytes when both are positive.
	warnCfg := DefaultConfig()
	warnCfg.Storage.FlushBytes = 4 * GB
	warnCfg.Storage.BufferBytes = 1 * GB
	if warns := warnCfg.ValidateWarnings(64 * int64(GB)); len(warns) != 1 || !strings.Contains(warns[0], "storage.flush_bytes") {
		t.Fatalf("ValidateWarnings(flush_bytes > buffer_bytes) = %v, want warning", warns)
	}

	for _, tc := range []struct {
		name string
		edit func(*StorageConfig)
		want string
	}{
		{"negative flush_bytes", func(s *StorageConfig) { s.FlushBytes = -1 }, "storage.flush_bytes"},
		{"negative buffer_bytes", func(s *StorageConfig) { s.BufferBytes = -1 }, "storage.buffer_bytes"},
		{"negative flush_part_min_rows", func(s *StorageConfig) { s.FlushPartMinRows = -1 }, "storage.flush_part_min_rows"},
		{"negative flush_max_parts", func(s *StorageConfig) { s.FlushMaxParts = -1 }, "storage.flush_max_parts"},
		{"flush_max_parts>65536", func(s *StorageConfig) { s.FlushMaxParts = 65537 }, "storage.flush_max_parts"},
	} {
		bad := *applied
		tc.edit(&bad.Storage)
		err := bad.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Validate() = %v, want %q", tc.name, err, tc.want)
		}
	}
}
