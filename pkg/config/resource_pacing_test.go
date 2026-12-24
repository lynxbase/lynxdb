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

	// Reload classification: query.max_workers hot-reloads; storage.* require restart.
	changes := ClassifyReloadChanges(DefaultConfig(), cfg)
	assertContains(t, changes.HotReloaded, "query.max_workers")
	for _, key := range []string{"storage.merge_workers", "storage.spill_dir", "storage.max_spill_bytes"} {
		assertContains(t, changes.RestartRequired, key)
	}
}
