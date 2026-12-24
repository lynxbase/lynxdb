package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestColdLocalValidation(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	coldDir := filepath.Join(base, "cold")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(coldDir, 0o755); err != nil {
		t.Fatal(err)
	}

	valid := DefaultConfig()
	valid.DataDir = dataDir
	valid.Storage.ColdLocalDir = coldDir
	valid.Storage.ColdLocalAfter = Duration(30 * 24 * time.Hour)
	valid.Storage.ColdLocalOnMissing = "set_aside"
	valid.Storage.HotMaxBytes = 500 * GB
	valid.Storage.MoveFactor = 0.2
	valid.Storage.TierBandwidthLimit = 100 * MB
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}

	// Sibling prefix must not be treated as nested (/data vs /data2).
	sibling := DefaultConfig()
	sibling.DataDir = dataDir
	sibling.Storage.ColdLocalDir = dataDir + "2"
	if err := sibling.Validate(); err != nil {
		t.Fatalf("expected sibling dir to be valid, got: %v", err)
	}

	// Symlink alias pointing to data_dir must be rejected.
	link := filepath.Join(base, "data-link")
	if err := os.Symlink(dataDir, link); err != nil {
		t.Fatal(err)
	}

	invalidCases := []struct {
		name string
		mut  func(c *Config)
	}{
		{"same dir", func(c *Config) { c.Storage.ColdLocalDir = dataDir }},
		{"cold inside data", func(c *Config) { c.Storage.ColdLocalDir = filepath.Join(dataDir, "archive") }},
		{"data inside cold", func(c *Config) { c.DataDir = filepath.Join(coldDir, "hot"); c.Storage.ColdLocalDir = coldDir }},
		{"symlink to data", func(c *Config) { c.Storage.ColdLocalDir = link }},
		{"symlink child of data", func(c *Config) { c.Storage.ColdLocalDir = filepath.Join(link, "sub") }},
		{"bad on_missing", func(c *Config) { c.Storage.ColdLocalOnMissing = "ignore" }},
		{"negative after", func(c *Config) { c.Storage.ColdLocalAfter = Duration(-time.Second) }},
		{"negative hot_max_bytes", func(c *Config) { c.Storage.HotMaxBytes = -1 }},
		{"negative move_factor", func(c *Config) { c.Storage.MoveFactor = -0.1 }},
		{"move_factor 1.0", func(c *Config) { c.Storage.MoveFactor = 1.0 }},
		{"negative bandwidth", func(c *Config) { c.Storage.TierBandwidthLimit = -1 }},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.DataDir = dataDir
			cfg.Storage.ColdLocalDir = coldDir
			tc.mut(cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestColdLocalEnvLoading(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	coldDir := filepath.Join(base, "cold")
	t.Setenv(LYNXDB_DATA_DIR, dataDir)
	t.Setenv(LYNXDB_STORAGE_COLD_LOCAL_DIR, coldDir)
	t.Setenv(LYNXDB_STORAGE_COLD_LOCAL_AFTER, "7d")
	t.Setenv(LYNXDB_STORAGE_COLD_LOCAL_ON_MISSING, "set_aside")
	t.Setenv(LYNXDB_STORAGE_HOT_MAX_BYTES, "10gb")
	t.Setenv(LYNXDB_STORAGE_MOVE_FACTOR, "0.25")
	t.Setenv(LYNXDB_STORAGE_TIER_BANDWIDTH_LIMIT, "50mb")

	cfg, _, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Storage.ColdLocalDir != coldDir {
		t.Fatalf("ColdLocalDir = %q, want %q", cfg.Storage.ColdLocalDir, coldDir)
	}
	if cfg.Storage.ColdLocalAfter != Duration(7*24*time.Hour) {
		t.Fatalf("ColdLocalAfter = %v, want 7d", cfg.Storage.ColdLocalAfter)
	}
	if cfg.Storage.ColdLocalOnMissing != "set_aside" {
		t.Fatalf("ColdLocalOnMissing = %q, want set_aside", cfg.Storage.ColdLocalOnMissing)
	}
	if cfg.Storage.HotMaxBytes != 10*GB {
		t.Fatalf("HotMaxBytes = %v, want 10gb", cfg.Storage.HotMaxBytes)
	}
	if cfg.Storage.MoveFactor != 0.25 {
		t.Fatalf("MoveFactor = %v, want 0.25", cfg.Storage.MoveFactor)
	}
	if cfg.Storage.TierBandwidthLimit != 50*MB {
		t.Fatalf("TierBandwidthLimit = %v, want 50mb", cfg.Storage.TierBandwidthLimit)
	}
}

func TestColdRecompactConfigValidationAndEnv(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Storage.ColdRecompactRatio != 0.125 {
		t.Fatalf("default ColdRecompactRatio = %g, want 0.125", cfg.Storage.ColdRecompactRatio)
	}
	if cfg.Storage.ColdRecompactMaxDeltas != 8 {
		t.Fatalf("default ColdRecompactMaxDeltas = %d, want 8", cfg.Storage.ColdRecompactMaxDeltas)
	}
	if cfg.Storage.ColdRecompactAfter != Duration(24*time.Hour) {
		t.Fatalf("default ColdRecompactAfter = %v, want 24h", cfg.Storage.ColdRecompactAfter)
	}

	for _, tc := range []struct {
		name string
		mut  func(c *Config)
	}{
		{"negative ratio", func(c *Config) { c.Storage.ColdRecompactRatio = -0.01 }},
		{"ratio > 1", func(c *Config) { c.Storage.ColdRecompactRatio = 1.01 }},
		{"negative max_deltas", func(c *Config) { c.Storage.ColdRecompactMaxDeltas = -1 }},
		{"negative after", func(c *Config) { c.Storage.ColdRecompactAfter = Duration(-time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultConfig()
			tc.mut(c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}

	t.Setenv(LYNXDB_STORAGE_COLD_RECOMPACT_RATIO, "0.25")
	t.Setenv(LYNXDB_STORAGE_COLD_RECOMPACT_MAX_DELTAS, "12")
	t.Setenv(LYNXDB_STORAGE_COLD_RECOMPACT_AFTER, "6h")
	loaded, _, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.Storage.ColdRecompactRatio != 0.25 {
		t.Fatalf("ColdRecompactRatio = %g, want 0.25", loaded.Storage.ColdRecompactRatio)
	}
	if loaded.Storage.ColdRecompactMaxDeltas != 12 {
		t.Fatalf("ColdRecompactMaxDeltas = %d, want 12", loaded.Storage.ColdRecompactMaxDeltas)
	}
	if loaded.Storage.ColdRecompactAfter != Duration(6*time.Hour) {
		t.Fatalf("ColdRecompactAfter = %v, want 6h", loaded.Storage.ColdRecompactAfter)
	}
}
