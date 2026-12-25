package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestEntriesDefaultsOnly(t *testing.T) {
	t.Setenv("LYNXDB_CONFIG", "")

	// Change to temp dir so no ./lynxdb.yaml is found.
	tmpDir := t.TempDir()
	t.Setenv("HOME", tmpDir)        // prevents ~/.config/lynxdb/config.yaml
	t.Setenv("XDG_CONFIG_HOME", "") // prevents XDG override
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	entries := Entries("")
	if len(entries) == 0 {
		t.Fatal("expected entries")
	}
	for _, e := range entries {
		if e.Source != "default" {
			t.Errorf("key %q has source %q, want default", e.Key, e.Source)
		}
	}
}

func TestEntriesWithFile(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte(`listen: "0.0.0.0:3200"`), 0o644)

	entries := Entries(cfgPath)

	found := false
	for _, e := range entries {
		if e.Key == "query.timeout" && e.Source != "default" {
			t.Errorf("omitted query.timeout source: %s", e.Source)
		}
		if e.Key == "listen" {
			found = true
			if e.Source != "config file" {
				t.Errorf("listen source: got %q, want config file", e.Source)
			}
			if e.Value != "0.0.0.0:3200" {
				t.Errorf("listen value: got %q, want 0.0.0.0:3200", e.Value)
			}
		}
	}
	if !found {
		t.Error("listen entry not found")
	}
}

func TestEntriesWithEnv(t *testing.T) {
	t.Setenv("LYNXDB_CONFIG", "")
	t.Setenv("LYNXDB_LISTEN", "0.0.0.0:4000")

	// Change to temp dir so no ./lynxdb.yaml is found.
	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	entries := Entries("")

	found := false
	for _, e := range entries {
		if e.Key == "listen" {
			found = true
			if e.Source != "env var" {
				t.Errorf("listen source: got %q, want env var", e.Source)
			}
			if e.Value != "0.0.0.0:4000" {
				t.Errorf("listen value: got %q, want 0.0.0.0:4000", e.Value)
			}
		}
	}
	if !found {
		t.Error("listen entry not found")
	}
}

func TestEntriesWithFileAndEnv(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte(`
listen: "0.0.0.0:3200"
storage:
  partition: 1h
`), 0o644)

	t.Setenv("LYNXDB_LISTEN", "0.0.0.0:5000")

	entries := Entries(cfgPath)

	for _, e := range entries {
		switch e.Key {
		case "listen":
			// Env overrides file.
			if e.Source != "env var" {
				t.Errorf("listen source: got %q, want env var", e.Source)
			}
			if e.Value != "0.0.0.0:5000" {
				t.Errorf("listen value: got %q", e.Value)
			}
		case "storage.partition":
			if e.Source != "config file" {
				t.Errorf("storage.partition source: got %q, want config file", e.Source)
			}
			if e.Value != "1h0m0s" {
				t.Errorf("storage.partition value: got %q", e.Value)
			}
		}
	}
}

func TestEntriesWithCLI_Override(t *testing.T) {
	t.Setenv("LYNXDB_CONFIG", "")

	// Change to temp dir so no ./lynxdb.yaml is found.
	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	cli := []CLIOverride{
		{Key: "data_dir", Value: "./testdata/db", Flag: "--data-dir"},
		{Key: "listen", Value: "0.0.0.0:9000", Flag: "--addr"},
	}

	entries := EntriesWithCLI("", cli)

	for _, e := range entries {
		switch e.Key {
		case "data_dir":
			if e.Source != "--data-dir" {
				t.Errorf("data_dir source: got %q, want --data-dir", e.Source)
			}
			if e.Value != "./testdata/db" {
				t.Errorf("data_dir value: got %q, want ./testdata/db", e.Value)
			}
		case "listen":
			if e.Source != "--addr" {
				t.Errorf("listen source: got %q, want --addr", e.Source)
			}
			if e.Value != "0.0.0.0:9000" {
				t.Errorf("listen value: got %q, want 0.0.0.0:9000", e.Value)
			}
		case "log_level":
			// Not overridden by CLI — should be default.
			if e.Source != "default" {
				t.Errorf("log_level source: got %q, want default", e.Source)
			}
		}
	}
}

func TestEntriesWithCLI_OverridesEnvAndFile(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte(`listen: "0.0.0.0:3200"`), 0o644)

	t.Setenv("LYNXDB_LISTEN", "0.0.0.0:5000")

	// CLI overrides both env and file.
	cli := []CLIOverride{
		{Key: "listen", Value: "0.0.0.0:9999", Flag: "--addr"},
	}
	entries := EntriesWithCLI(cfgPath, cli)

	for _, e := range entries {
		if e.Key == "listen" {
			if e.Source != "--addr" {
				t.Errorf("listen source: got %q, want --addr (CLI should win over env and file)", e.Source)
			}
			if e.Value != "0.0.0.0:9999" {
				t.Errorf("listen value: got %q, want 0.0.0.0:9999", e.Value)
			}
		}
	}
}

func TestEntriesWithCLI_AllFieldsHaveSource(t *testing.T) {
	t.Setenv("LYNXDB_CONFIG", "")

	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	entries := EntriesWithCLI("", nil)
	if len(entries) == 0 {
		t.Fatal("expected entries")
	}
	for _, e := range entries {
		if e.Source == "" {
			t.Errorf("key %q has empty source", e.Key)
		}
		if e.Key == "" {
			t.Error("entry has empty key")
		}
	}
}

func TestEntriesContainsAllFields(t *testing.T) {
	t.Setenv("LYNXDB_CONFIG", "")

	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	entries := Entries("")

	// Build set of keys returned by Entries().
	entryKeys := make(map[string]bool)
	for _, e := range entries {
		entryKeys[e.Key] = true
	}

	// Every leaf config key from KnownKeyNames() should be present in Entries(),
	// except map-type keys (profiles, system_tables.tables) which have dynamic children.
	for _, key := range KnownKeyNames() {
		// Skip map-typed sections — they are dynamic, not enumerated when empty.
		if key == "profiles" || key == "system_tables.tables" || key == "lake.credentials" {
			continue
		}
		if !entryKeys[key] {
			t.Errorf("missing entry for config key %q", key)
		}
	}
}

func TestSystemTablesConfigAndEntriesForRuntime(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "lynxdb.yaml")
	yamlBody := `
listen: "127.0.0.1:3199"
data_dir: "` + filepath.ToSlash(tmpDir) + `"
auth:
  enabled: true
  root_key: "lynx_rk_0123456789ab_0123456789abcdef0123456789abcdef"
system_tables:
  enabled: true
  default_log_mode: "persisted"
  flush_interval: "3s"
  flush_batch_rows: 2048
  max_buffer_rows: 16384
  tables:
    query_log:
      mode: "persisted"
      retention: "14d"
      max_bytes: "2gb"
      log_queries_min_ms: 25
    metric_log:
      mode: "ring"
      collect_interval: "10s"
      ring_capacity: 1000
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _, _, warnings, err := LoadWithOverrides(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("unexpected unknown-key warnings: %v", warnings)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if cfg.SystemTables.Tables["query_log"].MaxBytes != 2*GB || cfg.SystemTables.Tables["query_log"].LogQueriesMinMs != 25 {
		t.Fatalf("query_log table config = %+v", cfg.SystemTables.Tables["query_log"])
	}

	entries := EntriesForRuntime(cfg, cfgPath, []CLIOverride{{Key: "log_level", Value: "debug", Flag: "--log-level"}})
	byKey := make(map[string]Entry, len(entries))
	for _, e := range entries {
		if e.Value == "lynx_rk_0123456789ab_0123456789abcdef0123456789abcdef" {
			t.Fatalf("secret leaked in entry %+v", e)
		}
		byKey[e.Key] = e
	}
	rk := byKey["auth.root_key"]
	if !rk.Secret || rk.Value != RedactedSecret || !rk.Changed || rk.NormalizedSource() != "file" {
		t.Fatalf("auth.root_key entry = %+v (norm=%s)", rk, rk.NormalizedSource())
	}
	ll := byKey["log_level"]
	if ll.NormalizedSource() != "flag" || !ll.Changed || ll.DefaultValue != "info" {
		t.Fatalf("log_level entry = %+v (norm=%s)", ll, ll.NormalizedSource())
	}
	fi := byKey["system_tables.flush_interval"]
	if fi.Value != "3s" || fi.DefaultValue != "5s" || !fi.Changed || fi.NormalizedSource() != "file" || fi.Description == "" {
		t.Fatalf("system_tables.flush_interval entry = %+v", fi)
	}
	if qm, ok := byKey["system_tables.tables.query_log.max_bytes"]; !ok || qm.Value != "2gb" {
		t.Fatalf("query_log.max_bytes entry = %+v, ok=%v", qm, ok)
	}
}

func TestEntriesRedactsObjectStoreSecretAccessKey(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(`
storage:
  object_store:
    uri: "s3://lynxdb-prod/logs/"
    access_key_id: "AKIAEXAMPLE123"
    secret_access_key: "super-secret-do-not-print"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	entries := Entries(cfgPath)
	foundSecret := false
	for _, e := range entries {
		if e.Value == "super-secret-do-not-print" {
			t.Fatalf("plaintext secret leaked in entry %+v", e)
		}
		if e.Key == "storage.object_store.secret_access_key" {
			foundSecret = true
			if e.Value != RedactedSecret || e.Source != "config file" {
				t.Fatalf("secret entry = %+v, want Value=%q Source=config file", e, RedactedSecret)
			}
		}
	}
	if !foundSecret {
		t.Fatal("missing storage.object_store.secret_access_key entry")
	}

	val, src, err := GetValue(cfgPath, "storage.object_store.secret_access_key")
	if err != nil {
		t.Fatalf("GetValue: %v", err)
	}
	if val != RedactedSecret || src != "config file" {
		t.Fatalf("GetValue secret = (%q, %q), want (%q, config file)", val, src, RedactedSecret)
	}

	// Env var override also redacts both Entries and LoadWithOverrides.
	t.Setenv(LYNXDB_STORAGE_OBJECT_STORE_SECRET_ACCESS_KEY, "env-secret-value")
	_, _, overrides, _, err := LoadWithOverrides(cfgPath)
	if err != nil {
		t.Fatalf("LoadWithOverrides: %v", err)
	}
	for _, ov := range overrides {
		if ov.Key == "storage.object_store.secret_access_key" && ov.Value != RedactedSecret {
			t.Fatalf("LoadWithOverrides leaked secret in override: %+v", ov)
		}
	}
}

func TestObjectStoreCoalesceConfigFileAndEnvOverrides(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(`
storage:
  object_store:
    coalesce_gap_metadata: 64kb
    coalesce_gap_data: 512kb
    max_coalesced_range: 16mb
`), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(LYNXDB_STORAGE_OBJECT_STORE_COALESCE_GAP_DATA, "384kb")

	cfg, _, _, warnings, err := LoadWithOverrides(cfgPath)
	if err != nil {
		t.Fatalf("LoadWithOverrides: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("unexpected warnings: %v", warnings)
	}
	if cfg.Storage.ObjectStore.CoalesceGapMetadata != 64*KB {
		t.Fatalf("CoalesceGapMetadata = %s, want 64kb", cfg.Storage.ObjectStore.CoalesceGapMetadata)
	}
	if cfg.Storage.ObjectStore.CoalesceGapData != 384*KB {
		t.Fatalf("CoalesceGapData = %s, want 384kb", cfg.Storage.ObjectStore.CoalesceGapData)
	}
	if cfg.Storage.ObjectStore.MaxCoalescedRange != 16*MB {
		t.Fatalf("MaxCoalescedRange = %s, want 16mb", cfg.Storage.ObjectStore.MaxCoalescedRange)
	}

	for _, e := range Entries(cfgPath) {
		switch e.Key {
		case "storage.object_store.coalesce_gap_metadata":
			if e.Value != "64kb" || e.Source != "config file" {
				t.Fatalf("coalesce_gap_metadata entry = %+v", e)
			}
		case "storage.object_store.coalesce_gap_data":
			if e.Value != "384kb" || e.Source != "env var" {
				t.Fatalf("coalesce_gap_data entry = %+v", e)
			}
		case "storage.object_store.max_coalesced_range":
			if e.Value != "16mb" || e.Source != "config file" {
				t.Fatalf("max_coalesced_range entry = %+v", e)
			}
		}
	}
}

func TestStorageCacheConfigFileAndEnvOverrides(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(`
storage:
  cache:
    ram_bytes: 512mb
    dir: "/mnt/nvme0/lynxdb-cache"
    disk_bytes: 64gb
    segment_bytes: 32mb
    direct_io: false
    write_through: false
`), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(LYNXDB_STORAGE_CACHE_DISK_BYTES, "128gb")
	t.Setenv(LYNXDB_STORAGE_CACHE_WRITE_THROUGH, "true")

	cfg, _, _, warnings, err := LoadWithOverrides(cfgPath)
	if err != nil {
		t.Fatalf("LoadWithOverrides: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("unexpected warnings: %v", warnings)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if cfg.Storage.Cache.RAMBytes != 512*MB {
		t.Fatalf("Cache.RAMBytes = %s, want 512mb", cfg.Storage.Cache.RAMBytes)
	}
	if cfg.Storage.Cache.Dir != "/mnt/nvme0/lynxdb-cache" {
		t.Fatalf("Cache.Dir = %q, want /mnt/nvme0/lynxdb-cache", cfg.Storage.Cache.Dir)
	}
	if cfg.Storage.Cache.DiskBytes != 128*GB {
		t.Fatalf("Cache.DiskBytes = %s, want 128gb", cfg.Storage.Cache.DiskBytes)
	}
	if cfg.Storage.Cache.SegmentBytes != 32*MB {
		t.Fatalf("Cache.SegmentBytes = %s, want 32mb", cfg.Storage.Cache.SegmentBytes)
	}
	if cfg.Storage.Cache.DirectIO {
		t.Fatal("Cache.DirectIO = true, want false")
	}
	if !cfg.Storage.Cache.WriteThrough {
		t.Fatal("Cache.WriteThrough = false, want true")
	}

	for _, e := range Entries(cfgPath) {
		switch e.Key {
		case "storage.cache.ram_bytes":
			if e.Value != "512mb" || e.Source != "config file" {
				t.Fatalf("cache.ram_bytes entry = %+v", e)
			}
		case "storage.cache.dir":
			if e.Value != "/mnt/nvme0/lynxdb-cache" || e.Source != "config file" {
				t.Fatalf("cache.dir entry = %+v", e)
			}
		case "storage.cache.disk_bytes":
			if e.Value != "128gb" || e.Source != "env var" {
				t.Fatalf("cache.disk_bytes entry = %+v", e)
			}
		case "storage.cache.segment_bytes":
			if e.Value != "32mb" || e.Source != "config file" {
				t.Fatalf("cache.segment_bytes entry = %+v", e)
			}
		case "storage.cache.direct_io":
			if e.Value != "false" || e.Source != "config file" {
				t.Fatalf("cache.direct_io entry = %+v", e)
			}
		case "storage.cache.write_through":
			if e.Value != "true" || e.Source != "env var" {
				t.Fatalf("cache.write_through entry = %+v", e)
			}
		}
	}
}
