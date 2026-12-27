package config

import (
	"testing"
	"time"
)

func TestIngestBufferConfigLoadValidateReload(t *testing.T) {
	t.Setenv(LYNXDB_INGEST_MAX_BUFFER_BYTES, "64mb")
	t.Setenv(LYNXDB_INGEST_BUFFER_WAIT_TIMEOUT, "2s")
	t.Setenv(LYNXDB_INGEST_MAX_INDEXES, "250")

	cfg, _, _, _, err := LoadWithOverrides("")
	if err != nil {
		t.Fatalf("LoadWithOverrides: %v", err)
	}
	if cfg.Ingest.MaxBufferBytes != 64*MB {
		t.Fatalf("MaxBufferBytes = %v, want 64mb", cfg.Ingest.MaxBufferBytes)
	}
	if cfg.Ingest.BufferWaitTimeout != Duration(2*time.Second) {
		t.Fatalf("BufferWaitTimeout = %v, want 2s", cfg.Ingest.BufferWaitTimeout)
	}
	if cfg.Ingest.MaxIndexes != 250 {
		t.Fatalf("MaxIndexes = %d, want 250", cfg.Ingest.MaxIndexes)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	// Negative values are rejected.
	bad := DefaultConfig()
	bad.Ingest.MaxBufferBytes = -1
	if err := bad.Validate(); err == nil {
		t.Fatal("expected negative ingest.max_buffer_bytes to fail validation")
	}
	bad = DefaultConfig()
	bad.Ingest.BufferWaitTimeout = Duration(-time.Second)
	if err := bad.Validate(); err == nil {
		t.Fatal("expected negative ingest.buffer_wait_timeout to fail validation")
	}
	bad = DefaultConfig()
	bad.Ingest.MaxIndexes = -1
	if err := bad.Validate(); err == nil {
		t.Fatal("expected negative ingest.max_indexes to fail validation")
	}

	// All three settings hot-reload without requiring restart.
	oldCfg := DefaultConfig()
	changes := ClassifyReloadChanges(oldCfg, cfg)
	for _, key := range []string{"ingest.max_buffer_bytes", "ingest.buffer_wait_timeout", "ingest.max_indexes"} {
		assertContains(t, changes.HotReloaded, key)
	}
}

func TestCompactionBackpressureConfig(t *testing.T) {
	defaults := DefaultConfig()
	i := defaults.Ingest
	if i.MaxParts != 0 || i.MaxRunsToMerge != 0 || i.ThrottleParts != 0 || i.ThrottleRunsToMerge != 0 || i.BackpressureWaitTimeout != Duration(5*time.Second) {
		t.Fatal("unexpected admission defaults")
	}
	t.Setenv(LYNXDB_INGEST_THROTTLE_RUNS_TO_MERGE, "20")
	t.Setenv(LYNXDB_INGEST_MAX_RUNS_TO_MERGE, "20")
	t.Setenv(LYNXDB_INGEST_THROTTLE_PARTS, "100")
	t.Setenv(LYNXDB_INGEST_MAX_PARTS, "200")
	t.Setenv(LYNXDB_INGEST_BACKPRESSURE_WAIT_TIMEOUT, "250ms")
	cfg, _, _, _, err := LoadWithOverrides("")
	if err != nil {
		t.Fatal(err)
	}
	applied, _ := Reload(defaults, cfg)
	i = applied.Ingest
	if i.ThrottleRunsToMerge != 20 || i.MaxRunsToMerge != 20 || i.ThrottleParts != 100 || i.MaxParts != 200 || i.BackpressureWaitTimeout != Duration(250*time.Millisecond) {
		t.Fatalf("incorrect reload: %+v", i)
	}
	for _, change := range []func(*IngestConfig){
		func(i *IngestConfig) { i.MaxParts = -1 }, func(i *IngestConfig) { i.ThrottleParts = -1 },
		func(i *IngestConfig) { i.MaxRunsToMerge = -1 }, func(i *IngestConfig) { i.ThrottleRunsToMerge = -1 },
		func(i *IngestConfig) { i.MaxParts = 99 }, func(i *IngestConfig) { i.MaxRunsToMerge = 19 },
		func(i *IngestConfig) { i.BackpressureWaitTimeout = -1 },
	} {
		bad := *applied
		change(&bad.Ingest)
		if err := bad.Validate(); err == nil {
			t.Fatalf("accepted invalid settings: %+v", bad.Ingest)
		}
	}
}
