package rest

import (
	"fmt"
	"runtime"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestResourcePacingMetricsStatusAndReload(t *testing.T) {
	t.Parallel()
	root := mem.NewRootPool(64 << 20) // Merge auto = 12.8 MiB
	spillDir := t.TempDir()

	srv, cleanup := startTestServerWithConfig(t, Config{
		DataDir:  t.TempDir(),
		RootPool: root,
		Storage: config.StorageConfig{
			MergeMemory:   config.ByteSize(8 << 20),
			MergeWorkers:  3,
			SpillDir:      spillDir,
			MaxSpillBytes: config.ByteSize(256 << 20),
		},
		Query: config.QueryConfig{
			MaxWorkers: 2,
		},
	})
	defer cleanup()

	// MergeMemory sized RootPool.Merge explicitly.
	if got := root.Merge.Limit(); got != 8<<20 {
		t.Fatalf("RootPool.Merge.Limit() = %d, want 8 MiB", got)
	}

	// Reserve spill bytes to verify /metrics and /status reflect live usage.
	if err := srv.DB().SpillQuota().Reserve(4 << 20); err != nil {
		t.Fatalf("SpillQuota.Reserve: %v", err)
	}
	defer srv.DB().SpillQuota().Release(4 << 20)

	families := gatherMetrics(t, srv.promMetrics)
	wantCap := float64(min(max(1, runtime.GOMAXPROCS(0)), 2))
	if got := families["lynxdb_query_workers_cap"].GetMetric()[0].GetGauge().GetValue(); got != wantCap {
		t.Fatalf("lynxdb_query_workers_cap = %v, want %v", got, wantCap)
	}
	if got := families["lynxdb_merge_workers_active"].GetMetric()[0].GetGauge().GetValue(); got != 0 {
		t.Fatalf("lynxdb_merge_workers_active = %v, want 0", got)
	}
	if got := families["lynxdb_merge_runs_backlog"].GetMetric()[0].GetGauge().GetValue(); got != 0 {
		t.Fatalf("lynxdb_merge_runs_backlog = %v, want 0", got)
	}
	if got := families["lynxdb_spill_disk_used_bytes"].GetMetric()[0].GetGauge().GetValue(); got != float64(4<<20) {
		t.Fatalf("lynxdb_spill_disk_used_bytes = %v, want 4 MiB", got)
	}
	if got := families["lynxdb_spill_disk_limit_bytes"].GetMetric()[0].GetGauge().GetValue(); got != float64(256<<20) {
		t.Fatalf("lynxdb_spill_disk_limit_bytes = %v, want 256 MiB", got)
	}

	// GET /api/v1/status reflects worker caps, merge pool limit, and spill usage.
	data := getData(t, fmt.Sprintf("http://%s/api/v1/status", srv.Addr()))
	queries := data["queries"].(map[string]interface{})
	if got := queries["workers_cap"].(float64); got != wantCap {
		t.Fatalf("status queries.workers_cap = %v, want %v", got, wantCap)
	}
	storage := data["storage"].(map[string]interface{})
	if got := storage["merge_workers_limit"].(float64); got != 3 {
		t.Fatalf("status storage.merge_workers_limit = %v, want 3", got)
	}
	if got := storage["spill_used_bytes"].(float64); got != float64(4<<20) {
		t.Fatalf("status storage.spill_used_bytes = %v, want 4 MiB", got)
	}
	if got := storage["spill_limit_bytes"].(float64); got != float64(256<<20) {
		t.Fatalf("status storage.spill_limit_bytes = %v, want 256 MiB", got)
	}

	// Hot-reload query.max_workers and storage merge policy live.
	updated := *srv.runtimeCfg
	updated.Query.MaxWorkers = 1
	updated.Storage.MergeWorkers = 5
	updated.Storage.MergeMemory = 16 * config.MB
	updated.Storage.MergeFanIn = 8
	updated.Storage.MergeMaxConcurrent = 3
	updated.Storage.MergeBacklog = 48
	updated.Storage.MergeBoostWorkers = 6
	updated.Storage.LoneRewriteWorkers = 4
	updated.Storage.MergeDeferWordIndexTier = 2
	restartRequired, err := srv.ReloadConfig(&updated)
	if err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}
	if len(restartRequired) != 0 {
		t.Fatalf("expected all updated settings to hot-reload, got restartRequired=%v", restartRequired)
	}
	if got := srv.db.MergeWorkersLimit(); got != 5 {
		t.Fatalf("after reload MergeWorkersLimit = %d, want 5", got)
	}
	if got := root.Merge.Limit(); got != 16<<20 {
		t.Fatalf("after reload root.Merge.Limit = %d, want 16 MiB", got)
	}
	if got := srv.db.MergeBudget().Limit(); got != 16<<20 {
		t.Fatalf("after reload MergeBudget.Limit = %d, want 16 MiB", got)
	}
	if got := srv.db.MergeBudget().Policy(); got.FanIn != 8 || got.MaxConcurrent != 3 || got.Backlog != 48 ||
		got.BoostWorkers != 6 || got.LoneRewriteWorkers != 4 || got.DeferWordIndexTier != 2 {
		t.Fatalf("after reload MergePolicy = %+v", got)
	}
	families = gatherMetrics(t, srv.promMetrics)
	if got := families["lynxdb_query_workers_cap"].GetMetric()[0].GetGauge().GetValue(); got != 1 {
		t.Fatalf("after reload lynxdb_query_workers_cap = %v, want 1", got)
	}
}

func TestMergeMemoryClampedToEffectiveLimit(t *testing.T) {
	t.Parallel()
	root := mem.NewRootPool(32 << 20)
	srv, err := NewServer(Config{
		DataDir:  t.TempDir(),
		RootPool: root,
		Logger:   testLogger(),
		Storage: config.StorageConfig{
			MergeMemory: config.ByteSize(128 << 20), // exceeds 32 MiB effective limit
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.db.Close()
	if got := root.Merge.Limit(); got != 32<<20 {
		t.Fatalf("clamped Merge.Limit() = %d, want 32 MiB", got)
	}
	if got := srv.db.MergeBudget().Limit(); got != 32<<20 {
		t.Fatalf("MergeBudget.Limit() = %d, want 32 MiB", got)
	}
}
