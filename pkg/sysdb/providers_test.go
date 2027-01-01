package sysdb

import (
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestBuiltinCatalogAll17TablesAndProviders(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	now := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)

	rootPool := mem.NewRootPool(64 << 20)
	_ = rootPool.Query.Reserve(1024)

	var columnsOpened []string
	var mgrRef *Manager

	src := &DataSources{
		StartedAt: now.Add(-120 * time.Second),
		RootPool:  rootPool,
		ResultCacheStats: func() exec.ResultCacheStats {
			return exec.ResultCacheStats{
				Bytes:     4096,
				MaxBytes:  1 << 20,
				Entries:   3,
				Hits:      15,
				Misses:    5,
				Evictions: 1,
			}
		},
		ListTableNames: func() []string {
			return []string{"app_logs", "secret_logs"}
		},
		UnavailableTables: func() []string {
			return []string{"damaged_logs"}
		},
		TableSummary: func(name string, _ bool) (UserTableSummary, bool) {
			switch name {
			case "app_logs":
				return UserTableSummary{
					Name:            "app_logs",
					StorageMode:     "local",
					Status:          "ready",
					TotalRows:       100,
					TotalBytes:      4096,
					PartsCount:      2,
					PartitionsCount: 1,
					MinTime:         now.Add(-time.Hour),
					MaxTime:         now,
					Retention:       "7d",
					PartDictionary:  true,
					WordIndex:       true,
					NgramFilter:     true,
				}, true
			case "secret_logs":
				return UserTableSummary{Name: "secret_logs", StorageMode: "local", Status: "ready"}, true
			case "damaged_logs":
				return UserTableSummary{Name: "damaged_logs", StorageMode: "local", Status: "unavailable"}, true
			}

			return UserTableSummary{}, false
		},
		TableColumns: func(name string) ([]UserColumnInfo, bool, error) {
			columnsOpened = append(columnsOpened, name)
			return []UserColumnInfo{
				{Table: name, Name: "_time", Type: "timestamp", Nullable: false, CompressedBytes: 800, UncompressedBytes: 800, InSortKey: true},
				{Table: name, Name: "msg", Type: "string", Nullable: true, CompressedBytes: 2048, UncompressedBytes: 5000, HasDict: true, HasWordIndex: true, HasNgramFilter: true},
			}, true, nil
		},
		TableParts: func(name string, wantActive, wantInactive, _, _ bool) ([]colstore.PartDiag, bool) {
			var out []colstore.PartDiag
			if wantActive {
				out = append(out, colstore.PartDiag{
					Partition:   "2026-12-25T00:00:00Z",
					PartID:      "0000000000000001",
					Tier:        "local",
					Active:      true,
					Rows:        100,
					BytesOnDisk: 4096,
					MinTime:     now.UnixNano(),
					MaxTime:     now.UnixNano(),
				})
			}
			if wantInactive {
				out = append(out, colstore.PartDiag{
					Partition: "2026-12-25T00:00:00Z",
					PartID:    "0000000000000000",
					Tier:      "local",
					Active:    false,
				})
			}

			return out, true
		},
		Processes: func() []ProcessInfo {
			return []ProcessInfo{
				{QueryID: "qry_1", Kind: "query", Dialect: "sql", State: "running", KeyID: "key_alice", StartedAt: now, Query: "SELECT 1"},
				{QueryID: "qry_2", Kind: "query", Dialect: "ppl", State: "running", KeyID: "key_bob", StartedAt: now, Query: "source=secret_logs"},
			}
		},
		Disks: func() []DiskVolumeInfo {
			return []DiskVolumeInfo{StatLocalVolume("data", dataDir, false)}
		},
		BaseMetrics: func() []MetricSample {
			return []MetricSample{{Metric: "lynxdb_queries_active", Value: 2, Type: "gauge", Description: "Active queries"}}
		},
		HealthTotals: func() HealthTotals {
			return HealthTotals{ActiveQueries: 2, IngestRowsTotal: 500, S3GetsTotal: 10, S3PutsTotal: 3}
		},
		Manager: func() *Manager { return mgrRef },
	}

	cfg := config.DefaultConfig()
	cfg.Auth.RootKey = "lynx_rk_0123456789ab_0123456789abcdef0123456789abcdef"
	src.AttachServerHooks(ServerHooks{
		Settings: func() []config.Entry {
			return config.EntriesForRuntime(cfg, "", nil)
		},
	})

	reg := NewRegistry()
	RegisterBuiltinTables(reg, src)
	if got := len(reg.List()); got != 20 {
		t.Fatalf("registered builtin tables = %d, want 20", got)
	}

	mgr := NewManager(reg, ManagerOptions{
		DataDir:  dataDir,
		Config:   cfg.SystemTables,
		RootPool: rootPool,
	})
	mgrRef = mgr
	if err := mgr.Bootstrap(ctx); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	defer mgr.Close(ctx)

	runVirtual := func(ctx context.Context, tableName string, cols []string, prune ...ir.Expr) *exec.Result {
		t.Helper()
		schema, ok := mgr.Schema(tableName)
		if !ok {
			t.Fatalf("Schema(%s) missing", tableName)
		}
		scan := &ir.Scan{Sources: []ir.Source{{Name: tableName}}, Prune: prune, Out: schema}
		ext, ok, err := mgr.ExternalSource(ctx, tableName, scan)
		if err != nil || !ok {
			t.Fatalf("ExternalSource(%s): ok=%v err=%v", tableName, ok, err)
		}
		if len(cols) == 0 {
			cols = schema.Names()
		}
		node, err := irplan.Plan(&ir.Plan{Root: &ir.Project{Input: scan, Names: cols}}, irplan.Options{Now: now})
		if err != nil {
			t.Fatalf("irplan.Plan(%s): %v", tableName, err)
		}
		res, err := exec.RunExternal(ctx, ext, node, exec.Options{})
		if err != nil {
			t.Fatalf("RunExternal(%s): %v", tableName, err)
		}

		return res
	}

	// 1. Policy-scoped caller (alice: read_indexes=["app_*"]) on tables, columns, parts, processes.
	aliceCtx := auth.WithKeyInfo(ctx, &auth.KeyInfo{
		ID:      "key_alice",
		Scope:   auth.ScopeQuery,
		Indexes: auth.IndexAccess{Read: []string{"app_*"}},
	})
	tblRes := runVirtual(aliceCtx, "system.tables", []string{"name", "status", "min_time"})
	if tblRes.Rows != 1 || string(tblRes.Value(0, 0).Bytes) != "app_logs" {
		t.Fatalf("alice system.tables rows = %d, want 1 (app_logs)", tblRes.Rows)
	}

	// 2. system.columns pushdown: WHERE table = 'app_logs' must only open app_logs metadata.
	columnsOpened = nil
	colRes := runVirtual(ctx, "system.columns", []string{"table", "name", "has_word_index"},
		&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "table", T: ir.String}, R: ir.StringLit("app_logs"), T: ir.Bool})
	if len(columnsOpened) != 1 || columnsOpened[0] != "app_logs" || colRes.Rows != 2 {
		t.Fatalf("columnsOpened=%v rows=%d", columnsOpened, colRes.Rows)
	}

	// 3. system.parts active=true pushdown skips retired parts.
	partsRes := runVirtual(aliceCtx, "system.parts", []string{"table", "part_id", "active"},
		&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "active", T: ir.Bool}, R: ir.BoolLit(true), T: ir.Bool})
	if partsRes.Rows != 1 || !partsRes.Value(0, 2).Bool {
		t.Fatalf("system.parts active=true rows = %d", partsRes.Rows)
	}

	// 4. system.processes: non-admin sees only own key_id; admin sees all.
	aliceProcs := runVirtual(aliceCtx, "system.processes", []string{"query_id", "key_id"})
	if aliceProcs.Rows != 1 || string(aliceProcs.Value(0, 0).Bytes) != "qry_1" {
		t.Fatalf("alice processes rows = %d", aliceProcs.Rows)
	}
	adminProcs := runVirtual(ctx, "system.processes", []string{"query_id"})
	if adminProcs.Rows != 2 {
		t.Fatalf("admin processes rows = %d, want 2", adminProcs.Rows)
	}

	// 5. system.memory, caches, disks, settings (root_key masked as **** while listen unmasked!),
	// metrics, functions, build_info, system_tables.
	if memRes := runVirtual(ctx, "system.memory", nil); memRes.Rows != 5 {
		t.Fatalf("system.memory rows = %d, want 5", memRes.Rows)
	}
	if cacheRes := runVirtual(ctx, "system.caches", []string{"tier", "hit_ratio"}); cacheRes.Rows != 3 || cacheRes.Value(2, 1).Float != 0.75 {
		t.Fatalf("system.caches rows=%d qr_ratio=%v", cacheRes.Rows, cacheRes.Value(2, 1).Float)
	}
	if diskRes := runVirtual(ctx, "system.disks", nil); diskRes.Rows != 1 || !diskRes.Value(0, 7).Bool {
		t.Fatalf("system.disks rows=%d", diskRes.Rows)
	}
	setRes := runVirtual(ctx, "system.settings", []string{"name", "value"})
	foundRoot, foundListen := false, false
	for r := 0; r < setRes.Rows; r++ {
		k := string(setRes.Value(r, 0).Bytes)
		v := string(setRes.Value(r, 1).Bytes)
		if k == "auth.root_key" {
			foundRoot = true
			if v != config.RedactedSecret {
				t.Fatalf("auth.root_key = %q, want %q", v, config.RedactedSecret)
			}
		}
		if k == "listen" {
			foundListen = true
			if v == config.RedactedSecret || v == "" {
				t.Fatalf("non-secret listen unexpectedly redacted: %q", v)
			}
		}
	}
	if !foundRoot || !foundListen {
		t.Fatalf("settings missing keys: foundRoot=%v foundListen=%v", foundRoot, foundListen)
	}
	if metRes := runVirtual(ctx, "system.metrics", nil); metRes.Rows != 1 {
		t.Fatalf("system.metrics rows = %d, want 1", metRes.Rows)
	}
	if fnRes := runVirtual(ctx, "system.functions", nil); fnRes.Rows < 100 {
		t.Fatalf("system.functions rows = %d, want >= 100", fnRes.Rows)
	}
	if biRes := runVirtual(ctx, "system.build_info", nil); biRes.Rows != 1 || biRes.Value(0, 7).Int < 120 {
		t.Fatalf("system.build_info rows=%d uptime=%d", biRes.Rows, biRes.Value(0, 7).Int)
	}
	if stRes := runVirtual(ctx, "system.system_tables", nil); stRes.Rows != 20 {
		t.Fatalf("system.system_tables rows = %d, want 20", stRes.Rows)
	}

	// 5b. system.lake_indexers, system.lake_indexer_offsets, system.lake_indexer_errors.
	startedAt := now.Add(-10 * time.Minute)
	flushedAt := now.Add(-1 * time.Minute)
	src.AttachServerHooks(ServerHooks{
		LakeIndexers: func() []indexer.WorkerSnapshot {
			return []indexer.WorkerSnapshot{
				{
					Name:    "otel_kafka",
					Origin:  indexer.OriginDynamic,
					Enabled: true,
					State:   indexer.StateRunning,
					Queue: indexer.WorkerQueueView{
						Type:    "kafka",
						Topic:   "lake.parquet.created",
						GroupID: "lynx-otel",
					},
					Source: indexer.WorkerSourceView{
						Bucket: "my-lake",
						Prefix: "otel/",
					},
					SidecarStore: indexer.WorkerSidecarStoreView{
						Type: "local",
						Dir:  "/var/lib/lynxdb/lake_indexes/otel_kafka",
					},
					Options: indexer.WorkerOptionsView{
						Workers: 8,
						AckMode: "manifest",
					},
					Runtime: indexer.WorkerRuntimeStatus{
						StartedAt:              &startedAt,
						LastManifestFlushAt:    &flushedAt,
						InFlight:               2,
						PendingManifestEntries: 3,
						ManifestEpoch:          42,
						FilesIndexed:           120,
						FilesDLQ:               1,
						TotalLag:               15,
						Partitions: []indexer.PartitionOffset{
							{Partition: 0, CommittedOffset: 100, HighWatermark: 110, Lag: 10},
							{Partition: 1, CommittedOffset: 200, HighWatermark: 205, Lag: 5},
						},
						RecentErrors: []indexer.RecentErrorEntry{
							{
								TS:        now,
								SourceURI: "s3://my-lake/otel/corrupt.parquet",
								Attempts:  3,
								Action:    "sent_to_dlq",
								Error:     "corrupt parquet page",
							},
						},
					},
				},
				{
					Name:    "billing_sqs",
					Origin:  indexer.OriginConfig,
					Enabled: false,
					State:   indexer.StateStopped,
					Queue:   indexer.WorkerQueueView{Type: "sqs"},
					Source:  indexer.WorkerSourceView{Bucket: "my-lake", Prefix: "billing/"},
					SidecarStore: indexer.WorkerSidecarStoreView{
						Type:   "s3",
						Bucket: "my-indexes",
						Prefix: "billing/",
					},
					Options: indexer.WorkerOptionsView{Workers: 4, AckMode: "sidecar"},
				},
			}
		},
	})

	liAll := runVirtual(aliceCtx, "system.lake_indexers", []string{"name", "state", "sidecar_location", "manifest_epoch"})
	if liAll.Rows != 2 {
		t.Fatalf("system.lake_indexers rows = %d, want 2", liAll.Rows)
	}
	liFiltered := runVirtual(aliceCtx, "system.lake_indexers", []string{"name", "total_lag"},
		&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "state", T: ir.String}, R: ir.StringLit("running"), T: ir.Bool})
	if liFiltered.Rows != 1 || string(liFiltered.Value(0, 0).Bytes) != "otel_kafka" || liFiltered.Value(0, 1).Int != 15 {
		t.Fatalf("filtered system.lake_indexers mismatch: rows=%d", liFiltered.Rows)
	}

	offRes := runVirtual(aliceCtx, "system.lake_indexer_offsets", []string{"indexer", "topic", "partition", "lag"},
		&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "indexer", T: ir.String}, R: ir.StringLit("otel_kafka"), T: ir.Bool})
	if offRes.Rows != 2 || string(offRes.Value(0, 1).Bytes) != "lake.parquet.created" || offRes.Value(0, 3).Int != 10 {
		t.Fatalf("system.lake_indexer_offsets mismatch: rows=%d", offRes.Rows)
	}

	errRes := runVirtual(aliceCtx, "system.lake_indexer_errors", []string{"indexer", "source_uri", "action"},
		&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "action", T: ir.String}, R: ir.StringLit("sent_to_dlq"), T: ir.Bool})
	if errRes.Rows != 1 || string(errRes.Value(0, 1).Bytes) != "s3://my-lake/otel/corrupt.parquet" {
		t.Fatalf("system.lake_indexer_errors mismatch: rows=%d", errRes.Rows)
	}

	// 6. QueryHash normalization and all 5 typed operational log writers + Flush.
	h1 := QueryHash("SELECT * FROM system.query_log WHERE event_type = 'finish' AND duration_ms > 100")
	h2 := QueryHash("  select  *  from system.query_log where event_type = 'start' and duration_ms > 9999 ")
	if h1 != h2 || len(h1) != 16 {
		t.Fatalf("QueryHash normalization mismatch: h1=%q h2=%q", h1, h2)
	}

	if !AppendQueryLog(mgr.LogSink("query_log"), &QueryLogRow{Time: now, EventType: "finish", QueryID: "q1", Dialect: "sql", Query: "SELECT 1", QueryHash: h1, DurationMs: 5}) {
		t.Fatal("AppendQueryLog failed")
	}
	if !AppendPartLog(mgr.LogSink("part_log"), &PartLogRow{Time: now, EventType: "flush", Table: "app_logs", PartID: "0001", Rows: 100}) {
		t.Fatal("AppendPartLog failed")
	}
	if !AppendIngestLog(mgr.LogSink("ingest_log"), &IngestLogRow{Time: now, Protocol: "native", Table: "app_logs", Rows: 100, Bytes: 4096}) {
		t.Fatal("AppendIngestLog failed")
	}
	sampler := NewMetricSampler(src)
	if !sampler.SampleOnce(now, mgr.LogSink("metric_log")) {
		t.Fatal("MetricSampler.SampleOnce failed")
	}
	if !AppendErrorLog(mgr.LogSink("error_log"), &ErrorLogRow{Time: now, Level: "panic", Component: "query", Message: "boom", StackHash: StackHash([]byte("stack"))}) {
		t.Fatal("AppendErrorLog failed")
	}
	if err := mgr.Flush(ctx); err != nil {
		t.Fatalf("Flush all 5 persisted log tables: %v", err)
	}
	for _, name := range []string{"query_log", "part_log", "ingest_log", "metric_log", "error_log"} {
		snap, ok, err := mgr.Snapshot(ctx, "system."+name)
		if err != nil || !ok {
			t.Fatalf("Snapshot(%s): ok=%v err=%v", name, ok, err)
		}
		if len(snap.Parts()) != 1 {
			snap.Release()
			t.Fatalf("system.%s parts = %d, want 1", name, len(snap.Parts()))
		}
		snap.Release()
	}
}
