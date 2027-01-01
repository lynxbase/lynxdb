package sysdb

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func testLogSpec(version uint32, extraCols ...ColumnSpec) TableSpec {
	cols := []ColumnSpec{
		{Name: "_time", Kind: vec.KindInt, Timestamp: true},
		{Name: "event_type", Kind: vec.KindString},
		{Name: "query", Kind: vec.KindString},
		{Name: "duration_ms", Kind: vec.KindInt},
	}
	cols = append(cols, extraCols...)

	return TableSpec{
		Name:          "query_log",
		SchemaVersion: version,
		DefaultMode:   ModePersisted,
		MinScope:      auth.ScopeQuery,
		Description:   "Test query log",
		Columns:       cols,
		Profile: &PersistedProfile{
			Partition:    24 * time.Hour,
			Retention:    14 * 24 * time.Hour,
			MaxBytes:     2 << 30,
			SortKey:      []string{"_time", "event_type"},
			WordIndex:    true,
			NgramFilter:  true,
			RingCapacity: 50,
		},
	}
}

func TestBootstrapSchemaEvolutionAndDamagedRecovery(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	now := time.Now().UTC().Truncate(24 * time.Hour).Add(-time.Hour)

	// 1. First boot with SchemaVersion = 1 creates <data_dir>/system/manifest.json
	// and persists flushed rows to LXPT v1.
	regV1 := NewRegistry()
	regV1.MustRegister(testLogSpec(1))
	mgrV1 := NewManager(regV1, ManagerOptions{
		DataDir: dataDir,
		Config:  config.DefaultConfig().SystemTables,
	})
	if err := mgrV1.Bootstrap(ctx); err != nil {
		t.Fatalf("Bootstrap v1: %v", err)
	}
	sink := mgrV1.LogSink("query_log")
	if sink == nil || sink.Mode() != ModePersisted {
		t.Fatalf("expected persisted query_log sink, got %v", sink)
	}
	ok := sink.Append(LogRowFunc(func(w *RowWriter) {
		w.PutTimestamp(0, now)
		w.PutString(1, "finish")
		w.PutString(2, "SELECT 1")
		w.PutInt(3, 12)
	}))
	if !ok {
		t.Fatal("Append v1 returned false")
	}
	if err := mgrV1.Flush(ctx); err != nil {
		t.Fatalf("Flush v1: %v", err)
	}
	if got := sink.BufferedRows(); got != 0 {
		t.Fatalf("BufferedRows after Flush = %d, want 0", got)
	}
	if err := mgrV1.Close(ctx); err != nil {
		t.Fatalf("Close v1: %v", err)
	}

	mf1, existed, err := LoadManifest(filepath.Join(dataDir, "system"))
	if err != nil || !existed {
		t.Fatalf("LoadManifest v1: existed=%v err=%v", existed, err)
	}
	if mf1.Tables["query_log"].SchemaVersion != 1 || mf1.Tables["query_log"].Format != "lxpt_v1" {
		t.Fatalf("manifest v1 entry = %+v", mf1.Tables["query_log"])
	}

	// 2. Restart with SchemaVersion = 2 adding a new column ("s3_gets"):
	// bumps manifest in place without rewriting old LXPT parts; old rows read
	// NULL on s3_gets while new rows populate it.
	regV2 := NewRegistry()
	specV2 := testLogSpec(2, ColumnSpec{Name: "s3_gets", Kind: vec.KindInt, Nullable: true})
	regV2.MustRegister(specV2)
	cfgV2 := config.DefaultConfig().SystemTables
	cfgV2.Tables = map[string]config.SystemTableLogConfig{
		"query_log": {Retention: config.Duration(7 * 24 * time.Hour)},
	}
	mgrV2 := NewManager(regV2, ManagerOptions{
		DataDir: dataDir,
		Config:  cfgV2,
	})
	if err := mgrV2.Bootstrap(ctx); err != nil {
		t.Fatalf("Bootstrap v2: %v", err)
	}
	mf2, _, err := LoadManifest(filepath.Join(dataDir, "system"))
	if err != nil {
		t.Fatalf("LoadManifest v2: %v", err)
	}
	if mf2.Tables["query_log"].SchemaVersion != 2 || mf2.Tables["query_log"].Retention != "7d" {
		t.Fatalf("manifest v2 entry = %+v", mf2.Tables["query_log"])
	}

	sink2 := mgrV2.LogSink("system.query_log")
	sink2.Append(LogRowFunc(func(w *RowWriter) {
		w.PutTimestamp(0, now.Add(time.Minute))
		w.PutString(1, "finish")
		w.PutString(2, "SELECT 2")
		w.PutInt(3, 25)
		w.PutInt(4, 7)
	}))
	if err := mgrV2.Flush(ctx); err != nil {
		t.Fatalf("Flush v2: %v", err)
	}

	snap, hasSnap, err := mgrV2.Snapshot(ctx, "system.query_log")
	if err != nil || !hasSnap {
		t.Fatalf("Snapshot v2: has=%v err=%v", hasSnap, err)
	}
	irRoot := &ir.Sort{
		Input: &ir.Project{
			Input: &ir.Scan{Sources: []ir.Source{{Name: "system.query_log"}}, Out: specV2.IRSchema()},
			Names: []string{"query", "duration_ms", "s3_gets"},
		},
		Keys: []ir.SortKey{{Expr: &ir.FieldRef{Name: "duration_ms", T: ir.Int}}},
	}
	execNode, err := irplan.Plan(&ir.Plan{Root: irRoot}, irplan.Options{Now: now})
	if err != nil {
		snap.Release()
		t.Fatalf("irplan.Plan: %v", err)
	}
	res, err := exec.Run(ctx, snap, execNode, exec.Options{})
	snap.Release()
	if err != nil {
		t.Fatalf("exec.Run: %v", err)
	}
	if res.Rows != 2 {
		t.Fatalf("rows = %d, want 2", res.Rows)
	}
	// Row 0 (v1 part) has s3_gets == NULL; Row 1 (v2 part) has s3_gets == 7.
	v0 := res.Value(0, 2)
	v1 := res.Value(1, 2)
	if !v0.IsNull() {
		t.Fatalf("v1 row s3_gets = %+v, want null", v0)
	}
	if v1.IsNull() || v1.Int != 7 {
		t.Fatalf("v2 row s3_gets = %+v, want 7", v1)
	}
	if err := mgrV2.Close(ctx); err != nil {
		t.Fatalf("Close v2: %v", err)
	}

	// 3. Switching to ModeDisabled preserves existing LXPT files on disk and
	// records mode: disabled in manifest.json.
	cfgDisabled := config.DefaultConfig().SystemTables
	cfgDisabled.Tables = map[string]config.SystemTableLogConfig{
		"query_log": {Mode: "disabled"},
	}
	regV3 := NewRegistry()
	regV3.MustRegister(specV2)
	mgrDisabled := NewManager(regV3, ManagerOptions{
		DataDir: dataDir,
		Config:  cfgDisabled,
	})
	if err := mgrDisabled.Bootstrap(ctx); err != nil {
		t.Fatalf("Bootstrap disabled: %v", err)
	}
	if mgrDisabled.LogSink("query_log").Enabled() {
		t.Fatal("expected disabled sink to report Enabled() == false")
	}
	mf3, _, err := LoadManifest(filepath.Join(dataDir, "system"))
	if err != nil || mf3.Tables["query_log"].Mode != ModeDisabled {
		t.Fatalf("manifest disabled = %+v, err=%v", mf3, err)
	}
	if err := mgrDisabled.Close(ctx); err != nil {
		t.Fatalf("Close disabled: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "system", "query_log")); err != nil {
		t.Fatalf("expected query_log dir preserved on disk when disabled: %v", err)
	}

	// 4. Corrupt the persisted directory's MANIFEST file and verify Bootstrap
	// sets it aside and recreates a fresh store without failing startup.
	if err := os.WriteFile(filepath.Join(dataDir, "system", "query_log", manifest.LocalManifestName), []byte("corrupt-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	var damagedTable, damagedAside string
	regV4 := NewRegistry()
	regV4.MustRegister(specV2)
	mgrRecover := NewManager(regV4, ManagerOptions{
		DataDir: dataDir,
		Config:  config.DefaultConfig().SystemTables,
		OnDamaged: func(table, asidePath string, _ error) {
			damagedTable = table
			damagedAside = asidePath
		},
	})
	if err := mgrRecover.Bootstrap(ctx); err != nil {
		t.Fatalf("Bootstrap recover should succeed: %v", err)
	}
	defer mgrRecover.Close(ctx)
	if damagedTable != "system.query_log" || !strings.Contains(damagedAside, ".query_log.corrupt-") {
		t.Fatalf("damaged callback = (%q, %q)", damagedTable, damagedAside)
	}
	if _, err := os.Stat(damagedAside); err != nil {
		t.Fatalf("expected set-aside directory %s to exist: %v", damagedAside, err)
	}
}

func TestEphemeralRingFallbackAndDropOnFull(t *testing.T) {
	ctx := context.Background()

	// 1. Empty DataDir automatically falls back from ModePersisted to ModeRing.
	reg := NewRegistry()
	reg.MustRegister(testLogSpec(1))
	mgr := NewManager(reg, ManagerOptions{
		DataDir: "",
		Config:  config.DefaultConfig().SystemTables,
	})
	if err := mgr.Bootstrap(ctx); err != nil {
		t.Fatalf("Bootstrap ring fallback: %v", err)
	}
	defer mgr.Close(ctx)

	sink := mgr.LogSink("query_log")
	if sink.Mode() != ModeRing {
		t.Fatalf("mode = %s, want ring", sink.Mode())
	}
	// RingCapacity is 50; write 75 rows and confirm bounded wraparound retains latest 50.
	base := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 75; i++ {
		idx := int64(i)
		sink.Append(LogRowFunc(func(w *RowWriter) {
			w.PutTimestamp(0, base.Add(time.Duration(idx)*time.Second))
			w.PutString(1, "finish")
			w.PutString(2, "q")
			w.PutInt(3, idx)
		}))
	}
	if got := sink.BufferedRows(); got != 50 {
		t.Fatalf("ring BufferedRows = %d, want 50", got)
	}
	ext, found, err := mgr.ExternalSource(ctx, "system.query_log", &ir.Scan{
		Sources: []ir.Source{{Name: "system.query_log"}},
		Out:     testLogSpec(1).IRSchema(),
	})
	if err != nil || !found {
		t.Fatalf("ExternalSource: found=%v err=%v", found, err)
	}
	irRoot := &ir.Project{
		Input: &ir.Scan{Sources: []ir.Source{{Name: "system.query_log"}}, Out: testLogSpec(1).IRSchema()},
		Names: []string{"duration_ms"},
	}
	execNode, err := irplan.Plan(&ir.Plan{Root: irRoot}, irplan.Options{Now: base})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	res, err := exec.RunExternal(ctx, ext, execNode, exec.Options{})
	if err != nil {
		t.Fatalf("RunExternal: %v", err)
	}
	if res.Rows != 50 || res.Value(0, 0).Int != 25 || res.Value(49, 0).Int != 74 {
		t.Fatalf("ring rows=%d first=%d last=%d", res.Rows, res.Value(0, 0).Int, res.Value(49, 0).Int)
	}

	// 2. Persisted buffer saturation under stalled disk I/O drops non-blockingly
	// and increments dropped_rows while keeping buffered_rows bounded.
	var dropCount atomic.Int64
	ioGate := make(chan struct{})
	satSink := newLogSink(testLogSpec(1), sinkConfig{
		mode:           ModePersisted,
		store:          nil,
		flushInterval:  time.Hour,
		flushBatchRows: 8,
		maxBufferRows:  16,
		onDrop: func(table string) {
			if table == "query_log" {
				dropCount.Add(1)
			}
		},
	})
	satSink.testFlushGate = ioGate
	defer func() {
		select {
		case <-ioGate:
		default:
			close(ioGate)
		}
		_ = satSink.Close(ctx)
	}()
	for i := 0; i < 40; i++ {
		satSink.Append(LogRowFunc(func(w *RowWriter) {
			w.PutTimestamp(0, base)
			w.PutString(1, "finish")
			w.PutString(2, "SELECT 1")
			w.PutInt(3, 1)
		}))
	}
	if satSink.BufferedRows() != 16 {
		t.Fatalf("saturated BufferedRows = %d, want 16", satSink.BufferedRows())
	}
	if satSink.DroppedRows() != 24 || dropCount.Load() != 24 {
		t.Fatalf("DroppedRows = %d (cb=%d), want 24", satSink.DroppedRows(), dropCount.Load())
	}
	close(ioGate)
	if err := satSink.Flush(ctx); err != nil {
		t.Fatalf("satSink.Flush after unblocking I/O: %v", err)
	}
	if satSink.BufferedRows() != 0 {
		t.Fatalf("BufferedRows after unblock+Flush = %d, want 0", satSink.BufferedRows())
	}
}

func TestVirtualSecretMaskingPushdownAndMemoryBudget(t *testing.T) {
	ctx := context.Background()
	reg := NewRegistry()
	spec := TableSpec{
		Name:          "secrets_test",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeAdmin,
		Description:   "Test virtual table",
		Columns: []ColumnSpec{
			{Name: "key", Kind: vec.KindString},
			{Name: "secret_val", Kind: vec.KindString, Secret: true},
			{Name: "payload", Kind: vec.KindString},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			flt := ExtractStringFilter(req.Prune, "key")
			b := NewBatchBuilder(TableSpec{
				Name: "secrets_test",
				Columns: []ColumnSpec{
					{Name: "key", Kind: vec.KindString},
					{Name: "secret_val", Kind: vec.KindString, Secret: true},
					{Name: "payload", Kind: vec.KindString},
				},
			}, req, 64, emit)
			defer b.Close()

			for _, k := range []string{"alpha", "beta"} {
				if !flt.Matches(k) {
					continue
				}
				b.PutString(0, k)
				b.PutString(1, "raw-credential")
				b.PutString(2, strings.Repeat("x", 1024))
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}
	reg.MustRegister(spec)
	mgr := NewManager(reg, ManagerOptions{})
	if err := mgr.Bootstrap(ctx); err != nil {
		t.Fatal(err)
	}
	defer mgr.Close(ctx)

	// Pushdown + Secret masking verification.
	pruneExpr := &ir.Binary{
		Op: ir.OpEq,
		L:  &ir.FieldRef{Name: "key", T: ir.String},
		R:  ir.StringLit("alpha"),
		T:  ir.Bool,
	}
	scanNode := &ir.Scan{
		Sources: []ir.Source{{Name: "system.secrets_test"}},
		Prune:   []ir.Expr{pruneExpr},
		Out:     spec.IRSchema(),
	}
	ext, _, err := mgr.ExternalSource(ctx, "system.secrets_test", scanNode)
	if err != nil {
		t.Fatal(err)
	}
	execNode, err := irplan.Plan(&ir.Plan{Root: &ir.Project{Input: scanNode, Names: []string{"key", "secret_val"}}}, irplan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.RunExternal(ctx, ext, execNode, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 1 || string(res.Value(0, 0).Bytes) != "alpha" || string(res.Value(0, 1).Bytes) != config.RedactedSecret {
		t.Fatalf("got rows=%d key=%q secret=%q", res.Rows, res.Value(0, 0).Bytes, res.Value(0, 1).Bytes)
	}

	// Strict memory budget cap fails cleanly rather than allocating unboundedly.
	smallBudget := mem.NewBudget(512, nil)
	fullScan := &ir.Scan{Sources: []ir.Source{{Name: "system.secrets_test"}}, Out: spec.IRSchema()}
	extFull, _, _ := mgr.ExternalSource(ctx, "system.secrets_test", fullScan)
	fullExec, _ := irplan.Plan(&ir.Plan{Root: &ir.Project{Input: fullScan, Names: []string{"key", "payload"}}}, irplan.Options{})
	if _, err := exec.RunExternal(mem.WithBudget(ctx, smallBudget), extFull, fullExec, exec.Options{Budget: smallBudget}); err == nil {
		t.Fatal("expected tiny 512B budget to reject 2KiB virtual scan")
	}
}

func TestPersistedStoreS3PrimaryFlushAndReopen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()
	l1, err := cache.NewL1(cache.L1Config{MaxBytes: 8 << 20})
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer l1.Close()

	now := time.Now().UTC().Truncate(24 * time.Hour).Add(-time.Hour)
	spec := testLogSpec(1)

	openMgr := func(dataDir string) *Manager {
		reg := NewRegistry()
		reg.MustRegister(spec)
		mgr := NewManager(reg, ManagerOptions{
			DataDir:      dataDir,
			Config:       config.DefaultConfig().SystemTables,
			StorageMode:  colstore.StorageModeS3Primary,
			ObjStore:     ms,
			ObjPrefix:    "cluster-a",
			L1Cache:      l1,
			WriteThrough: true,
		})
		if berr := mgr.Bootstrap(ctx); berr != nil {
			t.Fatalf("Bootstrap(%s): %v", dataDir, berr)
		}

		return mgr
	}

	readRows := func(mgr *Manager) int {
		snap, hasSnap, serr := mgr.Snapshot(ctx, "system.query_log")
		if serr != nil || !hasSnap {
			t.Fatalf("Snapshot: has=%v err=%v", hasSnap, serr)
		}
		defer snap.Release()
		scan := &ir.Scan{Sources: []ir.Source{{Name: "system.query_log"}}, Out: spec.IRSchema()}
		planNode, perr := irplan.Plan(&ir.Plan{Root: &ir.Project{Input: scan, Names: []string{"query", "duration_ms"}}}, irplan.Options{})
		if perr != nil {
			t.Fatalf("irplan.Plan: %v", perr)
		}
		res, rerr := exec.Run(ctx, snap, planNode, exec.Options{})
		if rerr != nil {
			t.Fatalf("exec.Run: %v", rerr)
		}

		return res.Rows
	}

	mgr1 := openMgr(t.TempDir())
	sink := mgr1.LogSink("system.query_log")
	for idx := range 3 {
		if !sink.Append(LogRowFunc(func(w *RowWriter) {
			w.PutTimestamp(0, now.Add(time.Duration(idx)*time.Second))
			w.PutString(1, "finish")
			w.PutString(2, "SELECT count(*) FROM logs")
			w.PutInt(3, int64(10+idx))
		})) {
			t.Fatalf("Append %d returned false", idx)
		}
	}
	if err := mgr1.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := readRows(mgr1); got != 3 {
		t.Fatalf("rows after Flush in s3_primary = %d, want 3", got)
	}
	if err := mgr1.Close(ctx); err != nil {
		t.Fatalf("Close mgr1: %v", err)
	}

	// Reopen on a brand-new stateless DataDir backed by the same object store.
	mgr2 := openMgr(t.TempDir())
	defer mgr2.Close(ctx)
	if got := readRows(mgr2); got != 3 {
		t.Fatalf("rows after stateless reopen in s3_primary = %d, want 3", got)
	}
}
