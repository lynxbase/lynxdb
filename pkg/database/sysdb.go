package database

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/sysdb"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ErrSystemFlushForbidden is returned when a non-admin principal executes SYSTEM FLUSH LOGS.
var ErrSystemFlushForbidden = errors.New("database: SYSTEM FLUSH LOGS requires admin scope")

type directQueryProc struct {
	id        string
	dialect   string
	keyID     string
	query     string
	started   time.Time
	queueWait time.Duration
	budget    *mem.Budget
	ioStats   *objstore.IOStats
}

type directProcTracker struct {
	mu   sync.RWMutex
	byID map[string]*directQueryProc
}

func (t *directProcTracker) add(p *directQueryProc) {
	t.mu.Lock()
	if t.byID == nil {
		t.byID = make(map[string]*directQueryProc)
	}
	t.byID[p.id] = p
	t.mu.Unlock()
}

func (t *directProcTracker) remove(id string) {
	t.mu.Lock()
	delete(t.byID, id)
	t.mu.Unlock()
}

func (t *directProcTracker) list() []sysdb.ProcessInfo {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if len(t.byID) == 0 {
		return nil
	}
	now := time.Now()
	out := make([]sysdb.ProcessInfo, 0, len(t.byID))
	for _, p := range t.byID {
		var memUsed, memPeak int64
		if p.budget != nil {
			memUsed = p.budget.Used()
			memPeak = p.budget.Peak()
		}
		var bytesRead int64
		if p.ioStats != nil {
			bytesRead = p.ioStats.Snapshot().S3BytesFetched
		}
		out = append(out, sysdb.ProcessInfo{
			QueryID:         p.id,
			Kind:            "query",
			Dialect:         p.dialect,
			State:           "running",
			KeyID:           p.keyID,
			StartedAt:       p.started,
			ElapsedMs:       max(int64(0), now.Sub(p.started).Milliseconds()),
			QueueWaitMs:     p.queueWait.Milliseconds(),
			MemoryBytes:     memUsed,
			PeakMemoryBytes: memPeak,
			BytesRead:       bytesRead,
			Query:           p.query,
		})
	}

	return out
}

// combinedWriteObserver forwards WriteObserver and ColdCompactionObserver calls
// to base while streaming PartLifecycleEvents into system.part_log.
type combinedWriteObserver struct {
	base colstore.WriteObserver
	db   *DB
}

func (o *combinedWriteObserver) ObserveFlush(elapsed time.Duration) {
	if o.base != nil {
		o.base.ObserveFlush(elapsed)
	}
}

func (o *combinedWriteObserver) ObserveMerge(elapsed time.Duration, inputBytes, outputBytes int64) {
	if o.base != nil {
		o.base.ObserveMerge(elapsed, inputBytes, outputBytes)
	}
}

func (o *combinedWriteObserver) ObserveColdCompaction(partsSkipped int, coldBytesRead int64) {
	if co, ok := o.base.(colstore.ColdCompactionObserver); ok {
		co.ObserveColdCompaction(partsSkipped, coldBytesRead)
	}
}

func (o *combinedWriteObserver) ObservePartEvent(ev colstore.PartLifecycleEvent) {
	if o.db == nil || auth.IsSystemIndex(ev.Table) {
		return
	}
	sink := o.db.sysLogSink("part_log")
	if sink == nil || !sink.Enabled() {
		return
	}
	row := sysdb.PartLogRow{
		Time:            ev.Time,
		EventType:       ev.EventType,
		Table:           ev.Table,
		Partition:       ev.Partition,
		PartID:          ev.PartID,
		MergedFrom:      ev.MergedFrom,
		Rows:            ev.Rows,
		BytesOnDisk:     ev.BytesOnDisk,
		DurationMs:      ev.DurationMs,
		PeakMemoryBytes: ev.PeakMemoryBytes,
		Error:           ev.Error,
	}
	sysdb.AppendPartLog(sink, &row)
}

// sysErrorSlogHandler mirrors Error-level structured log records (including
// panicerr reports and damaged-part events) into system.error_log while passing
// all records through to inner unchanged.
type sysErrorSlogHandler struct {
	inner     slog.Handler
	db        *DB
	component string
}

func (h *sysErrorSlogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *sysErrorSlogHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError && h.db != nil {
		sink := h.db.sysLogSink("error_log")
		if sink != nil && sink.Enabled() {
			lvl := "error"
			comp := h.component
			if comp == "" {
				comp = "database"
			}
			var code, panicVal, stackStr, errAttr string
			r.Attrs(func(a slog.Attr) bool {
				switch a.Key {
				case "panic":
					lvl = "panic"
					panicVal = a.Value.String()
				case "stack":
					stackStr = a.Value.String()
				case "error_code", "code":
					code = a.Value.String()
				case "component":
					comp = a.Value.String()
				case "error":
					errAttr = a.Value.String()
				}

				return true
			})
			msg := r.Message
			if panicVal != "" {
				msg = msg + ": " + panicVal
			} else if errAttr != "" && !strings.Contains(msg, errAttr) {
				msg = msg + ": " + errAttr
			}
			row := sysdb.ErrorLogRow{
				Time:      r.Time.UTC(),
				Level:     lvl,
				Component: comp,
				ErrorCode: code,
				Message:   msg,
				StackHash: sysdb.StackHash([]byte(stackStr)),
			}
			sysdb.AppendErrorLog(sink, &row)
		}
	}

	return h.inner.Handle(ctx, r)
}

func (h *sysErrorSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	comp := h.component
	for _, a := range attrs {
		if a.Key == "component" {
			comp = a.Value.String()
		}
	}

	return &sysErrorSlogHandler{
		inner:     h.inner.WithAttrs(attrs),
		db:        h.db,
		component: comp,
	}
}

func (h *sysErrorSlogHandler) WithGroup(name string) slog.Handler {
	return &sysErrorSlogHandler{
		inner:     h.inner.WithGroup(name),
		db:        h.db,
		component: h.component,
	}
}

func (db *DB) initSysDB() error {
	src := &sysdb.DataSources{
		StartedAt:        db.startedAt,
		RootPool:         db.cfg.RootPool,
		L1Cache:          db.cfg.L1Cache,
		NVMeCache:        db.cfg.NVMeCache,
		ResultCacheStats: db.ResultCacheStats,
		ListTableNames:   db.core.Names,
		UnavailableTables: func() []string {
			unavail := db.core.UnavailableIndexes()
			if len(unavail) == 0 {
				return nil
			}
			out := make([]string, len(unavail))
			for i, u := range unavail {
				out[i] = u.Name
			}

			return out
		},
		TableSummary: db.sysTableSummary,
		TableColumns: db.sysTableColumns,
		TableParts: func(name string, wantActive, wantInactive, wantFilters, wantCreatedAt bool) ([]colstore.PartDiag, bool) {
			return db.core.PartsDiag(name, wantActive, wantInactive, wantFilters, wantCreatedAt)
		},
		Processes:    db.sysProcesses,
		Disks:        db.sysDisks,
		BaseMetrics:  db.sysBaseMetrics,
		HealthTotals: db.sysHealthTotals,
		Manager:      func() *sysdb.Manager { return db.sysMgr.Load() },
	}
	db.sysSources.Store(src)

	reg := sysdb.NewRegistry()
	sysdb.RegisterBuiltinTables(reg, src)
	if db.cfg.RegisterSystemTables != nil {
		db.cfg.RegisterSystemTables(reg)
	}

	var (
		objPrefix    string
		uploadPool   *mem.BytePool
		uploadFileFn colstore.UploadFileFunc
	)
	if db.cfg.Catalog != nil {
		objPrefix = strings.TrimSuffix(db.cfg.Catalog.IndexPrefix(""), "indexes/")
	}
	if db.cfg.RootPool != nil {
		uploadPool = db.cfg.RootPool.Merge
	}
	if db.storageIOBudget != nil {
		uploadFileFn = db.storageIOBudget.UploadPartFile
	}

	mgr := sysdb.NewManager(reg, sysdb.ManagerOptions{
		DataDir:         db.cfg.DataDir,
		Config:          db.cfg.SystemTables,
		RootPool:        db.cfg.RootPool,
		IngestBudget:    db.ingestBudget,
		MergeBudget:     db.mergeBudget,
		StorageMode:     db.cfg.StorageMode,
		ObjStore:        db.cfg.ObjStore,
		ObjPrefix:       objPrefix,
		L1Cache:         db.cfg.L1Cache,
		NVMeCache:       db.cfg.NVMeCache,
		WriteThrough:    db.cfg.WriteThrough,
		StagingMaxBytes: db.cfg.StagingMaxBytes,
		GCGracePeriod:   db.cfg.GCGracePeriod,
		UploadPool:      uploadPool,
		UploadFile:      uploadFileFn,
		Logger:          db.log,
		OnDamaged: func(table, asidePath string, err error) {
			db.RecordSystemError("error", "sysdb", "DAMAGED_SYSTEM_TABLE",
				fmt.Sprintf("system table %s damaged at startup (set aside to %s): %v", table, asidePath, err), nil)
		},
	})
	if err := mgr.Bootstrap(context.Background()); err != nil {
		return err
	}
	db.sysMgr.Store(mgr)
	db.core.SetSystemTables(mgr)

	if tblCfg, ok := db.cfg.SystemTables.Tables["query_log"]; ok && tblCfg.LogQueriesMinMs > 0 {
		db.logQueriesMinMs.Store(tblCfg.LogQueriesMinMs)
	}

	collectInterval := 10 * time.Second
	if tblCfg, ok := db.cfg.SystemTables.Tables["metric_log"]; ok && tblCfg.CollectInterval.Duration() > 0 {
		collectInterval = tblCfg.CollectInterval.Duration()
	}
	if metricSink := mgr.LogSink("metric_log"); metricSink != nil && metricSink.Enabled() {
		sampler := sysdb.NewMetricSampler(src)
		mgr.StartSampler(collectInterval, func(now time.Time) {
			sampler.SampleOnce(now, metricSink)
		})
	}

	return nil
}

// SystemTables returns the database's system.* table manager.
func (db *DB) SystemTables() *sysdb.Manager {
	if db == nil {
		return nil
	}

	return db.sysMgr.Load()
}

// SystemDataSources returns the live DataSources hub backing virtual system.* tables.
func (db *DB) SystemDataSources() *sysdb.DataSources {
	if db == nil {
		return nil
	}

	return db.sysSources.Load()
}

// FlushSystemLogs synchronously flushes all persisted system.* log buffers.
func (db *DB) FlushSystemLogs(ctx context.Context) error {
	if db == nil {
		return nil
	}
	mgr := db.sysMgr.Load()
	if mgr == nil {
		return nil
	}

	return mgr.Flush(ctx)
}

// RecordSystemError appends a structured error or panic entry to system.error_log.
func (db *DB) RecordSystemError(level, component, code, message string, stack []byte) {
	sink := db.sysLogSink("error_log")
	if sink == nil || !sink.Enabled() {
		return
	}
	if level != "panic" {
		level = "error"
	}
	row := sysdb.ErrorLogRow{
		Time:      time.Now().UTC(),
		Level:     level,
		Component: component,
		ErrorCode: code,
		Message:   message,
		StackHash: sysdb.StackHash(stack),
	}
	sysdb.AppendErrorLog(sink, &row)
}

// RecordIngestLog appends a batch ingestion outcome row to system.ingest_log.
func (db *DB) RecordIngestLog(row sysdb.IngestLogRow) {
	sink := db.sysLogSink("ingest_log")
	if sink == nil || !sink.Enabled() {
		return
	}
	if row.Time.IsZero() {
		row.Time = time.Now().UTC()
	}
	sysdb.AppendIngestLog(sink, &row)
}

func (db *DB) sysLogSink(name string) *sysdb.LogSink {
	if db == nil {
		return nil
	}
	mgr := db.sysMgr.Load()
	if mgr == nil {
		return nil
	}

	return mgr.LogSink(name)
}

func (db *DB) sysTableSummary(name string, wantSnapshotExtras bool) (sysdb.UserTableSummary, bool) {
	mode := db.cfg.StorageMode.String()
	st, ok := db.core.Index(name)
	if !ok {
		for _, u := range db.core.UnavailableIndexes() {
			if u.Name == name {
				return sysdb.UserTableSummary{
					Name:        name,
					StorageMode: mode,
					Status:      "unavailable",
				}, true
			}
		}

		return sysdb.UserTableSummary{}, false
	}

	var retStr string
	if st.Retention > 0 {
		retStr = config.Duration(st.Retention).String()
	}
	var retBytes int64
	if st.Settings.RetentionSize != nil {
		retBytes = *st.Settings.RetentionSize
	}
	partDict := db.cfg.PartDictionary
	if st.Settings.PartDictionary != nil {
		partDict = *st.Settings.PartDictionary
	}
	wordIdx := !db.cfg.NoWordIndex
	if st.Settings.WordIndex != nil {
		wordIdx = *st.Settings.WordIndex
	}
	ngramFlt := !db.cfg.NoNgramFilter
	if st.Settings.NgramFilter != nil {
		ngramFlt = *st.Settings.NgramFilter
	}

	var uncompressedBytes, partitionsCount int64
	if wantSnapshotExtras {
		if snap, hasSnap := db.core.Snapshot(name); hasSnap {
			parts := snap.Parts()
			partIDs := make(map[int64]struct{}, len(parts))
			for _, h := range parts {
				if h.Entry.RawBytes > 0 {
					uncompressedBytes += int64(h.Entry.RawBytes)
				} else if p, lease, ok := h.TryPin(); ok {
					uncompressedBytes += int64(p.RawBytes)
					lease.Release()
				}
				partIDs[h.Partition] = struct{}{}
			}
			partitionsCount = int64(len(partIDs))
			snap.Release()
		}
	}

	return sysdb.UserTableSummary{
		Name:              st.Name,
		StorageMode:       mode,
		Status:            "ready",
		TotalRows:         int64(st.Rows),
		TotalBytes:        st.Bytes,
		UncompressedBytes: uncompressedBytes,
		FilterBytes:       st.FilterBytes,
		NgramBytes:        st.NgramBytes,
		PartsCount:        int64(st.Parts),
		PartitionsCount:   partitionsCount,
		MinTime:           st.First,
		MaxTime:           st.Last,
		Retention:         retStr,
		RetentionBytes:    retBytes,
		SortKey:           strings.Join(st.Settings.SortKey, ","),
		PartDictionary:    partDict,
		WordIndex:         wordIdx,
		NgramFilter:       ngramFlt,
	}, true
}

func (db *DB) sysTableColumns(name string) ([]sysdb.UserColumnInfo, bool, error) {
	u, settings, ok, err := db.core.OpenPartsUsage(name)
	if err != nil || !ok {
		return nil, ok, err
	}

	type colAcc struct {
		kinds          uint8
		values         uint64
		compressed     int64
		uncompressed   int64
		hasDict        bool
		hasWordIndex   bool
		hasNgramFilter bool
		hasNullKind    bool
	}
	accByPath := make(map[string]*colAcc, len(u.Columns)+1)
	for ck, cu := range u.Columns {
		if ck.Path == shred.RestPath || ck.Path == ir.TimeColumn {
			continue
		}
		a := accByPath[ck.Path]
		if a == nil {
			a = &colAcc{}
			accByPath[ck.Path] = a
		}
		if ck.Kind == vec.KindNull {
			a.hasNullKind = true
		} else {
			a.kinds |= 1 << ck.Kind
		}
		a.values += cu.Values
		comp := cu.ChunkBytes + cu.DirectoryBytes + cu.FilterBytes
		if cu.Dictionary != nil {
			comp += cu.Dictionary.Bytes
			a.hasDict = true
		}
		a.compressed += comp
		a.uncompressed += estimateColumnUncompressedBytes(ck.Kind, cu)
		if cu.Encodings["dict"] != nil || cu.Encodings["shared"] != nil || cu.Encodings["shared_residual"] != nil {
			a.hasDict = true
		}
		if cu.HasWordIndex {
			a.hasWordIndex = true
		}
		if cu.NgramBytes > 0 {
			a.hasNgramFilter = true
		}
	}

	var out []sysdb.UserColumnInfo
	// Include _time primary timestamp column when the index holds committed rows.
	if timeCU := u.Columns[part.ColumnKey{Path: ir.TimeColumn, Kind: vec.KindInt}]; timeCU != nil || u.Rows > 0 {
		var comp int64
		if timeCU != nil {
			comp = timeCU.ChunkBytes + timeCU.DirectoryBytes + timeCU.FilterBytes
		}
		out = append(out, sysdb.UserColumnInfo{
			Table:             name,
			Name:              ir.TimeColumn,
			Type:              "timestamp",
			Nullable:          false,
			CompressedBytes:   comp,
			UncompressedBytes: int64(u.Rows) * 8,
			InSortKey:         true,
		})
	}

	paths := make([]string, 0, len(accByPath))
	for p := range accByPath {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	for _, p := range paths {
		a := accByPath[p]
		out = append(out, sysdb.UserColumnInfo{
			Table:             name,
			Name:              p,
			Type:              columnKindLabel(a.kinds),
			Nullable:          a.hasNullKind || a.values < u.Rows,
			CompressedBytes:   a.compressed,
			UncompressedBytes: a.uncompressed,
			HasDict:           a.hasDict,
			HasWordIndex:      a.hasWordIndex,
			HasNgramFilter:    a.hasNgramFilter,
			InSortKey:         slices.Contains(settings.SortKey, p),
		})
	}

	return out, true, nil
}

func estimateColumnUncompressedBytes(kind vec.Kind, cu *part.ColumnUsage) int64 {
	if cu == nil {
		return 0
	}
	switch kind {
	case vec.KindInt, vec.KindFloat:
		return int64(cu.Values) * 8
	case vec.KindBool:
		return int64(cu.Values)
	case vec.KindString, vec.KindVariant:
		if cu.Dictionary != nil && cu.Dictionary.FlatBytes > 0 {
			return int64(cu.Dictionary.FlatBytes)
		}
		return max(cu.ChunkBytes, int64(cu.Values)*16)
	default:
		return cu.ChunkBytes
	}
}

func columnKindLabel(mask uint8) string {
	switch mask {
	case 0:
		return "null"
	case 1 << vec.KindBool:
		return "bool"
	case 1 << vec.KindInt:
		return "int"
	case 1 << vec.KindFloat:
		return "float"
	case (1 << vec.KindInt) | (1 << vec.KindFloat):
		return "float"
	case 1 << vec.KindString:
		return "string"
	case 1 << vec.KindVariant:
		return "variant"
	default:
		return "variant"
	}
}

func (db *DB) sysProcesses() []sysdb.ProcessInfo {
	var out []sysdb.ProcessInfo
	now := time.Now()

	for _, j := range db.Jobs() {
		st := j.Status()
		switch st.State {
		case JobQueued, JobRunning, JobCanceling:
		default:
			continue
		}
		dialect := j.Dialect
		if dialect == "" {
			dialect = "ppl"
		}
		var bytesRead int64
		if ioSt := j.IOStats(); ioSt != nil {
			bytesRead = ioSt.Snapshot().S3BytesFetched
		}
		out = append(out, sysdb.ProcessInfo{
			QueryID:         st.ID,
			Kind:            "query",
			Dialect:         dialect,
			State:           string(st.State),
			KeyID:           st.KeyID,
			StartedAt:       st.Started,
			ElapsedMs:       st.Elapsed.Milliseconds(),
			QueueWaitMs:     st.QueueWait.Milliseconds(),
			MemoryBytes:     j.MemoryUsed(),
			PeakMemoryBytes: j.MemoryPeak(),
			RowsRead:        int64(st.Rows),
			BytesRead:       bytesRead,
			Query:           st.Query,
		})
	}

	out = append(out, db.directProcs.list()...)

	for _, sj := range db.StorageJobs() {
		st := sj.Status()
		switch st.State {
		case JobQueued, JobRunning, JobCanceling:
		default:
			continue
		}
		out = append(out, sysdb.ProcessInfo{
			QueryID:   st.ID,
			Kind:      string(st.Kind),
			Dialect:   "internal",
			State:     string(st.State),
			StartedAt: st.Started,
			ElapsedMs: max(int64(0), now.Sub(st.Started).Milliseconds()),
			RowsRead:  int64(st.Progress.PartsCopied + st.Progress.PartsReused),
			BytesRead: st.Progress.BytesCopied + st.Progress.BytesReused,
			Query:     string(st.Kind),
		})
	}

	return out
}

func (db *DB) sysDisks() []sysdb.DiskVolumeInfo {
	var out []sysdb.DiskVolumeInfo
	dataPath := db.cfg.DataDir
	if dataPath == "" {
		dataPath = db.core.Dir()
	}
	out = append(out, sysdb.StatLocalVolume("data", dataPath, db.pressure.Load() != nil))

	if db.cfg.ColdLocalDir != "" {
		coldRO := db.coldLowSpace.Load() || db.core.HasUnavailableColdVolume()
		out = append(out, sysdb.StatLocalVolume("cold_local", db.cfg.ColdLocalDir, coldRO))
	}
	if db.spillStore != nil {
		sp := sysdb.StatLocalVolume("spill", db.spillStore.Dir(), false)
		if db.spillQuota != nil && db.spillQuota.Limit() > 0 {
			sp.UsedBytes = db.spillQuota.Used()
		}
		out = append(out, sp)
	}
	if db.cfg.NVMeCache != nil && db.cfg.NVMeCache.Dir() != "" {
		nv := sysdb.StatLocalVolume("nvme_cache", db.cfg.NVMeCache.Dir(), false)
		st := db.cfg.NVMeCache.Stats()
		nv.UsedBytes = st.StreamBytes[0] + st.StreamBytes[1]
		out = append(out, nv)
	}
	if db.cfg.ObjStore != nil {
		uri := "s3://"
		if bi, ok := objstore.UnwrapStore(db.cfg.ObjStore).(objstore.BucketInfo); ok && bi.BucketName() != "" {
			uri = "s3://" + bi.BucketName()
		}
		var s3Used int64
		for _, st := range db.core.Stats() {
			s3Used += st.S3Bytes
		}
		healthy := db.cfg.CircuitBreaker == nil || !db.cfg.CircuitBreaker.IsOpen()
		out = append(out, sysdb.DiskVolumeInfo{
			Name:      "s3",
			Type:      "s3",
			PathOrURI: uri,
			UsedBytes: s3Used,
			ReadOnly:  !healthy,
			Healthy:   healthy,
		})
	}

	return out
}

func (db *DB) sysBaseMetrics() []sysdb.MetricSample {
	var mstats runtime.MemStats
	runtime.ReadMemStats(&mstats)
	out := []sysdb.MetricSample{
		{Metric: "lynxdb_queries_active", Value: float64(db.ActiveQueries()), Type: "gauge", Unit: "queries", Description: "Currently executing queries"},
		{Metric: "lynxdb_queries_queued", Value: float64(db.QueuedQueries()), Type: "gauge", Unit: "queries", Description: "Queries waiting in admission queue"},
		{Metric: "go_memstats_alloc_bytes", Value: float64(mstats.HeapAlloc), Type: "gauge", Unit: "bytes", Description: "Number of bytes allocated in heap and currently in use"},
		{Metric: "go_goroutines", Value: float64(runtime.NumGoroutine()), Type: "gauge", Unit: "goroutines", Description: "Number of goroutines that currently exist"},
	}
	if rp := db.cfg.RootPool; rp != nil {
		for _, p := range rp.Pools() {
			lbl := `{pool="` + p.Name() + `"}`
			out = append(out,
				sysdb.MetricSample{Metric: "lynxdb_memory_pool_used_bytes" + lbl, Value: float64(p.Used()), Type: "gauge", Unit: "bytes", Description: "Bytes currently reserved in memory pool"},
				sysdb.MetricSample{Metric: "lynxdb_memory_pool_limit_bytes" + lbl, Value: float64(p.Limit()), Type: "gauge", Unit: "bytes", Description: "Hard byte limit configured on memory pool"},
				sysdb.MetricSample{Metric: "lynxdb_memory_pool_rejections_total" + lbl, Value: float64(p.Rejections()), Type: "counter", Unit: "rejections", Description: "Failed reservation attempts on memory pool"},
			)
		}
	}
	if mgr := db.sysMgr.Load(); mgr != nil {
		for _, st := range mgr.TableStatuses() {
			if st.Mode == sysdb.ModeVirtual {
				continue
			}
			lbl := `{table="` + st.Name + `"}`
			out = append(out, sysdb.MetricSample{
				Metric:      "lynxdb_system_table_dropped_rows_total" + lbl,
				Value:       float64(st.DroppedRows),
				Type:        "counter",
				Unit:        "rows",
				Description: "Total system log table rows dropped due to full buffers",
			})
		}
	}

	return out
}

func (db *DB) sysHealthTotals() sysdb.HealthTotals {
	var ingested int64
	for _, st := range db.core.Stats() {
		ingested += st.Ingested.Events
	}
	var s3Gets, s3Puts int64
	if db.cfg.ObjStore != nil {
		if mp, ok := db.cfg.ObjStore.(objstore.MetricsProvider); ok {
			snap := mp.MetricsSnapshot()
			for cls := range snap.S3Gets {
				for status := range snap.S3Gets[cls] {
					s3Gets += snap.S3Gets[cls][status]
				}
			}
			for sc := range snap.RequestDuration[objstore.StoreOpPut] {
				s3Puts += int64(snap.RequestDuration[objstore.StoreOpPut][sc].Count)
				s3Puts += int64(snap.RequestDuration[objstore.StoreOpMultipartPut][sc].Count)
			}
		}
	}

	return sysdb.HealthTotals{
		ActiveQueries:   int64(db.ActiveQueries()),
		QueuedQueries:   int64(db.QueuedQueries()),
		IngestRowsTotal: ingested,
		S3GetsTotal:     s3Gets,
		S3PutsTotal:     s3Puts,
	}
}

func (db *DB) shouldLogQuery(opts QueryOptions, c *query.Compiled) bool {
	if db == nil || db.sysMgr.Load() == nil || c == nil {
		return false
	}
	// Negative Timeout marks internal helper probes.
	if opts.Timeout < 0 || c.SystemFlushLogs {
		return false
	}

	return true
}

func (db *DB) recordQueryStart(ctx context.Context, c *query.Compiled, opts QueryOptions, queryID string, queueWait time.Duration) {
	if !db.shouldLogQuery(opts, c) || db.logQueriesMinMs.Load() > 0 {
		return
	}
	sink := db.sysLogSink("query_log")
	if sink == nil || !sink.Enabled() {
		return
	}
	keyID := opts.KeyID
	if keyID == "" {
		if p := auth.PrincipalFromContext(ctx); p != nil {
			keyID = p.ID
		}
	}
	row := sysdb.QueryLogRow{
		Time:        time.Now().UTC(),
		EventType:   "start",
		QueryID:     queryID,
		Dialect:     c.Dialect.String(),
		KeyID:       keyID,
		Query:       c.Source,
		QueryHash:   sysdb.QueryHash(c.Source),
		Tables:      strings.Join(c.Sources, ","),
		QueueWaitMs: queueWait.Milliseconds(),
	}
	sysdb.AppendQueryLog(sink, &row)
}

func (db *DB) recordQueryFinish(
	ctx context.Context,
	c *query.Compiled,
	opts QueryOptions,
	queryID string,
	elapsed, queueWait time.Duration,
	budget *mem.Budget,
	ioStats *objstore.IOStats,
	res *columnar.Result,
	execErr error,
) {
	if !db.shouldLogQuery(opts, c) {
		return
	}
	var rowsRet int64
	var st exec.Stats
	var hasStats bool
	if res != nil {
		rowsRet = int64(res.Len())
		st, hasStats = res.Stats()
	}
	db.appendQueryFinishRow(ctx, c, opts, queryID, elapsed, queueWait, budget, ioStats, rowsRet, st, hasStats, execErr)
}

func (db *DB) recordQueryStreamFinish(
	ctx context.Context,
	c *query.Compiled,
	opts QueryOptions,
	queryID string,
	elapsed, queueWait time.Duration,
	budget *mem.Budget,
	ioStats *objstore.IOStats,
	meta columnar.StreamMeta,
	execErr error,
) {
	if !db.shouldLogQuery(opts, c) {
		return
	}
	db.appendQueryFinishRow(ctx, c, opts, queryID, elapsed, queueWait, budget, ioStats, meta.Rows, meta.Stats, meta.HasStats, execErr)
}

func (db *DB) appendQueryFinishRow(
	ctx context.Context,
	c *query.Compiled,
	opts QueryOptions,
	queryID string,
	elapsed, queueWait time.Duration,
	budget *mem.Budget,
	ioStats *objstore.IOStats,
	rowsRet int64,
	st exec.Stats,
	hasStats bool,
	execErr error,
) {
	durMs := elapsed.Milliseconds()
	if minMs := db.logQueriesMinMs.Load(); minMs > 0 && durMs < minMs {
		return
	}
	sink := db.sysLogSink("query_log")
	if sink == nil || !sink.Enabled() {
		return
	}

	keyID := opts.KeyID
	if keyID == "" {
		if p := auth.PrincipalFromContext(ctx); p != nil {
			keyID = p.ID
		}
	}

	evType := "finish"
	var errCode, errMsg string
	if execErr != nil {
		errMsg = execErr.Error()
		if errors.Is(execErr, context.Canceled) {
			evType = "canceled"
			errCode = "CANCELED"
		} else {
			evType = "exception"
			errCode = classifyQueryErrorCode(execErr)
		}
	}

	var rowsRead, bytesRead, blocksScanned, blocksPruned int64
	if hasStats {
		rowsRead = st.RowsMatched
		bytesRead = st.HeldBytes
		blocksScanned = st.Blocks
		blocksPruned = st.SkippedByKey + st.SkippedByToken + st.SkippedByTime + st.SkippedAsEmpty + st.SkippedByStats
	}
	var s3Gets, s3Bytes int64
	if ioStats == nil {
		ioStats = objstore.IOStatsFrom(ctx)
	}
	if ioStats != nil {
		snap := ioStats.Snapshot()
		s3Gets = snap.S3GetsTotal
		s3Bytes = snap.S3BytesFetched
		if s3Bytes > bytesRead {
			bytesRead = s3Bytes
		}
	}
	var peakMem, spillBytes int64
	if budget != nil {
		peakMem = budget.Peak()
		spillBytes = budget.SpilledBytes()
	}

	row := sysdb.QueryLogRow{
		Time:            time.Now().UTC(),
		EventType:       evType,
		QueryID:         queryID,
		Dialect:         c.Dialect.String(),
		KeyID:           keyID,
		Query:           c.Source,
		QueryHash:       sysdb.QueryHash(c.Source),
		Tables:          strings.Join(c.Sources, ","),
		DurationMs:      durMs,
		QueueWaitMs:     queueWait.Milliseconds(),
		RowsRead:        rowsRead,
		BytesRead:       bytesRead,
		RowsReturned:    rowsRet,
		BlocksScanned:   blocksScanned,
		BlocksPruned:    blocksPruned,
		S3Gets:          s3Gets,
		S3Bytes:         s3Bytes,
		PeakMemoryBytes: peakMem,
		SpillBytes:      spillBytes,
		ErrorCode:       errCode,
		ErrorMessage:    errMsg,
	}
	sysdb.AppendQueryLog(sink, &row)
}

func classifyQueryErrorCode(err error) string {
	var te *TimeoutError
	var le *mem.LimitError
	var ple *mem.PoolLimitError
	var qe *QueryInternalError
	switch {
	case errors.As(err, &te), errors.Is(err, context.DeadlineExceeded):
		return "QUERY_TIMEOUT"
	case errors.As(err, &le), errors.As(err, &ple):
		return "MEMORY_LIMIT_EXCEEDED"
	case errors.Is(err, columnar.ErrNoIndex):
		return "INDEX_NOT_FOUND"
	case errors.Is(err, columnar.ErrIndexUnavailable):
		return "INDEX_UNAVAILABLE"
	case errors.Is(err, ErrSystemFlushForbidden):
		return "FORBIDDEN"
	case errors.As(err, &qe):
		return "INTERNAL_ERROR"
	default:
		return "EXECUTION_ERROR"
	}
}

func (db *DB) isTimelessSystemScan(s *ir.Scan) bool {
	if db == nil || s == nil || len(s.Sources) == 0 {
		return false
	}
	mgr := db.sysMgr.Load()
	if mgr == nil {
		return false
	}
	for _, src := range s.Sources {
		if !auth.IsSystemIndex(src.Name) {
			return false
		}
		schema, ok := mgr.Schema(src.Name)
		if !ok || schema.Open {
			return false
		}
		if _, hasTime := schema.Lookup(ir.TimeColumn); hasTime {
			return false
		}
	}

	return true
}
