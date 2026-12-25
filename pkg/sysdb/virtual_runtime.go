package sysdb

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func processesSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "processes",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Currently executing queries and active background storage jobs",
		Columns: []ColumnSpec{
			{Name: "query_id", Kind: vec.KindString, Description: "Unique query or job identifier"},
			{Name: "kind", Kind: vec.KindString, Description: "Execution kind (query, load, backup, restore, compact, lake_index)"},
			{Name: "dialect", Kind: vec.KindString, Description: "Query language dialect (ppl, sql, internal)"},
			{Name: "state", Kind: vec.KindString, Description: "Execution state (queued, running, canceling)"},
			{Name: "key_id", Kind: vec.KindString, Description: "Submitting API key ID"},
			{Name: "started_at", Kind: vec.KindInt, Timestamp: true, Description: "Submission or start timestamp"},
			{Name: "elapsed_ms", Kind: vec.KindInt, Description: "Elapsed wall time in milliseconds"},
			{Name: "queue_wait_ms", Kind: vec.KindInt, Description: "Admission queue wait duration in milliseconds"},
			{Name: "memory_bytes", Kind: vec.KindInt, Description: "Current reserved memory in bytes"},
			{Name: "peak_memory_bytes", Kind: vec.KindInt, Description: "Peak reserved memory in bytes"},
			{Name: "rows_read", Kind: vec.KindInt, Description: "Rows scanned or loaded so far"},
			{Name: "bytes_read", Kind: vec.KindInt, Description: "Bytes read or fetched so far"},
			{Name: "query", Kind: vec.KindString, Description: "Query text or job target summary"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			procs := src.allProcesses()
			if len(procs) == 0 {
				return nil
			}
			isAdmin := req.IsAdmin()
			callerKeyID := req.Scope.ID

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for _, p := range procs {
				if !isAdmin && (callerKeyID == "" || p.KeyID != callerKeyID) {
					continue
				}
				b.PutString(0, p.QueryID)
				b.PutString(1, p.Kind)
				b.PutString(2, p.Dialect)
				b.PutString(3, p.State)
				b.PutString(4, p.KeyID)
				b.PutTimestamp(5, p.StartedAt)
				b.PutInt(6, p.ElapsedMs)
				b.PutInt(7, p.QueueWaitMs)
				b.PutInt(8, p.MemoryBytes)
				b.PutInt(9, p.PeakMemoryBytes)
				b.PutInt(10, p.RowsRead)
				b.PutInt(11, p.BytesRead)
				b.PutString(12, p.Query)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func memorySpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "memory",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeAdmin,
		Description:   "Live RootPool memory pool usage and limits",
		Columns: []ColumnSpec{
			{Name: "pool", Kind: vec.KindString, Description: "Memory pool name (total, ingest, merge, cache, query)"},
			{Name: "used_bytes", Kind: vec.KindInt, Description: "Currently reserved bytes"},
			{Name: "limit_bytes", Kind: vec.KindInt, Description: "Hard byte limit (0 if unlimited)"},
			{Name: "soft_limit_bytes", Kind: vec.KindInt, Description: "Soft pressure threshold in bytes"},
			{Name: "peak_bytes", Kind: vec.KindInt, Description: "Peak reserved bytes since startup"},
			{Name: "rejections_total", Kind: vec.KindInt, Description: "Cumulative failed reservation attempts"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			b := NewBatchBuilder(spec, req, 16, emit)
			defer b.Close()

			var root = src.RootPool
			type poolRow struct {
				name       string
				used       int64
				limit      int64
				soft       int64
				peak       int64
				rejections int64
			}
			var rows []poolRow
			if root == nil {
				rows = []poolRow{
					{name: "total"},
					{name: "ingest"},
					{name: "merge"},
					{name: "cache"},
					{name: "query"},
				}
			} else {
				rows = make([]poolRow, 0, 5)
				rows = append(rows, poolRow{
					name:       "total",
					used:       root.Used(),
					limit:      root.EffectiveLimit,
					soft:       root.SoftLimit(),
					peak:       root.Peak(),
					rejections: root.Rejections(),
				})
				for _, p := range root.Pools() {
					rows = append(rows, poolRow{
						name:       p.Name(),
						used:       p.Used(),
						limit:      p.Limit(),
						soft:       p.SoftLimit(),
						peak:       p.Peak(),
						rejections: p.Rejections(),
					})
				}
			}

			poolFilter := ExtractStringFilter(req.Prune, "pool")
			for _, r := range rows {
				if !poolFilter.Matches(r.name) {
					continue
				}
				b.PutString(0, r.name)
				b.PutInt(1, r.used)
				b.PutInt(2, r.limit)
				b.PutInt(3, r.soft)
				b.PutInt(4, r.peak)
				b.PutInt(5, r.rejections)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func cachesSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "caches",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeAdmin,
		Description:   "Tier-1 RAM slab, Tier-2 NVMe S3-FIFO, and query result cache statistics",
		Columns: []ColumnSpec{
			{Name: "tier", Kind: vec.KindString, Description: "Cache tier (ram_l1, nvme_l2, query_result)"},
			{Name: "used_bytes", Kind: vec.KindInt, Description: "Bytes currently occupied"},
			{Name: "limit_bytes", Kind: vec.KindInt, Description: "Configured capacity in bytes"},
			{Name: "entries", Kind: vec.KindInt, Description: "Resident block or entry count"},
			{Name: "hits", Kind: vec.KindInt, Description: "Total cache hits"},
			{Name: "misses", Kind: vec.KindInt, Description: "Total cache misses"},
			{Name: "hit_ratio", Kind: vec.KindFloat, Description: "Hit ratio in [0.0, 1.0]"},
			{Name: "evictions", Kind: vec.KindInt, Description: "Total evicted entries or blocks"},
			{Name: "singleflight_shared", Kind: vec.KindInt, Description: "Requests coalesced by singleflight deduplication"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			type cacheRow struct {
				tier      string
				used      int64
				limit     int64
				entries   int64
				hits      int64
				misses    int64
				evictions int64
				sfShared  int64
			}

			// 1. RAM L1 slab cache.
			var l1Row = cacheRow{tier: "ram_l1"}
			if src != nil && src.L1Cache != nil {
				st := src.L1Cache.Stats()
				ms := src.L1Cache.MetricsSnapshot()
				l1Row.used = st.UsedBytes
				l1Row.limit = st.MaxBytes
				l1Row.entries = st.ResidentBlocks
				for i := range st.Hits {
					l1Row.hits += st.Hits[i]
					l1Row.misses += st.Misses[i]
					l1Row.evictions += st.Evicted[i]
					l1Row.sfShared += ms.SingleflightDeduped[i]
				}
			}

			// 2. NVMe L2 S3-FIFO cache.
			var l2Row = cacheRow{tier: "nvme_l2"}
			if src != nil && src.NVMeCache != nil {
				st := src.NVMeCache.Stats()
				ms := src.NVMeCache.MetricsSnapshot()
				l2Row.used = st.StreamBytes[0] + st.StreamBytes[1]
				l2Row.limit = st.MaxDiskBytes
				l2Row.entries = st.ResidentBlocks
				for i := range st.Hits {
					l2Row.hits += st.Hits[i]
					l2Row.misses += st.Misses[i]
					l2Row.sfShared += ms.SingleflightDeduped[i]
				}
				for s := range st.Evictions {
					for q := range st.Evictions[s] {
						l2Row.evictions += st.Evictions[s][q]
					}
				}
			}

			// 3. Query result cache.
			var qrRow = cacheRow{tier: "query_result"}
			if src != nil && src.ResultCacheStats != nil {
				st := src.ResultCacheStats()
				qrRow.used = st.Bytes
				qrRow.limit = st.MaxBytes
				qrRow.entries = st.Entries
				qrRow.hits = st.Hits
				qrRow.misses = st.Misses
				qrRow.evictions = st.Evictions
			}

			b := NewBatchBuilder(spec, req, 8, emit)
			defer b.Close()

			tierFilter := ExtractStringFilter(req.Prune, "tier")
			for _, r := range []cacheRow{l1Row, l2Row, qrRow} {
				if !tierFilter.Matches(r.tier) {
					continue
				}
				var ratio float64
				if total := r.hits + r.misses; total > 0 {
					ratio = float64(r.hits) / float64(total)
				}
				b.PutString(0, r.tier)
				b.PutInt(1, r.used)
				b.PutInt(2, r.limit)
				b.PutInt(3, r.entries)
				b.PutInt(4, r.hits)
				b.PutInt(5, r.misses)
				b.PutFloat(6, ratio)
				b.PutInt(7, r.evictions)
				b.PutInt(8, r.sfShared)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func disksSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "disks",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeAdmin,
		Description:   "Configured local storage volumes and remote object stores",
		Columns: []ColumnSpec{
			{Name: "name", Kind: vec.KindString, Description: "Volume name (data, cold_local, spill, nvme_cache, s3)"},
			{Name: "type", Kind: vec.KindString, Description: "Storage backend type (local, s3)"},
			{Name: "path_or_uri", Kind: vec.KindString, Description: "Filesystem directory path or remote bucket URI"},
			{Name: "total_bytes", Kind: vec.KindInt, Description: "Total volume capacity in bytes"},
			{Name: "used_bytes", Kind: vec.KindInt, Description: "Used bytes on the volume"},
			{Name: "free_bytes", Kind: vec.KindInt, Description: "Available free bytes on the volume"},
			{Name: "read_only", Kind: vec.KindBool, Description: "Whether writes to this volume are currently blocked"},
			{Name: "healthy", Kind: vec.KindBool, Description: "Whether the volume or remote store is reachable and healthy"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			if src == nil || src.Disks == nil {
				return nil
			}
			disks := src.Disks()
			nameFilter := ExtractStringFilter(req.Prune, "name")

			b := NewBatchBuilder(spec, req, 16, emit)
			defer b.Close()

			for _, d := range disks {
				if !nameFilter.Matches(d.Name) {
					continue
				}
				b.PutString(0, d.Name)
				b.PutString(1, d.Type)
				b.PutString(2, d.PathOrURI)
				b.PutInt(3, d.TotalBytes)
				b.PutInt(4, d.UsedBytes)
				b.PutInt(5, d.FreeBytes)
				b.PutBool(6, d.ReadOnly)
				b.PutBool(7, d.Healthy)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func settingsSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "settings",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeAdmin,
		Description:   "Resolved server configuration settings with secrets redacted",
		Columns: []ColumnSpec{
			{Name: "name", Kind: vec.KindString, Description: "Dotted configuration setting name"},
			{Name: "value", Kind: vec.KindString, Description: "Effective value (credentials masked as ****)"},
			{Name: "default_value", Kind: vec.KindString, Description: "Compiled default value"},
			{Name: "source", Kind: vec.KindString, Description: "Origin of effective value (default, file, env, flag)"},
			{Name: "changed", Kind: vec.KindBool, Description: "Whether effective value differs from default_value"},
			{Name: "description", Kind: vec.KindString, Description: "Human-readable setting description"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			entries := src.resolvedSettings()
			nameFilter := ExtractStringFilter(req.Prune, "name")

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for _, e := range entries {
				if !nameFilter.Matches(e.Key) {
					continue
				}
				val := e.Value
				if (e.Secret || config.IsSecretSettingKey(e.Key)) && val != "" {
					val = config.RedactedSecret
				}
				dflt := e.DefaultValue
				if (e.Secret || config.IsSecretSettingKey(e.Key)) && dflt != "" {
					dflt = config.RedactedSecret
				}
				b.PutString(0, e.Key)
				b.PutString(1, val)
				b.PutString(2, dflt)
				b.PutString(3, e.NormalizedSource())
				b.PutBool(4, e.Changed)
				b.PutString(5, e.Description)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func metricsSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "metrics",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeAdmin,
		Description:   "Live snapshot of server counters and gauges mirroring Prometheus telemetry",
		Columns: []ColumnSpec{
			{Name: "metric", Kind: vec.KindString, Description: "Metric name (with label set when labeled)"},
			{Name: "value", Kind: vec.KindFloat, Description: "Current counter or gauge value"},
			{Name: "type", Kind: vec.KindString, Description: "Metric kind (counter, gauge)"},
			{Name: "unit", Kind: vec.KindString, Description: "Measurement unit"},
			{Name: "description", Kind: vec.KindString, Description: "Metric HELP description"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			samples := src.allMetrics()
			if len(samples) == 0 {
				return nil
			}
			metricFilter := ExtractStringFilter(req.Prune, "metric")

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for _, m := range samples {
				if !metricFilter.Matches(m.Metric) {
					continue
				}
				b.PutString(0, m.Metric)
				b.PutFloat(1, m.Value)
				b.PutString(2, m.Type)
				b.PutString(3, m.Unit)
				b.PutString(4, m.Description)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

type functionCatalogRow struct {
	name        string
	dialect     string // "both", "ppl", "sql"
	category    string // "scalar", "aggregate", "window", "table"
	description string
}

var (
	functionsOnce sync.Once
	functionsRows []functionCatalogRow
)

func buildFunctionsCatalog() []functionCatalogRow {
	functionsOnce.Do(func() {
		type key struct {
			name     string
			category string
		}
		type acc struct {
			hasPPL bool
			hasSQL bool
			desc   string
		}
		byKey := make(map[key]*acc, 256)
		upsert := func(name, cat, desc string, isPPL, isSQL bool) {
			name = strings.ToLower(strings.TrimSpace(name))
			if name == "" {
				return
			}
			k := key{name: name, category: cat}
			a := byKey[k]
			if a == nil {
				a = &acc{}
				byKey[k] = a
			}
			if isPPL {
				a.hasPPL = true
			}
			if isSQL {
				a.hasSQL = true
			}
			if a.desc == "" && desc != "" {
				a.desc = desc
			}
		}

		// 1. Seed canonical IR functions from pkg/ir/funcs_catalog.go.
		irByName := make(map[string]*ir.Func)
		for _, f := range ir.Funcs() {
			irByName[f.Name] = f
			cat := "scalar"
			switch f.Kind {
			case ir.AggregateFunc:
				cat = "aggregate"
			case ir.WindowFunc:
				cat = "window"
			}
			// Canonical IR functions are resolved by dialect catalogs below;
			// include any IR function directly if neither frontend aliases it away.
			upsert(f.Name, cat, f.Doc, false, false)
		}

		// 2. PPL scalar, aggregate, and window functions.
		for _, pf := range ppl.ScalarFunctions() {
			if pf.Unsupported != "" {
				continue
			}
			desc := pf.Lowering
			if pf.IR != "" {
				if f := irByName[pf.IR]; f != nil && f.Doc != "" {
					desc = f.Doc
				}
			}
			upsert(pf.Name, "scalar", desc, true, false)
		}
		for _, pa := range ppl.AggregateFunctions() {
			if pa.Unsupported != "" {
				continue
			}
			cat := "aggregate"
			desc := pa.Note
			if pa.IR != "" {
				if f := irByName[pa.IR]; f != nil {
					if f.Kind == ir.WindowFunc {
						cat = "window"
					}
					if f.Doc != "" {
						desc = f.Doc
					}
				}
			}
			upsert(pa.Name, cat, desc, true, false)
		}
		// PPL window-only functions (eventstats/streamstats window functions in ir.Funcs).
		for _, f := range ir.Funcs() {
			if f.Kind == ir.WindowFunc {
				upsert(f.Name, "window", f.Doc, true, false)
			}
		}

		// 3. SQL scalar, aggregate, window, and table functions.
		for _, sf := range sql.Functions() {
			desc := sf.Description
			if desc == "" && sf.IR != "" {
				if f := irByName[sf.IR]; f != nil {
					desc = f.Doc
				}
			}
			upsert(sf.Name, sf.Category, desc, false, true)
		}

		rows := make([]functionCatalogRow, 0, len(byKey))
		for k, a := range byKey {
			if !a.hasPPL && !a.hasSQL {
				continue
			}
			dialect := "both"
			switch {
			case a.hasPPL && !a.hasSQL:
				dialect = "ppl"
			case !a.hasPPL && a.hasSQL:
				dialect = "sql"
			}
			rows = append(rows, functionCatalogRow{
				name:        k.name,
				dialect:     dialect,
				category:    k.category,
				description: a.desc,
			})
		}
		slices.SortFunc(rows, func(a, b functionCatalogRow) int {
			if c := strings.Compare(a.name, b.name); c != 0 {
				return c
			}
			return strings.Compare(a.category, b.category)
		})
		functionsRows = rows
	})

	return functionsRows
}

func functionsSpec() TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "functions",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Registered PPL and SQL scalar, aggregate, window, and table functions",
		Columns: []ColumnSpec{
			{Name: "name", Kind: vec.KindString, Description: "Function name"},
			{Name: "dialect", Kind: vec.KindString, Description: "Supported dialect (both, ppl, sql)"},
			{Name: "category", Kind: vec.KindString, Description: "Function category (scalar, aggregate, window, table)"},
			{Name: "description", Kind: vec.KindString, Description: "Function summary"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			rows := buildFunctionsCatalog()
			nameFilter := ExtractStringFilter(req.Prune, "name")
			catFilter := ExtractStringFilter(req.Prune, "category")

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for _, r := range rows {
				if !nameFilter.Matches(r.name) || !catFilter.Matches(r.category) {
					continue
				}
				b.PutString(0, r.name)
				b.PutString(1, r.dialect)
				b.PutString(2, r.category)
				b.PutString(3, r.description)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func buildInfoSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "build_info",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Single-row LynxDB runtime and build identity",
		Columns: []ColumnSpec{
			{Name: "version", Kind: vec.KindString, Description: "LynxDB semantic version"},
			{Name: "commit", Kind: vec.KindString, Description: "Git commit SHA"},
			{Name: "go_version", Kind: vec.KindString, Description: "Go toolchain version"},
			{Name: "simd_enabled", Kind: vec.KindBool, Description: "Whether hardware SIMD vector kernels are active"},
			{Name: "os", Kind: vec.KindString, Description: "Operating system (GOOS)"},
			{Name: "arch", Kind: vec.KindString, Description: "CPU architecture (GOARCH)"},
			{Name: "started_at", Kind: vec.KindInt, Timestamp: true, Description: "Server/database startup timestamp"},
			{Name: "uptime_sec", Kind: vec.KindInt, Description: "Process uptime in seconds"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			started := time.Now().UTC()
			if src != nil && !src.StartedAt.IsZero() {
				started = src.StartedAt.UTC()
			}
			uptime := max(int64(0), int64(time.Since(started).Seconds()))

			b := NewBatchBuilder(spec, req, 1, emit)
			defer b.Close()

			b.PutString(0, buildinfo.Version)
			b.PutString(1, buildinfo.Commit)
			b.PutString(2, runtime.Version())
			b.PutBool(3, vec.SIMD)
			b.PutString(4, runtime.GOOS)
			b.PutString(5, runtime.GOARCH)
			b.PutTimestamp(6, started)
			b.PutInt(7, uptime)
			if err := b.EndRow(ctx); err != nil {
				return err
			}

			return b.Flush()
		}),
	}

	return spec
}

func systemTablesSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "system_tables",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Self-describing catalog of all registered system.* tables",
		Columns: []ColumnSpec{
			{Name: "name", Kind: vec.KindString, Description: "System table name (under system. namespace)"},
			{Name: "mode", Kind: vec.KindString, Description: "Active backing mode (virtual, persisted, ring, disabled)"},
			{Name: "format", Kind: vec.KindString, Description: "Storage format (memory_batch, lxpt_v1, ring_buffer, none)"},
			{Name: "schema_version", Kind: vec.KindInt, Description: "Monotonic table schema version"},
			{Name: "min_scope", Kind: vec.KindString, Description: "Minimum authorization scope required (query, admin)"},
			{Name: "retention", Kind: vec.KindString, Description: "Effective retention duration for log tables"},
			{Name: "max_bytes", Kind: vec.KindInt, Description: "Effective maximum byte budget for persisted log tables"},
			{Name: "buffered_rows", Kind: vec.KindInt, Description: "Rows currently buffered in memory awaiting flush or in ring"},
			{Name: "dropped_rows", Kind: vec.KindInt, Description: "Cumulative rows dropped due to buffer saturation"},
			{Name: "description", Kind: vec.KindString, Description: "Table summary"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			if src == nil || src.Manager == nil {
				return nil
			}
			mgr := src.Manager()
			if mgr == nil {
				return nil
			}
			statuses := mgr.TableStatuses()
			nameFilter := ExtractStringFilter(req.Prune, "name")

			b := NewBatchBuilder(spec, req, 32, emit)
			defer b.Close()

			for _, st := range statuses {
				if !nameFilter.Matches(st.Name) {
					continue
				}
				// When the caller has an explicit index allowlist policy, filter
				// system_tables rows to system.* tables permitted by their policy.
				if req.HasAuthScope() && len(req.Scope.Indexes.Read) > 0 {
					if !auth.MatchIndex(req.Scope.Indexes.Read, NamespacePrefix+st.Name) {
						continue
					}
				}
				b.PutString(0, st.Name)
				b.PutString(1, string(st.Mode))
				b.PutString(2, st.Format)
				b.PutInt(3, int64(st.SchemaVersion))
				b.PutString(4, string(st.MinScope))
				b.PutString(5, st.Retention)
				b.PutInt(6, st.MaxBytes)
				b.PutInt(7, st.BufferedRows)
				b.PutInt(8, st.DroppedRows)
				b.PutString(9, st.Description)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}
