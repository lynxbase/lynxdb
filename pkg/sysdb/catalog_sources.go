package sysdb

import (
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
)

// UserTableSummary holds aggregate metadata for one user index in system.tables.
type UserTableSummary struct {
	Name              string
	StorageMode       string // "local", "hybrid", "s3_primary"
	Status            string // "ready", "unavailable"
	TotalRows         int64
	TotalBytes        int64
	UncompressedBytes int64
	FilterBytes       int64
	NgramBytes        int64
	PartsCount        int64
	PartitionsCount   int64
	MinTime           time.Time
	MaxTime           time.Time
	Retention         string
	RetentionBytes    int64
	SortKey           string
	PartDictionary    bool
	WordIndex         bool
	NgramFilter       bool
}

// UserColumnInfo holds per-column storage metadata for one user index in system.columns.
type UserColumnInfo struct {
	Table             string
	Name              string
	Type              string
	Nullable          bool
	CompressedBytes   int64
	UncompressedBytes int64
	HasDict           bool
	HasWordIndex      bool
	HasNgramFilter    bool
	InSortKey         bool
}

// ProcessInfo describes an in-flight query or background job for system.processes.
type ProcessInfo struct {
	QueryID         string
	Kind            string // "query", "load", "backup", "restore", "compact", "lake_index"
	Dialect         string // "ppl", "sql", "internal"
	State           string // "queued", "running", "canceling"
	KeyID           string
	StartedAt       time.Time
	ElapsedMs       int64
	QueueWaitMs     int64
	MemoryBytes     int64
	PeakMemoryBytes int64
	RowsRead        int64
	BytesRead       int64
	Query           string
}

// DiskVolumeInfo describes one configured local or remote volume for system.disks.
type DiskVolumeInfo struct {
	Name       string // "data", "cold_local", "spill", "nvme_cache", "s3"
	Type       string // "local", "s3"
	PathOrURI  string
	TotalBytes int64
	UsedBytes  int64
	FreeBytes  int64
	ReadOnly   bool
	Healthy    bool
}

// MetricSample describes one server counter or gauge for system.metrics.
type MetricSample struct {
	Metric      string
	Value       float64
	Type        string // "counter", "gauge"
	Unit        string
	Description string
}

// HealthTotals supplies cumulative counters and instant gauges for periodic
// system.metric_log delta sampling.
type HealthTotals struct {
	ActiveQueries   int64
	QueuedQueries   int64
	IngestRowsTotal int64
	S3GetsTotal     int64
	S3PutsTotal     int64
}

// DataSources binds the live database and server subsystems inspected by the
// core system.* virtual providers and metric_log sampler. Runtime server hooks
// (settings, Prometheus metrics, external load/lake jobs) may be attached
// dynamically after database.Open via AttachServerHooks.
type DataSources struct {
	StartedAt time.Time
	RootPool  *mem.RootPool
	L1Cache   *cache.L1Cache
	NVMeCache *cache.NVMeCache

	ResultCacheStats  func() exec.ResultCacheStats
	ListTableNames    func() []string
	UnavailableTables func() []string
	TableSummary      func(name string, wantSnapshotExtras bool) (UserTableSummary, bool)
	TableColumns      func(name string) ([]UserColumnInfo, bool, error)
	TableParts        func(name string, wantActive, wantInactive, wantFilters, wantCreatedAt bool) ([]colstore.PartDiag, bool)
	Processes         func() []ProcessInfo
	Disks             func() []DiskVolumeInfo
	BaseMetrics       func() []MetricSample
	HealthTotals      func() HealthTotals
	Manager           func() *Manager

	hooksMu        sync.RWMutex
	settingsFn     func() []config.Entry
	extraProcesses func() []ProcessInfo
	extraMetrics   func() []MetricSample
	lakeIndexersFn func() []indexer.WorkerSnapshot
}

// ServerHooks attaches HTTP/server-level runtime providers (resolved config
// entries, Prometheus metrics gatherer, bulk load and lake index jobs) to an
// already-bootstrapped DataSources instance.
type ServerHooks struct {
	Settings       func() []config.Entry
	ExtraProcesses func() []ProcessInfo
	ExtraMetrics   func() []MetricSample
	LakeIndexers   func() []indexer.WorkerSnapshot
}

// AttachServerHooks installs server-level introspection callbacks thread-safely.
func (d *DataSources) AttachServerHooks(h ServerHooks) {
	if d == nil {
		return
	}
	d.hooksMu.Lock()
	if h.Settings != nil {
		d.settingsFn = h.Settings
	}
	if h.ExtraProcesses != nil {
		d.extraProcesses = h.ExtraProcesses
	}
	if h.ExtraMetrics != nil {
		d.extraMetrics = h.ExtraMetrics
	}
	if h.LakeIndexers != nil {
		d.lakeIndexersFn = h.LakeIndexers
	}
	d.hooksMu.Unlock()
}

func (d *DataSources) lakeIndexers() []indexer.WorkerSnapshot {
	if d == nil {
		return nil
	}
	d.hooksMu.RLock()
	fn := d.lakeIndexersFn
	d.hooksMu.RUnlock()
	if fn != nil {
		return fn()
	}

	return nil
}

func (d *DataSources) resolvedSettings() []config.Entry {
	if d != nil {
		d.hooksMu.RLock()
		fn := d.settingsFn
		d.hooksMu.RUnlock()
		if fn != nil {
			return fn()
		}
	}

	return config.EntriesForRuntime(config.DefaultConfig(), "", nil)
}

func (d *DataSources) allProcesses() []ProcessInfo {
	if d == nil {
		return nil
	}
	var out []ProcessInfo
	if d.Processes != nil {
		out = append(out, d.Processes()...)
	}
	d.hooksMu.RLock()
	extraFn := d.extraProcesses
	d.hooksMu.RUnlock()
	if extraFn != nil {
		out = append(out, extraFn()...)
	}

	return out
}

func (d *DataSources) allMetrics() []MetricSample {
	if d == nil {
		return nil
	}
	d.hooksMu.RLock()
	extraFn := d.extraMetrics
	d.hooksMu.RUnlock()
	// When the server Prometheus gatherer is attached, it already exports the
	// canonical server-wide counters and gauges; otherwise fall back to BaseMetrics.
	if extraFn != nil {
		return extraFn()
	}
	if d.BaseMetrics != nil {
		return d.BaseMetrics()
	}

	return nil
}

// StatLocalVolume inspects filesystem capacity and health for a local directory.
func StatLocalVolume(name, dir string, readOnly bool) DiskVolumeInfo {
	info := DiskVolumeInfo{
		Name:      name,
		Type:      "local",
		PathOrURI: dir,
		ReadOnly:  readOnly,
	}
	if dir == "" {
		return info
	}
	freeB, totalB, err := statVolumeSpace(dir)
	if err != nil {
		return info
	}
	info.Healthy = true
	info.TotalBytes = int64(totalB)
	info.FreeBytes = int64(freeB)
	if totalB >= freeB {
		info.UsedBytes = int64(totalB - freeB)
	}

	return info
}

func existingAncestor(dir string) string {
	cur := filepath.Clean(dir)
	for {
		if _, err := os.Stat(cur); err == nil {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur
		}
		cur = parent
	}
}
