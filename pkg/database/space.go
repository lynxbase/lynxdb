package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
)

// ErrLowSpace tells ingest clients to keep their events and retry later.
var ErrLowSpace = errors.New("insufficient disk space for ingest")

// A failed write needs a successful retry even if statfs reports free
// blocks. The failed part may have been unlinked, or a quota exhausted.
type pressure struct {
	writeFailed bool
}

func (db *DB) writeError(err error) error {
	if err == nil || !colstore.IsDiskFull(err) {
		return err
	}
	db.noteFull(err)

	return errors.Join(ErrLowSpace, err)
}

func (db *DB) noteFull(err error) {
	if db.pressure.Swap(&pressure{writeFailed: true}) == nil {
		db.log.Warn("ingest paused after disk full", "error", err)
	}
	db.triggerDiskPressureRelief()
}

func (db *DB) triggerDiskPressureRelief() {
	if db.cfg.StorageMode == colstore.StorageModeS3Primary && db.cfg.NVMeCache != nil {
		db.cfg.NVMeCache.CheckSpace()
	}
	if db.tierManager != nil {
		db.tierManager.TriggerEmergencyOffload()
	}
}

func (db *DB) watchSpace() {
	defer db.wg.Done()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-db.stop:
			return
		case <-tick.C:
			db.checkSpace()
			db.truncateWAL(context.Background())
		}
	}
}

func (db *DB) sampleFreeSpace(dir string) (uint64, error) {
	if db.freeSpaceFn != nil {
		return db.freeSpaceFn(dir)
	}
	return freeSpace(dir)
}

// FreeSpace samples the bytes available to this process on the index volume.
// A metrics scrape must not change the admission decision.
func (db *DB) FreeSpace() (uint64, error) {
	return db.sampleFreeSpace(db.core.Dir())
}

// ColdLocalDir returns the configured second local volume path, or empty when disabled.
func (db *DB) ColdLocalDir() string {
	return db.cfg.ColdLocalDir
}

// ColdFreeSpace samples the bytes available to this process on cold_local_dir.
func (db *DB) ColdFreeSpace() (uint64, error) {
	if db.cfg.ColdLocalDir == "" {
		return 0, colstore.ErrColdVolumeNotConfigured
	}
	return db.sampleFreeSpace(nearestExistingDir(db.cfg.ColdLocalDir))
}

func nearestExistingDir(path string) string {
	cur := filepath.Clean(path)
	for {
		if _, err := os.Stat(cur); err == nil {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return path
		}
		cur = parent
	}
}

// Admission and health probes never wait for a disk operation.
// A concurrent failed write replaces p so a sample taken before the
// failure cannot reopen admission.
func (db *DB) checkSpace() {
	minFree := db.cfg.MinFreeSpace
	// Check cold volume first when configured so emergency offload knows
	// whether cold_local_dir has headroom above min_free_space.
	if db.cfg.ColdLocalDir != "" && (minFree > 0 || db.coldLowSpace.Load()) && !db.core.HasUnavailableColdVolume() {
		coldFree, cerr := db.ColdFreeSpace()
		db.coldSpaceUnk.Store(cerr != nil)
		if cerr == nil {
			if coldFree < uint64(minFree) || coldFree == 0 {
				if db.coldLowSpace.CompareAndSwap(false, true) {
					db.log.Warn("cold local volume low on disk space; pausing tiering moves",
						"cold_local_dir", db.cfg.ColdLocalDir, "free_bytes", coldFree, "min_free_space", minFree)
				}
			} else if db.coldLowSpace.CompareAndSwap(true, false) {
				db.log.Info("cold local volume space recovered; resuming tiering moves",
					"cold_local_dir", db.cfg.ColdLocalDir, "free_bytes", coldFree)
			}
		}
	}

	p := db.pressure.Load()
	if p == nil && minFree <= 0 {
		return
	}
	free, err := db.FreeSpace()
	db.spaceUnknown.Store(err != nil)
	if err != nil {
		return
	}
	if free < uint64(minFree) || free == 0 {
		if p == nil && db.pressure.CompareAndSwap(nil, &pressure{}) {
			db.log.Warn("ingest paused for low disk space", "free_bytes", free, "min_free_space", minFree)
		}
		db.triggerDiskPressureRelief()
		return
	}
	if p == nil {
		return
	}
	if p.writeFailed {
		if err := db.core.Sync(); err != nil {
			return
		}
		// Creation, spooling and merges can fail with no rows to flush.
		if err := probeWrite(db.core.Dir()); err != nil {
			return
		}
		free, err = db.FreeSpace()
		if err != nil || free == 0 || free < uint64(minFree) {
			return
		}
		db.core.ResumeWrites()
	}
	if db.pressure.CompareAndSwap(p, nil) {
		db.log.Info("ingest resumed", "free_bytes", free)
	}
}

func probeWrite(dir string) error {
	f, err := os.CreateTemp(dir, ".space-*")
	if err != nil {
		return err
	}
	_, err = f.Write(make([]byte, 4096))
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close(), os.Remove(f.Name()))
}
