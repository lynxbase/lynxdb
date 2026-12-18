package database

import (
	"errors"
	"os"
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
		}
	}
}

// FreeSpace samples the bytes available to this process on the index volume.
// A metrics scrape must not change the admission decision.
func (db *DB) FreeSpace() (uint64, error) {
	return freeSpace(db.core.Dir())
}

// Admission and health probes never wait for a disk operation.
// A concurrent failed write replaces p so a sample taken before the
// failure cannot reopen admission.
func (db *DB) checkSpace() {
	p := db.pressure.Load()
	minFree := db.cfg.MinFreeSpace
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
