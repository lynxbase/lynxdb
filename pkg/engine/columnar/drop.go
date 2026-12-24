package columnar

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// DropIndexBefore removes from one index the partitions that end at or
// before t and returns the number of events removed; an index that does not
// exist or is not partitioned by time keeps everything.
func (db *DB) DropIndexBefore(index string, t time.Time) (uint64, error) {
	s, err := db.store(index)
	if err != nil || s == nil {
		return 0, err
	}

	return s.DropBefore(t.UnixNano())
}

// DeletedIndex counts all visible events and the bytes of committed parts.
type DeletedIndex struct {
	Events uint64
	Bytes  int64
}

const deletedPrefix = ".deleted-"

func deletedDir(name string) bool {
	token, ok := strings.CutPrefix(name, deletedPrefix)
	return ok && len(token) >= 26 && strings.Trim(token, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") == ""
}

// DeleteIndex unpublishes the name and its settings in one rename.
// Hold the name until all background work on the old path has stopped.
// Snapshots hold their own references to open part files.
func (db *DB) DeleteIndex(index string) (DeletedIndex, bool, error) {
	// A size pass must not evict other indexes to make room for a
	// store that disappears between planning and committing removals.
	db.retentionMu.RLock()
	defer db.retentionMu.RUnlock()
	if err := db.lockCreate(context.Background(), index); err != nil {
		return DeletedIndex{}, false, err
	}
	s := db.stores[index]
	if s == nil {
		db.mu.Unlock()
		return DeletedIndex{}, false, nil
	}
	dirName := db.dirNameLocked(index)
	coldID := db.settings[index].IndexID
	if coldID == "" {
		coldID = db.indexIDs[index]
	}
	db.creating[index] = make(chan struct{})
	db.mu.Unlock()
	defer db.finishCreate(index, nil, Settings{}, "")

	if db.cfg.Catalog != nil {
		if _, _, err := db.cfg.Catalog.DeleteIndex(context.Background(), index); err != nil {
			return DeletedIndex{}, true, err
		}
	}

	root, err := os.OpenRoot(db.cfg.Dir)
	if err != nil {
		return DeletedIndex{}, true, err
	}
	defer root.Close()
	aside := deletedPrefix + rand.Text()
	renamed := false
	events, bytes, err := s.Delete(func() error {
		db.mu.Lock()
		defer db.mu.Unlock()
		if err := root.Rename(dirName, aside); err != nil {
			return err
		}
		renamed = true
		delete(db.stores, index)
		delete(db.settings, index)
		delete(db.indexIDs, index)
		db.refreshMaxTimeRangeLocked()
		return nil
	})
	removed := DeletedIndex{Events: events, Bytes: bytes}
	if !renamed {
		return removed, true, err
	}
	// A crash must never restore a partially unlinked index. Open reaps
	// the hidden directory if the process stops after this sync.
	if syncErr := syncDir(root, "."); syncErr != nil {
		return removed, true, errors.Join(err, syncErr)
	}
	if removeErr := root.RemoveAll(aside); removeErr != nil {
		return removed, true, errors.Join(err, removeErr)
	}
	if db.cfg.ColdLocalDir != "" && coldID != "" {
		if coldRoot, cerr := os.OpenRoot(filepath.Join(db.cfg.ColdLocalDir, "indexes")); cerr == nil {
			_ = coldRoot.RemoveAll(coldID)
			_ = coldRoot.Close()
		}
	}
	return removed, true, errors.Join(err, syncDir(root, "."))
}
