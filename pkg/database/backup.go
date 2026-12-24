package database

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/backup"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// StorageJobKind distinguishes async backup and restore jobs.
type StorageJobKind string

const (
	StorageJobBackup  StorageJobKind = "backup"
	StorageJobRestore StorageJobKind = "restore"
)

// StorageJobStatus is an immutable point-in-time view of an async backup or restore job.
type StorageJobStatus struct {
	ID         string                  `json:"job_id"`
	Kind       StorageJobKind          `json:"kind"`
	State      JobState                `json:"status"`
	Started    time.Time               `json:"created_at"`
	Finished   time.Time               `json:"completed_at,omitzero"`
	Elapsed    time.Duration           `json:"-"`
	Progress   backup.ProgressSnapshot `json:"progress"`
	Backup     *backup.Summary         `json:"backup,omitempty"`
	Restore    *backup.RestoreSummary  `json:"restore,omitempty"`
	Err        error                   `json:"-"`
}

// StorageJob tracks a running or recently finished online backup or restore.
type StorageJob struct {
	ID      string
	Kind    StorageJobKind
	Started time.Time

	progress *backup.Progress
	cancel   context.CancelFunc
	done     chan struct{}

	mu       sync.Mutex
	state    JobState
	finished time.Time
	backup   *backup.Summary
	restore  *backup.RestoreSummary
	err      error
}

// Cancel requests cancellation of j.
func (j *StorageJob) Cancel() {
	j.mu.Lock()
	if j.state == JobQueued || j.state == JobRunning {
		j.state = JobCanceling
	}
	cancel := j.cancel
	j.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Done is closed once j has finished.
func (j *StorageJob) Done() <-chan struct{} { return j.done }

// Status returns a consistent snapshot of j's current state and progress.
func (j *StorageJob) Status() StorageJobStatus {
	j.mu.Lock()
	defer j.mu.Unlock()
	elapsed := time.Since(j.Started)
	if !j.finished.IsZero() {
		elapsed = j.finished.Sub(j.Started)
	}
	return StorageJobStatus{
		ID:       j.ID,
		Kind:     j.Kind,
		State:    j.state,
		Started:  j.Started,
		Finished: j.finished,
		Elapsed:  elapsed,
		Progress: j.progress.Snapshot(),
		Backup:   j.backup,
		Restore:  j.restore,
		Err:      j.err,
	}
}

type storageJobs struct {
	mu   sync.Mutex
	byID map[string]*StorageJob
	ring []*StorageJob
}

const maxStorageJobs = 256

func newStorageJobID(kind StorageJobKind) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	prefix := "bkp_"
	if kind == StorageJobRestore {
		prefix = "rst_"
	}
	return prefix + hex.EncodeToString(b[:])
}

func (s *storageJobs) add(j *StorageJob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byID == nil {
		s.byID = make(map[string]*StorageJob)
	}
	s.byID[j.ID] = j
	s.ring = append(s.ring, j)
	if len(s.ring) > maxStorageJobs {
		evict := s.ring[0]
		s.ring = s.ring[1:]
		if evict.Status().State != JobRunning && evict.Status().State != JobQueued && evict.Status().State != JobCanceling {
			delete(s.byID, evict.ID)
		}
	}
}

func (s *storageJobs) get(id string) (*StorageJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.byID[id]
	return j, ok
}

func (s *storageJobs) list() []*StorageJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*StorageJob, 0, len(s.byID))
	for _, j := range s.byID {
		out = append(out, j)
	}
	slices.SortFunc(out, func(a, b *StorageJob) int {
		return b.Started.Compare(a.Started)
	})
	return out
}

func (s *storageJobs) expire(before time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, j := range s.byID {
		st := j.Status()
		if !st.Finished.IsZero() && st.Finished.Before(before) {
			delete(s.byID, id)
		}
	}
}

func (s *storageJobs) cancelAll() {
	s.mu.Lock()
	active := make([]*StorageJob, 0, len(s.byID))
	for _, j := range s.byID {
		active = append(active, j)
	}
	s.mu.Unlock()
	for _, j := range active {
		j.Cancel()
	}
	for _, j := range active {
		<-j.Done()
	}
}

func (db *DB) ensureIOBudget() *tier.StorageIOBudget {
	db.ioBudgetMu.Lock()
	defer db.ioBudgetMu.Unlock()
	if db.storageIOBudget == nil {
		var pool *mem.BytePool
		if db.cfg.RootPool != nil {
			pool = db.cfg.RootPool.Merge
		}
		db.storageIOBudget = tier.NewStorageIOBudget(tier.DefaultIOBudgetBytes, pool, 0)
	}
	return db.storageIOBudget
}

// Backup runs a synchronous online consistent backup into target.
func (db *DB) Backup(
	ctx context.Context,
	target backup.Target,
	opts backup.Options,
	configFiles []backup.ConfigFile,
) (*backup.Summary, error) {
	return db.core.BackupIndexes(ctx, target, opts, db.ensureIOBudget(), nil, configFiles)
}

// Restore runs a synchronous live restore from target into this database.
func (db *DB) Restore(
	ctx context.Context,
	target backup.Target,
	opts backup.RestoreOptions,
) (*backup.RestoreSummary, error) {
	res, err := backup.Restore(ctx, target, opts, db.ensureIOBudget(), nil, db.core)
	if err == nil {
		db.refreshTimeRangeActive()
	}
	return res, err
}

// ListBackups lists all complete backups at target sorted newest first.
func (db *DB) ListBackups(ctx context.Context, target backup.Target) ([]backup.Manifest, error) {
	return backup.ListBackups(ctx, target)
}

// StartBackupJob launches an asynchronous online backup job tracked in db.storageJobs.
func (db *DB) StartBackupJob(
	target backup.Target,
	opts backup.Options,
	configFiles []backup.ConfigFile,
) *StorageJob {
	ctx, cancel := context.WithCancel(context.Background())
	j := &StorageJob{
		ID:       newStorageJobID(StorageJobBackup),
		Kind:     StorageJobBackup,
		Started:  time.Now().UTC(),
		progress: &backup.Progress{},
		cancel:   cancel,
		done:     make(chan struct{}),
		state:    JobRunning,
	}
	db.storageJobs.add(j)

	go func() {
		defer close(j.done)
		defer cancel()
		sum, err := db.core.BackupIndexes(ctx, target, opts, db.ensureIOBudget(), j.progress, configFiles)
		j.mu.Lock()
		j.finished = time.Now().UTC()
		j.backup = sum
		j.err = err
		switch {
		case err == nil:
			j.state = JobDone
		case errors.Is(err, context.Canceled):
			j.state = JobCanceled
		default:
			j.state = JobFailed
		}
		j.mu.Unlock()
	}()
	return j
}

// StartRestoreJob launches an asynchronous live restore job tracked in db.storageJobs.
func (db *DB) StartRestoreJob(target backup.Target, opts backup.RestoreOptions) *StorageJob {
	ctx, cancel := context.WithCancel(context.Background())
	j := &StorageJob{
		ID:       newStorageJobID(StorageJobRestore),
		Kind:     StorageJobRestore,
		Started:  time.Now().UTC(),
		progress: &backup.Progress{},
		cancel:   cancel,
		done:     make(chan struct{}),
		state:    JobRunning,
	}
	db.storageJobs.add(j)

	go func() {
		defer close(j.done)
		defer cancel()
		sum, err := backup.Restore(ctx, target, opts, db.ensureIOBudget(), j.progress, db.core)
		if err == nil {
			db.refreshTimeRangeActive()
		}
		j.mu.Lock()
		j.finished = time.Now().UTC()
		j.restore = sum
		j.err = err
		switch {
		case err == nil:
			j.state = JobDone
		case errors.Is(err, context.Canceled):
			j.state = JobCanceled
		default:
			j.state = JobFailed
		}
		j.mu.Unlock()
	}()
	return j
}

// StorageJob returns an async backup or restore job by ID.
func (db *DB) StorageJob(id string) (*StorageJob, bool) { return db.storageJobs.get(id) }

// StorageJobs returns all tracked backup and restore jobs, newest first.
func (db *DB) StorageJobs() []*StorageJob { return db.storageJobs.list() }
