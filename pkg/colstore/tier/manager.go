package tier

import (
	"context"
	"errors"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
)

// Manager coordinates optional local cold-volume tiering (TierManager) and
// hybrid S3 offloading (S3TierManager) behind one server-wide StorageIOBudget.
type Manager struct {
	budget *StorageIOBudget
	local  *TierManager
	s3     *S3TierManager
}

// NewManager creates a unified Manager over optional local and S3 tier managers
// sharing budget.
func NewManager(budget *StorageIOBudget, local *TierManager, s3 *S3TierManager) *Manager {
	if budget == nil {
		switch {
		case s3 != nil && s3.Budget() != nil:
			budget = s3.Budget()
		case local != nil && local.Budget() != nil:
			budget = local.Budget()
		default:
			budget = NewStorageIOBudget(DefaultIOBudgetBytes, nil, 0)
		}
	}
	return &Manager{budget: budget, local: local, s3: s3}
}

// Budget returns the shared StorageIOBudget.
func (m *Manager) Budget() *StorageIOBudget {
	if m == nil {
		return nil
	}
	return m.budget
}

// Start begins all configured background tiering loops.
func (m *Manager) Start() {
	if m == nil {
		return
	}
	if m.local != nil {
		m.local.Start()
	}
	if m.s3 != nil {
		m.s3.Start()
	}
}

// Close stops all background tiering loops and waits for in-flight moves to finish.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	if m.local != nil {
		m.local.Close()
	}
	if m.s3 != nil {
		m.s3.Close()
	}
}

// TriggerEmergencyOffload wakes both local-cold and S3 offload schedulers
// immediately when hot local disk pressure exceeds storage.min_free_space.
func (m *Manager) TriggerEmergencyOffload() {
	if m == nil {
		return
	}
	if m.s3 != nil {
		m.s3.TriggerEmergencyOffload()
	}
	if m.local != nil {
		m.local.TriggerEmergencyOffload()
	}
}

// EmergencyOffloads returns the cumulative count of emergency S3 offloads.
func (m *Manager) EmergencyOffloads() int64 {
	if m == nil || m.s3 == nil {
		return 0
	}
	return m.s3.EmergencyOffloads()
}

// RunOnce executes one synchronous tier evaluation pass across local cold and
// hybrid S3 tiers.
func (m *Manager) RunOnce(ctx context.Context) ([]MovedPartition, error) {
	if m == nil {
		return nil, nil
	}
	var (
		moved []MovedPartition
		errs  []error
	)
	if m.local != nil {
		lm, err := m.local.RunOnce(ctx)
		moved = append(moved, lm...)
		if err != nil {
			errs = append(errs, err)
		}
	}
	if m.s3 != nil {
		sm, err := m.s3.RunOnce(ctx)
		moved = append(moved, sm...)
		if err != nil {
			errs = append(errs, err)
		}
	}
	return moved, errors.Join(errs...)
}

// MovePartition executes an explicit partition move to target (LocationLocal,
// LocationLocalCold, or LocationS3) using the shared StorageIOBudget.
func (m *Manager) MovePartition(
	ctx context.Context,
	store *colstore.Store,
	start time.Time,
	target manifest.Location,
	hooks *colstore.MoveTestHooks,
) (colstore.PartitionStats, error) {
	if target == manifest.LocationS3 {
		if m != nil && m.s3 != nil {
			return m.s3.OffloadPartition(ctx, store, start, DirectionHotToS3, hooks)
		}
		var uploadFn colstore.UploadFileFunc
		if m != nil && m.budget != nil {
			uploadFn = m.budget.UploadPartFile
		}
		return store.MovePartition(ctx, start, target, colstore.MoveOptions{
			UploadFile: uploadFn,
			Hooks:      hooks,
		})
	}
	if m != nil && m.local != nil {
		return m.local.MovePartition(ctx, store, start, target, hooks)
	}
	var copyFn colstore.MoveFileFunc
	if m != nil && m.budget != nil {
		copyFn = m.budget.CopyFile
	}
	return store.MovePartition(ctx, start, target, colstore.MoveOptions{
		CopyFile: copyFn,
		Hooks:    hooks,
	})
}
