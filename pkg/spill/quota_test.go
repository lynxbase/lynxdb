package spill

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDiskQuotaAutoSizingAndDefaultDir(t *testing.T) {
	dataDir := t.TempDir()

	// Large volume (>128 GiB free) caps auto limit at 64 GiB.
	qLarge := NewDiskQuota(QuotaConfig{
		DataDir:      dataDir,
		MinFreeSpace: 10 << 30,
		StatFS: func(string) (uint64, uint64, error) {
			return 500 << 30, 1000 << 30, nil
		},
		SameVolume: func(string, string) (bool, error) { return true, nil },
	})
	if got, want := qLarge.Dir(), filepath.Join(dataDir, "spill"); got != want {
		t.Fatalf("Dir = %q, want %q", got, want)
	}
	if got := qLarge.Limit(); got != DefaultMaxSpillBytes {
		t.Fatalf("large volume auto Limit = %d, want 64 GiB (%d)", got, DefaultMaxSpillBytes)
	}
	if !qLarge.SharesDataVolume() {
		t.Fatal("expected SharesDataVolume = true")
	}
	if got, want := qLarge.SafetyMargin(), DefaultSameVolumeMarginMax; got != want {
		t.Fatalf("SafetyMargin = %d, want %d", got, want)
	}
	if got, want := qLarge.RequiredFreeBytes(), uint64(10<<30)+DefaultSameVolumeMarginMax; got != want {
		t.Fatalf("RequiredFreeBytes = %d, want %d", got, want)
	}

	// Small volume (20 GiB free) sizes auto limit to 50% (10 GiB).
	qSmall := NewDiskQuota(QuotaConfig{
		SpillDir:     "/nvme/spill",
		DataDir:      dataDir,
		MinFreeSpace: 2 << 30,
		StatFS: func(string) (uint64, uint64, error) {
			return 20 << 30, 40 << 30, nil
		},
		SameVolume: func(string, string) (bool, error) { return false, nil },
	})
	if got, want := qSmall.Limit(), int64(10<<30); got != want {
		t.Fatalf("small volume auto Limit = %d, want 10 GiB (%d)", got, want)
	}
	if qSmall.SharesDataVolume() {
		t.Fatal("separate mount should have SharesDataVolume = false")
	}
	if got := qSmall.SafetyMargin(); got != 0 {
		t.Fatalf("separate mount SafetyMargin = %d, want 0", got)
	}
	if got, want := qSmall.RequiredFreeBytes(), uint64(2<<30); got != want {
		t.Fatalf("separate mount RequiredFreeBytes = %d, want %d", got, want)
	}
}

func TestDiskQuotaAbortsBeforeMinFreeSpaceHeadroom(t *testing.T) {
	const (
		totalSpace   uint64 = 1 << 30   // 1 GiB volume
		minFreeSpace int64  = 200 << 20 // 200 MiB reserved for ingest
	)
	var freeBytes atomic.Uint64
	freeBytes.Store(400 << 20) // 400 MiB currently free

	q := NewDiskQuota(QuotaConfig{
		DataDir:       t.TempDir(),
		MaxSpillBytes: 512 << 20, // larger than free headroom to verify headroom check fires first
		MinFreeSpace:  minFreeSpace,
		StatFS: func(string) (uint64, uint64, error) {
			return freeBytes.Load(), totalSpace, nil
		},
		SameVolume: func(string, string) (bool, error) { return true, nil },
	})

	reqFree := q.RequiredFreeBytes()
	if reqFree <= uint64(minFreeSpace) {
		t.Fatalf("expected same-volume RequiredFreeBytes (%d) > MinFreeSpace (%d)", reqFree, minFreeSpace)
	}

	// Spill writes succeed while remaining free space stays >= reqFree.
	chunk := int64(32 << 20)
	spilled := int64(0)
	var spillErr error
	for range 10 {
		if err := q.Reserve(chunk); err != nil {
			spillErr = err
			break
		}
		spilled += chunk
		freeBytes.Add(^uint64(chunk - 1)) // simulate chunk written to volume
	}
	if !errors.Is(spillErr, ErrSpillDiskFull) {
		t.Fatalf("expected ErrSpillDiskFull before min_free_space, got %v", spillErr)
	}
	// Volume free space must remain strictly above min_free_space so ingest is uninterrupted.
	if got := freeBytes.Load(); got <= uint64(minFreeSpace) {
		t.Fatalf("spill drove free space (%d) to or below min_free_space (%d)", got, minFreeSpace)
	}
	if got := q.Used(); got != spilled {
		t.Fatalf("Used = %d after failed Reserve, want %d (rollback failed)", got, spilled)
	}

	// Releasing spill files returns Used to 0.
	q.Release(spilled)
	if got := q.Used(); got != 0 {
		t.Fatalf("Used = %d after Release, want 0", got)
	}
}

func TestDiskQuotaEnforcesMaxSpillBytesConcurrently(t *testing.T) {
	const limit int64 = 16 << 20
	q := NewDiskQuota(QuotaConfig{
		SpillDir:      t.TempDir(),
		MaxSpillBytes: limit,
		MinFreeSpace:  1 << 20,
		StatFS: func(string) (uint64, uint64, error) {
			return 100 << 30, 200 << 30, nil
		},
		SameVolume: func(string, string) (bool, error) { return false, nil },
	})

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if err := q.Reserve(1 << 20); err == nil {
					if q.Used() > limit {
						t.Errorf("Used %d exceeded limit %d", q.Used(), limit)
					}
					q.Release(1 << 20)
				} else if !errors.Is(err, ErrSpillDiskFull) {
					t.Errorf("unexpected error: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	if q.Used() != 0 {
		t.Fatalf("Used = %d after concurrent release, want 0", q.Used())
	}
	if q.Peak() > limit {
		t.Fatalf("Peak = %d exceeded limit %d", q.Peak(), limit)
	}
}

func TestDiskQuotaRealFilesystemSameVolume(t *testing.T) {
	dataDir := t.TempDir()
	// SpillDir does not exist yet; existingAncestor should resolve to dataDir.
	q := NewDiskQuota(QuotaConfig{
		DataDir:      dataDir,
		MinFreeSpace: 1 << 20,
	})
	if !q.SharesDataVolume() {
		t.Fatal("default <data_dir>/spill must be detected on the same filesystem as data_dir")
	}
	if q.Limit() <= 0 || q.Limit() > DefaultMaxSpillBytes {
		t.Fatalf("unexpected real filesystem auto Limit = %d", q.Limit())
	}
	if err := q.Reserve(4096); err != nil {
		t.Fatalf("Reserve(4096) on real filesystem failed: %v", err)
	}
	q.Release(4096)
	if q.Used() != 0 {
		t.Fatalf("Used = %d, want 0", q.Used())
	}
}
