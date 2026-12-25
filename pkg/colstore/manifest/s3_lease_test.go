package manifest

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestLeaseManagerGracefulStopReleasesImmediatelyWithoutClobberingTakeover(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()

	curTime := time.Unix(1735000000, 0).UTC()
	var curNano atomic.Int64
	curNano.Store(curTime.UnixNano())
	clock := func() time.Time { return time.Unix(0, curNano.Load()).UTC() }

	// 1. Writer 1 acquires lease and starts background refresh.
	lease1 := NewLeaseManager(LeaseOptions{
		Store:           ms,
		TTL:             30 * time.Second,
		RefreshInterval: 15 * time.Millisecond,
		Clock:           clock,
	})
	if err := lease1.Acquire(ctx, 1, false); err != nil {
		t.Fatalf("lease1 Acquire: %v", err)
	}
	lease1.StartRefresh()
	time.Sleep(40 * time.Millisecond)

	// While lease1 is active, another writer without ForceTakeover is rejected.
	contender := NewLeaseManager(LeaseOptions{
		Store: ms,
		TTL:   30 * time.Second,
		Clock: clock,
	})
	if err := contender.Acquire(ctx, 2, false); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("contender Acquire while lease1 active: got %v, want ErrWriterConflict", err)
	}

	// Graceful Stop() expires lease.json immediately via conditional PutIfMatch;
	// a new writer acquires leadership at the exact same wall-clock millisecond
	// without ForceTakeover.
	lease1.Stop()
	lease2 := NewLeaseManager(LeaseOptions{
		Store:           ms,
		TTL:             30 * time.Second,
		RefreshInterval: time.Hour,
		Clock:           clock,
	})
	if err := lease2.Acquire(ctx, 2, false); err != nil {
		t.Fatalf("lease2 Acquire immediately after graceful Stop: %v", err)
	}
	lease2.StartRefresh()

	// 2. If lease3 performs a forced takeover while lease2 is still running,
	// lease2.Stop() must NOT clobber lease3's active lease (PutIfMatch fails 412).
	lease3 := NewLeaseManager(LeaseOptions{
		Store:           ms,
		TTL:             30 * time.Second,
		RefreshInterval: time.Hour,
		Clock:           clock,
	})
	if err := lease3.Acquire(ctx, 3, true); err != nil {
		t.Fatalf("lease3 ForceTakeover Acquire: %v", err)
	}
	defer lease3.Stop()

	// Stopping fenced lease2 must leave lease3's unexpired lease intact.
	lease2.Stop()

	lease4 := NewLeaseManager(LeaseOptions{
		Store: ms,
		TTL:   30 * time.Second,
		Clock: clock,
	})
	if err := lease4.Acquire(ctx, 4, false); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("lease4 Acquire after fenced lease2.Stop: got %v, want ErrWriterConflict (lease3 still holds lease)", err)
	}
}

func TestS3CatalogCloseReleasesLeaseAcrossSharedStores(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()

	cat1 := NewS3Catalog(S3CatalogOptions{
		Store:        ms,
		LeaseTTL:     30 * time.Second,
		LeaseRefresh: 20 * time.Millisecond,
	})
	if _, err := cat1.Open(ctx); err != nil {
		t.Fatalf("cat1.Open: %v", err)
	}
	entry, _, err := cat1.CreateIndex(ctx, "logs", json.RawMessage(`{"partition":"24h"}`))
	if err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}

	// Open and close an index S3Store sharing cat1.Lease() (simulating index
	// drop or backup restore while cat1 remains live).
	idxStore := NewS3Store(S3Options{
		Store:  ms,
		Prefix: cat1.IndexPrefix(entry.IndexID),
		Lease:  cat1.Lease(),
	})
	if _, err := idxStore.Open(ctx); err != nil {
		t.Fatalf("idxStore.Open: %v", err)
	}
	if err := idxStore.Close(); err != nil {
		t.Fatalf("idxStore.Close: %v", err)
	}

	// cat1 is still live, so a concurrent catalog without ForceTakeover must still fail.
	catConflict := NewS3Catalog(S3CatalogOptions{Store: ms, ForceTakeover: false})
	if _, err := catConflict.Open(ctx); !errors.Is(err, ErrWriterConflict) {
		_ = catConflict.Close()
		t.Fatalf("catConflict.Open while cat1 open: got %v, want ErrWriterConflict", err)
	}

	// Once cat1 closes gracefully, cat2 opens immediately without ForceTakeover.
	if err := cat1.Close(); err != nil {
		t.Fatalf("cat1.Close: %v", err)
	}
	cat2 := NewS3Catalog(S3CatalogOptions{Store: ms, ForceTakeover: false})
	entries, err := cat2.Open(ctx)
	if err != nil {
		t.Fatalf("cat2.Open immediately after cat1.Close: %v", err)
	}
	defer cat2.Close()
	if len(entries) != 1 || entries[0].IndexID != entry.IndexID {
		t.Fatalf("cat2 entries = %+v, want [%s]", entries, entry.IndexID)
	}
}
