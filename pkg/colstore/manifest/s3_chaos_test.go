package manifest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// TestS3ChaosZombieFencing verifies issue #405 chaos scenario 2.1:
// Stall Writer A on PutIfNoneMatch(seq=42) via objstore.FaultStore; boot
// Writer B (epoch+1), fence seq=42, commit seq=43..50; release Writer A and
// verify ErrFenced, stopped background loops, and untouched seq=42..50.
func TestS3ChaosZombieFencing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	backing := objstore.NewMemStore()
	prefix := "indexes/01JZOMBIEFENCE000000000000"
	target42Key := FormatManifestKey(prefix+"/manifest/", 42)

	faultA := objstore.NewFaultStore(backing)
	var fencedCallback atomic.Bool
	writerA := NewS3Store(S3Options{
		Store:               faultA,
		Prefix:              prefix,
		GCSweepInterval:     10 * time.Millisecond,
		OrphanSweepInterval: time.Hour,
		StartBackgroundGC:   true,
		OnFenced: func(error) {
			fencedCallback.Store(true)
		},
	})
	if _, err := writerA.Open(ctx); err != nil {
		t.Fatalf("Writer A Open: %v", err)
	}
	defer writerA.Close()

	// Advance Writer A to seq=41 (Open committed seq=1, so 40 commits reach seq=41).
	for i := range 40 {
		p := makeTestPartEntry(i)
		p.Location = LocationS3
		if _, err := writerA.Commit(ctx, CommitDelta{Add: []PartEntry{p}}); err != nil {
			t.Fatalf("Writer A Commit %d: %v", i, err)
		}
	}
	if writerA.HeadSeq() != 41 {
		t.Fatalf("Writer A headSeq = %d, want 41", writerA.HeadSeq())
	}

	// Stall Writer A right before its PutIfNoneMatch(seq=42).
	stalled := make(chan struct{})
	release := make(chan struct{})
	faultA.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut && key == target42Key {
			close(stalled)
			<-release
		}

		return objstore.FaultAction{}
	})

	commitAErr := make(chan error, 1)
	go func() {
		p := makeTestPartEntry(999)
		p.Location = LocationS3
		_, err := writerA.Commit(ctx, CommitDelta{Add: []PartEntry{p}})
		commitAErr <- err
	}()

	select {
	case <-stalled:
	case <-time.After(5 * time.Second):
		t.Fatal("Writer A did not reach PutIfNoneMatch(seq=42)")
	}

	// Boot Writer B (epoch+1), fence seq=42, commit seq=43..50.
	writerB := NewS3Store(S3Options{
		Store:  backing,
		Prefix: prefix,
	})
	snapB, err := writerB.Open(ctx)
	if err != nil {
		t.Fatalf("Writer B Open: %v", err)
	}
	defer writerB.Close()
	if snapB.Seq != 42 || snapB.WriterEpoch != writerA.Epoch()+1 {
		t.Fatalf("Writer B Open = (seq=%d epoch=%d), want (42, %d)", snapB.Seq, snapB.WriterEpoch, writerA.Epoch()+1)
	}
	for seqWant := uint64(43); seqWant <= 50; seqWant++ {
		p := makeTestPartEntry(int(seqWant))
		p.Location = LocationS3
		seqGot, cerr := writerB.Commit(ctx, CommitDelta{Add: []PartEntry{p}})
		if cerr != nil || seqGot != seqWant {
			t.Fatalf("Writer B Commit seq=%d: (%d, %v)", seqWant, seqGot, cerr)
		}
	}

	// Snapshot raw bytes of seq=42..50 before releasing Writer A.
	beforeBytes := make([][]byte, 9)
	for s := uint64(42); s <= 50; s++ {
		b, _, gerr := objstore.GetObject(ctx, backing, FormatManifestKey(prefix+"/manifest/", s), objstore.GetOptions{})
		if gerr != nil {
			t.Fatalf("Get seq=%d: %v", s, gerr)
		}
		beforeBytes[s-42] = b
	}

	// Release Writer A and assert ErrFenced + callback + untouched seq=42..50.
	close(release)
	select {
	case err := <-commitAErr:
		if !errors.Is(err, ErrFenced) {
			t.Fatalf("stalled Writer A commit = %v, want ErrFenced", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Writer A commit did not return after release")
	}

	if !writerA.Fenced() || !fencedCallback.Load() {
		t.Fatalf("Writer A fenced=%v callback=%v, want both true", writerA.Fenced(), fencedCallback.Load())
	}
	if _, err := writerA.Commit(ctx, CommitDelta{}); !errors.Is(err, ErrFenced) {
		t.Fatalf("subsequent Writer A Commit = %v, want ErrFenced", err)
	}
	if _, err := writerA.SweepGC(ctx); !errors.Is(err, ErrFenced) {
		t.Fatalf("fenced Writer A SweepGC = %v, want ErrFenced", err)
	}

	for s := uint64(42); s <= 50; s++ {
		after, _, gerr := objstore.GetObject(ctx, backing, FormatManifestKey(prefix+"/manifest/", s), objstore.GetOptions{})
		if gerr != nil {
			t.Fatalf("Get seq=%d after fence: %v", s, gerr)
		}
		if !bytes.Equal(after, beforeBytes[s-42]) {
			t.Fatalf("seq=%d was modified by fenced zombie writer", s)
		}
	}
}

// TestS3ChaosLostSuccessCommitNonceRecovery injects a network timeout after
// the server commits PutIfNoneMatch and verifies CommitNonce recovery advances
// localSeq cleanly without double-commit or self-fencing.
func TestS3ChaosLostSuccessCommitNonceRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	backing := objstore.NewMemStore()
	fault := objstore.NewFaultStore(backing)
	prefix := "indexes/01JLOSTSUCCESS000000000000"

	w := NewS3Store(S3Options{
		Store:  fault,
		Prefix: prefix,
	})
	if _, err := w.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	// Inject timeout AFTER seq=2 actually lands in backing store.
	target2 := FormatManifestKey(prefix+"/manifest/", 2)
	var injected atomic.Bool
	fault.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut && key == target2 && injected.CompareAndSwap(false, true) {
			return objstore.FaultAction{AfterErr: context.DeadlineExceeded}
		}

		return objstore.FaultAction{}
	})

	p := makeTestPartEntry(1)
	p.Location = LocationS3
	seq, err := w.Commit(ctx, CommitDelta{Add: []PartEntry{p}})
	if err != nil {
		t.Fatalf("Commit with lost-success timeout failed: %v", err)
	}
	if seq != 2 || w.HeadSeq() != 2 || w.Fenced() {
		t.Fatalf("after lost-success: seq=%d head=%d fenced=%v, want (2, 2, false)", seq, w.HeadSeq(), w.Fenced())
	}

	// Next commit must land cleanly at seq=3 (no double-commit at seq=2/3).
	p2 := makeTestPartEntry(2)
	p2.Location = LocationS3
	seq3, err := w.Commit(ctx, CommitDelta{Add: []PartEntry{p2}})
	if err != nil || seq3 != 3 {
		t.Fatalf("Commit after lost-success = (%d, %v), want (3, nil)", seq3, err)
	}
	snap, _, err := w.DiscoverHead(ctx)
	if err != nil || snap.Seq != 3 || len(snap.Parts) != 2 {
		t.Fatalf("DiscoverHead = (seq=%d parts=%d err=%v), want (3, 2, nil)", snap.Seq, len(snap.Parts), err)
	}
}

// staleListStore wraps an objstore.Store and hides manifest keys past maxSeq
// from List/ListAfter to simulate eventually-consistent ListObjectsV2 caches.
type staleListStore struct {
	objstore.Store
	manifestPrefix string
	maxListedSeq   uint64
}

func (s *staleListStore) Get(ctx context.Context, key string, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	return objstore.GetObject(ctx, s.Store, key, opts)
}

func (s *staleListStore) ListAfter(ctx context.Context, prefix, startAfter string, fn func(objstore.ObjectMeta) error) error {
	return objstore.ListAfter(ctx, s.Store, prefix, startAfter, func(om objstore.ObjectMeta) error {
		if seq, _, ok := parseSeqKey(s.manifestPrefix, om.Key); ok && seq > s.maxListedSeq {
			return nil
		}

		return fn(om)
	})
}

// TestS3ChaosStaleListPrefixForwardProbe simulates ListPrefix lagging 3
// sequences behind true head and verifies sequential probing discovers head.
func TestS3ChaosStaleListPrefixForwardProbe(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	backing := objstore.NewMemStore()
	prefix := "indexes/01JSTALELIST00000000000000"

	w := NewS3Store(S3Options{Store: backing, Prefix: prefix})
	if _, err := w.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := range 9 {
		p := makeTestPartEntry(i)
		p.Location = LocationS3
		if _, err := w.Commit(ctx, CommitDelta{Add: []PartEntry{p}}); err != nil {
			t.Fatalf("Commit %d: %v", i, err)
		}
	}
	_ = w.Close() // head is seq=10

	stale := &staleListStore{
		Store:          backing,
		manifestPrefix: prefix + "/manifest/",
		maxListedSeq:   7, // 3 commits behind true head (10)
	}
	reader := NewS3Store(S3Options{
		Store:    stale,
		Prefix:   prefix,
		ReadOnly: true,
	})
	snap, err := reader.Open(ctx)
	if err != nil {
		t.Fatalf("DiscoverHead on stale list: %v", err)
	}
	defer reader.Close()
	if snap.Seq != 10 || len(snap.Parts) != 9 {
		t.Fatalf("DiscoverHead found seq=%d parts=%d, want (10, 9)", snap.Seq, len(snap.Parts))
	}
}

// TestS3ChaosLeaseConflictForceTakeoverAndExpiry verifies _catalog/lease.json
// blocks accidental dual-start without ForceTakeover while allowing takeover
// once expired or with ForceTakeover=true.
func TestS3ChaosLeaseConflictForceTakeoverAndExpiry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()

	curTime := time.Unix(1735000000, 0).UTC()
	var curNano atomic.Int64
	curNano.Store(curTime.UnixNano())
	clock := func() time.Time { return time.Unix(0, curNano.Load()).UTC() }

	prefix := "indexes/01JLEASETEST00000000000000"
	lease1 := NewLeaseManager(LeaseOptions{Store: ms, TTL: 30 * time.Second, RefreshInterval: time.Hour, Clock: clock})
	w1 := NewS3Store(S3Options{Store: ms, Prefix: prefix, Lease: lease1, Clock: clock})
	if _, err := w1.Open(ctx); err != nil {
		t.Fatalf("w1 Open: %v", err)
	}
	defer w1.Close()

	// Accidental second writer without ForceTakeover fails fast with ErrWriterConflict.
	lease2 := NewLeaseManager(LeaseOptions{Store: ms, TTL: 30 * time.Second, RefreshInterval: time.Hour, Clock: clock})
	w2 := NewS3Store(S3Options{Store: ms, Prefix: prefix, Lease: lease2, ForceTakeover: false, Clock: clock})
	if _, err := w2.Open(ctx); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("second writer without force-takeover: got %v, want ErrWriterConflict", err)
	}

	// Explicit ForceTakeover succeeds and fences w1.
	lease3 := NewLeaseManager(LeaseOptions{Store: ms, TTL: 30 * time.Second, RefreshInterval: time.Hour, Clock: clock})
	w3 := NewS3Store(S3Options{Store: ms, Prefix: prefix, Lease: lease3, ForceTakeover: true, Clock: clock})
	if _, err := w3.Open(ctx); err != nil {
		t.Fatalf("third writer with ForceTakeover: %v", err)
	}
	defer w3.Close()
	if _, err := w1.Commit(ctx, CommitDelta{}); !errors.Is(err, ErrFenced) {
		t.Fatalf("w1 after ForceTakeover: got %v, want ErrFenced", err)
	}

	// After lease TTL expires, a fourth writer takes over without ForceTakeover.
	curNano.Store(curTime.Add(45 * time.Second).UnixNano())
	lease4 := NewLeaseManager(LeaseOptions{Store: ms, TTL: 30 * time.Second, RefreshInterval: time.Hour, Clock: clock})
	w4 := NewS3Store(S3Options{Store: ms, Prefix: prefix, Lease: lease4, ForceTakeover: false, Clock: clock})
	if _, err := w4.Open(ctx); err != nil {
		t.Fatalf("fourth writer after lease expiry: %v", err)
	}
	defer w4.Close()
}

// TestS3ChaosDeferredGCConcurrentReaderSafety runs 4 reader goroutines polling
// manifests and reading part objects while writer compacts and sweeps GC
// (gc_grace_period = 2s), asserting 0 404 NoSuchKey errors for all scans
// finishing within query.timeout < gc_grace_period.
func TestS3ChaosDeferredGCConcurrentReaderSafety(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ms := objstore.NewMemStore()
	prefix := "indexes/01JGCSAFETY000000000000000"
	const gracePeriod = 2 * time.Second
	const queryScanTime = 150 * time.Millisecond

	writer := NewS3Store(S3Options{
		Store:              ms,
		Prefix:             prefix,
		CheckpointInterval: 4,
		GCGracePeriod:      gracePeriod,
		GCSweepInterval:    150 * time.Millisecond,
		StartBackgroundGC:  true,
	})
	if _, err := writer.Open(ctx); err != nil {
		t.Fatalf("writer Open: %v", err)
	}
	defer writer.Close()

	putPart := func(id int) PartEntry {
		k := fmt.Sprintf("%s/parts/%s.part", prefix, NewULID())
		payload := []byte(fmt.Sprintf("part-payload-%d", id))
		meta, err := ms.Put(ctx, k, bytes.NewReader(payload), objstore.PutOptions{})
		if err != nil {
			t.Fatalf("Put part %d: %v", id, err)
		}

		return PartEntry{
			PartID:   uint64(id),
			Key:      k,
			ETag:     meta.ETag,
			Location: LocationS3,
			Size:     uint64(len(payload)),
		}
	}

	// Seed initial live parts.
	live := []PartEntry{putPart(1), putPart(2)}
	if _, err := writer.Commit(ctx, CommitDelta{Add: live}); err != nil {
		t.Fatalf("initial commit: %v", err)
	}

	var (
		notFoundErrors atomic.Int64
		scansDone      atomic.Int64
		stopReaders    = make(chan struct{})
		wg             sync.WaitGroup
	)

	// Start 4 concurrent stateless readers polling manifests and scanning every live part.
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reader := NewS3Store(S3Options{Store: ms, Prefix: prefix, ReadOnly: true})
			snap, err := reader.Open(ctx)
			if err != nil {
				return
			}
			defer reader.Close()
			curParts := make(map[string]PartEntry, len(snap.Parts))
			for _, p := range snap.Parts {
				curParts[p.Key] = p
			}
			curSeq := snap.Seq

			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				deltas, nextSeq, err := reader.Poll(ctx, curSeq)
				if err != nil {
					continue
				}
				for _, d := range deltas {
					for _, p := range d.Add {
						curParts[p.Key] = p
					}
					for _, r := range d.Remove {
						delete(curParts, r.Key)
					}
				}
				curSeq = nextSeq

				// Simulate a query taking queryScanTime (< gracePeriod) reading every snapshot part.
				keys := make([]string, 0, len(curParts))
				for k := range curParts {
					keys = append(keys, k)
				}
				time.Sleep(queryScanTime)
				for _, k := range keys {
					if _, _, gerr := objstore.GetObject(ctx, ms, k, objstore.GetOptions{}); errors.Is(gerr, objstore.ErrNotFound) {
						notFoundErrors.Add(1)
					}
				}
				scansDone.Add(1)
			}
		}()
	}

	// Writer continuously compacts (replaces old parts with new ones) for 2.6s
	// so background GC sweeps retired parts while readers are actively scanning.
	start := time.Now()
	nextID := 3
	for time.Since(start) < 2600*time.Millisecond {
		replacement := putPart(nextID)
		nextID++
		retired := make([]RetiredEntry, len(live))
		nowMs := time.Now().UTC().UnixMilli()
		nextSeq := writer.HeadSeq() + 1
		for i, p := range live {
			retired[i] = RetiredEntry{
				Key:          p.Key,
				Location:     LocationS3,
				Size:         p.Size,
				RetiredAtMs:  nowMs,
				RetiredAtSeq: nextSeq,
			}
		}
		if _, err := writer.Commit(ctx, CommitDelta{
			Add:    []PartEntry{replacement},
			Remove: retired,
		}); err != nil {
			t.Fatalf("compaction commit: %v", err)
		}
		live = []PartEntry{replacement}
		time.Sleep(120 * time.Millisecond)
	}

	close(stopReaders)
	wg.Wait()

	if scansDone.Load() == 0 {
		t.Fatal("expected concurrent reader scans to complete")
	}
	if errs := notFoundErrors.Load(); errs != 0 {
		t.Fatalf("readers observed %d 404 NoSuchKey errors during deferred GC", errs)
	}
	// Verify GC actually ran and advanced GCWatermarkSeq.
	finalSnap, _, err := writer.DiscoverHead(ctx)
	if err != nil {
		t.Fatalf("final DiscoverHead: %v", err)
	}
	if finalSnap.GCWatermarkSeq == 0 {
		t.Fatal("expected deferred GC to advance GCWatermarkSeq during test")
	}
}
