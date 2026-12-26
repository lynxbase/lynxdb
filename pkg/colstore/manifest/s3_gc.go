package manifest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// ValidateGCGracePeriod enforces the deferred GC safety invariant for
// production configurations: gcGrace >= MinGCGracePeriod (10m) and
// gcGrace >= queryTimeout + 2*readerPollInterval so in-flight stateless readers
// never encounter 404 NoSuchKey on retired parts.
func ValidateGCGracePeriod(gcGrace, queryTimeout, readerPollInterval time.Duration) error {
	if gcGrace < MinGCGracePeriod {
		return fmt.Errorf("manifest: gc_grace_period %s must be at least %s", gcGrace, MinGCGracePeriod)
	}
	minRequired := queryTimeout + 2*readerPollInterval
	if gcGrace < minRequired {
		return fmt.Errorf("manifest: gc_grace_period %s must be >= query.timeout + 2*reader_poll_interval (%s)",
			gcGrace, minRequired)
	}

	return nil
}

// SweepGC purges retired parts whose RetiredAtMs is older than gcGracePeriod.
// It enforces the boundary-first invariant: an LXMF v1 record advancing
// GCWatermarkSeq and listing PurgedGCKeys MUST commit via PutIfNoneMatch before
// objstore.DeleteBatch is invoked. If fenced, CAS fails and zero objects are
// deleted.
func (s *S3Store) SweepGC(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.readOnly {
		return 0, ErrReadOnly
	}
	if s.closed.Load() {
		return 0, ErrClosed
	}
	if s.fenced.Load() {
		return 0, ErrFenced
	}

	nowMs := s.clock().UTC().UnixMilli()
	graceMs := s.gcGracePeriod.Milliseconds()

	s.mu.Lock()
	var (
		eligibleKeys   []string
		newGCWatermark = s.gcSeq
	)
	for key, entry := range s.pendingGC {
		if s.pinnedKeys[key] > 0 {
			continue
		}
		if nowMs-entry.RetiredAtMs >= graceMs {
			eligibleKeys = append(eligibleKeys, key)
			if entry.RetiredAtSeq > newGCWatermark {
				newGCWatermark = entry.RetiredAtSeq
			}
		}
	}
	s.mu.Unlock()

	if len(eligibleKeys) == 0 {
		return 0, nil
	}
	slices.Sort(eligibleKeys)

	// Boundary-first: advance GCWatermarkSeq via manifest CAS before deleting.
	_, err := s.Commit(ctx, CommitDelta{
		GCWatermarkSeq: newGCWatermark,
		PurgedGCKeys:   eligibleKeys,
	})
	if err != nil {
		return 0, err
	}

	if err := objstore.DeleteBatch(ctx, s.store, eligibleKeys); err != nil {
		return 0, err
	}

	return len(eligibleKeys), nil
}

// SweepOrphans scans <prefix>/parts/ for objects that are neither live nor in
// pending_gc and whose LastModified age exceeds orphanGracePeriod (default 24h),
// removing them via DeleteBatch (up to 1,000 keys/request).
//
// Operators should also configure an S3 bucket lifecycle rule
// (AbortIncompleteMultipartUpload after 1 day) to clean up abandoned multipart
// uploads.
func (s *S3Store) SweepOrphans(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.readOnly {
		return 0, ErrReadOnly
	}
	if s.closed.Load() {
		return 0, ErrClosed
	}
	if s.fenced.Load() {
		return 0, ErrFenced
	}

	now := s.clock().UTC()
	var candidates []string
	err := objstore.ListAfter(ctx, s.store, s.partsPrefix, "", func(om objstore.ObjectMeta) error {
		if om.LastModified.IsZero() || now.Sub(om.LastModified) < s.orphanGracePeriod {
			return nil
		}
		candidates = append(candidates, om.Key)

		return nil
	})
	if err != nil {
		return 0, err
	}
	if len(candidates) == 0 {
		return 0, nil
	}

	// Re-check against live and pending_gc under lock and ensure we are not fenced.
	s.mu.Lock()
	if s.fenced.Load() || s.closed.Load() {
		s.mu.Unlock()
		if s.fenced.Load() {
			return 0, ErrFenced
		}

		return 0, ErrClosed
	}
	orphans := candidates[:0]
	for _, k := range candidates {
		if _, isLive := s.live[k]; isLive {
			continue
		}
		if stem, ok := strings.CutSuffix(k, ".lxidx"); ok {
			if p, live := s.live[stem+".part"]; live && p.entry.Impacts != nil {
				continue
			}
		}
		if s.sidecarRefs[k] > 0 {
			continue
		}
		if _, isPending := s.pendingGC[k]; isPending {
			continue
		}
		orphans = append(orphans, k)
	}
	s.mu.Unlock()

	if len(orphans) == 0 {
		return 0, nil
	}
	if err := objstore.DeleteBatch(ctx, s.store, orphans); err != nil {
		return 0, err
	}

	return len(orphans), nil
}

// StartGC launches the background deferred-GC and orphan-sweep loop. The loop
// halts immediately on Close or ErrFenced and is awaited by Close.
func (s *S3Store) StartGC() {
	if s.readOnly {
		return
	}
	s.bgMu.Lock()
	if s.bgClosed || s.bgStop != nil {
		s.bgMu.Unlock()

		return
	}
	stopCh := make(chan struct{})
	s.bgStop = stopCh
	s.bgWG.Add(1)
	s.bgMu.Unlock()

	go func() {
		defer s.bgWG.Done()
		gcTicker := time.NewTicker(s.gcSweepInterval)
		orphanTicker := time.NewTicker(s.orphanSweepInterval)
		defer gcTicker.Stop()
		defer orphanTicker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-gcTicker.C:
				if s.fenced.Load() || s.closed.Load() {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				_, err := s.SweepGC(ctx)
				cancel()
				if err != nil && s.fenced.Load() {
					return
				}
			case <-orphanTicker.C:
				if s.fenced.Load() || s.closed.Load() {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				_, err := s.SweepOrphans(ctx)
				cancel()
				if err != nil && s.fenced.Load() {
					return
				}
			}
		}
	}()
}

func (s *S3Store) signalBackgroundStop() {
	s.bgMu.Lock()
	if !s.bgClosed {
		s.bgClosed = true
		if s.bgStop != nil {
			close(s.bgStop)
		}
	}
	s.bgMu.Unlock()
}

func (s *S3Store) stopBackground() {
	s.signalBackgroundStop()
	s.bgWG.Wait()
}
