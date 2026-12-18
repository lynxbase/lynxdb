//go:build unix

package colstore

import (
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestBackgroundFlushReportsDiskFull(t *testing.T) {
	failed := make(chan error, 1)
	var full atomic.Bool
	replaceSyncFile(t, func(f *os.File) error {
		if full.Load() && isPartFile(f.Name()) {
			return &os.PathError{Op: "sync", Path: f.Name(), Err: syscall.ENOSPC}
		}
		return nil
	})
	s, err := OpenStore(t.TempDir(), StoreOptions{FlushInterval: time.Millisecond, OnDiskFull: func(err error) {
		select {
		case failed <- err:
		default:
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	full.Store(true)
	if _, err := s.Append([]byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-failed:
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("missing disk full notification")
	}
	// Once the failed flush has returned its batches, a timer tick must
	// not try to write them again before the volume monitor calls Sync.
	deadline := time.Now().Add(5 * time.Second)
	for !s.WriteFailed() {
		if time.Now().After(deadline) {
			t.Fatal("failed flush did not return its batches")
		}
		time.Sleep(time.Millisecond)
	}
	if err := s.flush(time.Millisecond); err != nil {
		t.Fatalf("timer retried on the full volume: %v", err)
	}
	full.Store(false)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
