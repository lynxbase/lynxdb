//go:build unix

package main

import (
	"errors"
	"strings"
	"syscall"
	"testing"
)

// TestDataDirLockFailsWhenFilesystemRefusesLocks makes flock fail with the
// errors that NFS and FUSE mounts return when they refuse locks. The server
// must not start without the hold, so acquire has to refuse with an error that
// names the directory and the underlying error.
func TestDataDirLockFailsWhenFilesystemRefusesLocks(t *testing.T) {
	orig := flockFn
	t.Cleanup(func() { flockFn = orig })

	for _, errno := range []syscall.Errno{syscall.ENOLCK, syscall.ENOSYS, syscall.ENOTSUP, syscall.EOPNOTSUPP} {
		t.Run(errno.Error(), func(t *testing.T) {
			dir := t.TempDir()
			flockFn = func(int, int) error { return errno }

			l, err := acquireDataDirLock(dir)
			if err == nil {
				_ = l.Close()
				t.Fatalf("acquire with flock failing with %v: got a hold, want refusal", errno)
			}
			if !errors.Is(err, errno) {
				t.Errorf("acquire error %q does not wrap %v", err, errno)
			}
			if !strings.Contains(err.Error(), dir) {
				t.Errorf("acquire error %q does not name the data directory %q", err, dir)
			}
			if errors.Is(err, errDataDirHeld) {
				t.Errorf("acquire error %q reports another server, want the lock failure", err)
			}
		})
	}
}
