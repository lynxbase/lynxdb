//go:build unix

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// flockFn takes the lock. It is a variable so a test can make it fail with the
// errors that some NFS and FUSE mounts return.
var flockFn = syscall.Flock

// lockFile opens path and takes a non-blocking exclusive flock on it.
// flock is per open file description and is released when the descriptor
// closes or the process exits.
func lockFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := flockFn(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errDataDirHeld
		}

		// Any other failure, including ENOLCK, ENOSYS and ENOTSUP from
		// filesystems without lock support, leaves the lock not held, so the
		// server does not start.
		return nil, fmt.Errorf("flock: %w", err)
	}

	return f, nil
}
