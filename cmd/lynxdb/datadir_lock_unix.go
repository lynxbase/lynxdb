//go:build unix

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// lockFile opens path and takes a non-blocking exclusive flock on it.
// flock is per open file description and is released when the descriptor
// closes or the process exits.
func lockFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errDataDirHeld
		}
		// NFS without a lock manager returns ENOLCK, FUSE mounts without
		// flock return ENOSYS, and some filesystems return ENOTSUP.
		if errors.Is(err, syscall.ENOLCK) || errors.Is(err, syscall.ENOSYS) ||
			errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP) {
			return nil, fmt.Errorf("%w: flock: %w", errLockUnsupported, err)
		}

		return nil, fmt.Errorf("flock: %w", err)
	}

	return f, nil
}
