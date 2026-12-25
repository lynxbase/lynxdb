//go:build unix

package objstore

import (
	"context"
	"fmt"
	"os"
	"syscall"
	"time"
)

func fileInode(fi os.FileInfo) uint64 {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st != nil {
		return uint64(st.Ino)
	}

	return 0
}

func fsyncDir(dir string) {
	f, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = f.Sync()
	_ = f.Close()
}

func acquireFileCASLock(ctx context.Context, lockPath string) (func(), error) {
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("localfs open cas lock %s: %w", lockPath, err)
	}
	fd := int(f.Fd())
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() {
				_ = syscall.Flock(fd, syscall.LOCK_UN)
				_ = f.Close()
			}, nil
		}
		if err != syscall.EWOULDBLOCK && err != syscall.EAGAIN {
			_ = f.Close()

			return nil, fmt.Errorf("localfs flock %s: %w", lockPath, err)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()

			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}
