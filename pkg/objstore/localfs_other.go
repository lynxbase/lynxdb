//go:build !unix

package objstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

func fileInode(_ os.FileInfo) uint64 {
	return 0
}

func fsyncDir(_ string) {}

func acquireFileCASLock(ctx context.Context, lockPath string) (func(), error) {
	for {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()

			return func() {
				_ = os.Remove(lockPath)
			}, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("localfs cas lock %s: %w", lockPath, err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}
