//go:build linux

package tier

import (
	"os"

	"golang.org/x/sys/unix"
)

func adviseFileSequential(f *os.File) {
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_SEQUENTIAL)
}

func dropFileCacheRange(f *os.File, off, n int64) {
	if n > 0 {
		_ = unix.Fadvise(int(f.Fd()), off, n, unix.FADV_DONTNEED)
	}
}

func startWriteback(f *os.File, off, n int64) {
	if n > 0 {
		_ = unix.SyncFileRange(int(f.Fd()), off, n, unix.SYNC_FILE_RANGE_WRITE)
	}
}

// AdviseFileSequential hints sequential read access on f (Linux FADV_SEQUENTIAL).
func AdviseFileSequential(f *os.File) { adviseFileSequential(f) }

// DropFileCacheRange evicts [off, off+n) from the kernel page cache (Linux FADV_DONTNEED).
func DropFileCacheRange(f *os.File, off, n int64) { dropFileCacheRange(f, off, n) }

// StartWriteback initiates asynchronous writeback on [off, off+n) (Linux SYNC_FILE_RANGE_WRITE).
func StartWriteback(f *os.File, off, n int64) { startWriteback(f, off, n) }
