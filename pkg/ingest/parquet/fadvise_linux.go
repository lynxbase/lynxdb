//go:build linux

package parquet

import (
	"os"

	"golang.org/x/sys/unix"
)

// fadviseWillNeed advises the kernel to prefetch [offset, offset+length) into
// the page cache for sequential local-disk Parquet reads without extra heap copies.
func fadviseWillNeed(f *os.File, offset, length int64) {
	if f == nil || length <= 0 || offset < 0 {
		return
	}
	_ = unix.Fadvise(int(f.Fd()), offset, length, unix.FADV_WILLNEED)
}
