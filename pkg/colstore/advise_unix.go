//go:build unix

package colstore

import (
	"os"

	"golang.org/x/sys/unix"
)

var pageSize = os.Getpagesize()

// adviseRandom tells the kernel that a mapped part is read at scattered
// places, so that a page fault brings in the page asked for and not a window
// of neighbours that nobody reads.
func adviseRandom(data []byte) {
	if len(data) > 0 {
		_ = unix.Madvise(data, unix.MADV_RANDOM)
	}
}

// adviseSequential tells the kernel that a staged mapped part is read
// sequentially during a load merge.
func adviseSequential(data []byte) {
	if len(data) > 0 {
		_ = unix.Madvise(data, unix.MADV_SEQUENTIAL)
	}
}

// adviseStep caps a single MADV_WILLNEED call at 1 MiB so large coalesced
// batch spans (128-256 KiB+) submit inside one kernel readahead / blk_plug
// window without holding mmap_lock over multi-megabyte ranges.
const adviseStep = 1 << 20

// adviseWillNeed asks for n bytes at off of a mapped part ahead of the
// faults that reading them page by page would take.
func adviseWillNeed(data []byte, off, n int) {
	end := min(off+n, len(data))
	for at := off &^ (pageSize - 1); at < end; at += adviseStep {
		_ = unix.Madvise(data[at:min(at+adviseStep, end)], unix.MADV_WILLNEED)
	}
}

// adviseDontNeed lets go of the resident pages of a mapped part; they are
// read from the file again when touched.
func adviseDontNeed(data []byte) {
	if len(data) > 0 {
		_ = unix.Madvise(data, unix.MADV_DONTNEED)
	}
}
