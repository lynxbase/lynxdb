//go:build windows

package spill

import (
	"errors"
	"syscall"
)

// unlinkOnOpen is a no-op on Windows because open files cannot be unlinked
// before Close(); Close() removes the file and SweepStale() reclaims crashes.
func unlinkOnOpen(string) error {
	return nil
}

func isNoSpaceErr(err error) bool {
	const errDiskFull syscall.Errno = 112
	return errors.Is(err, errDiskFull)
}

func pidAlive(int) bool {
	return false
}
