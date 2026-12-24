//go:build unix

package spill

import (
	"errors"
	"os"
	"syscall"
)

// unlinkOnOpen removes the directory entry immediately after opening on Unix
// so the kernel reclaims 100% of blocks on Close() or SIGKILL while the open
// file descriptor remains readable and writable.
func unlinkOnOpen(path string) error {
	return os.Remove(path)
}

func isNoSpaceErr(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}

// pidAlive reports whether a process with pid is currently running.
func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
