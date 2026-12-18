//go:build !windows

package colstore

import (
	"errors"

	"golang.org/x/sys/unix"
)

// IsDiskFull reports a volume or quota exhausted by a write.
func IsDiskFull(err error) bool {
	return errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT)
}
