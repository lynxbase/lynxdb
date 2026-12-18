package colstore

import (
	"errors"

	"golang.org/x/sys/windows"
)

// IsDiskFull reports a volume or quota exhausted by a write.
func IsDiskFull(err error) bool {
	return errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL) || errors.Is(err, windows.ERROR_DISK_QUOTA_EXCEEDED)
}
