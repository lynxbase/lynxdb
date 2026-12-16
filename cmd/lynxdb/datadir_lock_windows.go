//go:build windows

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// errSharingViolation is ERROR_SHARING_VIOLATION (32), the error CreateFile
// returns when another handle holds the file without sharing it.
const errSharingViolation = syscall.Errno(32)

// lockFile opens path with no sharing, so a second open for writing or
// reading fails while the handle is open. The handle closes at process exit.
func lockFile(path string) (*os.File, error) {
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		if errors.Is(err, errSharingViolation) {
			return nil, errDataDirHeld
		}

		return nil, fmt.Errorf("open lock file: %w", err)
	}

	return os.NewFile(uintptr(h), path), nil
}
