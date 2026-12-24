//go:build windows

package spill

import (
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

func statVolumeSpace(dir string) (freeBytes, totalBytes uint64, err error) {
	path, err := windows.UTF16PtrFromString(existingAncestor(dir))
	if err != nil {
		return 0, 0, err
	}
	var avail, total uint64
	if err := windows.GetDiskFreeSpaceEx(path, &avail, &total, nil); err != nil {
		return 0, 0, err
	}
	return avail, total, nil
}

func sameFilesystem(dirA, dirB string) (bool, error) {
	absA, err := filepath.Abs(existingAncestor(dirA))
	if err != nil {
		return false, err
	}
	absB, err := filepath.Abs(existingAncestor(dirB))
	if err != nil {
		return false, err
	}
	return strings.EqualFold(filepath.VolumeName(absA), filepath.VolumeName(absB)), nil
}
