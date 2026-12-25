//go:build windows

package sysdb

import "golang.org/x/sys/windows"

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
