//go:build windows

package cache

import "golang.org/x/sys/windows"

func statVolumeSpace(dir string) (freeBytes, totalBytes uint64, err error) {
	path, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, 0, err
	}
	err = windows.GetDiskFreeSpaceEx(path, &freeBytes, &totalBytes, nil)
	return freeBytes, totalBytes, err
}
