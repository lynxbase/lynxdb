//go:build windows

package cache

import "golang.org/x/sys/windows"

func diskFullTestError() error {
	return windows.ERROR_DISK_FULL
}
