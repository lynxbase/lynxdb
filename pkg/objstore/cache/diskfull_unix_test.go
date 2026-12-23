//go:build !windows

package cache

import "golang.org/x/sys/unix"

func diskFullTestError() error {
	return unix.ENOSPC
}
