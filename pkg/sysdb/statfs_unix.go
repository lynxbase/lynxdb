//go:build !windows

package sysdb

import (
	"errors"

	"golang.org/x/sys/unix"
)

func statVolumeSpace(dir string) (freeBytes, totalBytes uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		if !errors.Is(err, unix.ENOENT) {
			return 0, 0, err
		}
		if err := unix.Statfs(existingAncestor(dir), &st); err != nil {
			return 0, 0, err
		}
	}
	if int64(st.Bsize) <= 0 {
		return 0, 0, nil
	}
	bsize := uint64(st.Bsize)
	if int64(st.Bavail) > 0 {
		freeBytes = uint64(st.Bavail) * bsize
	}
	if int64(st.Blocks) > 0 {
		totalBytes = uint64(st.Blocks) * bsize
	}

	return freeBytes, totalBytes, nil
}
