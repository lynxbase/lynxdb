//go:build !linux

package tier

import "os"

func adviseFileSequential(*os.File)             {}
func dropFileCacheRange(*os.File, int64, int64) {}
func startWriteback(*os.File, int64, int64)     {}

// AdviseFileSequential is a no-op on non-Linux platforms.
func AdviseFileSequential(*os.File) {}

// DropFileCacheRange is a no-op on non-Linux platforms.
func DropFileCacheRange(*os.File, int64, int64) {}

// StartWriteback is a no-op on non-Linux platforms.
func StartWriteback(*os.File, int64, int64) {}
