//go:build !linux

package tier

import "os"

func adviseFileSequential(*os.File)             {}
func dropFileCacheRange(*os.File, int64, int64) {}
func startWriteback(*os.File, int64, int64)     {}
