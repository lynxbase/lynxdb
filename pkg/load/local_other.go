//go:build !unix

package load

import "os"

func fileInode(_ os.FileInfo) uint64 { return 0 }
