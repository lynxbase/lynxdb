//go:build !unix

package indexer

import "runtime"

func processPeakRSSBytes() int64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	return int64(ms.Sys)
}
