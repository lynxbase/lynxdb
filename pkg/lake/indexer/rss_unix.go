//go:build unix

package indexer

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

func processPeakRSSBytes() int64 {
	// On Linux, /proc/self/status VmHWM reports exact process peak RSS in KiB.
	if runtime.GOOS == "linux" {
		if raw, err := os.ReadFile("/proc/self/status"); err == nil {
			for line := range strings.SplitSeq(string(raw), "\n") {
				if strings.HasPrefix(line, "VmHWM:") {
					fields := strings.Fields(line)
					if len(fields) >= 2 {
						if kib, perr := strconv.ParseInt(fields[1], 10, 64); perr == nil && kib > 0 {
							return kib * 1024
						}
					}
				}
			}
		}
	}
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err == nil && ru.Maxrss > 0 {
		// Darwin reports Maxrss in bytes; Linux/BSD report KiB.
		if runtime.GOOS == "darwin" {
			return int64(ru.Maxrss)
		}

		return int64(ru.Maxrss) * 1024
	}

	return 0
}
