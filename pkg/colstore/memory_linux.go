//go:build linux

package colstore

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// physicalMemory returns the bytes of memory the process may use: the
// machine's, or less when a cgroup sets a limit; zero when unknown.
func physicalMemory() uint64 {
	var info unix.Sysinfo_t
	if unix.Sysinfo(&info) != nil {
		return 0
	}
	membership, _ := os.ReadFile("/proc/self/cgroup")

	return cgroupMemory("/sys/fs/cgroup", string(membership), uint64(info.Totalram)*uint64(info.Unit))
}

// A child with an unlimited memory.max still shares every ancestor's limit.
func cgroupMemory(root, membership string, total uint64) uint64 {
	group := "/"
	for line := range strings.SplitSeq(membership, "\n") {
		if name, ok := strings.CutPrefix(line, "0::/"); ok {
			group = filepath.Clean("/" + name)
			break
		}
	}
	for {
		if limit, err := os.ReadFile(filepath.Join(root, group, "memory.max")); err == nil {
			if n, err := strconv.ParseUint(strings.TrimSpace(string(limit)), 10, 64); err == nil && n > 0 {
				total = min(total, n)
			}
		}
		if group == "/" {
			return total
		}
		group = filepath.Dir(group)
	}
}
