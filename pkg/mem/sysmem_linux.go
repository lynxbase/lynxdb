//go:build linux

package mem

import (
	"os"

	"golang.org/x/sys/unix"
)

// PhysicalMemory returns the bytes of RAM available to the process, capped by
// any enclosing cgroup v2 memory.max limit, or zero when unknown.
func PhysicalMemory() uint64 {
	var info unix.Sysinfo_t
	if unix.Sysinfo(&info) != nil {
		return 0
	}
	membership, _ := os.ReadFile("/proc/self/cgroup")

	return cgroupMemory("/sys/fs/cgroup", string(membership), uint64(info.Totalram)*uint64(info.Unit))
}
