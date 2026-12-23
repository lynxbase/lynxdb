//go:build darwin

package mem

import "golang.org/x/sys/unix"

// PhysicalMemory returns the bytes of physical RAM on the machine, or zero
// when unknown.
func PhysicalMemory() uint64 {
	n, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return 0
	}

	return n
}
