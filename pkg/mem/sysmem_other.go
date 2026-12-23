//go:build !linux && !darwin

package mem

// PhysicalMemory returns zero on platforms without a configured sysmem probe.
func PhysicalMemory() uint64 { return 0 }
