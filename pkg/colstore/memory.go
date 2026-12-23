package colstore

import "github.com/lynxbase/lynxdb/pkg/mem"

// physicalMemory returns the bytes of RAM available to the process, or zero
// when unknown.
func physicalMemory() uint64 { return mem.PhysicalMemory() }
