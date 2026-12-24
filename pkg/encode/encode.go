// Package encode serializes columnar execution results and row-pipeline
// fallbacks directly into pooled byte buffers without materializing
// intermediate per-row Go maps.
package encode

import (
	"slices"
	"strings"
	"sync"
)

const (
	// defaultBufCap is the initial capacity of pooled response buffers (256 KiB).
	defaultBufCap = 256 << 10
	// maxPoolBufCap caps pooled buffer retention at 4 MiB so outlier responses
	// do not pin large backing arrays in the pool.
	maxPoolBufCap = 4 << 20
)

// Buffer wraps a pooled byte slice so sync.Pool.Put stores a pointer without
// allocating a slice-header interface box.
type Buffer struct {
	B []byte
}

var bufPool = sync.Pool{
	New: func() any {
		return &Buffer{B: make([]byte, 0, defaultBufCap)}
	},
}

// GetBuffer returns a reset Buffer from the shared pool with at least 256 KiB
// capacity. Callers must return it with PutBuffer after writing the response.
func GetBuffer() *Buffer {
	b := bufPool.Get().(*Buffer)
	b.B = b.B[:0]

	return b
}

// PutBuffer returns b to the shared pool, discarding buffers larger than 4 MiB.
func PutBuffer(b *Buffer) {
	if b == nil || cap(b.B) > maxPoolBufCap {
		return
	}
	b.B = b.B[:0]
	bufPool.Put(b)
}

// builtinFieldRank returns the canonical display rank for LynxDB internal
// fields (matching internal/output), or -1 for user-defined fields.
func builtinFieldRank(name string) int {
	switch name {
	case "_time":
		return 0
	case "_raw":
		return 1
	case "index":
		return 2
	case "_source":
		return 3
	case "_sourcetype":
		return 4
	case "source":
		return 5
	case "sourcetype":
		return 6
	case "host":
		return 7
	default:
		return -1
	}
}

// compareColumnNames orders builtin fields by their canonical display rank,
// followed by user-defined fields in ascending lexicographical order.
func compareColumnNames(a, b string) int {
	ra, rb := builtinFieldRank(a), builtinFieldRank(b)
	switch {
	case ra >= 0 && rb >= 0:
		return ra - rb
	case ra >= 0:
		return -1
	case rb >= 0:
		return 1
	default:
		return strings.Compare(a, b)
	}
}

// OrderColumns sorts names in place into canonical display order: builtin
// fields first, then user-defined fields alphabetically.
func OrderColumns(names []string) {
	slices.SortFunc(names, compareColumnNames)
}
