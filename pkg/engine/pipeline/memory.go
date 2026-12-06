package pipeline

import (
	"math/bits"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/event"
)

const (
	eventValueSize = int64(unsafe.Sizeof(event.Value{}))
	// mapSlotSize approximates one Go map entry (16B string key + 40B Value +
	// 1B control byte).
	mapSlotSize = 16 + eventValueSize + 1
	// mapHeaderSize approximates the Go map header plus slice slot overhead.
	mapHeaderSize = 64
)

// ValueBytes returns the heap bytes referenced by v beyond the Value struct
// itself (string payloads, array slices, nested objects).
func ValueBytes(v event.Value) int64 {
	switch v.Type() {
	case event.FieldTypeString:
		return int64(len(v.AsString()))
	case event.FieldTypeArray:
		elems := v.AsArray()
		n := int64(32) + int64(cap(elems))*eventValueSize
		for _, e := range elems {
			n += ValueBytes(e)
		}

		return n
	case event.FieldTypeObject:
		return 32 + RowBytes(v.AsObject())
	}

	return 0
}

// RowBytes estimates the heap bytes held by a single row map and its values.
func RowBytes(row map[string]event.Value) int64 {
	k := len(row)
	if k == 0 {
		return mapHeaderSize
	}
	slots := mapSlots(k)
	n := mapHeaderSize + int64(slots)*mapSlotSize
	for _, v := range row {
		n += ValueBytes(v)
	}

	return n
}

// RowsBytes estimates the heap bytes held by a slice of row maps.
func RowsBytes(rows []map[string]event.Value) int64 {
	n := int64(cap(rows)) * 8
	for _, r := range rows {
		n += RowBytes(r)
	}

	return n
}

// BatchBytes estimates the heap bytes held by a columnar Batch's backing
// slices and value payloads.
func BatchBytes(b *Batch) int64 {
	if b == nil {
		return 0
	}
	n := int64(mapHeaderSize) + int64(len(b.Columns))*64
	for _, col := range b.Columns {
		n += int64(cap(col)) * eventValueSize
		limit := min(b.Len, len(col))
		for i := 0; i < limit; i++ {
			n += ValueBytes(col[i])
		}
	}
	for _, pres := range b.Present {
		n += int64(cap(pres))
	}

	return n
}

// mapSlots returns the approximate power-of-two slot count for a Go map
// holding k entries at ~87.5% max load factor.
func mapSlots(k int) int {
	need := max(8, (k*8+6)/7)

	return 1 << bits.Len(uint(need-1))
}
