package wordexp

import (
	"slices"
	"time"
)

func nanotime() int64 { return time.Now().UnixNano() }

// sortByRows orders codes by falling rows, then by code.
func sortByRows(codes []uint32, rows []int) {
	slices.SortFunc(codes, func(a, b uint32) int {
		if d := rows[b] - rows[a]; d != 0 {
			return d
		}

		return int(a) - int(b)
	})
}

func sortUint32(s []uint32) { slices.Sort(s) }
