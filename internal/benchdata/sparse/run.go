// Package sparse generates two runs that alternate at every row when merged.
package sparse

import (
	"strconv"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Rows is the number of rows in each run, one full block.
const Rows = 16384

// Run returns run 0 or 1. Each field is present on every other input row.
func Run(run, fields int) *shred.Batch {
	batch := shred.NewBatch(shred.Options{})
	times := make([]int64, Rows)
	for row := range times {
		times[row] = int64(2*row + run)
	}
	for j := range fields {
		col := batch.Col("f"+strconv.Itoa(j), vec.KindInt)
		for row := j % 2; row < Rows; row += 2 {
			col.AppendInt(row, times[row]+int64(j))
		}
	}
	batch.AppendRows(times, 0)
	return batch
}
