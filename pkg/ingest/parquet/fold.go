package parquet

import "github.com/lynxbase/lynxdb/pkg/timestamp"

// addFold takes value vi of v, a time in nanoseconds, of a row at time t.
func addFold(f *timestamp.Fold, v *values, vi int, t int64) {
	if v.bools[vi] == 0 {
		*f = timestamp.NotFolded
		return
	}
	*f = f.Add(v.ints[vi], t)
}
