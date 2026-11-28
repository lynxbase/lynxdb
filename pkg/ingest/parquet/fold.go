package parquet

// foldUnits are the units, in nanoseconds, that the values of a time column
// may cut the times of their rows to; each divides the next.
var foldUnits = [...]int64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 60e9, 3600e9, 86400e9}

// fold tells whether every value of a time column is the time of its row
// cut down to one unit, so that the store keeps the column at next to no
// cost beside the row times.
type fold struct {
	seen, off bool
	// lag is the most that the time of a row is past its value, and fit
	// the coarsest of foldUnits that every value is a whole number of.
	lag int64
	fit int
}

// add takes value vi of v, a time in nanoseconds, of a row at time t.
func (f *fold) add(v *values, vi int, t int64) {
	x := v.ints[vi]
	lag := t - x
	if v.bools[vi] == 0 || x > t || lag < 0 {
		f.off = true

		return
	}
	if !f.seen {
		f.seen, f.fit = true, len(foldUnits)-1
	}
	f.lag = max(f.lag, lag)
	for f.fit > 0 && x%foldUnits[f.fit] != 0 {
		f.fit--
	}
	// No unit that the values are whole numbers of covers the lag.
	f.off = f.lag >= foldUnits[f.fit]
}

// merge takes the values that o has seen.
func (f *fold) merge(o *fold) {
	switch {
	case !o.seen && !o.off:
	case !f.seen && !f.off:
		*f = *o
	default:
		f.off = f.off || o.off
		f.lag, f.fit = max(f.lag, o.lag), min(f.fit, o.fit)
	}
}

// folds reports whether the values seen are the times of their rows cut
// to a unit of least nanoseconds or more.
func (f *fold) folds(least int64) bool {
	if !f.seen || f.off {
		return false
	}
	for _, u := range foldUnits[:f.fit+1] {
		if u >= least && f.lag < u {
			return true
		}
	}

	return false
}
