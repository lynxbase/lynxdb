package timestamp

// Fold holds the interval of truncation units for which every observed
// value equals its row time rounded down. Zero means no values. Each unit
// divides the next, so the two inclusive endpoints fit in one byte.
type Fold uint8

// NotFolded means no single unit works for all the values.
const NotFolded Fold = 0xff

// Index zero is reserved for the empty observation.
var units = [...]int64{0, 1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 60e9, 3600e9, 86400e9}

// Valid reports whether f encodes a nonempty interval.
func (f Fold) Valid() bool {
	return f>>4 != 0 && f>>4 <= f&15 && f&15 < Fold(len(units))
}

// Supports reports whether a unit at least as coarse as least (ns) works.
func (f Fold) Supports(least int64) bool { return f.Valid() && units[f&15] >= least }

// Add includes value x at row time t, both in Unix nanoseconds. A unit
// must divide x and be strictly larger than t-x, even before the epoch.
func (f Fold) Add(x, t int64) Fold {
	if x > t || f&15 >= Fold(len(units)) {
		return NotFolded
	}
	if f == 0 {
		f = 1<<4 | Fold(len(units)-1)
	}
	lo, hi := f>>4, f&15
	if lo == 0 || lo > hi {
		return NotFolded
	}
	lag := uint64(t) - uint64(x)
	for lag >= uint64(units[lo]) {
		if lo == hi {
			return NotFolded
		}
		lo++
	}
	for hi > 1 && x%units[hi] != 0 {
		if hi == lo {
			return NotFolded
		}
		hi--
	}
	return lo<<4 | hi
}

// Intersect combines independently observed rows. Absent values impose
// no restriction, while an incompatible value rules out the entire path.
func (f Fold) Intersect(g Fold) Fold {
	if f == 0 {
		return g
	}
	if g == 0 {
		return f
	}
	lo, hi := max(f>>4, g>>4), min(f&15, g&15)
	if lo > hi || lo == 15 {
		return NotFolded
	}
	return lo<<4 | hi
}

// DecimalPower returns the coarsest unit the timed codec can represent
// (ns, us, ms or seconds), as a power of ten nanoseconds.
func (f Fold) DecimalPower() (byte, bool) {
	for power := 9; power >= 0; power -= 3 {
		i := Fold(power + 1)
		if f>>4 <= i && i <= f&15 {
			return byte(power), true
		}
	}
	return 0, false
}
