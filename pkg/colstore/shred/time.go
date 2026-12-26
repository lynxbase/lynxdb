package shred

import (
	"math"
	"strconv"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// EpochFloat converts an epoch with a fraction, in the unit that its size
// tells as EpochNanos does, to nanoseconds. A float holds about sixteen
// digits, so the fraction is taken to the microsecond.
func EpochFloat(v float64) (int64, bool) {
	abs := math.Abs(v)
	if abs != abs || abs > 9e18 {
		return 0, false
	}
	whole, frac := math.Modf(v)
	switch {
	case abs < 1e11:
		return int64(whole)*1e9 + int64(math.Round(frac*1e6))*1e3, true
	case abs < 1e14:
		return int64(whole)*1e6 + int64(math.Round(frac*1e3))*1e3, true
	case abs < 1e17:
		return int64(whole)*1e3 + int64(math.Round(frac))*1e3, true
	}

	return int64(whole), true
}

// ParseTime reads a time as text, in a form that timestamp.Parse reads, or
// a number as an epoch.
func ParseTime(s []byte) (int64, bool) {
	text := unsafe.String(unsafe.SliceData(s), len(s))
	if t, ok := timestamp.Parse(text); ok {
		return t, true
	}
	if len(s) == 0 || len(s) > 40 {
		return 0, false
	}
	if n, err := strconv.ParseInt(text, 10, 64); err == nil {
		return EpochNanos(n), true
	}
	if f, err := strconv.ParseFloat(text, 64); err == nil {
		return EpochFloat(f)
	}

	return 0, false
}

// UpdateTimeFolds records the newly appended values before a buffer becomes
// visible. Sorting changes neither the summary nor the number of values.
func (b *Batch) UpdateTimeFolds() {
	for _, c := range b.cols {
		if c.Kind != vec.KindString || int(c.folded) == c.Count || c.fold == timestamp.NotFolded {
			continue
		}
		c.fold, _ = c.foldTimes(b.Times, int(c.folded), c.fold)
		c.folded = int32(c.Count)
	}
}

// BufferedTimeFold returns the summary last recorded by UpdateTimeFolds.
func (c *Column) BufferedTimeFold() timestamp.Fold { return c.fold }

// TimeFold checks a block's strings against their row times. The second
// result says that canonical UTC spelling and integer division toward zero
// both reproduce them, so the timed codec can write zero differences.
func (c *Column) TimeFold(times []int64) (timestamp.Fold, bool) {
	return c.foldTimes(times, 0, 0)
}

func (c *Column) foldTimes(times []int64, from int, f timestamp.Fold) (timestamp.Fold, bool) {
	canonical := true
	for i := from; i < c.Count; i++ {
		v := c.Bytes(i)
		if len(v) < 20 || len(v) > 35 || v[4] != '-' || v[10] != 'T' {
			return timestamp.NotFolded, false
		}
		end := len(v) - 1
		if v[end] != 'Z' {
			end -= 5
			if end < 19 || (v[end] != '+' && v[end] != '-') || v[end+3] != ':' {
				return timestamp.NotFolded, false
			}
			canonical = false
		}
		if end != 19 && (end < 21 || end > 29 || v[19] != '.') {
			return timestamp.NotFolded, false
		}
		x, ok := timestamp.Parse(unsafe.String(unsafe.SliceData(v), len(v)))
		if !ok {
			return timestamp.NotFolded, false
		}
		// A date just outside the Unix nanosecond range wraps to
		// the opposite sign. Parse has already validated the digits.
		year := 1000*int(v[0]-'0') + 100*int(v[1]-'0') + 10*int(v[2]-'0') + int(v[3]-'0')
		if year < 1677 || year > 2262 || year == 1677 && x >= 0 || year == 2262 && x < 0 {
			return timestamp.NotFolded, false
		}
		t := times[c.Row(i)]
		f = f.Add(x, t)
		if f == timestamp.NotFolded {
			return f, false
		}
		if t < 0 || end > 19 && v[end-1] == '0' {
			canonical = false
		}
	}
	return f, canonical
}
