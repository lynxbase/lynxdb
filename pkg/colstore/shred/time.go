package shred

import (
	"errors"
	"math"
	"strconv"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// EpochFloat converts an epoch with a fraction, in the unit that its size
// tells as EpochNanos does, to nanoseconds. A float holds about sixteen
// digits, so the fraction is taken to the microsecond. It returns false when
// the value overflows the signed int64 nanosecond range.
func EpochFloat(v float64) (int64, bool) {
	abs := math.Abs(v)
	if math.IsNaN(abs) || math.IsInf(abs, 0) {
		return 0, false
	}
	whole, frac := math.Modf(v)
	var scale int64
	var fracPart int64
	switch {
	case abs < 1e11:
		scale = 1e9
		fracPart = int64(math.Round(frac*1e6)) * 1e3
	case abs < 1e14:
		scale = 1e6
		fracPart = int64(math.Round(frac*1e3)) * 1e3
	case abs < 1e17:
		scale = 1e3
		fracPart = int64(math.Round(frac)) * 1e3
	default:
		if v < float64(math.MinInt64) || v >= float64(math.MaxInt64) {
			return 0, false
		}
		return int64(whole), true
	}
	if whole < float64(math.MinInt64) || whole >= float64(math.MaxInt64) {
		return 0, false
	}
	w := int64(whole)
	if w > math.MaxInt64/scale || w < math.MinInt64/scale {
		return 0, false
	}
	base := w * scale
	if (fracPart > 0 && base > math.MaxInt64-fracPart) || (fracPart < 0 && base < math.MinInt64-fracPart) {
		return 0, false
	}
	return base + fracPart, true
}

// parseDecimalEpoch parses a plain decimal epoch string (optional '-', digits,
// '.' and fractional digits) into exact int64 nanoseconds without float64
// precision loss. matched reports whether s had plain decimal syntax even when
// the value overflows int64 nanoseconds.
func parseDecimalEpoch(s []byte) (ns int64, ok, matched bool) {
	if len(s) == 0 {
		return 0, false, false
	}
	neg := s[0] == '-'
	i := 0
	if neg {
		i++
		if i >= len(s) {
			return 0, false, false
		}
	}
	intStart := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == intStart || i >= len(s) || s[i] != '.' {
		return 0, false, false
	}
	intEnd := i
	i++
	fracStart := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == fracStart || i != len(s) {
		return 0, false, false
	}
	absWhole, err := strconv.ParseUint(unsafe.String(unsafe.SliceData(s[intStart:intEnd]), intEnd-intStart), 10, 64)
	if err != nil {
		return 0, false, true
	}
	var scale uint64
	var fracDigits int
	switch {
	case absWhole < 1e11:
		scale, fracDigits = 1_000_000_000, 9
	case absWhole < 1e14:
		scale, fracDigits = 1_000_000, 6
	case absWhole < 1e17:
		scale, fracDigits = 1_000, 3
	default:
		scale, fracDigits = 1, 0
	}
	frac := s[fracStart:]
	var fracScaled uint64
	for j := 0; j < fracDigits; j++ {
		fracScaled *= 10
		if j < len(frac) {
			fracScaled += uint64(frac[j] - '0')
		}
	}
	if len(frac) > fracDigits && frac[fracDigits] >= '5' {
		fracScaled++
		if fracScaled >= scale {
			fracScaled -= scale
			if absWhole == math.MaxUint64 {
				return 0, false, true
			}
			absWhole++
		}
	}
	const maxNegMag = uint64(math.MaxInt64) + 1
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = maxNegMag
	}
	if absWhole > maxMag/scale {
		return 0, false, true
	}
	mag := absWhole * scale
	if fracScaled > maxMag-mag {
		return 0, false, true
	}
	mag += fracScaled
	if neg {
		if mag == maxNegMag {
			return math.MinInt64, true, true
		}
		return -int64(mag), true, true
	}
	return int64(mag), true, true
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
		return EpochNanosChecked(n)
	} else if errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	if ns, ok, matched := parseDecimalEpoch(s); matched {
		return ns, ok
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
