// Package timestamp reads the times that log text writes, in three forms:
//
//   - RFC 3339: 2025-01-15T08:00:00.105Z, with T, t or a space between the
//     date and the time of day, and Z, z, an offset such as +02:00 or +0200,
//     or no zone, which is UTC;
//   - syslog: Jan 15 08:00:00, Jan  5 08:00:00 or Jan 5 08:00:00, in UTC;
//   - access log: 15/Jan/2025:08:00:00 +0000, without the offset in UTC.
//
// In each form the seconds may have a fraction after a point or a comma,
// with any number of digits; digits past the nanosecond are dropped.
package timestamp

import (
	"math"
	"time"
)

// scanBytes is how far into a line Find looks for the start of a time.
const scanBytes = 100

// startsAfter marks the bytes after which Find looks for a time.
var startsAfter = [256]bool{' ': true, '\t': true, '"': true, '\'': true, '[': true, '(': true, '>': true, '=': true}

// Find returns the first time in line, in nanoseconds since the Unix epoch.
// It looks for one at the start of the line and after each space, tab,
// quote, '[', '(', '>' or '=' in its first 100 bytes. year is the year of a
// syslog time, as At takes it.
func Find(line string, year int) (int64, bool) {
	end := min(len(line), scanBytes)
	for at := 0; at < end; at++ {
		if at > 0 && !startsAfter[line[at-1]] {
			continue
		}
		if t, _, ok := At(line[at:], year); ok {
			return t, true
		}
	}

	return 0, false
}

// Parse reads s as a time that fills it, in nanoseconds since the Unix
// epoch. A syslog time is its latest occurrence in UTC.
func Parse(s string) (int64, bool) {
	t, n, ok := At(s, 0)

	return t, ok && n == len(s)
}

// At reads the time at the start of s and returns it in nanoseconds since
// the Unix epoch with the length of its text. A syslog time, which names no
// year, is in year, or its latest occurrence in UTC when year is 0.
func At(s string, year int) (int64, int, bool) {
	// RFC 3339, the form of most times, is read here without a further call.
	if len(s) < 19 || s[4] != '-' {
		return otherForm(s, year)
	}
	if s[7] != '-' || (s[10] != 'T' && s[10] != ' ' && s[10] != 't') || s[13] != ':' || s[16] != ':' {
		return 0, 0, false
	}
	century, ok1 := digits2(s[0:])
	years, ok2 := digits2(s[2:])
	month, ok3 := digits2(s[5:])
	day, ok4 := digits2(s[8:])
	hour, ok5 := digits2(s[11:])
	minute, ok6 := digits2(s[14:])
	second, ok7 := digits2(s[17:])
	y := century*100 + years
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7) || !validDate(y, month, day) || hour > 23 || minute > 59 || second > 59 {
		return 0, 0, false
	}
	nanos, at := fraction(s, 19)
	offset := 0
	if at < len(s) {
		switch c := s[at]; c {
		case 'Z', 'z':
			at++
		case '+', '-':
			// utcOffset, written out here to save the call.
			width, minutesAt := 5, at+3
			if at+6 <= len(s) && s[at+3] == ':' {
				width, minutesAt = 6, at+4
			}
			if at+width > len(s) {
				break
			}
			hours, okh := digits2(s[at+1:])
			minutes, okm := digits2(s[minutesAt:])
			if !okh || !okm {
				break
			}
			if hours > 23 || minutes > 59 {
				return 0, 0, false
			}
			if offset = hours*3600 + minutes*60; c == '-' {
				offset = -offset
			}
			at += width
		}
	}

	ns, ok := unixNanos(y, month, day, hour*3600+minute*60+second-offset, nanos)
	if !ok {
		return 0, 0, false
	}
	return ns, at, true
}

// otherForm reads a syslog or an access log time at the start of s.
func otherForm(s string, year int) (int64, int, bool) {
	// The shortest form is a syslog time such as "Jan 5 08:00:00".
	if len(s) < 14 {
		return 0, 0, false
	}
	if c := s[0]; c >= '0' && c <= '9' {
		return accessLog(s)
	}

	t, n, ok := Syslog(s, year, time.Time{})
	if !ok {
		return 0, 0, false
	}
	ns, ok := unixNanosChecked(t.Unix(), int64(t.Nanosecond()))
	if !ok {
		return 0, 0, false
	}
	return ns, n, true
}

// accessLog reads 02/Jan/2006:15:04:05 -0700, the time of the common and
// combined log formats.
func accessLog(s string) (int64, int, bool) {
	if len(s) < 20 || s[2] != '/' || s[6] != '/' || s[11] != ':' || s[14] != ':' || s[17] != ':' {
		return 0, 0, false
	}
	day, ok1 := digits2(s[0:])
	month := monthOf(s[3:6])
	century, ok2 := digits2(s[7:])
	years, ok3 := digits2(s[9:])
	hour, ok4 := digits2(s[12:])
	minute, ok5 := digits2(s[15:])
	second, ok6 := digits2(s[18:])
	year := century*100 + years
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6) || !validDate(year, month, day) || hour > 23 || minute > 59 || second > 59 {
		return 0, 0, false
	}
	nanos, at := fraction(s, 20)
	offset := 0
	if at+1 < len(s) && s[at] == ' ' && (s[at+1] == '+' || s[at+1] == '-') {
		off, next, ok := utcOffset(s, at+1)
		if !ok {
			return 0, 0, false
		}
		if next > at+1 {
			offset, at = off, next
		}
	}

	ns, ok := unixNanos(year, month, day, hour*3600+minute*60+second-offset, nanos)
	if !ok {
		return 0, 0, false
	}
	return ns, at, true
}

// Syslog reads a BSD syslog time at the start of s in the zone of now and
// returns it and the length read. If year is zero, it chooses the latest
// occurrence at or before now. A zero now uses the current time in UTC.
func Syslog(s string, year int, now time.Time) (time.Time, int, bool) {
	if len(s) < 14 {
		return time.Time{}, 0, false
	}
	month := monthOf(s[0:3])
	if month == 0 || s[3] != ' ' {
		return time.Time{}, 0, false
	}
	var day, at int
	switch d4, d5 := s[4]-'0', s[5]-'0'; {
	case s[4] == ' ' && d5 <= 9:
		day, at = int(d5), 6
	case d4 <= 9 && d5 <= 9:
		day, at = int(d4)*10+int(d5), 6
	case d4 <= 9:
		day, at = int(d4), 5
	default:
		return time.Time{}, 0, false
	}
	if len(s) < at+9 || s[at] != ' ' || s[at+3] != ':' || s[at+6] != ':' {
		return time.Time{}, 0, false
	}
	hour, ok1 := digits2(s[at+1:])
	minute, ok2 := digits2(s[at+4:])
	second, ok3 := digits2(s[at+7:])
	if !(ok1 && ok2 && ok3) || hour > 23 || minute > 59 || second > 59 {
		return time.Time{}, 0, false
	}
	nanos, at := fraction(s, at+9)
	if year != 0 {
		if !validDate(year, month, day) {
			return time.Time{}, 0, false
		}
		return time.Date(year, time.Month(month), day, hour, minute, second, int(nanos), now.Location()), at, true
	}
	// Check against a leap year before searching for the last occurrence.
	// time.Date alone would turn Feb 29 into Mar 1 in an ordinary year.
	if !validDate(2000, month, day) {
		return time.Time{}, 0, false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	for year := now.Year(); ; year-- {
		if !validDate(year, month, day) {
			continue
		}
		t := time.Date(year, time.Month(month), day, hour, minute, second, int(nanos), now.Location())
		if now.Location() != time.UTC {
			// A local clock can skip a time or show it twice at a zone transition.
			if t.Day() != day || t.Hour() != hour || t.Minute() != minute {
				continue
			}
			t = latestFold(t, now)
		}
		if !t.After(now) {
			return t, at, true
		}
	}
}

// latestFold picks the later eligible instant when the clock repeats.
// time.Date may return either side of the change in offset.
func latestFold(t, now time.Time) time.Time {
	start, end := t.ZoneBounds()
	_, offset := t.Zone()
	if !end.IsZero() && end.Sub(t) <= 24*time.Hour {
		_, next := end.Zone()
		later := t.Add(time.Duration(offset-next) * time.Second)
		if !later.Before(end) && !later.After(now) {
			return later
		}
	}
	if t.After(now) && !start.IsZero() && t.Sub(start) <= 24*time.Hour {
		_, prev := start.Add(-time.Nanosecond).Zone()
		earlier := t.Add(time.Duration(offset-prev) * time.Second)
		if earlier.Before(start) {
			return earlier
		}
	}
	return t
}

func digits2(s string) (int, bool) {
	a, b := s[0]-'0', s[1]-'0'

	return int(a)*10 + int(b), a <= 9 && b <= 9
}

var monthDays = [13]int{0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}

func validDate(year, month, day int) bool {
	if month < 1 || month > 12 || day < 1 {
		return false
	}
	most := monthDays[month]
	if month == 2 && year%4 == 0 && (year%100 != 0 || year%400 == 0) {
		most = 29
	}

	return day <= most
}

// monthOf returns the number of a month from its English abbreviation,
// or 0 for any other text.
func monthOf(m string) int {
	switch m {
	case "Jan":
		return 1
	case "Feb":
		return 2
	case "Mar":
		return 3
	case "Apr":
		return 4
	case "May":
		return 5
	case "Jun":
		return 6
	case "Jul":
		return 7
	case "Aug":
		return 8
	case "Sep":
		return 9
	case "Oct":
		return 10
	case "Nov":
		return 11
	case "Dec":
		return 12
	}

	return 0
}

// fraction reads the fraction of a second at s[at:], a point or a comma
// and digits, and returns it in nanoseconds with where the text after it
// starts; without one it returns 0 and at.
func fraction(s string, at int) (int64, int) {
	if at >= len(s) || (s[at] != '.' && s[at] != ',') {
		return 0, at
	}
	nanos, scale, i := int64(0), int64(100_000_000), at+1
	for ; i < len(s) && s[i]-'0' <= 9; i++ {
		nanos += int64(s[i]-'0') * scale
		scale /= 10
	}
	if i == at+1 {
		return 0, at
	}

	return nanos, i
}

// utcOffset reads an offset from UTC at s[at:], a sign and hh:mm or hhmm,
// and returns it in seconds east of UTC with where the text after it
// starts. Text that is not an offset leaves at where it is; ok is false
// for an offset out of range.
func utcOffset(s string, at int) (offset, next int, ok bool) {
	var hours, minutes, width int
	var okh, okm bool
	switch {
	case at+6 <= len(s) && s[at+3] == ':':
		hours, okh = digits2(s[at+1:])
		minutes, okm = digits2(s[at+4:])
		width = 6
	case at+5 <= len(s):
		hours, okh = digits2(s[at+1:])
		minutes, okm = digits2(s[at+3:])
		width = 5
	}
	if !okh || !okm {
		return 0, at, true
	}
	if hours > 23 || minutes > 59 {
		return 0, 0, false
	}
	if offset = hours*3600 + minutes*60; s[at] == '-' {
		offset = -offset
	}

	return offset, at + width, true
}

const (
	// Signed int64 Unix nanosecond limits:
	//   Min: 1677-09-21T00:12:43.145224192Z (-9223372037s + 145224192ns)
	//   Max: 2262-04-11T23:47:16.854775807Z (+9223372036s + 854775807ns)
	minUnixNanoSec = -9223372037
	minUnixNanoSub = 145224192
	maxUnixNanoSec = 9223372036
	maxUnixNanoSub = 854775807
)

func unixNanosChecked(sec, nanos int64) (int64, bool) {
	// Single unsigned range check covers all interior seconds [-9223372036, 9223372035]
	// (years 1677..2262) where sec*1e9 + nanos cannot overflow for 0 <= nanos < 1e9.
	if uint64(sec+maxUnixNanoSec) < uint64(2*maxUnixNanoSec) {
		return sec*1e9 + nanos, true
	}
	if sec == maxUnixNanoSec && nanos <= maxUnixNanoSub {
		return sec*1e9 + nanos, true
	}
	if sec == minUnixNanoSec && nanos >= minUnixNanoSub {
		return math.MinInt64 + (nanos - minUnixNanoSub), true
	}
	return 0, false
}

// unixNanos returns the nanoseconds from the Unix epoch to a civil date in
// UTC and seconds from its midnight, counting the days in eras of 400 years
// that start in March. It reports false when the result falls outside the
// signed int64 nanosecond range.
func unixNanos(year, month, day, seconds int, nanos int64) (int64, bool) {
	m := month - 3
	if month <= 2 {
		year--
		m = month + 9
	}
	era := year / 400
	yoe := year - era*400
	days := era*146097 + yoe*365 + yoe/4 - yoe/100 + (153*m+2)/5 + day - 1 - 719468

	return unixNanosChecked(int64(days)*86400+int64(seconds), nanos)
}
