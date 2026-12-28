package shred

import (
	"math"
	"testing"
	"time"
)

func TestParseTimeReadsTheCommonForms(t *testing.T) {
	at := time.Date(2024, 11, 21, 16, 9, 27, 95_000_000, time.UTC)
	for text, want := range map[string]time.Time{
		"2024-11-21T16:09:27.095Z":           at,
		"2024-11-21 16:09:27.095":            at,
		"2024-11-21T16:09:27,095":            at,
		"2024-11-21T18:09:27.095+02:00":      at,
		"2024-11-21T10:39:27.095-0530":       at,
		"2024-11-21T16:09:27Z":               at.Truncate(time.Second),
		"2024-11-21T16:09:27.095123456Z":     at.Add(123456),
		"2024-11-21T16:09:27.0951234567891Z": at.Add(123456),
		"2024-02-29T23:59:59Z":               time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC),
		"1969-12-31T23:59:59.5Z":             time.Unix(-1, 500_000_000),
		"1677-09-21T00:12:43.145224192Z":     time.Unix(0, math.MinInt64),
		"2262-04-11T23:47:16.854775807Z":     time.Unix(0, math.MaxInt64),
		"1732205367":                         time.Unix(1732205367, 0),
		"1732205367095":                      time.Unix(1732205367, 95_000_000),
		"1732205367.095":                     time.Unix(1732205367, 95_000_000),
		"1700000000.123456789":               time.Unix(1700000000, 123_456_789),
		"-9223372036854775808":               time.Unix(0, math.MinInt64),
		"-9223372036854775807":               time.Unix(0, math.MinInt64+1),
		"9223372036854775807":                time.Unix(0, math.MaxInt64),
		"2024-11-21t16:09:27.095z":           at,
		"21/Nov/2024:18:09:27.095 +0200":     at,
	} {
		got, ok := ParseTime([]byte(text))
		if !ok || got != want.UnixNano() {
			t.Errorf("%s: %d %v, want %d", text, got, ok, want.UnixNano())
		}
	}
	for _, text := range []string{"", "yesterday", "2024-13-01T00:00:00Z", "2023-02-29T00:00:00Z", "2024-11-21T24:00:00Z", "2024-11-21T16:09:27.Z",
		"2024-11-21T16:09:27+2", "2024-11-21", "2024-11-21T16:09", "24-11-21T16:09:27Z", "2024-11-21T16:09:27Zz", "2024-11-21T16:09:27+25:00",
		"0001-01-01T00:00:00Z", "1600-01-01T00:00:00Z", "1677-09-21T00:12:43.145224191Z",
		"2262-04-11T23:47:16.854775808Z", "2500-01-01T00:00:00Z",
		"10000000000", "10000000000000", "10000000000000000"} {
		if got, ok := ParseTime([]byte(text)); ok {
			t.Errorf("%q read as %d", text, got)
		}
	}
}

func TestRowTimeComesFromTheFirstFieldThatHoldsOne(t *testing.T) {
	b := NewBatch(Options{TimeField: "ts", TimeFields: []string{"@timestamp", "meta.time"}})
	at := time.Date(2024, 11, 21, 16, 9, 27, 0, time.UTC)
	docs := []struct {
		doc  string
		want int64
	}{
		{`{"msg":"no time"}`, 7},
		{`{"@timestamp":"2024-11-21T16:09:27Z","msg":"text"}`, at.UnixNano()},
		{`{"ts":1732205367000,"@timestamp":"2020-01-01T00:00:00Z"}`, at.UnixNano()},
		{`{"meta":{"time":1732205367.25}}`, at.UnixNano() + 250_000_000},
		{`{"ts":"not a time","meta":{"time":"2024-11-21 16:09:27"}}`, at.UnixNano()},
		{`{"ts":true,"@timestamp":null}`, 7},
		{`{"@timestamp":"1732205367"}`, at.UnixNano()},
		{`{"ts":-9223372036854775808}`, math.MinInt64},
		{`{"ts":-9223372036854775807}`, math.MinInt64 + 1},
		{`{"ts":9223372036854775807}`, math.MaxInt64},
		{`{"ts":10000000000}`, 7},
		{`{"ts":10000000000000}`, 7},
		{`{"ts":10000000000000000}`, 7},
		{`{"ts":"1600-01-01T00:00:00Z"}`, 7},
		{`{"ts":"2500-01-01T00:00:00Z"}`, 7},
	}
	for _, d := range docs {
		if err := b.AddJSON([]byte(d.doc), 7); err != nil {
			t.Fatal(err)
		}
	}
	for i, d := range docs {
		if b.Times[i] != d.want {
			t.Errorf("%s: time %d, want %d", d.doc, b.Times[i], d.want)
		}
	}
}

func BenchmarkParseTime(b *testing.B) {
	s := []byte("2024-11-21T16:09:27.095123Z")
	for i := 0; i < b.N; i++ {
		if _, ok := ParseTime(s); !ok {
			b.Fatal("not read")
		}
	}
}

func TestTimeFoldPreservesSpelling(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		stamp            string
		valid, canonical bool
	}{
		{"2025-01-01T00:00:00.001Z", true, true},
		{"2025-01-01T00:00:00.0010Z", true, false},
		{"2025-01-01T01:00:00+01:00", true, false},
		{"1969-12-31T23:59:59Z", true, false},
		{"2025-01-01T00:00:00.1234567891Z", false, false},
		{"1677-01-01T00:00:00Z", false, false},
		{"2262-12-31T00:00:00Z", false, false},
		{"2500-01-01T00:00:00Z", false, false},
	} {
		var c Column
		c.AppendBytes(1, []byte(tc.stamp))
		ns, ok := ParseTime([]byte(tc.stamp))
		if tc.valid && !ok {
			t.Fatal(tc.stamp)
		}
		f, canonical := c.TimeFold([]int64{0, ns})
		if f.Valid() != tc.valid || canonical != tc.canonical {
			t.Errorf("%s: fold %x canonical %v", tc.stamp, f, canonical)
		}
	}
}

func TestParseTimeAndEpochFloat_OverflowBoundaries(t *testing.T) {
	for _, s := range []string{
		"18446744073709551615.5",
		"-18446744073709551615.5",
		"9223372036854776.0",
		"-9223372036854776.0",
		"9.223372036854776e15",
		"-9.223372036854776e15",
		"-9223372036854775809",
		"9223372036854775808",
	} {
		if ns, ok := ParseTime([]byte(s)); ok {
			t.Errorf("ParseTime(%q) = (%d, true), want false", s, ns)
		}
	}
	for _, v := range []float64{9223372036854776.0, -9223372036854776.0} {
		if ns, ok := EpochFloat(v); ok {
			t.Errorf("EpochFloat(%g) = (%d, true), want false", v, ns)
		}
	}
}
