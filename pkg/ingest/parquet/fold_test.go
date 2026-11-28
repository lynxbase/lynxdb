package parquet

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/timestamp"
)

func TestColumnsThatRepeatTheRowTimesFold(t *testing.T) {
	type row struct {
		TS     int64  `parquet:"ts,timestamp(nanosecond)"`
		Second int64  `parquet:"second,timestamp(millisecond)"`
		Micros int64  `parquet:"micros,timestamp(microsecond)"`
		Day    int32  `parquet:"day,date"`
		Sparse *int64 `parquet:"sparse,optional,timestamp(nanosecond)"`
		Early  int64  `parquet:"early,timestamp(nanosecond)"`
		Late   int64  `parquet:"late,timestamp(millisecond)"`
	}
	base := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC).UnixNano()
	var rows []row
	for i := range 5000 {
		ns := base + int64(i)*7_919_011_013
		r := row{
			TS: ns, Second: ns / 1e9 * 1e3, Micros: ns / 1e3, Day: int32(ns / 86400e9),
			Early: ns - 12345, Late: ns/1e6 + 1,
		}
		if i%3 == 0 {
			r.Sparse = &ns
		}
		rows = append(rows, r)
	}
	path := filepath.Join(t.TempDir(), "times.parquet")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[row](f, parquet.MaxRowsPerRowGroup(700))
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, sum, err := readFile(t, path, Options{TimeFields: []string{"ts"}, Since: math.MinInt64, Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"day", "micros", "second", "sparse", "ts"}; !slices.Equal(sum.Folded, want) {
		t.Fatalf("folded %v, want %v", sum.Folded, want)
	}
	if len(got) != len(rows) {
		t.Fatalf("%d rows", len(got))
	}
	// The folded columns keep their text.
	for _, e := range got {
		at := e["_time"].(int64)
		second := string(timestamp.AppendRFC3339(nil, at-at%1e9))
		day := string(timestamp.AppendRFC3339(nil, at-at%86400e9))
		if e["second"] != second || e["day"] != day {
			t.Fatalf("row at %d: %v, want second %s and day %s", at, e, second, day)
		}
	}

	// A time from another column leaves the columns that repeat ts
	// unfolded.
	_, sum, err = readFile(t, path, Options{TimeFields: []string{"early"}, Since: math.MinInt64})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"early"}; !slices.Equal(sum.Folded, want) {
		t.Fatalf("with the time of early folded %v, want %v", sum.Folded, want)
	}
}
