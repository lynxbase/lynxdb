package database

import (
	"reflect"
	"testing"
)

// Free-text search does not split the time fields into words, as text or
// as numbers; a search of one by its name and where read its values.
func TestSearchLeavesOutTheTimeFields(t *testing.T) {
	db := openTest(t, Config{})
	lines := `{"id":1,"ts":"2026-01-15T08:00:00.123456789Z","note":"seen 2026-01-16T09:00:00.5Z","n":1768464000}
{"id":2,"ts":1768464000,"note":"plain"}
`
	if done, err := db.AppendObjects("j", []byte(lines)); err != nil || done.Rows != 2 {
		t.Fatalf("append: %+v %v", done, err)
	}
	// Rows still in memory are searched as those of runs.
	if got := run(t, db, "source=j 123456789Z | fields id", QueryOptions{}); len(got) != 0 {
		t.Fatalf("before the flush, the time field's word finds %v", got)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		query string
		want  []string
	}{
		{"source=j 123456789Z | fields id", nil},
		{`source=j "2026-01-15T08:00:00.123456789Z" | fields id`, nil},
		{`source=j "2026-01-16T09:00:00.5Z" | fields id`, []string{`{"id":1}`}},
		{`source=j ts="2026-01-15T08:00:00.123456789Z" | fields id`, []string{`{"id":1}`}},
		{"source=j | where ts = '2026-01-15T08:00:00.123456789Z' | fields id", []string{`{"id":1}`}},
		// The number is n of the first event and the time of the second.
		{"source=j 1768464000 | sort id | fields id", []string{`{"id":1}`}},
		{"source=j | where ts = 1768464000 | fields id", []string{`{"id":2}`}},
	} {
		if got := run(t, db, tc.query, QueryOptions{}); !reflect.DeepEqual(got, tc.want) && (len(got) != 0 || len(tc.want) != 0) {
			t.Errorf("%s:\n got  %v\n want %v", tc.query, got, tc.want)
		}
	}
}
