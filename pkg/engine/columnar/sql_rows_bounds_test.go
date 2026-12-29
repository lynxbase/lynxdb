package columnar

import (
	"fmt"
	"strings"
	"testing"
)

func TestSQLRowsFrameOffsets(t *testing.T) {
	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, _, err := db.Create("main", Settings{TimeFields: []string{"_time"}}); err != nil {
		t.Fatal(err)
	}
	var docs strings.Builder
	for i := 1; i <= 6; i++ {
		fmt.Fprintf(&docs, "{\"_time\":\"2026-01-01T00:00:00Z\",\"id\":%d}\n", i)
	}
	if rejected, err := appendTo(db, "main", []byte(docs.String())); err != nil || rejected != 0 {
		t.Fatalf("append: %d rejected, %v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		bounds string
		counts [6]int
	}{
		{"CURRENT ROW AND 9223372036854775807 FOLLOWING", [6]int{6, 5, 4, 3, 2, 1}},
		{"9223372036854775807 FOLLOWING AND UNBOUNDED FOLLOWING", [6]int{}},
		{"CURRENT ROW AND 9223372036854775806 FOLLOWING", [6]int{6, 5, 4, 3, 2, 1}},
		{"4294967296 PRECEDING AND CURRENT ROW", [6]int{1, 2, 3, 4, 5, 6}},
		{"UNBOUNDED PRECEDING AND 4294967296 PRECEDING", [6]int{}},
		{"1 PRECEDING AND 2 FOLLOWING", [6]int{3, 4, 4, 4, 3, 2}},
		{"2 FOLLOWING AND 3 FOLLOWING", [6]int{2, 2, 2, 1, 0, 0}},
		{"0 PRECEDING AND 0 FOLLOWING", [6]int{1, 1, 1, 1, 1, 1}},
	} {
		t.Run(tc.bounds, func(t *testing.T) {
			got := runSQLBoth(t, db, "SELECT id, COUNT(*) OVER (ORDER BY id ROWS BETWEEN "+tc.bounds+") AS s FROM main ORDER BY id")
			var want []string
			for i, n := range tc.counts {
				want = append(want, fmt.Sprintf("id=int:%d s=int:%d", i+1, n))
			}
			if got != strings.Join(want, "\n") {
				t.Fatalf("got:\n%s\nwant:\n%s", got, strings.Join(want, "\n"))
			}
		})
	}
}
