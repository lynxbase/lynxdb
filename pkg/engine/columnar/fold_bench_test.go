package columnar

import (
	"fmt"
	"testing"
)

func BenchmarkIndexTimes(b *testing.B) {
	db, err := Open(testConfig(b.TempDir()))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	for i := range 16 {
		if n, err := appendTo(db, "logs", []byte(fmt.Sprintf(`{"ts":"2025-01-01T%02d:00:00.123Z","copy":"2025-01-01T%02d:00:00Z"}`, i, i))); n != 0 || err != nil {
			b.Fatal(n, err)
		}
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}
	if st, ok := db.Index("logs"); !ok || st.Parts != 16 {
		b.Fatal(st)
	}
	for b.Loop() {
		db.Index("logs")
	}
}
