package columnar

import (
	"context"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestEmptyMaterializedCTE(t *testing.T) {
	t.Parallel()
	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("main", Settings{TimeFields: []string{"_time"}}); err != nil {
		t.Fatal(err)
	}
	if rejected, err := appendTo(db, "main", []byte(`{"_time":"2026-01-01T00:00:00Z","k":9}`+"\n")); err != nil || rejected != 0 {
		t.Fatalf("append: %d rejected, %v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	queries := []string{
		`WITH t AS MATERIALIZED (SELECT k FROM main WHERE k = 0) SELECT k FROM t`,
		`WITH t AS (SELECT k FROM main WHERE k = 0) SELECT k FROM t UNION ALL SELECT k FROM t`,
		`WITH t AS (SELECT k FROM main WHERE k = 0) SELECT a.k FROM t a JOIN t b ON a.k = b.k`,
	}
	for _, src := range queries {
		compiled, err := query.CompileWith(src, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatalf("compile %q: %v", src, err)
		}
		res, err := Run(context.Background(), compiled.Plan, db, Options{})
		if err != nil {
			t.Fatalf("Run(%q): %v", src, err)
		}
		if res.Len() != 0 {
			t.Fatalf("Run(%q) returned %d rows, want 0", src, res.Len())
		}
	}
}
