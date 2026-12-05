package database

import (
	"errors"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/query"
)

// A query run with Query, the path of the synchronous endpoints, fails with
// a PanicError too, and the database counts the panic.
func TestQueryPanicIsReturnedAsPanicError(t *testing.T) {
	db := openTest(t, Config{MaxConcurrent: 1})
	_, err := db.Query(t.Context(), &query.Compiled{}, QueryOptions{From: time.Now()})
	var pe *PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("Query error = %v, want a *PanicError", err)
	}
	if pe.QueryID == "" || len(pe.Stack) == 0 {
		t.Fatalf("PanicError %+v lacks the query id or the stack", pe)
	}
	if got := db.Panics(); got != 1 {
		t.Fatalf("Panics() = %d, want 1", got)
	}
	c, err := query.Compile("source=main | stats count()")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query(t.Context(), c, QueryOptions{}); err != nil {
		t.Fatalf("query after panic: %v", err)
	}
}
