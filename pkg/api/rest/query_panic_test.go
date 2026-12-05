package rest

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/database"
)

// A recovered query panic answers 500 with its own code, also when wrapped.
func TestQueryErrorCodeMapsPanicError(t *testing.T) {
	err := fmt.Errorf("wrapped: %w", &database.PanicError{QueryID: "qry_1", Value: "boom"})
	code, status := queryErrorCode(err)
	if code != ErrCodeQueryInternal || status != http.StatusInternalServerError {
		t.Fatalf("queryErrorCode = %s, %d; want %s, %d", code, status, ErrCodeQueryInternal, http.StatusInternalServerError)
	}
	if string(code) != "QUERY_INTERNAL_ERROR" {
		t.Fatalf("code = %q, want QUERY_INTERNAL_ERROR", code)
	}
}
