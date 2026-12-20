package database

import "github.com/lynxbase/lynxdb/internal/panicerr"

// QueryInternalError identifies a failed query without retaining its data or stack.
type QueryInternalError struct {
	QueryID string
}

func (e *QueryInternalError) Error() string {
	return "query " + e.QueryID + " failed with an internal error"
}

// QueryPanic reports a panic while preparing or delivering a query. A query
// that did not run as a job gets an ID only on failure.
func (db *DB) QueryPanic(id string, value any) *QueryInternalError {
	return db.reportPanics(id, panicerr.New(value))
}

func (db *DB) reportPanics(id string, err error) *QueryInternalError {
	if id == "" {
		id = newJobID()
	}
	panicerr.ReportAll(db.log, "query panicked", err, "query_id", id)
	return &QueryInternalError{QueryID: id}
}
