package database

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// TimeoutError reports the execution limit and elapsed time through worker cleanup.
// JobID is empty for direct queries.
type TimeoutError struct {
	Limit   time.Duration
	Elapsed time.Duration
	Source  string
	JobID   string
}

func (e *TimeoutError) Error() string {
	msg := fmt.Sprintf("the query ran for %s, exceeding the %s limit of %s", e.Elapsed, e.Limit, e.Source)
	if e.JobID != "" {
		msg += "; job " + e.JobID + " was canceled"
	}
	return msg
}

func (e *TimeoutError) Unwrap() error { return context.DeadlineExceeded }

// SetQueryTimeout changes the execution limit for subsequent queries. Zero disables it.
func (db *DB) SetQueryTimeout(limit time.Duration) { db.queryTimeout.Store(int64(limit)) }

// QueryTimeout returns the current execution limit, or zero if unlimited.
func (db *DB) QueryTimeout() time.Duration { return time.Duration(db.queryTimeout.Load()) }

var errExecutionTimeout = errors.New("query execution timeout")

type executionLimit struct {
	duration time.Duration
	source   string
}

func (l executionLimit) expired(elapsed time.Duration) bool {
	return l.duration > 0 && elapsed >= l.duration
}

func (db *DB) executionLimit(request time.Duration) executionLimit {
	if request < 0 {
		return executionLimit{}
	}
	server := db.QueryTimeout()
	if request > 0 && (server == 0 || request <= server) {
		return executionLimit{request, "timeout"}
	}
	return executionLimit{server, "query.timeout"}
}
