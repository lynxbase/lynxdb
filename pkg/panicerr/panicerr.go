// Package panicerr carries a recovered panic from a worker to the operation
// that owns it. Only the server log gets the panic value and stack.
package panicerr

import (
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync/atomic"
)

// Error records a panic on the goroutine where it occurred.
type Error struct {
	Value    any
	Stack    []byte
	reported atomic.Bool
}

// New captures the current goroutine's stack during recovery.
func New(value any) *Error {
	return &Error{Value: value, Stack: debug.Stack()}
}

// Recover runs as a defer and returns a panic to the caller for reporting.
func Recover(err *error) {
	if v := recover(); v != nil {
		*err = New(v)
	}
}

func (*Error) Error() string { return "internal error" }

var (
	recovered atomic.Uint64
	observer  atomic.Pointer[ObserverFunc]
)

// ObserverFunc receives deduplicated recovered panics for operational error logging.
type ObserverFunc func(msg string, p *Error, args ...any)

// SetObserver installs or clears a process-wide recovered-panic observer.
func SetObserver(fn ObserverFunc) {
	if fn == nil {
		observer.Store(nil)

		return
	}
	observer.Store(&fn)
}

// Total counts panics reported by this process.
func Total() uint64 { return recovered.Load() }

// Report logs and counts one recovered panic.
func Report(logger *slog.Logger, msg string, p *Error, args ...any) {
	// A shared read failure can reach several queries.
	if !p.reported.CompareAndSwap(false, true) {
		return
	}
	recovered.Add(1)
	if obs := observer.Load(); obs != nil {
		(*obs)(msg, p, args...)
	}
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error(msg, append(args, "panic", fmt.Sprint(p.Value), "stack", string(p.Stack))...)
}

// ReportAll reports each panic in a wrapped or joined worker error.
func ReportAll(logger *slog.Logger, msg string, err error, args ...any) {
	switch e := err.(type) {
	case *Error:
		Report(logger, msg, e, args...)
	case interface{ Unwrap() []error }:
		for _, child := range e.Unwrap() {
			ReportAll(logger, msg, child, args...)
		}
	case interface{ Unwrap() error }:
		ReportAll(logger, msg, e.Unwrap(), args...)
	}
}
