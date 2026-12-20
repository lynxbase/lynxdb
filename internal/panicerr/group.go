package panicerr

import (
	"errors"
	"sync"
)

// Group collects panics from workers that stop together. A normal stop
// (for example reaching a row limit) can race a panic in another worker.
type Group struct {
	mu   sync.Mutex
	errs []error
}

// Recover runs as a defer in each worker and stops its peers on panic.
func (g *Group) Recover(stop func(error)) {
	if v := recover(); v != nil {
		p := New(v)
		stop(p)
		g.mu.Lock()
		g.errs = append(g.errs, p)
		g.mu.Unlock()
	}
}

// Err returns all panics after the workers have stopped.
func (g *Group) Err() error {
	return errors.Join(g.errs...)
}
