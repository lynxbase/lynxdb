package database

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime/debug"
	"sort"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// JobState is the state of a query job.
type JobState string

const (
	JobRunning  JobState = "running"
	JobDone     JobState = "done"
	JobFailed   JobState = "error"
	JobCanceled JobState = "canceled"
)

// Job is a query that runs apart from the request that started it.
type Job struct {
	ID      string
	Query   string
	Started time.Time

	cancel context.CancelFunc
	done   chan struct{}
	budget *mem.Budget

	mu                     sync.Mutex
	detached, pageAccepted bool
	answered               bool
	rowsPartial            bool
	state                  JobState
	finished               time.Time
	result                 *columnar.Result
	resultBytes            int64
	// rows is the number of rows of a result that the job gave up.
	rows int
	err  error
}

// JobStatus is what is known of a job at one moment.
type JobStatus struct {
	ID      string
	Query   string
	State   JobState
	Started time.Time
	Elapsed time.Duration
	// Rows is the number of rows of a finished job.
	Rows int
	// RowsPartial marks a lower bound after the request took an early page.
	RowsPartial bool
	Err         error
}

// Done is closed when the job has finished.
func (j *Job) Done() <-chan struct{} { return j.done }

// Status returns what is known of the job now.
func (j *Job) Status() JobStatus {
	j.mu.Lock()
	defer j.mu.Unlock()
	st := JobStatus{ID: j.ID, Query: j.Query, State: j.state, Started: j.Started, Err: j.err}
	if j.state == JobRunning {
		st.Elapsed = time.Since(j.Started)
	} else {
		st.Elapsed = j.finished.Sub(j.Started)
	}
	st.Rows, st.RowsPartial = j.rows, j.rowsPartial
	if j.result != nil {
		total, exact := j.result.Total()
		st.Rows, st.RowsPartial = total, !exact
	}

	return st
}

// Result returns the rows of a finished job, or its error.
func (j *Job) Result() (*columnar.Result, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	return j.result, j.err
}

// Detach makes a timed-out request leave the complete answer with the job.
// When the page already won the race, the request takes that answer.
func (j *Job) Detach() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.pageAccepted || j.state != JobRunning {
		return false
	}
	j.detached = true
	return true
}

func (j *Job) acceptPage() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.pageAccepted = !j.detached
	return j.pageAccepted
}

// Cancel stops the job.
func (j *Job) Cancel() { j.cancel() }

// MemoryUsed returns the bytes currently charged to the job's memory budget.
func (j *Job) MemoryUsed() int64 { return j.budget.Used() }

// MemoryPeak returns the peak bytes charged to the job's memory budget.
func (j *Job) MemoryPeak() int64 { return j.budget.Peak() }

func (j *Job) releaseResultLocked() {
	if j.result != nil {
		total, exact := j.result.Total()
		j.rows, j.rowsPartial, j.result = total, !exact, nil
	}
	if j.resultBytes > 0 {
		j.budget.Release(j.resultBytes)
		j.resultBytes = 0
	}
}

func (j *Job) finish(res *columnar.Result, resBytes int64, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.finished = time.Now()
	j.err = err
	if err == nil && res != nil {
		if j.answered {
			total, exact := res.Total()
			j.rows, j.rowsPartial = total, !exact
			j.budget.Release(resBytes)
		} else {
			j.result, j.resultBytes = res, resBytes
		}
	}
	switch {
	case err == nil:
		j.state = JobDone
	case errors.Is(err, context.Canceled):
		j.state = JobCanceled
	default:
		j.state = JobFailed
	}
}

// Submit starts a query as a job that runs until it finishes, Cancel stops
// it or the database closes.
func (db *DB) Submit(c *query.Compiled, src string, opts QueryOptions) (*Job, error) {
	release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	var budget *mem.Budget
	if limit := db.queryMemoryLimit(opts); limit > 0 {
		budget = mem.NewBudget(limit, cancel)
		ctx = mem.WithBudget(ctx, budget)
	}
	j := &Job{ID: newJobID(), Query: src, Started: time.Now(), cancel: cancel,
		done: make(chan struct{}), state: JobRunning, budget: budget}
	db.jobs.add(j)
	if opts.PageBound > 0 {
		opts.acceptPage = j.acceptPage
	}
	go func() {
		defer close(j.done)
		defer cancel()
		defer release()
		var res *columnar.Result
		var resBytes int64
		var err error
		// The outer recovery covers result accounting too. It runs before
		// j.done closes, so the failed job is recorded before waiters wake.
		defer func() {
			if r := recover(); r != nil {
				stack := debug.Stack()
				db.panics.Add(1)
				db.log.Error("job panicked", "query_id", j.ID, "panic", fmt.Sprint(r), "stack", string(stack))
				res, resBytes, err = nil, 0, &PanicError{QueryID: j.ID, Value: r, Stack: stack}
				j.finish(res, resBytes, err)
			}
		}()
		res, err = db.queryRecovered(ctx, j.ID, c, opts)
		err = budget.Check(err)
		if err == nil && res != nil && budget != nil {
			resBytes = res.RetainedBytes()
			if err2 := budget.Reserve(resBytes, "result"); err2 != nil {
				res, err, resBytes = nil, err2, 0
			}
		}
		j.finish(res, resBytes, err)
	}()

	return j, nil
}

// PanicError is the error of a query that panicked. The panic fails that
// query only; the database and the other queries go on.
type PanicError struct {
	QueryID string
	Value   any
	Stack   []byte
}

func (e *PanicError) Error() string {
	// The panic value stays in the server log; clients see only the query ID.
	return fmt.Sprintf("query %s failed with an internal error", e.QueryID)
}

// queryRecovered runs db.query and turns a panic on the calling goroutine
// into a PanicError, which it logs with the stack. The defers of the query
// run while the panic unwinds, before this one recovers it.
func (db *DB) queryRecovered(ctx context.Context, id string, c *query.Compiled, opts QueryOptions) (res *columnar.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			stack := debug.Stack()
			db.panics.Add(1)
			db.log.Error("query panicked", "query_id", id, "panic", fmt.Sprint(r), "stack", string(stack))
			res, err = nil, &PanicError{QueryID: id, Value: r, Stack: stack}
		}
	}()
	return db.query(ctx, c, opts)
}

// Panics is the number of query panics recovered since the database opened.
func (db *DB) Panics() int64 { return db.panics.Load() }

// Job returns the job with an id.
func (db *DB) Job(id string) (*Job, bool) { return db.jobs.get(id) }

// Answered tells that the request of a job took its whole answer. Nothing
// reads such a job later, so it gives up its rows, and only the last
// maxAnswered of them stay listed: a server that answers many queries a
// second would hold millions otherwise.
func (db *DB) Answered(j *Job) {
	j.mu.Lock()
	j.answered = true
	j.releaseResultLocked()
	j.mu.Unlock()
	db.jobs.answered(j.ID)
}

// Jobs lists the jobs, the latest first.
func (db *DB) Jobs() []*Job { return db.jobs.list() }

type jobs struct {
	mu   sync.Mutex
	byID map[string]*Job
	// taken is a ring of the jobs whose answers their requests took, and
	// next the place of the oldest once it is full.
	taken []string
	next  int
}

func (js *jobs) add(j *Job) {
	js.mu.Lock()
	defer js.mu.Unlock()
	js.byID[j.ID] = j
}

// maxAnswered is how many jobs whose answers were taken stay listed.
const maxAnswered = 1024

func (js *jobs) answered(id string) {
	js.mu.Lock()
	defer js.mu.Unlock()
	if len(js.taken) < maxAnswered {
		js.taken = append(js.taken, id)

		return
	}
	// The oldest gives its place in the ring to the latest.
	delete(js.byID, js.taken[js.next])
	js.taken[js.next] = id
	js.next = (js.next + 1) % maxAnswered
}

func (js *jobs) get(id string) (*Job, bool) {
	js.mu.Lock()
	defer js.mu.Unlock()
	j, ok := js.byID[id]

	return j, ok
}

func (js *jobs) list() []*Job {
	js.mu.Lock()
	out := make([]*Job, 0, len(js.byID))
	for _, j := range js.byID {
		out = append(out, j)
	}
	js.mu.Unlock()
	sort.Slice(out, func(a, b int) bool { return out[a].Started.After(out[b].Started) })

	return out
}

// expire forgets the jobs that finished before t.
func (js *jobs) expire(t time.Time) {
	js.mu.Lock()
	defer js.mu.Unlock()
	for id, j := range js.byID {
		j.mu.Lock()
		old := j.state != JobRunning && j.finished.Before(t)
		if old {
			j.releaseResultLocked()
		}
		j.mu.Unlock()
		if old {
			delete(js.byID, id)
		}
	}
}

func (js *jobs) cancelAll() {
	for _, j := range js.list() {
		j.Cancel()
		<-j.done
	}
}

func newJobID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])

	return "qry_" + hex.EncodeToString(b[:])
}
