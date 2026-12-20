package database

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// JobState is the state of a query job.
type JobState string

const (
	JobCanceling JobState = "canceling"
	JobRunning   JobState = "running"
	JobDone      JobState = "done"
	JobFailed    JobState = "error"
	JobCanceled  JobState = "canceled"
)

// Job is a query that runs apart from the request that started it.
type Job struct {
	// Plan and PolicyID are fixed at submission, including for detached jobs.
	Plan     *ir.Plan
	PolicyID [32]byte
	KeyID    string
	ID       string
	Query    string
	Started  time.Time
	limit    executionLimit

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
	rows    int
	err     error
	execErr error // fixed before done closes, independent of delivery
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

// Timeout returns the execution limit fixed at admission, or zero if unlimited.
func (j *Job) Timeout() time.Duration { return j.limit.duration }

// Done is closed when the job has finished.
func (j *Job) Done() <-chan struct{} { return j.done }

// Wait returns the execution time and error once all workers have stopped.
// A later failure delivering a result does not change the execution metrics.
func (j *Job) Wait() (time.Duration, error) {
	<-j.done
	return j.finished.Sub(j.Started), j.execErr
}

// FailDelivery stops a job whose handle could not be sent or discards its
// unreadable result. Only the first failure counts against the query.
func (j *Job) FailDelivery(err *QueryInternalError) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return false
	}
	j.err = err
	if j.state == JobDone {
		j.releaseResultLocked()
		j.state = JobFailed
	} else {
		j.state = JobCanceling
		j.cancel()
	}
	return true
}

// Status returns what is known of the job now.
func (j *Job) Status() JobStatus {
	st, _ := j.StatusAndResult()
	return st
}

// StatusAndResult reads the status and result together, so a failed
// delivery to another caller cannot leave a poll with a stale status.
func (j *Job) StatusAndResult() (JobStatus, *columnar.Result) {
	j.mu.Lock()
	defer j.mu.Unlock()
	st := JobStatus{ID: j.ID, Query: j.Query, State: j.state, Started: j.Started, Err: j.err}
	if j.finished.IsZero() {
		st.Elapsed = time.Since(j.Started)
	} else {
		st.Elapsed = j.finished.Sub(j.Started)
	}
	if st.State == JobRunning && j.limit.expired(st.Elapsed) {
		st.State = JobCanceling
	}
	st.Rows, st.RowsPartial = j.rows, j.rowsPartial
	if j.result != nil {
		total, exact := j.result.Total()
		st.Rows, st.RowsPartial = total, !exact
	}

	return st, j.result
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
	if j.pageAccepted || j.state != JobRunning || j.limit.expired(time.Since(j.Started)) {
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

// Cancel requests a stop. Done closes after the workers and their slot are released.
func (j *Job) Cancel() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.state == JobRunning && !j.limit.expired(time.Since(j.Started)) {
		j.state = JobCanceling
		j.cancel()
	}
}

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

func (j *Job) finish(ctx context.Context, release func(), res *columnar.Result, resBytes int64, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	// Serialize the last cancellation check with Cancel and terminal publication.
	j.finished = time.Now()
	if j.err == nil {
		j.execErr = j.limit.queryError(ctx, j.budget, err, j.finished.Sub(j.Started), j.ID)
		j.err = j.execErr
	}
	err = j.err
	if err != nil {
		j.budget.Release(resBytes)
	}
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
	release()
	close(j.done)
}

// Submit starts a query as a job that runs until it finishes, Cancel stops
// it or the database closes.
func (db *DB) Submit(c *query.Compiled, src string, opts QueryOptions) (*Job, error) {
	release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	start := time.Now()
	limit := db.executionLimit(opts.Timeout)
	ctx, cancel, budget := db.queryContext(context.Background(), opts, start, limit)
	j := &Job{Plan: c.Plan, PolicyID: c.PolicyID, KeyID: opts.KeyID, ID: newJobID(), Query: src, Started: start, cancel: cancel,
		done: make(chan struct{}), state: JobRunning, budget: budget, limit: limit}
	db.jobs.add(j)
	if opts.PageBound > 0 {
		opts.acceptPage = j.acceptPage
	}
	go func() {
		defer cancel()
		defer func() {
			if v := recover(); v != nil {
				j.finish(ctx, release, nil, 0, db.QueryPanic(j.ID, v))
			}
		}()
		res, resBytes, err := db.query(ctx, c, opts, budget, j.ID)
		j.finish(ctx, release, res, resBytes, err)
	}()

	return j, nil
}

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
		old := !j.finished.IsZero() && j.finished.Before(t)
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
