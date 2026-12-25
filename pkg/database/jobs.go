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
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// JobState is the state of a query job.
type JobState string

const (
	JobQueued    JobState = "queued"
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
	Dialect  string
	Query    string
	Started  time.Time
	limit    executionLimit

	cancel  context.CancelFunc
	done    chan struct{}
	budget  *mem.Budget
	ioStats *objstore.IOStats

	mu                     sync.Mutex
	detached, pageAccepted bool
	answered               bool
	rowsPartial            bool
	state                  JobState
	admitted               time.Time
	queueWait              time.Duration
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
	ID        string
	KeyID     string
	Query     string
	State     JobState
	Started   time.Time
	Finished  time.Time
	QueueWait time.Duration
	Elapsed   time.Duration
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
	if j.admitted.IsZero() {
		return 0, j.execErr
	}
	return j.finished.Sub(j.admitted), j.execErr
}

func (j *Job) execStartLocked() time.Time {
	if !j.admitted.IsZero() {
		return j.admitted
	}
	return j.Started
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
	st := JobStatus{
		ID:        j.ID,
		KeyID:     j.KeyID,
		Query:     j.Query,
		State:     j.state,
		Started:   j.Started,
		Finished:  j.finished,
		QueueWait: j.queueWait,
		Err:       j.err,
	}
	if j.state == JobQueued {
		st.QueueWait = time.Since(j.Started)
		st.Elapsed = st.QueueWait
	} else {
		execStart := j.execStartLocked()
		if j.finished.IsZero() {
			st.Elapsed = time.Since(execStart)
		} else {
			st.Elapsed = j.finished.Sub(execStart)
		}
		if st.State == JobRunning && j.limit.expired(st.Elapsed) {
			st.State = JobCanceling
		}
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
	if j.pageAccepted {
		return false
	}
	switch j.state {
	case JobQueued:
		j.detached = true
		return true
	case JobRunning:
		if j.limit.expired(time.Since(j.execStartLocked())) {
			return false
		}
		j.detached = true
		return true
	default:
		return false
	}
}

func (j *Job) acceptPage() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.pageAccepted = !j.detached
	return j.pageAccepted
}

// Cancel requests a stop. Queued jobs leave the queue immediately; running
// jobs close Done after their workers and slot are released.
func (j *Job) Cancel() {
	j.mu.Lock()
	defer j.mu.Unlock()
	switch j.state {
	case JobQueued:
		j.state = JobCanceling
		j.cancel()
	case JobRunning:
		if !j.limit.expired(time.Since(j.execStartLocked())) {
			j.state = JobCanceling
			j.cancel()
		}
	}
}

// MemoryUsed returns the bytes currently charged to the job's memory budget.
func (j *Job) MemoryUsed() int64 {
	j.mu.Lock()
	b := j.budget
	j.mu.Unlock()
	return b.Used()
}

// MemoryPeak returns the peak bytes charged to the job's memory budget.
func (j *Job) MemoryPeak() int64 {
	j.mu.Lock()
	b := j.budget
	j.mu.Unlock()
	return b.Peak()
}

// IOStats returns the per-query object-store and cache I/O statistics
// accumulated by the job, or nil when remote I/O tracking is inactive.
func (j *Job) IOStats() *objstore.IOStats {
	if j == nil {
		return nil
	}
	return j.ioStats
}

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

func (j *Job) finishQueued(err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.finished = time.Now()
	j.queueWait = j.finished.Sub(j.Started)
	if j.err == nil {
		j.execErr = err
		j.err = err
	}
	switch {
	case errors.Is(j.err, context.Canceled):
		j.state = JobCanceled
	default:
		j.state = JobFailed
	}
	close(j.done)
}

func (j *Job) finish(ctx context.Context, release func(), res *columnar.Result, resBytes int64, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	// Serialize the last cancellation check with Cancel and terminal publication.
	j.finished = time.Now()
	if j.err == nil {
		j.execErr = j.limit.queryError(ctx, j.budget, err, j.finished.Sub(j.execStartLocked()), j.ID)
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
// it, queue_timeout expires, or the database closes. When slots are busy and
// queuing is enabled, the job registers immediately in JobQueued state and
// transitions to JobRunning upon admission.
func (db *DB) Submit(c *query.Compiled, src string, opts QueryOptions) (*Job, error) {
	if db.timeRangeLimitActive(opts) {
		if err := db.checkTimeRangeAdmission(c, &opts); err != nil {
			return nil, err
		}
	}
	req := db.admissionRequest(opts)
	limit := db.executionLimit(opts.Timeout)
	now := time.Now()

	if db.fastScheduler != nil {
		release, waiter, err := db.fastScheduler.enqueue(req)
		if err != nil {
			db.observeAdmission(0, err)
			return nil, err
		}
		if waiter == nil {
			db.observeAdmission(0, nil)
			return db.startAdmittedJob(c, src, opts, limit, now, now, 0, release), nil
		}
		return db.startQueuedJob(c, src, opts, limit, now, func(ctx context.Context) (func(), time.Duration, error) {
			return db.fastScheduler.awaitWaiter(ctx, waiter)
		}), nil
	}

	return db.startQueuedJob(c, src, opts, limit, now, func(ctx context.Context) (func(), time.Duration, error) {
		return db.scheduler.Acquire(ctx, req)
	}), nil
}

func (db *DB) startAdmittedJob(
	c *query.Compiled,
	src string,
	opts QueryOptions,
	limit executionLimit,
	submitted, admitted time.Time,
	queueWait time.Duration,
	release func(),
) *Job {
	ctx, cancel, budget := db.queryContext(context.Background(), opts, admitted, limit)
	dialect := "ppl"
	if c != nil {
		dialect = c.Dialect.String()
	}
	id := opts.QueryID
	if id == "" {
		id = newJobID()
	}
	j := &Job{
		Plan:      c.Plan,
		PolicyID:  c.PolicyID,
		KeyID:     opts.KeyID,
		ID:        id,
		Dialect:   dialect,
		Query:     src,
		Started:   submitted,
		admitted:  admitted,
		queueWait: queueWait,
		cancel:    cancel,
		done:      make(chan struct{}),
		state:     JobRunning,
		budget:    budget,
		ioStats:   opts.IOStats,
		limit:     limit,
	}
	db.jobs.add(j)
	if opts.PageBound > 0 {
		opts.acceptPage = j.acceptPage
	}
	go func() {
		defer budget.Close()
		defer cancel()
		db.recordQueryStart(ctx, c, opts, j.ID, queueWait)
		defer func() {
			if v := recover(); v != nil {
				pErr := db.QueryPanic(j.ID, v)
				db.recordQueryFinish(ctx, c, opts, j.ID, time.Since(admitted), queueWait, budget, opts.IOStats, nil, pErr)
				j.finish(ctx, release, nil, 0, pErr)
			}
		}()
		res, resBytes, err := db.query(ctx, c, opts, budget, j.ID)
		elapsed := time.Since(admitted)
		if db.fastScheduler != nil && err == nil {
			db.fastScheduler.ObserveDuration(elapsed)
		}
		finalErr := limit.queryError(ctx, budget, err, elapsed, j.ID)
		db.recordQueryFinish(ctx, c, opts, j.ID, elapsed, queueWait, budget, opts.IOStats, res, finalErr)
		j.finish(ctx, release, res, resBytes, err)
	}()
	return j
}

func (db *DB) startQueuedJob(
	c *query.Compiled,
	src string,
	opts QueryOptions,
	limit executionLimit,
	submitted time.Time,
	acquire func(context.Context) (func(), time.Duration, error),
) *Job {
	waitCtx, waitCancel := context.WithCancel(context.Background())
	dialect := "ppl"
	if c != nil {
		dialect = c.Dialect.String()
	}
	id := opts.QueryID
	if id == "" {
		id = newJobID()
	}
	j := &Job{
		Plan:     c.Plan,
		PolicyID: c.PolicyID,
		KeyID:    opts.KeyID,
		ID:       id,
		Dialect:  dialect,
		Query:    src,
		Started:  submitted,
		cancel:   waitCancel,
		done:     make(chan struct{}),
		state:    JobQueued,
		ioStats:  opts.IOStats,
		limit:    limit,
	}
	db.jobs.add(j)
	if opts.PageBound > 0 {
		opts.acceptPage = j.acceptPage
	}
	go func() {
		release, wait, err := acquire(waitCtx)
		db.observeAdmission(wait, err)
		if err != nil {
			waitCancel()
			j.finishQueued(err)
			return
		}
		admitted := time.Now()
		ctx, execCancel, budget := db.queryContext(context.Background(), opts, admitted, limit)
		j.mu.Lock()
		canceled := j.state == JobCanceling || j.err != nil
		if !canceled {
			j.state = JobRunning
			j.admitted = admitted
			j.queueWait = wait
			j.cancel = execCancel
			j.budget = budget
		}
		j.mu.Unlock()
		waitCancel()
		if canceled {
			budget.Close()
			execCancel()
			release()
			j.finishQueued(context.Canceled)
			return
		}
		defer budget.Close()
		defer execCancel()
		db.recordQueryStart(ctx, c, opts, j.ID, wait)
		defer func() {
			if v := recover(); v != nil {
				pErr := db.QueryPanic(j.ID, v)
				db.recordQueryFinish(ctx, c, opts, j.ID, time.Since(admitted), wait, budget, opts.IOStats, nil, pErr)
				j.finish(ctx, release, nil, 0, pErr)
			}
		}()
		res, resBytes, err := db.query(ctx, c, opts, budget, j.ID)
		elapsed := time.Since(admitted)
		if db.fastScheduler != nil && err == nil {
			db.fastScheduler.ObserveDuration(elapsed)
		}
		finalErr := limit.queryError(ctx, budget, err, elapsed, j.ID)
		db.recordQueryFinish(ctx, c, opts, j.ID, elapsed, wait, budget, opts.IOStats, res, finalErr)
		j.finish(ctx, release, res, resBytes, err)
	}()
	return j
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
		j.mu.Lock()
		j.releaseResultLocked()
		j.mu.Unlock()
	}
}

func newJobID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])

	return "qry_" + hex.EncodeToString(b[:])
}
