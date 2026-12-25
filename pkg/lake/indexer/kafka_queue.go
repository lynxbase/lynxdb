package indexer

import (
	"cmp"
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer/kafkaproto"
)

// DLQ header keys attached to poison-pill records forwarded to dlq_topic.
const (
	KafkaDLQHeaderError     = "x-lynxdb-error"
	KafkaDLQHeaderIndexer   = "x-lynxdb-indexer"
	KafkaDLQHeaderAttempts  = "x-lynxdb-attempts"
	KafkaDLQHeaderSourceURI = "x-lynxdb-source-uri"
)

// KafkaRebalanceCallbacks hooks group partition assignment and revocation into KafkaWorkQueue.
type KafkaRebalanceCallbacks struct {
	OnPartitionsAssigned func(ctx context.Context, partitions []int32, committed map[int32]int64)
	OnPartitionsRevoked  func(ctx context.Context, partitions []int32)
}

// KafkaConsumer abstracts a manual-commit (`EnableAutoCommit: false`) Kafka
// consumer group member and DLQ producer.
type KafkaConsumer interface {
	Poll(ctx context.Context, maxRecords int) ([]kafkaproto.Record, []kafkaproto.PartitionHighWatermark, error)
	Pause(partitions []int32)
	Resume(partitions []int32)
	Paused() []int32
	CommitOffsets(ctx context.Context, offsets map[int32]int64) error
	ProduceDLQ(ctx context.Context, dlqTopic string, key, value []byte, headers []kafkaproto.Header) error
	Ping(ctx context.Context) error
	Close() error
}

// KafkaWorkQueueOptions configures KafkaWorkQueue.
type KafkaWorkQueueOptions struct {
	IndexerName         string
	Topic               string
	GroupID             string
	DLQTopic            string
	Format              string
	SourceBucket        string
	SourcePrefix        string
	MaxInflight         int
	MaxDeliveryAttempts int
	IdlePollInterval    time.Duration
	RetryBackoff        time.Duration

	// ConsumerFactory constructs the underlying KafkaConsumer wired with rebalance callbacks.
	ConsumerFactory func(cb KafkaRebalanceCallbacks) (KafkaConsumer, error)

	// OnRevoke is invoked during OnPartitionsRevoked so the worker runtime can
	// drain/cancel in-flight tasks on revoked partitions and flush the manifest
	// before contiguous completed offsets are committed.
	OnRevoke func(ctx context.Context, partitions []int32)

	OnIgnored    func(n int)
	OnPoisonPill func(sourceURI string, attempts int, action string, err error)
}

type kafkaTrackedRecord struct {
	rec        kafkaproto.Record
	generation uint64
	settled    []bool
	remaining  int
	completed  bool
}

type partitionTracker struct {
	partition       int32
	generation      uint64
	committedOffset int64
	pendingCommit   int64
	highWatermark   int64
	records         []*kafkaTrackedRecord
}

func (pt *partitionTracker) advanceContiguousLocked() (newPending int64, advanced bool) {
	for len(pt.records) > 0 && pt.records[0].completed {
		head := pt.records[0]
		nextOff := head.rec.Offset + 1
		if nextOff > pt.pendingCommit {
			pt.pendingCommit = nextOff
		}
		pt.records[0] = nil
		pt.records = pt.records[1:]
	}

	return pt.pendingCommit, pt.pendingCommit > pt.committedOffset
}

type pendingKafkaTask struct {
	qt         QueuedTask
	generation uint64
}

// KafkaWorkQueue implements EventWorkQueue over Apache Kafka with manual offset
// commits (`EnableAutoCommit` disabled), `Pause`/`Resume` partition backpressure
// while keeping the heartbeat/poll loop alive, per-partition contiguous offset
// watermarks, rebalance drain + commit on `OnPartitionsRevoked`, and `dlq_topic`
// poison-pill forwarding.
type KafkaWorkQueue struct {
	indexerName         string
	topic               string
	groupID             string
	dlqTopic            string
	format              string
	sourceBucket        string
	sourcePrefix        string
	maxDeliveryAttempts int
	idlePollInterval    time.Duration
	retryBackoff        time.Duration
	consumer            KafkaConsumer
	onRevoke            func(context.Context, []int32)
	onIgnored           func(int)
	onPoisonPill        func(string, int, string, error)

	maxInflight atomic.Int64
	inFlight    atomic.Int64
	paused      atomic.Bool

	mu             sync.Mutex
	genSeq         uint64
	trackers       map[int32]*partitionTracker
	pending        []pendingKafkaTask
	consumerPaused bool
	pollErr        error
	commitWakeCh   chan struct{}
	dispenseWakeCh chan struct{}
	backpressureCh chan struct{}
	startOnce      sync.Once
	closeOnce      sync.Once
	closed         chan struct{}
	bgCancel       context.CancelFunc
	bgWG           sync.WaitGroup
}

var _ EventWorkQueue = (*KafkaWorkQueue)(nil)

// NewKafkaWorkQueue constructs a KafkaWorkQueue.
func NewKafkaWorkQueue(opts KafkaWorkQueueOptions) (*KafkaWorkQueue, error) {
	if opts.ConsumerFactory == nil {
		return nil, errors.New("kafka queue: ConsumerFactory must be non-nil")
	}
	maxIn := opts.MaxInflight
	if maxIn <= 0 {
		maxIn = 16
	}
	maxAttempts := opts.MaxDeliveryAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	idleInterval := opts.IdlePollInterval
	if idleInterval <= 0 {
		idleInterval = 50 * time.Millisecond
	}
	retryBackoff := opts.RetryBackoff
	if retryBackoff <= 0 {
		retryBackoff = 25 * time.Millisecond
	}
	format := strings.ToLower(strings.TrimSpace(opts.Format))
	if format == "" {
		format = EventFormatLynxDBV1
	}

	q := &KafkaWorkQueue{
		indexerName:         opts.IndexerName,
		topic:               strings.TrimSpace(opts.Topic),
		groupID:             strings.TrimSpace(opts.GroupID),
		dlqTopic:            strings.TrimSpace(opts.DLQTopic),
		format:              format,
		sourceBucket:        strings.TrimSpace(opts.SourceBucket),
		sourcePrefix:        opts.SourcePrefix,
		maxDeliveryAttempts: maxAttempts,
		idlePollInterval:    idleInterval,
		retryBackoff:        retryBackoff,
		onRevoke:            opts.OnRevoke,
		onIgnored:           opts.OnIgnored,
		onPoisonPill:        opts.OnPoisonPill,
		trackers:            make(map[int32]*partitionTracker),
		commitWakeCh:        make(chan struct{}, 1),
		dispenseWakeCh:      make(chan struct{}, 1),
		backpressureCh:      make(chan struct{}, 1),
		closed:              make(chan struct{}),
	}
	q.maxInflight.Store(int64(maxIn))

	consumer, err := opts.ConsumerFactory(KafkaRebalanceCallbacks{
		OnPartitionsAssigned: q.OnPartitionsAssigned,
		OnPartitionsRevoked:  q.OnPartitionsRevoked,
	})
	if err != nil {
		return nil, err
	}
	q.consumer = consumer

	return q, nil
}

// SetOnRevoke sets or updates the partition-revocation drain callback.
func (q *KafkaWorkQueue) SetOnRevoke(fn func(ctx context.Context, partitions []int32)) {
	q.mu.Lock()
	q.onRevoke = fn
	q.mu.Unlock()
}

func (q *KafkaWorkQueue) ensureStarted() {
	q.startOnce.Do(func() {
		bgCtx, cancel := context.WithCancel(context.Background())
		q.bgCancel = cancel
		q.bgWG.Add(1)
		go q.runPollLoop(bgCtx)
	})
}

func notifyNonBlocking(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// SetPaused pauses or resumes Kafka partition consumption while keeping the
// poll/heartbeat loop running.
func (q *KafkaWorkQueue) SetPaused(paused bool) {
	q.paused.Store(paused)
	notifyNonBlocking(q.backpressureCh)
	notifyNonBlocking(q.dispenseWakeCh)
}

// SetMaxInflight updates max_inflight backpressure dynamically.
func (q *KafkaWorkQueue) SetMaxInflight(maxInflight int) {
	if maxInflight > 0 {
		q.maxInflight.Store(int64(maxInflight))
		notifyNonBlocking(q.backpressureCh)
		notifyNonBlocking(q.dispenseWakeCh)
	}
}

// Ping probes the underlying Kafka broker connection and topic metadata.
func (q *KafkaWorkQueue) Ping(ctx context.Context) error {
	return q.consumer.Ping(ctx)
}

// Partitions returns a sorted snapshot of per-partition offsets and lag.
func (q *KafkaWorkQueue) Partitions() []PartitionOffset {
	q.mu.Lock()
	out := make([]PartitionOffset, 0, len(q.trackers))
	for _, pt := range q.trackers {
		lag := max(int64(0), pt.highWatermark-pt.committedOffset)
		out = append(out, PartitionOffset{
			Topic:           q.topic,
			GroupID:         q.groupID,
			Partition:       pt.partition,
			CommittedOffset: pt.committedOffset,
			HighWatermark:   pt.highWatermark,
			Lag:             lag,
		})
	}
	q.mu.Unlock()

	slices.SortFunc(out, func(a, b PartitionOffset) int {
		return cmp.Compare(a.Partition, b.Partition)
	})

	return out
}

// TotalLag returns the sum of lag across all currently assigned partitions.
func (q *KafkaWorkQueue) TotalLag() int64 {
	q.mu.Lock()
	var total int64
	for _, pt := range q.trackers {
		if lag := pt.highWatermark - pt.committedOffset; lag > 0 {
			total += lag
		}
	}
	q.mu.Unlock()

	return total
}

// OnPartitionsAssigned initializes watermark trackers for newly assigned partitions.
func (q *KafkaWorkQueue) OnPartitionsAssigned(_ context.Context, partitions []int32, committed map[int32]int64) {
	q.mu.Lock()
	q.genSeq++
	gen := q.genSeq
	for _, p := range partitions {
		off := committed[p]
		if off < 0 {
			off = 0
		}
		pt := q.trackers[p]
		if pt == nil {
			pt = &partitionTracker{partition: p}
			q.trackers[p] = pt
		}
		pt.generation = gen
		pt.committedOffset = off
		pt.pendingCommit = off
		if pt.highWatermark < off {
			pt.highWatermark = off
		}
		pt.records = nil
	}
	pauseNow := q.consumerPaused && len(partitions) > 0
	q.mu.Unlock()

	if pauseNow {
		q.consumer.Pause(partitions)
	}
}

// OnPartitionsRevoked drains or cancels in-flight tasks on revoked partitions,
// flushes the manifest via OnRevoke, and commits all contiguous completed offsets
// synchronously before yielding partitions.
func (q *KafkaWorkQueue) OnPartitionsRevoked(ctx context.Context, partitions []int32) {
	if len(partitions) == 0 {
		return
	}
	revSet := make(map[int32]bool, len(partitions))
	for _, p := range partitions {
		revSet[p] = true
	}

	// Remove un-dispensed buffered tasks for revoked partitions first.
	q.mu.Lock()
	onRevoke := q.onRevoke
	kept := q.pending[:0]
	var droppedInflight int64
	for _, item := range q.pending {
		if revSet[item.qt.Partition] {
			droppedInflight++
		} else {
			kept = append(kept, item)
		}
	}
	for i := len(kept); i < len(q.pending); i++ {
		q.pending[i] = pendingKafkaTask{}
	}
	q.pending = kept
	q.mu.Unlock()

	if droppedInflight > 0 {
		q.inFlight.Add(-droppedInflight)
	}

	// Allow worker runtime to cancel/drain in-flight tasks for revoked partitions
	// and flush pending manifest entries so their Settle callbacks fire.
	if onRevoke != nil {
		onRevoke(ctx, partitions)
	}

	// Collect contiguous completed offsets for revoked partitions and commit them.
	q.mu.Lock()
	toCommit := make(map[int32]int64, len(partitions))
	for _, p := range partitions {
		if pt, ok := q.trackers[p]; ok {
			if nextOff, ok := pt.advanceContiguousLocked(); ok {
				toCommit[p] = nextOff
			}
			delete(q.trackers, p)
		}
	}
	q.mu.Unlock()

	if len(toCommit) > 0 {
		cctx := ctx
		if cctx == nil || cctx.Err() != nil {
			var cancel context.CancelFunc
			cctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
		}
		_ = q.consumer.CommitOffsets(cctx, toCommit)
	}
}

func (q *KafkaWorkQueue) runPollLoop(ctx context.Context) {
	defer q.bgWG.Done()

	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-q.closed:
			return
		default:
		}

		// Commit any newly advanced contiguous offsets promptly.
		_ = q.flushContiguousCommits(ctx)

		// Apply Pause / Resume backpressure while keeping Poll alive for heartbeats.
		freeSlots := int(q.maxInflight.Load() - q.inFlight.Load())
		shouldPause := q.paused.Load() || freeSlots <= 0
		q.syncPauseState(shouldPause)

		maxFetch := 0
		if !shouldPause {
			maxFetch = freeSlots
		}

		recs, watermarks, err := q.consumer.Poll(ctx, maxFetch)
		if len(watermarks) > 0 {
			q.mu.Lock()
			for _, wm := range watermarks {
				if pt, ok := q.trackers[wm.Partition]; ok && wm.HighWatermark >= 0 {
					pt.highWatermark = wm.HighWatermark
				}
			}
			q.mu.Unlock()
		}

		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return
			}
			q.mu.Lock()
			q.pollErr = err
			q.mu.Unlock()
			notifyNonBlocking(q.dispenseWakeCh)

			select {
			case <-ctx.Done():
				return
			case <-q.closed:
				return
			case <-time.After(q.idlePollInterval):
			}

			continue
		}

		q.mu.Lock()
		q.pollErr = nil
		q.mu.Unlock()

		if len(recs) > 0 {
			q.ingestFetchedRecords(ctx, recs)
			_ = q.flushContiguousCommits(ctx)
			notifyNonBlocking(q.dispenseWakeCh)

			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-q.closed:
			return
		case <-q.commitWakeCh:
			_ = q.flushContiguousCommits(ctx)
		case <-q.backpressureCh:
		case <-time.After(q.idlePollInterval):
		}
	}
}

func (q *KafkaWorkQueue) syncPauseState(shouldPause bool) {
	q.mu.Lock()
	if shouldPause == q.consumerPaused {
		q.mu.Unlock()

		return
	}
	parts := make([]int32, 0, len(q.trackers))
	for p := range q.trackers {
		parts = append(parts, p)
	}
	q.consumerPaused = shouldPause
	q.mu.Unlock()

	if len(parts) > 0 {
		if shouldPause {
			q.consumer.Pause(parts)
		} else {
			q.consumer.Resume(parts)
		}
	}
}

func (q *KafkaWorkQueue) ingestFetchedRecords(ctx context.Context, recs []kafkaproto.Record) {
	for _, rec := range recs {
		events, derr := DecodeEventPayload(rec.Value, q.format)
		if derr != nil {
			q.handleMalformedRecord(ctx, rec, derr)

			continue
		}

		tasks, ignored := FilterEventsToTasks(events, q.sourceBucket, q.sourcePrefix)
		if ignored > 0 && q.onIgnored != nil {
			q.onIgnored(ignored)
		}

		q.mu.Lock()
		pt := q.trackers[rec.Partition]
		if pt == nil {
			pt = &partitionTracker{
				partition:       rec.Partition,
				committedOffset: rec.Offset,
				pendingCommit:   rec.Offset,
				highWatermark:   rec.Offset + 1,
			}
			q.trackers[rec.Partition] = pt
		}
		if rec.Offset+1 > pt.highWatermark {
			pt.highWatermark = rec.Offset + 1
		}

		if len(tasks) == 0 {
			pt.records = append(pt.records, &kafkaTrackedRecord{
				rec:        rec,
				generation: pt.generation,
				completed:  true,
			})
			pt.advanceContiguousLocked()
			q.mu.Unlock()

			continue
		}

		tr := &kafkaTrackedRecord{
			rec:        rec,
			generation: pt.generation,
			settled:    make([]bool, len(tasks)),
			remaining:  len(tasks),
		}
		pt.records = append(pt.records, tr)

		for i := range tasks {
			q.inFlight.Add(1)
			idx := i
			qt := q.makeQueuedTask(tr, idx, tasks[idx], 1)
			q.pending = append(q.pending, pendingKafkaTask{
				qt:         qt,
				generation: pt.generation,
			})
		}
		q.mu.Unlock()
	}
}

func (q *KafkaWorkQueue) handleMalformedRecord(ctx context.Context, rec kafkaproto.Record, derr error) {
	// Route malformed poison-pill payload to dlq_topic (when configured) and
	// mark offset completed so a corrupt JSON record never stalls the partition.
	action := "dropped_no_dlq"
	if q.dlqTopic != "" {
		hdrs := []kafkaproto.Header{
			{Key: KafkaDLQHeaderError, Value: []byte(derr.Error())},
			{Key: KafkaDLQHeaderIndexer, Value: []byte(q.indexerName)},
			{Key: KafkaDLQHeaderAttempts, Value: []byte(strconv.Itoa(q.maxDeliveryAttempts))},
			{Key: KafkaDLQHeaderSourceURI, Value: nil},
		}
		if perr := q.consumer.ProduceDLQ(ctx, q.dlqTopic, rec.Key, rec.Value, hdrs); perr != nil {
			q.mu.Lock()
			q.pollErr = perr
			q.mu.Unlock()

			return
		}
		action = "sent_to_dlq"
	}
	if q.onPoisonPill != nil {
		q.onPoisonPill("", q.maxDeliveryAttempts, action, derr)
	}

	q.mu.Lock()
	if pt := q.trackers[rec.Partition]; pt != nil {
		pt.records = append(pt.records, &kafkaTrackedRecord{
			rec:        rec,
			generation: pt.generation,
			completed:  true,
		})
		pt.advanceContiguousLocked()
	}
	q.mu.Unlock()
}

func (q *KafkaWorkQueue) makeQueuedTask(tr *kafkaTrackedRecord, idx int, task Task, attempt int) QueuedTask {
	var slotOnce sync.Once
	slotReleased := false
	var slotMu sync.Mutex
	releaseSlot := func() {
		slotOnce.Do(func() {
			slotMu.Lock()
			slotReleased = true
			slotMu.Unlock()
			q.inFlight.Add(-1)
			notifyNonBlocking(q.backpressureCh)
		})
	}

	return QueuedTask{
		Task:        task,
		Attempt:     attempt,
		Partition:   tr.rec.Partition,
		Offset:      tr.rec.Offset,
		ReleaseSlot: releaseSlot,
		Settle: func(sctx context.Context, disp AckDisposition, cause error) error {
			slotMu.Lock()
			wasReleased := slotReleased
			slotMu.Unlock()

			return q.settleRecordTask(sctx, tr, idx, task, attempt, disp, cause, releaseSlot, wasReleased)
		},
	}
}

func (q *KafkaWorkQueue) settleRecordTask(
	ctx context.Context,
	tr *kafkaTrackedRecord,
	idx int,
	task Task,
	attempt int,
	disp AckDisposition,
	cause error,
	releaseSlot func(),
	wasSlotReleased bool,
) error {
	if ctx == nil {
		ctx = context.Background()
	}

	if disp == AckRetry {
		if wasSlotReleased {
			q.inFlight.Add(1)
		}
		// Re-queue task in memory with Attempt+1 while holding tr uncompleted
		// so no later offset on this partition commits past it.
		nextAttempt := attempt + 1
		q.bgWG.Add(1)
		go func() {
			defer q.bgWG.Done()
			delay := q.retryBackoff << min(attempt-1, 5)
			select {
			case <-q.closed:
				q.inFlight.Add(-1)

				return
			case <-time.After(delay):
			}
			q.mu.Lock()
			pt := q.trackers[tr.rec.Partition]
			if pt == nil || pt.generation != tr.generation {
				q.mu.Unlock()
				q.inFlight.Add(-1)
				notifyNonBlocking(q.backpressureCh)

				return
			}
			retryQT := q.makeQueuedTask(tr, idx, task, nextAttempt)
			q.pending = append(q.pending, pendingKafkaTask{
				qt:         retryQT,
				generation: tr.generation,
			})
			q.mu.Unlock()
			notifyNonBlocking(q.dispenseWakeCh)
		}()

		return nil
	}

	if disp == AckDLQ {
		if q.dlqTopic != "" {
			errStr := "poison pill"
			if cause != nil {
				errStr = cause.Error()
			}
			hdrs := []kafkaproto.Header{
				{Key: KafkaDLQHeaderError, Value: []byte(errStr)},
				{Key: KafkaDLQHeaderIndexer, Value: []byte(q.indexerName)},
				{Key: KafkaDLQHeaderAttempts, Value: []byte(strconv.Itoa(attempt))},
				{Key: KafkaDLQHeaderSourceURI, Value: []byte(task.SourceURI)},
			}
			if perr := q.consumer.ProduceDLQ(ctx, q.dlqTopic, tr.rec.Key, tr.rec.Value, hdrs); perr != nil {
				// Keep inFlight and offset held; caller will transition to degraded or retry.
				return perr
			}
		}
	}

	q.mu.Lock()
	pt := q.trackers[tr.rec.Partition]
	alreadySettled := idx < 0 || idx >= len(tr.settled) || tr.settled[idx]
	if !alreadySettled {
		tr.settled[idx] = true
		tr.remaining--
		if tr.remaining == 0 {
			tr.completed = true
			if pt != nil && pt.generation == tr.generation {
				pt.advanceContiguousLocked()
			}
		}
	}
	q.mu.Unlock()

	if !alreadySettled {
		releaseSlot()
		notifyNonBlocking(q.commitWakeCh)
	}

	return q.flushContiguousCommits(ctx)
}

// FlushCommits synchronously commits all contiguous completed offsets across assigned partitions.
func (q *KafkaWorkQueue) FlushCommits(ctx context.Context) error {
	return q.flushContiguousCommits(ctx)
}

func (q *KafkaWorkQueue) flushContiguousCommits(ctx context.Context) error {
	q.mu.Lock()
	var toCommit map[int32]int64
	for p, pt := range q.trackers {
		if nextOff, ok := pt.advanceContiguousLocked(); ok {
			if toCommit == nil {
				toCommit = make(map[int32]int64, len(q.trackers))
			}
			toCommit[p] = nextOff
		}
	}
	q.mu.Unlock()

	if len(toCommit) == 0 {
		return nil
	}
	if err := q.consumer.CommitOffsets(ctx, toCommit); err != nil {
		return err
	}

	q.mu.Lock()
	for p, committed := range toCommit {
		if pt, ok := q.trackers[p]; ok && committed > pt.committedOffset {
			pt.committedOffset = committed
		}
	}
	q.mu.Unlock()

	return nil
}

// Next implements WorkQueue.
func (q *KafkaWorkQueue) Next(ctx context.Context) (Task, AckFunc, error) {
	qt, err := q.NextEvent(ctx)
	if err != nil {
		return Task{}, nil, err
	}
	ack := func(actx context.Context, aerr error) {
		disp := AckSuccess
		if aerr != nil {
			disp = AckRetry
		}
		_ = qt.Settle(actx, disp, aerr)
	}

	return qt.Task, ack, nil
}

// NextEvent returns the next available QueuedTask from assigned Kafka partitions.
func (q *KafkaWorkQueue) NextEvent(ctx context.Context) (QueuedTask, error) {
	q.ensureStarted()

	for {
		if err := ctx.Err(); err != nil {
			return QueuedTask{}, err
		}
		select {
		case <-q.closed:
			return QueuedTask{}, io.EOF
		default:
		}

		if !q.paused.Load() {
			q.mu.Lock()
			for len(q.pending) > 0 {
				head := q.pending[0]
				copy(q.pending, q.pending[1:])
				q.pending[len(q.pending)-1] = pendingKafkaTask{}
				q.pending = q.pending[:len(q.pending)-1]

				pt := q.trackers[head.qt.Partition]
				if pt == nil || pt.generation != head.generation {
					q.inFlight.Add(-1)

					continue
				}
				q.mu.Unlock()

				return head.qt, nil
			}
			err := q.pollErr
			q.pollErr = nil
			q.mu.Unlock()

			if err != nil {
				return QueuedTask{}, err
			}
		}

		select {
		case <-ctx.Done():
			return QueuedTask{}, ctx.Err()
		case <-q.closed:
			return QueuedTask{}, io.EOF
		case <-q.dispenseWakeCh:
		}
	}
}

// Close stops the poll/heartbeat loop, commits contiguous completed offsets,
// and closes the underlying Kafka consumer.
func (q *KafkaWorkQueue) Close() error {
	var closeErr error
	q.closeOnce.Do(func() {
		close(q.closed)
		if q.bgCancel != nil {
			q.bgCancel()
		}
		q.bgWG.Wait()

		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = q.flushContiguousCommits(cctx)
		cancel()

		closeErr = q.consumer.Close()
	})

	return closeErr
}
