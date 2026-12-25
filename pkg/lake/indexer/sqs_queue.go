package indexer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

// AckDisposition instructs an event-driven queue how to settle a task.
type AckDisposition uint8

const (
	// AckSuccess confirms durable completion of the task.
	AckSuccess AckDisposition = iota
	// AckRetry releases the task for redelivery / retry.
	AckRetry
	// AckDLQ routes a poison-pill task to the Dead Letter Queue.
	AckDLQ
)

// PartitionOffset reports per-partition committed offset, high watermark, and lag.
type PartitionOffset struct {
	Topic           string `json:"topic,omitempty"`
	GroupID         string `json:"group_id,omitempty"`
	Partition       int32  `json:"partition"`
	CommittedOffset int64  `json:"committed_offset"`
	HighWatermark   int64  `json:"high_watermark"`
	Lag             int64  `json:"lag"`
}

// QueuedTask wraps a Task dispensed by an event-driven queue with delivery
// attempt metadata, partition/offset coordinates, and settlement callback.
type QueuedTask struct {
	Task        Task
	Attempt     int
	Partition   int32
	Offset      int64
	ReleaseSlot func()
	Settle      func(ctx context.Context, disp AckDisposition, cause error) error
}

// EventWorkQueue extends WorkQueue with backpressure pause/resume, health
// probing, lag introspection, and explicit AckDisposition settlement.
type EventWorkQueue interface {
	WorkQueue
	NextEvent(ctx context.Context) (QueuedTask, error)
	SetPaused(paused bool)
	SetMaxInflight(maxInflight int)
	Ping(ctx context.Context) error
	Partitions() []PartitionOffset
	TotalLag() int64
	Close() error
}

// SQSMessage represents one received Amazon SQS message.
type SQSMessage struct {
	MessageID       string
	ReceiptHandle   string
	Body            string
	ReceiveCount    int
	SentTimestampMS int64
}

// SQSReceiveRequest parameters for ReceiveMessages.
type SQSReceiveRequest struct {
	QueueURL          string
	MaxNumberOfMsgs   int
	WaitTimeSeconds   int
	VisibilityTimeout int
}

// SQSClient abstracts Amazon SQS operations for production SigV4 HTTP calls
// and deterministic fault-injection tests.
type SQSClient interface {
	ReceiveMessages(ctx context.Context, req SQSReceiveRequest) ([]SQSMessage, error)
	DeleteMessage(ctx context.Context, queueURL, receiptHandle string) error
	ChangeMessageVisibility(ctx context.Context, queueURL, receiptHandle string, visibilityTimeoutSec int) error
	GetQueueDepth(ctx context.Context, queueURL string) (visible int64, notVisible int64, err error)
}

// HTTPSQSClientConfig configures the AWS SigV4 JSON 1.0 SQS HTTP client.
type HTTPSQSClientConfig struct {
	QueueURL        string
	Region          string
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	Anonymous       bool
	Credentials     objstore.CredentialsProvider
	HTTPClient      *http.Client
	NowFn           func() time.Time
}

// HTTPSQSClient speaks AWS SQS JSON 1.0 (X-Amz-Target: AmazonSQS.*) signed with
// AWS SigV4 using the full AWS credential chain.
type HTTPSQSClient struct {
	endpointURL string
	hostHeader  string
	signer      *s3.Signer
	creds       objstore.CredentialsProvider
	anonymous   bool
	httpClient  *http.Client
	nowFn       func() time.Time
}

var _ SQSClient = (*HTTPSQSClient)(nil)

// NewHTTPSQSClient creates an AWS SigV4-authenticated SQS HTTP client.
func NewHTTPSQSClient(cfg HTTPSQSClientConfig) (*HTTPSQSClient, error) {
	qURL := strings.TrimSpace(cfg.QueueURL)
	if qURL == "" {
		return nil, errors.New("sqs: queue_url is required")
	}
	parsedQueue, err := url.Parse(qURL)
	if err != nil || (parsedQueue.Scheme != "http" && parsedQueue.Scheme != "https") || parsedQueue.Host == "" {
		return nil, fmt.Errorf("sqs: invalid queue_url %q", qURL)
	}

	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = inferRegionFromSQSHost(parsedQueue.Hostname())
	}
	if region == "" {
		region = "us-east-1"
	}

	targetURL := parsedQueue.Scheme + "://" + parsedQueue.Host + "/"
	hostHdr := parsedQueue.Host
	if ep := strings.TrimSpace(cfg.Endpoint); ep != "" {
		if !strings.Contains(ep, "://") {
			ep = "https://" + ep
		}
		eu, perr := url.Parse(ep)
		if perr != nil || eu.Host == "" {
			return nil, fmt.Errorf("sqs: invalid endpoint %q", cfg.Endpoint)
		}
		targetURL = eu.Scheme + "://" + eu.Host + "/"
		hostHdr = eu.Host
	}

	credsProv, anon, err := s3.ResolveCredentialsProvider(s3.ChainOptions{
		AccessKeyID:     cfg.AccessKeyID,
		SecretAccessKey: cfg.SecretAccessKey,
		SessionToken:    cfg.SessionToken,
		Region:          region,
		Anonymous:       cfg.Anonymous,
		CustomProvider:  cfg.Credentials,
		NowFn:           cfg.NowFn,
	})
	if err != nil {
		return nil, fmt.Errorf("sqs credentials: %w", err)
	}

	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}
	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	return &HTTPSQSClient{
		endpointURL: targetURL,
		hostHeader:  hostHdr,
		signer: s3.NewSigner(s3.SignerOptions{
			Service:          "sqs",
			Region:           region,
			DoubleEncodePath: true,
			NormalizePath:    true,
		}),
		creds:      credsProv,
		anonymous:  anon,
		httpClient: hc,
		nowFn:      nowFn,
	}, nil
}

func inferRegionFromSQSHost(host string) string {
	// Standard host: sqs.<region>.amazonaws.com or <region>.queue.amazonaws.com
	parts := strings.Split(strings.ToLower(host), ".")
	if len(parts) >= 4 && parts[0] == "sqs" && parts[2] == "amazonaws" {
		return parts[1]
	}
	if len(parts) >= 4 && parts[1] == "queue" && parts[2] == "amazonaws" {
		return parts[0]
	}

	return ""
}

type sqsHTTPError struct {
	statusCode int
	errType    string
	message    string
}

func (e *sqsHTTPError) Error() string {
	if e.errType != "" {
		return fmt.Sprintf("sqs http %d (%s): %s", e.statusCode, e.errType, e.message)
	}

	return fmt.Sprintf("sqs http %d: %s", e.statusCode, e.message)
}

func (e *sqsHTTPError) HTTPStatusCode() int { return e.statusCode }

func (c *HTTPSQSClient) callJSON(ctx context.Context, action string, reqPayload any, respOut any) error {
	bodyBytes, err := json.Marshal(reqPayload)
	if err != nil {
		return fmt.Errorf("sqs marshal %s: %w", action, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpointURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Host = c.hostHeader
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS."+action)

	if !c.anonymous {
		creds, cerr := c.creds.Retrieve(ctx)
		if cerr != nil {
			return fmt.Errorf("sqs retrieve credentials: %w", cerr)
		}
		sum := sha256.Sum256(bodyBytes)
		payloadHash := hex.EncodeToString(sum[:])
		if serr := c.signer.SignRequest(req, creds, payloadHash, c.nowFn()); serr != nil {
			return fmt.Errorf("sqs sign %s: %w", action, serr)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("sqs %s: %w", action, err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return fmt.Errorf("sqs read %s response: %w", action, err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errEnv struct {
			Type    string `json:"__type"`
			Code    string `json:"code"`
			Message string `json:"message"`
			MsgAlt  string `json:"Message"`
		}
		_ = json.Unmarshal(respBytes, &errEnv)
		msg := errEnv.Message
		if msg == "" {
			msg = errEnv.MsgAlt
		}
		if msg == "" {
			msg = strings.TrimSpace(string(respBytes))
		}
		et := errEnv.Type
		if et == "" {
			et = errEnv.Code
		}
		herr := &sqsHTTPError{statusCode: resp.StatusCode, errType: et, message: msg}
		if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized {
			return fmt.Errorf("%w: %w", objstore.ErrAccessDenied, herr)
		}
		if resp.StatusCode == http.StatusTooManyRequests || strings.Contains(et, "Throttling") || strings.Contains(et, "RequestThrottled") {
			return fmt.Errorf("%w: %w", objstore.ErrThrottled, herr)
		}
		if resp.StatusCode >= 500 {
			return fmt.Errorf("%w: %w", objstore.ErrUnavailable, herr)
		}

		return herr
	}

	if respOut != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, respOut); err != nil {
			return fmt.Errorf("sqs decode %s response: %w", action, err)
		}
	}

	return nil
}

func (c *HTTPSQSClient) ReceiveMessages(ctx context.Context, req SQSReceiveRequest) ([]SQSMessage, error) {
	maxN := min(max(req.MaxNumberOfMsgs, 1), 10)
	waitSec := min(max(req.WaitTimeSeconds, 0), 20)
	payload := map[string]any{
		"QueueUrl":                    req.QueueURL,
		"MaxNumberOfMessages":         maxN,
		"WaitTimeSeconds":             waitSec,
		"AttributeNames":              []string{"ApproximateReceiveCount", "SentTimestamp"},
		"MessageSystemAttributeNames": []string{"ApproximateReceiveCount", "SentTimestamp"},
	}
	if req.VisibilityTimeout > 0 {
		payload["VisibilityTimeout"] = req.VisibilityTimeout
	}

	var resp struct {
		Messages []struct {
			MessageID     string            `json:"MessageId"`
			ReceiptHandle string            `json:"ReceiptHandle"`
			Body          string            `json:"Body"`
			Attributes    map[string]string `json:"Attributes"`
		} `json:"Messages"`
	}
	if err := c.callJSON(ctx, "ReceiveMessage", payload, &resp); err != nil {
		return nil, err
	}

	out := make([]SQSMessage, 0, len(resp.Messages))
	for _, m := range resp.Messages {
		rc := 1
		if v, ok := m.Attributes["ApproximateReceiveCount"]; ok {
			if parsed, perr := strconv.Atoi(v); perr == nil && parsed > 0 {
				rc = parsed
			}
		}
		var sentMS int64
		if v, ok := m.Attributes["SentTimestamp"]; ok {
			sentMS, _ = strconv.ParseInt(v, 10, 64)
		}
		out = append(out, SQSMessage{
			MessageID:       m.MessageID,
			ReceiptHandle:   m.ReceiptHandle,
			Body:            m.Body,
			ReceiveCount:    rc,
			SentTimestampMS: sentMS,
		})
	}

	return out, nil
}

func (c *HTTPSQSClient) DeleteMessage(ctx context.Context, queueURL, receiptHandle string) error {
	return c.callJSON(ctx, "DeleteMessage", map[string]any{
		"QueueUrl":      queueURL,
		"ReceiptHandle": receiptHandle,
	}, nil)
}

func (c *HTTPSQSClient) ChangeMessageVisibility(ctx context.Context, queueURL, receiptHandle string, visibilityTimeoutSec int) error {
	return c.callJSON(ctx, "ChangeMessageVisibility", map[string]any{
		"QueueUrl":          queueURL,
		"ReceiptHandle":     receiptHandle,
		"VisibilityTimeout": max(visibilityTimeoutSec, 0),
	}, nil)
}

func (c *HTTPSQSClient) GetQueueDepth(ctx context.Context, queueURL string) (visible int64, notVisible int64, err error) {
	var resp struct {
		Attributes map[string]string `json:"Attributes"`
	}
	err = c.callJSON(ctx, "GetQueueAttributes", map[string]any{
		"QueueUrl": queueURL,
		"AttributeNames": []string{
			"ApproximateNumberOfMessages",
			"ApproximateNumberOfMessagesNotVisible",
		},
	}, &resp)
	if err != nil {
		return 0, 0, err
	}
	visible, _ = strconv.ParseInt(resp.Attributes["ApproximateNumberOfMessages"], 10, 64)
	notVisible, _ = strconv.ParseInt(resp.Attributes["ApproximateNumberOfMessagesNotVisible"], 10, 64)

	return visible, notVisible, nil
}

// SQSWorkQueueOptions configures SQSWorkQueue.
type SQSWorkQueueOptions struct {
	Client              SQSClient
	QueueURL            string
	Format              string
	SourceBucket        string
	SourcePrefix        string
	MaxInflight         int
	WaitTime            time.Duration
	VisibilityTimeout   time.Duration
	HeartbeatInterval   time.Duration
	MaxLeaseDuration    time.Duration
	MaxDeliveryAttempts int
	DepthPollInterval   time.Duration

	// Telemetry callbacks invoked by the queue for filtered or malformed envelopes.
	OnIgnored    func(n int)
	OnPoisonPill func(sourceURI string, attempts int, action string, err error)
}

// SQSWorkQueue implements EventWorkQueue over Amazon SQS with bounded long
// polling (min(10, freeSlots)), automatic background visibility lease renewal,
// multi-record S3 notification envelope fan-in acknowledgement, and native SQS
// Redrive Policy poison-pill handling.
type SQSWorkQueue struct {
	client              SQSClient
	queueURL            string
	format              string
	sourceBucket        string
	sourcePrefix        string
	waitTimeSec         int
	visibilityTimeout   time.Duration
	heartbeatInterval   time.Duration
	maxLeaseDuration    time.Duration
	maxDeliveryAttempts int
	depthPollInterval   time.Duration
	onIgnored           func(int)
	onPoisonPill        func(string, int, string, error)

	maxInflight atomic.Int64
	inFlight    atomic.Int64
	paused      atomic.Bool
	approxDepth atomic.Int64
	lastDepthNs atomic.Int64

	wakeCh  chan struct{}
	mu      sync.Mutex
	pending []QueuedTask
	pollMu  sync.Mutex // serializes ReceiveMessages calls when pending is empty

	closeOnce sync.Once
	closed    chan struct{}
	leasesWG  sync.WaitGroup
}

var _ EventWorkQueue = (*SQSWorkQueue)(nil)

// NewSQSWorkQueue constructs an SQSWorkQueue.
func NewSQSWorkQueue(opts SQSWorkQueueOptions) (*SQSWorkQueue, error) {
	if opts.Client == nil {
		return nil, errors.New("sqs queue: Client must be non-nil")
	}
	if strings.TrimSpace(opts.QueueURL) == "" {
		return nil, errors.New("sqs queue: QueueURL must be non-empty")
	}

	vis := opts.VisibilityTimeout
	if vis <= 0 {
		vis = 300 * time.Second
	}
	hb := opts.HeartbeatInterval
	if hb <= 0 {
		hb = vis / 2
	}
	maxLease := opts.MaxLeaseDuration
	if maxLease <= 0 {
		maxLease = 30 * time.Minute
	}
	waitTime := opts.WaitTime
	if waitTime < 0 {
		waitTime = 0
	}
	waitSec := min(int(waitTime.Seconds()), 20)
	if opts.WaitTime == 0 {
		waitSec = 20
	}
	maxIn := opts.MaxInflight
	if maxIn <= 0 {
		maxIn = 16
	}
	maxAttempts := opts.MaxDeliveryAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	depthInterval := opts.DepthPollInterval
	if depthInterval <= 0 {
		depthInterval = 15 * time.Second
	}
	format := strings.ToLower(strings.TrimSpace(opts.Format))
	if format == "" {
		format = EventFormatAuto
	}

	q := &SQSWorkQueue{
		client:              opts.Client,
		queueURL:            strings.TrimSpace(opts.QueueURL),
		format:              format,
		sourceBucket:        strings.TrimSpace(opts.SourceBucket),
		sourcePrefix:        opts.SourcePrefix,
		waitTimeSec:         waitSec,
		visibilityTimeout:   vis,
		heartbeatInterval:   hb,
		maxLeaseDuration:    maxLease,
		maxDeliveryAttempts: maxAttempts,
		depthPollInterval:   depthInterval,
		onIgnored:           opts.OnIgnored,
		onPoisonPill:        opts.OnPoisonPill,
		wakeCh:              make(chan struct{}, 1),
		closed:              make(chan struct{}),
	}
	q.maxInflight.Store(int64(maxIn))

	return q, nil
}

func (q *SQSWorkQueue) signalWake() {
	select {
	case q.wakeCh <- struct{}{}:
	default:
	}
}

// SetPaused pauses or resumes SQS ReceiveMessage intake.
func (q *SQSWorkQueue) SetPaused(paused bool) {
	q.paused.Store(paused)
	q.signalWake()
}

// SetMaxInflight updates the maximum concurrent in-flight task cap dynamically.
func (q *SQSWorkQueue) SetMaxInflight(maxInflight int) {
	if maxInflight > 0 {
		q.maxInflight.Store(int64(maxInflight))
		q.signalWake()
	}
}

// Ping verifies SQS reachability and refreshes approximate queue lag.
func (q *SQSWorkQueue) Ping(ctx context.Context) error {
	vis, notVis, err := q.client.GetQueueDepth(ctx, q.queueURL)
	if err != nil {
		return err
	}
	q.approxDepth.Store(max(int64(0), vis+notVis))
	q.lastDepthNs.Store(time.Now().UnixNano())

	return nil
}

// Partitions returns nil for SQS (partition offsets apply to Kafka topics).
func (q *SQSWorkQueue) Partitions() []PartitionOffset { return nil }

// TotalLag returns the latest approximate SQS queue depth (visible + in-flight).
func (q *SQSWorkQueue) TotalLag() int64 { return q.approxDepth.Load() }

// Next implements WorkQueue for standard callers.
func (q *SQSWorkQueue) Next(ctx context.Context) (Task, AckFunc, error) {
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

func (q *SQSWorkQueue) popPending() (QueuedTask, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) == 0 {
		return QueuedTask{}, false
	}
	qt := q.pending[0]
	copy(q.pending, q.pending[1:])
	q.pending[len(q.pending)-1] = QueuedTask{}
	q.pending = q.pending[:len(q.pending)-1]

	return qt, true
}

func (q *SQSWorkQueue) hasPending() bool {
	q.mu.Lock()
	n := len(q.pending)
	q.mu.Unlock()

	return n > 0
}

// NextEvent blocks until an indexable Parquet task is available, respecting
// max_inflight backpressure and pause state.
func (q *SQSWorkQueue) NextEvent(ctx context.Context) (QueuedTask, error) {
	for {
		if err := ctx.Err(); err != nil {
			return QueuedTask{}, err
		}
		select {
		case <-q.closed:
			return QueuedTask{}, io.EOF
		default:
		}

		// Fast path: buffered multi-record tasks from an already-received batch.
		if !q.paused.Load() {
			if qt, ok := q.popPending(); ok {
				return qt, nil
			}
		}

		freeSlots := int(q.maxInflight.Load() - q.inFlight.Load())
		if q.paused.Load() || freeSlots <= 0 {
			select {
			case <-ctx.Done():
				return QueuedTask{}, ctx.Err()
			case <-q.closed:
				return QueuedTask{}, io.EOF
			case <-q.wakeCh:
				continue
			}
		}

		// Only one caller polls SQS at a time; concurrent workers wait on wakeCh.
		if !q.pollMu.TryLock() {
			select {
			case <-q.wakeCh:
				continue
			case <-ctx.Done():
				return QueuedTask{}, ctx.Err()
			case <-q.closed:
				return QueuedTask{}, io.EOF
			}
		}

		batchErr := q.pollOnceLocked(ctx)
		q.pollMu.Unlock()
		q.signalWake()

		if batchErr != nil {
			return QueuedTask{}, batchErr
		}

		if !q.paused.Load() {
			if qt, ok := q.popPending(); ok {
				return qt, nil
			}
		}
	}
}

func (q *SQSWorkQueue) pollOnceLocked(ctx context.Context) error {
	// Re-check buffered items after acquiring pollMu.
	if q.hasPending() || q.paused.Load() {
		return nil
	}
	freeSlots := int(q.maxInflight.Load() - q.inFlight.Load())
	if freeSlots <= 0 {
		return nil
	}

	// Periodically refresh approximate SQS queue depth.
	nowNs := time.Now().UnixNano()
	if nowNs-q.lastDepthNs.Load() >= int64(q.depthPollInterval) {
		if vis, notVis, derr := q.client.GetQueueDepth(ctx, q.queueURL); derr == nil {
			q.approxDepth.Store(max(int64(0), vis+notVis))
			q.lastDepthNs.Store(nowNs)
		}
	}

	visSec := max(int(q.visibilityTimeout.Seconds()), 1)
	msgs, err := q.client.ReceiveMessages(ctx, SQSReceiveRequest{
		QueueURL:          q.queueURL,
		MaxNumberOfMsgs:   min(10, freeSlots),
		WaitTimeSeconds:   q.waitTimeSec,
		VisibilityTimeout: visSec,
	})
	if err != nil {
		return err
	}

	for _, msg := range msgs {
		events, derr := DecodeEventPayload([]byte(msg.Body), q.format)
		if derr != nil {
			// Malformed JSON envelope: check poison-pill threshold.
			if msg.ReceiveCount >= q.maxDeliveryAttempts {
				if q.onPoisonPill != nil {
					q.onPoisonPill("", msg.ReceiveCount, "left_for_sqs_dlq", derr)
				}
			}
			// Reset visibility to 0 so SQS either retries or triggers Redrive Policy to DLQ.
			_ = q.client.ChangeMessageVisibility(ctx, q.queueURL, msg.ReceiptHandle, 0)

			continue
		}

		tasks, ignored := FilterEventsToTasks(events, q.sourceBucket, q.sourcePrefix)
		if ignored > 0 && q.onIgnored != nil {
			q.onIgnored(ignored)
		}
		if len(tasks) == 0 {
			// All records in envelope were filtered out: ack immediately.
			_ = q.client.DeleteMessage(ctx, q.queueURL, msg.ReceiptHandle)

			continue
		}

		env := q.newEnvelope(msg, len(tasks))
		q.mu.Lock()
		for i := range tasks {
			q.inFlight.Add(1)
			idx := i
			var slotOnce sync.Once
			releaseSlot := func() {
				slotOnce.Do(func() {
					q.inFlight.Add(-1)
					q.signalWake()
				})
			}
			qt := QueuedTask{
				Task:        tasks[idx],
				Attempt:     max(msg.ReceiveCount, 1),
				Partition:   -1,
				Offset:      -1,
				ReleaseSlot: releaseSlot,
				Settle: func(sctx context.Context, disp AckDisposition, cause error) error {
					releaseSlot()

					return env.settleOne(sctx, idx, disp, cause)
				},
			}
			q.pending = append(q.pending, qt)
		}
		q.mu.Unlock()
	}

	return nil
}

type sqsEnvelope struct {
	q             *SQSWorkQueue
	msg           SQSMessage
	stopLeaseOnce sync.Once
	stopLeaseCh   chan struct{}

	mu        sync.Mutex
	settled   []bool
	remaining int
	hadRetry  bool
	hadDLQ    bool
}

func (q *SQSWorkQueue) newEnvelope(msg SQSMessage, taskCount int) *sqsEnvelope {
	env := &sqsEnvelope{
		q:           q,
		msg:         msg,
		stopLeaseCh: make(chan struct{}),
		settled:     make([]bool, taskCount),
		remaining:   taskCount,
	}
	q.leasesWG.Add(1)
	go env.runLeaseExtender()

	return env
}

func (e *sqsEnvelope) stopLease() {
	e.stopLeaseOnce.Do(func() {
		close(e.stopLeaseCh)
	})
}

func (e *sqsEnvelope) runLeaseExtender() {
	defer e.q.leasesWG.Done()
	if e.q.heartbeatInterval <= 0 || e.q.maxLeaseDuration <= 0 {
		return
	}
	started := time.Now()
	visSec := max(int(e.q.visibilityTimeout.Seconds()), 1)
	ticker := time.NewTicker(e.q.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.stopLeaseCh:
			return
		case <-e.q.closed:
			return
		case <-ticker.C:
			if time.Since(started) >= e.q.maxLeaseDuration {
				return
			}
			rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = e.q.client.ChangeMessageVisibility(rctx, e.q.queueURL, e.msg.ReceiptHandle, visSec)
			cancel()
		}
	}
}

func (e *sqsEnvelope) settleOne(ctx context.Context, idx int, disp AckDisposition, _ error) error {
	e.mu.Lock()
	if idx < 0 || idx >= len(e.settled) || e.settled[idx] {
		e.mu.Unlock()

		return nil
	}
	e.settled[idx] = true
	e.remaining--
	switch disp {
	case AckRetry:
		e.hadRetry = true
	case AckDLQ:
		e.hadDLQ = true
	}
	done := e.remaining == 0
	hadFailure := e.hadRetry || e.hadDLQ
	e.mu.Unlock()

	if !done {
		return nil
	}

	e.stopLease()
	if ctx == nil {
		ctx = context.Background()
	}
	if !hadFailure {
		return e.q.client.DeleteMessage(ctx, e.q.queueURL, e.msg.ReceiptHandle)
	}
	// Leave message undeleted and expire visibility immediately so SQS Redrive Policy
	// routes poison pills to the DLQ (or schedules retry) without waiting full timeout.
	_ = e.q.client.ChangeMessageVisibility(ctx, e.q.queueURL, e.msg.ReceiptHandle, 0)

	return nil
}

// Close stops background visibility lease extenders and unblocks NextEvent.
func (q *SQSWorkQueue) Close() error {
	q.closeOnce.Do(func() {
		close(q.closed)
	})
	q.leasesWG.Wait()

	return nil
}
