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

	sqsEnv *sqsEnvelope
	sqsIdx int
}

// BatchAckQueue is an optional extension of EventWorkQueue supporting batched
// task settlement (such as SQS DeleteMessageBatch after a manifest flush).
type BatchAckQueue interface {
	SettleBatch(ctx context.Context, tasks []QueuedTask, disp AckDisposition) error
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

// SQSBatchDeleteClient is an optional extension of SQSClient supporting batched
// AmazonSQS.DeleteMessageBatch requests (up to 10 messages per call).
type SQSBatchDeleteClient interface {
	SQSClient
	DeleteMessageBatch(ctx context.Context, queueURL string, receiptHandles []string) error
}

const (
	sqsMaxBatchSize         = 10
	maxConcurrentSQSPollers = 4
	maxConcurrentSQSDeletes = 4
)

var sqsBatchEntryIDs = [sqsMaxBatchSize]string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9"}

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

var (
	_ SQSClient            = (*HTTPSQSClient)(nil)
	_ SQSBatchDeleteClient = (*HTTPSQSClient)(nil)
)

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
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 64,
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

type sqsDeleteBatchEntry struct {
	ID            string `json:"Id"`
	ReceiptHandle string `json:"ReceiptHandle"`
}

type sqsDeleteBatchRequest struct {
	QueueURL string                `json:"QueueUrl"`
	Entries  []sqsDeleteBatchEntry `json:"Entries"`
}

type sqsDeleteBatchResponse struct {
	Successful []struct {
		ID string `json:"Id"`
	} `json:"Successful"`
	Failed []struct {
		ID          string `json:"Id"`
		Code        string `json:"Code"`
		Message     string `json:"Message"`
		SenderFault bool   `json:"SenderFault"`
	} `json:"Failed"`
}

// DeleteMessageBatch deletes receiptHandles in chunks of up to 10 via
// AmazonSQS.DeleteMessageBatch and returns an error if any request or partial
// batch entry fails.
func (c *HTTPSQSClient) DeleteMessageBatch(ctx context.Context, queueURL string, receiptHandles []string) error {
	if len(receiptHandles) == 0 {
		return nil
	}
	var errs []error
	for start := 0; start < len(receiptHandles); start += sqsMaxBatchSize {
		chunk := receiptHandles[start:min(start+sqsMaxBatchSize, len(receiptHandles))]
		var entriesBuf [sqsMaxBatchSize]sqsDeleteBatchEntry
		entries := entriesBuf[:len(chunk)]
		for idx, rh := range chunk {
			entries[idx] = sqsDeleteBatchEntry{
				ID:            sqsBatchEntryIDs[idx],
				ReceiptHandle: rh,
			}
		}
		var resp sqsDeleteBatchResponse
		if err := c.callJSON(ctx, "DeleteMessageBatch", sqsDeleteBatchRequest{
			QueueURL: queueURL,
			Entries:  entries,
		}, &resp); err != nil {
			errs = append(errs, err)

			continue
		}
		if len(resp.Failed) > 0 {
			first := resp.Failed[0]
			ferr := fmt.Errorf("sqs DeleteMessageBatch: %d/%d entries failed (first id=%s code=%s: %s)",
				len(resp.Failed), len(chunk), first.ID, first.Code, first.Message)
			switch {
			case strings.Contains(first.Code, "AccessDenied"):
				ferr = fmt.Errorf("%w: %w", objstore.ErrAccessDenied, ferr)
			case strings.Contains(first.Code, "Throttling") || strings.Contains(first.Code, "RequestThrottled"):
				ferr = fmt.Errorf("%w: %w", objstore.ErrThrottled, ferr)
			case !first.SenderFault || first.Code == "InternalError" || first.Code == "ServiceUnavailable":
				ferr = fmt.Errorf("%w: %w", objstore.ErrUnavailable, ferr)
			}
			errs = append(errs, ferr)
		}
	}

	return errors.Join(errs...)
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

	wakeCh        chan struct{}
	mu            sync.Mutex
	pending       []QueuedTask
	activePollers int
	reservedSlots int
	lastBatchFull bool

	closeOnce sync.Once
	closed    chan struct{}
	leasesWG  sync.WaitGroup
}

var (
	_ EventWorkQueue = (*SQSWorkQueue)(nil)
	_ BatchAckQueue  = (*SQSWorkQueue)(nil)
)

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

func (q *SQSWorkQueue) availableSlotsLocked() int {
	return int(q.maxInflight.Load()-q.inFlight.Load()) - q.reservedSlots
}

func (q *SQSWorkQueue) desiredPollersLocked(avail int) int {
	if avail <= 0 {
		return 0
	}
	if !q.lastBatchFull {
		return 1
	}
	totalFree := int(q.maxInflight.Load() - q.inFlight.Load())
	if totalFree < 2*sqsMaxBatchSize {
		return 1
	}

	return min(maxConcurrentSQSPollers, totalFree/sqsMaxBatchSize)
}

func (q *SQSWorkQueue) popPending() (QueuedTask, bool) {
	q.mu.Lock()
	if len(q.pending) == 0 {
		q.mu.Unlock()

		return QueuedTask{}, false
	}
	qt := q.pending[0]
	copy(q.pending, q.pending[1:])
	q.pending[len(q.pending)-1] = QueuedTask{}
	q.pending = q.pending[:len(q.pending)-1]
	rem := len(q.pending)
	needPollWake := false
	if rem == 0 && !q.paused.Load() {
		avail := q.availableSlotsLocked()
		limit := q.desiredPollersLocked(avail)
		needPollWake = q.activePollers < limit && (q.activePollers == 0 || avail >= sqsMaxBatchSize)
	}
	q.mu.Unlock()

	if rem > 0 || needPollWake {
		q.signalWake()
	}

	return qt, true
}

func (q *SQSWorkQueue) tryAcquirePollSlot() (batchMax int, wakeAnother bool) {
	if q.paused.Load() {
		return 0, false
	}
	q.mu.Lock()
	if len(q.pending) > 0 {
		wake := len(q.pending) > 1
		q.mu.Unlock()

		return 0, wake
	}
	avail := q.availableSlotsLocked()
	limit := q.desiredPollersLocked(avail)
	if q.activePollers >= limit || avail <= 0 {
		q.mu.Unlock()

		return 0, false
	}
	if q.activePollers > 0 && avail < sqsMaxBatchSize {
		q.mu.Unlock()

		return 0, false
	}
	batchMax = min(sqsMaxBatchSize, avail)
	q.activePollers++
	q.reservedSlots += batchMax
	remAvail := avail - batchMax
	wakeAnother = q.activePollers < limit && remAvail >= sqsMaxBatchSize
	q.mu.Unlock()

	return batchMax, wakeAnother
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

		// Fast path: buffered tasks from an already-received batch.
		if !q.paused.Load() {
			if qt, ok := q.popPending(); ok {
				return qt, nil
			}
		}

		batchMax, wakeAnother := q.tryAcquirePollSlot()
		if wakeAnother {
			q.signalWake()
		}
		if batchMax == 0 {
			// Re-check pending once before parking in case a poller deposited
			// tasks between popPending and tryAcquirePollSlot.
			if !q.paused.Load() {
				if qt, ok := q.popPending(); ok {
					return qt, nil
				}
			}
			select {
			case <-ctx.Done():
				return QueuedTask{}, ctx.Err()
			case <-q.closed:
				return QueuedTask{}, io.EOF
			case <-q.wakeCh:
				continue
			}
		}

		batchErr := q.pollOnce(ctx, batchMax)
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

func (q *SQSWorkQueue) pollOnce(ctx context.Context, batchMax int) error {
	released := false
	defer func() {
		if !released {
			q.mu.Lock()
			q.activePollers--
			q.reservedSlots -= batchMax
			q.lastBatchFull = false
			q.mu.Unlock()
		}
	}()

	// Periodically refresh approximate SQS queue depth (at most one poller per interval).
	nowNs := time.Now().UnixNano()
	prevDepthNs := q.lastDepthNs.Load()
	if nowNs-prevDepthNs >= int64(q.depthPollInterval) && q.lastDepthNs.CompareAndSwap(prevDepthNs, nowNs) {
		if vis, notVis, derr := q.client.GetQueueDepth(ctx, q.queueURL); derr == nil {
			q.approxDepth.Store(max(int64(0), vis+notVis))
		}
	}

	visSec := max(int(q.visibilityTimeout.Seconds()), 1)
	msgs, err := q.client.ReceiveMessages(ctx, SQSReceiveRequest{
		QueueURL:          q.queueURL,
		MaxNumberOfMsgs:   batchMax,
		WaitTimeSeconds:   q.waitTimeSec,
		VisibilityTimeout: visSec,
	})
	if err != nil {
		return err
	}

	ready := make([]QueuedTask, 0, len(msgs))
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
		for i := range tasks {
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
				sqsEnv: env,
				sqsIdx: idx,
			}
			ready = append(ready, qt)
		}
	}

	q.mu.Lock()
	if len(ready) > 0 {
		q.inFlight.Add(int64(len(ready)))
		q.pending = append(q.pending, ready...)
	}
	q.activePollers--
	q.reservedSlots -= batchMax
	q.lastBatchFull = len(msgs) >= sqsMaxBatchSize
	released = true
	q.mu.Unlock()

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

func (e *sqsEnvelope) markSettled(idx int, disp AckDisposition) (done bool, hadFailure bool) {
	e.mu.Lock()
	if idx < 0 || idx >= len(e.settled) || e.settled[idx] {
		e.mu.Unlock()

		return false, false
	}
	e.settled[idx] = true
	e.remaining--
	switch disp {
	case AckRetry:
		e.hadRetry = true
	case AckDLQ:
		e.hadDLQ = true
	}
	done = e.remaining == 0
	hadFailure = e.hadRetry || e.hadDLQ
	e.mu.Unlock()

	if done {
		e.stopLease()
	}

	return done, hadFailure
}

func (e *sqsEnvelope) settleOne(ctx context.Context, idx int, disp AckDisposition, _ error) error {
	done, hadFailure := e.markSettled(idx, disp)
	if !done {
		return nil
	}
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

// SettleBatch settles tasks across envelopes and dispatches batched SQS
// DeleteMessageBatch requests (up to 10 receipt handles per request, up to 4
// concurrent batch requests) for all envelopes that completed without failure.
func (q *SQSWorkQueue) SettleBatch(ctx context.Context, tasks []QueuedTask, disp AckDisposition) error {
	if len(tasks) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	toDelete := make([]string, 0, len(tasks))
	var errs []error
	for i := range tasks {
		qt := &tasks[i]
		if qt.sqsEnv == nil || qt.sqsEnv.q != q {
			if qt.Settle != nil {
				if err := qt.Settle(ctx, disp, nil); err != nil {
					errs = append(errs, err)
				}
			}

			continue
		}
		if qt.ReleaseSlot != nil {
			qt.ReleaseSlot()
		}
		done, hadFailure := qt.sqsEnv.markSettled(qt.sqsIdx, disp)
		if !done {
			continue
		}
		if !hadFailure {
			toDelete = append(toDelete, qt.sqsEnv.msg.ReceiptHandle)
		} else {
			_ = q.client.ChangeMessageVisibility(ctx, q.queueURL, qt.sqsEnv.msg.ReceiptHandle, 0)
		}
	}

	if len(toDelete) == 0 {
		return errors.Join(errs...)
	}

	batchClient, ok := q.client.(SQSBatchDeleteClient)
	if !ok {
		for _, rh := range toDelete {
			if err := q.client.DeleteMessage(ctx, q.queueURL, rh); err != nil {
				errs = append(errs, err)
			}
		}

		return errors.Join(errs...)
	}

	if len(toDelete) <= sqsMaxBatchSize {
		if err := batchClient.DeleteMessageBatch(ctx, q.queueURL, toDelete); err != nil {
			errs = append(errs, err)
		}

		return errors.Join(errs...)
	}

	numChunks := (len(toDelete) + sqsMaxBatchSize - 1) / sqsMaxBatchSize
	chunkErrs := make([]error, numChunks)
	var nextChunk atomic.Int64
	workers := min(numChunks, maxConcurrentSQSDeletes)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				idx := int(nextChunk.Add(1) - 1)
				if idx >= numChunks {
					return
				}
				start := idx * sqsMaxBatchSize
				end := min(start+sqsMaxBatchSize, len(toDelete))
				chunkErrs[idx] = batchClient.DeleteMessageBatch(ctx, q.queueURL, toDelete[start:end])
			}
		}()
	}
	wg.Wait()

	return errors.Join(append(errs, chunkErrs...)...)
}

// Close stops background visibility lease extenders and unblocks NextEvent.
func (q *SQSWorkQueue) Close() error {
	q.closeOnce.Do(func() {
		close(q.closed)
	})
	q.leasesWG.Wait()

	return nil
}
