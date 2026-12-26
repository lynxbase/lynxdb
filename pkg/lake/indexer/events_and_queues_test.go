package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer/kafkaproto"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestDecodeAndFilterEvents(t *testing.T) {
	t.Parallel()

	// 1. AWS EventBridge Object Created (auto + explicit).
	ebJSON := []byte(`{
		"source": "aws.s3",
		"detail-type": "Object Created",
		"detail": {
			"bucket": { "name": "my-lake" },
			"object": { "key": "otel/dt=2026-12-24/part-0001.parquet", "size": 1048576, "etag": "\"abc123-2\"" }
		}
	}`)
	evs, err := DecodeEventPayload(ebJSON, EventFormatAuto)
	if err != nil {
		t.Fatalf("DecodeEventPayload(EventBridge): %v", err)
	}
	tasks, ignored := FilterEventsToTasks(evs, "my-lake", "otel/")
	if ignored != 0 || len(tasks) != 1 || tasks[0].SourceURI != "s3://my-lake/otel/dt=2026-12-24/part-0001.parquet" || tasks[0].SourceETag != "abc123-2" {
		t.Fatalf("EventBridge tasks=%+v ignored=%d", tasks, ignored)
	}

	// 2. AWS S3 Event Notification with URL-encoded keys, _SUCCESS, 0-byte, and ObjectRemoved.
	s3NotifJSON := []byte(`{
		"Records": [
			{
				"eventSource": "aws:s3",
				"eventName": "ObjectCreated:Put",
				"s3": {
					"bucket": { "name": "my-lake" },
					"object": { "key": "otel/service%3Dcheckout/part+01.parquet", "size": 4096, "eTag": "e1" }
				}
			},
			{
				"eventSource": "aws:s3",
				"eventName": "ObjectCreated:Put",
				"s3": {
					"bucket": { "name": "my-lake" },
					"object": { "key": "otel/_SUCCESS", "size": 0, "eTag": "e2" }
				}
			},
			{
				"eventSource": "aws:s3",
				"eventName": "ObjectCreated:Put",
				"s3": {
					"bucket": { "name": "my-lake" },
					"object": { "key": "other-prefix/part.parquet", "size": 4096, "eTag": "e3" }
				}
			},
			{
				"eventSource": "aws:s3",
				"eventName": "ObjectRemoved:Delete",
				"s3": {
					"bucket": { "name": "my-lake" },
					"object": { "key": "otel/deleted.parquet", "size": 4096, "eTag": "e4" }
				}
			},
			{
				"eventSource": "aws:s3",
				"eventName": "ObjectCreated:CompleteMultipartUpload",
				"s3": {
					"bucket": { "name": "my-lake" },
					"object": { "key": "otel/zero.parquet", "size": 0, "eTag": "e5" }
				}
			}
		]
	}`)
	evs, err = DecodeEventPayload(s3NotifJSON, EventFormatAuto)
	if err != nil {
		t.Fatalf("DecodeEventPayload(S3Notification): %v", err)
	}
	tasks, ignored = FilterEventsToTasks(evs, "my-lake", "otel")
	if len(tasks) != 1 || ignored != 4 {
		t.Fatalf("S3Notification tasks=%+v ignored=%d, want 1 and 4", tasks, ignored)
	}
	if tasks[0].SourceURI != "s3://my-lake/otel/service=checkout/part 01.parquet" {
		t.Fatalf("URL-decoded SourceURI = %q", tasks[0].SourceURI)
	}

	// 3. s3:TestEvent is ignored cleanly.
	evs, err = DecodeEventPayload([]byte(`{"Service":"Amazon S3","Event":"s3:TestEvent"}`), EventFormatAuto)
	if err != nil {
		t.Fatalf("s3:TestEvent: %v", err)
	}
	tasks, ignored = FilterEventsToTasks(evs, "my-lake", "otel/")
	if len(tasks) != 0 || ignored != 1 {
		t.Fatalf("s3:TestEvent tasks=%d ignored=%d", len(tasks), ignored)
	}

	// 4. lynxdb_v1 with Iceberg metadata and omitted size/etag (allowed so BuildSidecar resolves via Head).
	lynxJSON := []byte(`{
		"schema": "lynxdb.lake.object.v1",
		"event": "object_created",
		"source_uri": "s3://my-lake/iceberg/data/part-0001.parquet",
		"iceberg": {
			"snapshot_id": 74129384712,
			"sequence_number": 42,
			"schema_id": 1,
			"field_ids": { "timestamp": 1, "service": 2 }
		}
	}`)
	evs, err = DecodeEventPayload(lynxJSON, EventFormatLynxDBV1)
	if err != nil {
		t.Fatalf("DecodeEventPayload(lynxdb_v1): %v", err)
	}
	tasks, ignored = FilterEventsToTasks(evs, "my-lake", "iceberg/data/")
	if len(tasks) != 1 || ignored != 0 || tasks[0].SourceSize != 0 || tasks[0].IcebergMeta == nil || tasks[0].IcebergMeta.SnapshotID != 74129384712 {
		t.Fatalf("lynxdb_v1 tasks=%+v ignored=%d", tasks, ignored)
	}

	// 5. Malformed payloads return ErrMalformedEvent.
	if _, err := DecodeEventPayload([]byte(`{corrupt`), EventFormatAuto); !errors.Is(err, ErrMalformedEvent) {
		t.Fatalf("expected ErrMalformedEvent, got %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHTTPSQSClientSigV4AndSQSWorkQueueEnvelopeLeaseAndDLQ(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var (
		mu             sync.Mutex
		queueMsgs      []SQSMessage
		deletedHandles []string
		visUpdates     []int
		lastMaxMsgs    int
	)

	queueMsgs = []SQSMessage{
		{
			MessageID:     "m-poison",
			ReceiptHandle: "rh-poison",
			Body:          "{invalid-json",
			ReceiveCount:  3,
		},
		{
			MessageID:     "m-multi",
			ReceiptHandle: "rh-multi",
			ReceiveCount:  1,
			Body: `{
				"Records": [
					{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","s3":{"bucket":{"name":"my-lake"},"object":{"key":"otel/a.parquet","size":100,"eTag":"ea"}}},
					{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","s3":{"bucket":{"name":"my-lake"},"object":{"key":"otel/b.parquet","size":200,"eTag":"eb"}}},
					{"eventSource":"aws:s3","eventName":"ObjectRemoved:Delete","s3":{"bucket":{"name":"my-lake"},"object":{"key":"otel/old.parquet","size":100,"eTag":"eo"}}}
				]
			}`,
		},
	}

	httpClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if authHdr := r.Header.Get("Authorization"); !strings.HasPrefix(authHdr, "AWS4-HMAC-SHA256 Credential=AKIA123/") || !strings.Contains(authHdr, "/eu-north-1/sqs/aws4_request") {
				t.Errorf("invalid SigV4 Authorization header: %q", authHdr)
			}
			target := r.Header.Get("X-Amz-Target")
			bodyBytes, _ := io.ReadAll(r.Body)

			mu.Lock()
			defer mu.Unlock()

			respJSON := `{}`
			switch target {
			case "AmazonSQS.GetQueueAttributes":
				respJSON = `{"Attributes":{"ApproximateNumberOfMessages":"5","ApproximateNumberOfMessagesNotVisible":"2"}}`
			case "AmazonSQS.ReceiveMessage":
				var req struct {
					MaxNumberOfMessages int `json:"MaxNumberOfMessages"`
				}
				_ = json.Unmarshal(bodyBytes, &req)
				lastMaxMsgs = req.MaxNumberOfMessages
				var out []map[string]any
				for len(queueMsgs) > 0 && len(out) < req.MaxNumberOfMessages {
					m := queueMsgs[0]
					queueMsgs = queueMsgs[1:]
					out = append(out, map[string]any{
						"MessageId":     m.MessageID,
						"ReceiptHandle": m.ReceiptHandle,
						"Body":          m.Body,
						"Attributes": map[string]string{
							"ApproximateReceiveCount": "3",
						},
					})
					if m.MessageID == "m-multi" {
						out[len(out)-1]["Attributes"] = map[string]string{"ApproximateReceiveCount": "1"}
					}
				}
				b, _ := json.Marshal(map[string]any{"Messages": out})
				respJSON = string(b)
			case "AmazonSQS.ChangeMessageVisibility":
				var req struct {
					ReceiptHandle     string `json:"ReceiptHandle"`
					VisibilityTimeout int    `json:"VisibilityTimeout"`
				}
				_ = json.Unmarshal(bodyBytes, &req)
				visUpdates = append(visUpdates, req.VisibilityTimeout)
			case "AmazonSQS.DeleteMessage":
				var req struct {
					ReceiptHandle string `json:"ReceiptHandle"`
				}
				_ = json.Unmarshal(bodyBytes, &req)
				deletedHandles = append(deletedHandles, req.ReceiptHandle)
			}

			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(respJSON)),
			}, nil
		}),
	}

	sqsClient, err := NewHTTPSQSClient(HTTPSQSClientConfig{
		QueueURL:        "https://sqs.eu-north-1.amazonaws.com/123456789012/lynx-events",
		AccessKeyID:     "AKIA123",
		SecretAccessKey: "secret456",
		HTTPClient:      httpClient,
	})
	if err != nil {
		t.Fatalf("NewHTTPSQSClient: %v", err)
	}

	var ignoredTotal, poisonTotal atomic.Int64
	wq, err := NewSQSWorkQueue(SQSWorkQueueOptions{
		Client:              sqsClient,
		QueueURL:            "https://sqs.eu-north-1.amazonaws.com/123456789012/lynx-events",
		SourceBucket:        "my-lake",
		SourcePrefix:        "otel/",
		MaxInflight:         4,
		WaitTime:            time.Second,
		VisibilityTimeout:   4 * time.Second,
		HeartbeatInterval:   25 * time.Millisecond,
		MaxLeaseDuration:    time.Minute,
		MaxDeliveryAttempts: 3,
		OnIgnored:           func(n int) { ignoredTotal.Add(int64(n)) },
		OnPoisonPill:        func(_ string, _ int, _ string, _ error) { poisonTotal.Add(1) },
	})
	if err != nil {
		t.Fatalf("NewSQSWorkQueue: %v", err)
	}
	defer wq.Close()

	if err := wq.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if wq.TotalLag() != 7 {
		t.Fatalf("TotalLag = %d, want 7", wq.TotalLag())
	}

	qt1, err := wq.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent 1: %v", err)
	}
	qt2, err := wq.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent 2: %v", err)
	}
	if qt1.Task.SourceURI != "s3://my-lake/otel/a.parquet" || qt2.Task.SourceURI != "s3://my-lake/otel/b.parquet" {
		t.Fatalf("unexpected tasks: %+v, %+v", qt1.Task, qt2.Task)
	}
	if poisonTotal.Load() != 1 || ignoredTotal.Load() != 1 {
		t.Fatalf("poison=%d ignored=%d, want 1 and 1", poisonTotal.Load(), ignoredTotal.Load())
	}

	// Wait for at least one visibility lease heartbeat renewal while tasks are in flight.
	time.Sleep(60 * time.Millisecond)

	// Settling only the first record of the multi-record envelope must NOT delete the SQS message yet.
	if err := qt1.Settle(ctx, AckSuccess, nil); err != nil {
		t.Fatalf("qt1 Settle: %v", err)
	}
	mu.Lock()
	if len(deletedHandles) != 0 || lastMaxMsgs != 4 {
		mu.Unlock()
		t.Fatalf("message deleted prematurely or bad MaxNumberOfMessages: deleted=%v maxMsgs=%d", deletedHandles, lastMaxMsgs)
	}
	mu.Unlock()

	// Settling the final record deletes rh-multi (and never deletes rh-poison).
	if err := qt2.Settle(ctx, AckSuccess, nil); err != nil {
		t.Fatalf("qt2 Settle: %v", err)
	}
	mu.Lock()
	gotDeleted := slices.Clone(deletedHandles)
	gotVis := slices.Clone(visUpdates)
	mu.Unlock()

	if len(gotDeleted) != 1 || gotDeleted[0] != "rh-multi" {
		t.Fatalf("deletedHandles = %v, want [rh-multi]", gotDeleted)
	}
	if !slices.Contains(gotVis, 0) || !slices.Contains(gotVis, 4) {
		t.Fatalf("expected visibility=0 reset for poison pill and visibility=4 heartbeat, got %v", gotVis)
	}
}

type mockKafkaConsumer struct {
	mu           sync.Mutex
	cb           KafkaRebalanceCallbacks
	assigned     bool
	paused       map[int32]bool
	records      []kafkaproto.Record
	committed    map[int32]int64
	dlqProduced  []kafkaproto.Record
	pollCalls    int64
	pollZeroCall int64
}

func newMockKafkaConsumer(cb KafkaRebalanceCallbacks, recs []kafkaproto.Record) *mockKafkaConsumer {
	return &mockKafkaConsumer{
		cb:        cb,
		paused:    make(map[int32]bool),
		records:   recs,
		committed: make(map[int32]int64),
	}
}

func (m *mockKafkaConsumer) Poll(ctx context.Context, maxRecords int) ([]kafkaproto.Record, []kafkaproto.PartitionHighWatermark, error) {
	m.mu.Lock()
	m.pollCalls++
	if maxRecords == 0 {
		m.pollZeroCall++
	}
	needAssign := !m.assigned
	m.assigned = true
	m.mu.Unlock()

	if needAssign && m.cb.OnPartitionsAssigned != nil {
		m.cb.OnPartitionsAssigned(ctx, []int32{0}, map[int32]int64{0: 10})
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	wm := []kafkaproto.PartitionHighWatermark{{Partition: 0, HighWatermark: 14}}
	if maxRecords <= 0 || m.paused[0] || len(m.records) == 0 {
		return nil, wm, nil
	}
	n := min(maxRecords, len(m.records))
	out := slices.Clone(m.records[:n])
	m.records = m.records[n:]

	return out, wm, nil
}

func (m *mockKafkaConsumer) Pause(parts []int32) {
	m.mu.Lock()
	for _, p := range parts {
		m.paused[p] = true
	}
	m.mu.Unlock()
}

func (m *mockKafkaConsumer) Resume(parts []int32) {
	m.mu.Lock()
	for _, p := range parts {
		delete(m.paused, p)
	}
	m.mu.Unlock()
}

func (m *mockKafkaConsumer) Paused() []int32 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []int32
	for p := range m.paused {
		out = append(out, p)
	}

	return out
}

func (m *mockKafkaConsumer) CommitOffsets(_ context.Context, offsets map[int32]int64) error {
	m.mu.Lock()
	for p, off := range offsets {
		m.committed[p] = off
	}
	m.mu.Unlock()

	return nil
}

func (m *mockKafkaConsumer) ProduceDLQ(_ context.Context, topic string, key, value []byte, headers []kafkaproto.Header) error {
	m.mu.Lock()
	m.dlqProduced = append(m.dlqProduced, kafkaproto.Record{
		Topic:   topic,
		Key:     bytes.Clone(key),
		Value:   bytes.Clone(value),
		Headers: slices.Clone(headers),
	})
	m.mu.Unlock()

	return nil
}

func (m *mockKafkaConsumer) Ping(context.Context) error { return nil }
func (m *mockKafkaConsumer) Close() error               { return nil }

func TestKafkaWorkQueueContiguousOffsetsBackpressureDLQAndRebalance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mkLynxMsg := func(uri string) []byte {
		return []byte(`{"schema":"lynxdb.lake.object.v1","event":"object_created","source_uri":"` + uri + `","size":1024,"etag":"e1"}`)
	}

	recs := []kafkaproto.Record{
		{Topic: "lake.created", Partition: 0, Offset: 10, Key: []byte("k10"), Value: mkLynxMsg("s3://my-lake/otel/large.parquet")},
		{Topic: "lake.created", Partition: 0, Offset: 11, Key: []byte("k11"), Value: mkLynxMsg("s3://my-lake/otel/small.parquet")},
		{Topic: "lake.created", Partition: 0, Offset: 12, Key: []byte("k12"), Value: mkLynxMsg("s3://my-lake/otel/corrupt.parquet")},
		{Topic: "lake.created", Partition: 0, Offset: 13, Key: []byte("k13"), Value: mkLynxMsg("s3://my-lake/otel/after.parquet")},
	}

	var mock *mockKafkaConsumer
	wq, err := NewKafkaWorkQueue(KafkaWorkQueueOptions{
		IndexerName:         "otel_kafka",
		Topic:               "lake.created",
		GroupID:             "grp-1",
		DLQTopic:            "lake.dlq",
		SourceBucket:        "my-lake",
		SourcePrefix:        "otel/",
		MaxInflight:         2,
		MaxDeliveryAttempts: 2,
		IdlePollInterval:    10 * time.Millisecond,
		RetryBackoff:        5 * time.Millisecond,
		ConsumerFactory: func(cb KafkaRebalanceCallbacks) (KafkaConsumer, error) {
			mock = newMockKafkaConsumer(cb, recs)
			return mock, nil
		},
	})
	if err != nil {
		t.Fatalf("NewKafkaWorkQueue: %v", err)
	}
	defer wq.Close()

	// MaxInflight is 2: offsets 10 and 11 are fetched, then partition 0 pauses while Poll(0) continues.
	qt10, err := wq.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent 10: %v", err)
	}
	qt11, err := wq.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent 11: %v", err)
	}
	if qt10.Offset != 10 || qt11.Offset != 11 {
		t.Fatalf("offsets = (%d, %d), want (10, 11)", qt10.Offset, qt11.Offset)
	}

	// Wait briefly to verify backpressure Pause triggers while heartbeat Poll(0) stays alive.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mock.mu.Lock()
		isPaused := mock.paused[0]
		zeroPolls := mock.pollZeroCall
		mock.mu.Unlock()
		if isPaused && zeroPolls > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mock.mu.Lock()
	if !mock.paused[0] || mock.pollZeroCall == 0 {
		mock.mu.Unlock()
		t.Fatalf("expected partition 0 paused with active heartbeat polls, paused=%v zeroPolls=%d", mock.paused, mock.pollZeroCall)
	}
	mock.mu.Unlock()

	// Complete small file at offset 11 BEFORE large file at offset 10: committed offset MUST NOT advance past 10!
	if err := qt11.Settle(ctx, AckSuccess, nil); err != nil {
		t.Fatalf("qt11 Settle: %v", err)
	}
	mock.mu.Lock()
	if comm := mock.committed[0]; comm != 0 {
		mock.mu.Unlock()
		t.Fatalf("out-of-order offset 11 committed %d before offset 10 finished!", comm)
	}
	mock.mu.Unlock()

	// Now complete large file at offset 10 -> contiguous watermark jumps to 12 (highest=11 + 1)!
	if err := qt10.Settle(ctx, AckSuccess, nil); err != nil {
		t.Fatalf("qt10 Settle: %v", err)
	}
	mock.mu.Lock()
	if comm := mock.committed[0]; comm != 12 {
		mock.mu.Unlock()
		t.Fatalf("after offset 10+11 settled, committed = %d, want 12", comm)
	}
	mock.mu.Unlock()

	// Partition automatically resumed and fetches offsets 12 (corrupt) and 13 (healthy).
	qt12a, err := wq.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent 12 attempt 1: %v", err)
	}
	qt13, err := wq.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent 13: %v", err)
	}

	// Healthy offset 13 finishes while offset 12 fails attempt 1 (AckRetry) -> committed stays at 12.
	if err := qt13.Settle(ctx, AckSuccess, nil); err != nil {
		t.Fatalf("qt13 Settle: %v", err)
	}
	if err := qt12a.Settle(ctx, AckRetry, errors.New("corrupt parquet page")); err != nil {
		t.Fatalf("qt12a AckRetry: %v", err)
	}

	qt12b, err := wq.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent 12 attempt 2: %v", err)
	}
	if qt12b.Offset != 12 || qt12b.Attempt != 2 {
		t.Fatalf("retry task = offset %d attempt %d, want 12 and 2", qt12b.Offset, qt12b.Attempt)
	}

	// Second failure hits max_delivery_attempts=2 -> AckDLQ forwards to dlq_topic and commits 14!
	if err := qt12b.Settle(ctx, AckDLQ, errors.New("corrupt parquet page: crc32 mismatch")); err != nil {
		t.Fatalf("qt12b AckDLQ: %v", err)
	}

	mock.mu.Lock()
	if comm := mock.committed[0]; comm != 14 {
		mock.mu.Unlock()
		t.Fatalf("committed after DLQ = %d, want 14", comm)
	}
	if len(mock.dlqProduced) != 1 {
		mock.mu.Unlock()
		t.Fatalf("dlqProduced count = %d, want 1", len(mock.dlqProduced))
	}
	dlqRec := mock.dlqProduced[0]
	mock.mu.Unlock()

	hdrMap := make(map[string]string, len(dlqRec.Headers))
	for _, h := range dlqRec.Headers {
		hdrMap[h.Key] = string(h.Value)
	}
	if hdrMap[KafkaDLQHeaderIndexer] != "otel_kafka" ||
		hdrMap[KafkaDLQHeaderAttempts] != "2" ||
		hdrMap[KafkaDLQHeaderSourceURI] != "s3://my-lake/otel/corrupt.parquet" ||
		!strings.Contains(hdrMap[KafkaDLQHeaderError], "crc32 mismatch") {
		t.Fatalf("unexpected DLQ headers: %+v", hdrMap)
	}

	// Verify OnPartitionsRevoked clears partition trackers after synchronous commit.
	var revokeCalled bool
	wq.SetOnRevoke(func(_ context.Context, parts []int32) {
		if len(parts) == 1 && parts[0] == 0 {
			revokeCalled = true
		}
	})
	wq.OnPartitionsRevoked(ctx, []int32{0})
	if !revokeCalled || len(wq.Partitions()) != 0 {
		t.Fatalf("OnPartitionsRevoked: revokeCalled=%v partitions=%+v", revokeCalled, wq.Partitions())
	}
}

type gatedBatchSQSClient struct {
	firstPollEntered chan struct{}
	releaseBatch     chan struct{}
	enterOnce        sync.Once

	mu           sync.Mutex
	batches      [][]SQSMessage
	pollDelay    time.Duration
	activePolls  atomic.Int64
	maxObserved  atomic.Int64
	receiveCalls atomic.Int64
	deleted      []string
}

func (c *gatedBatchSQSClient) ReceiveMessages(ctx context.Context, req SQSReceiveRequest) ([]SQSMessage, error) {
	c.receiveCalls.Add(1)
	cur := c.activePolls.Add(1)
	for {
		prev := c.maxObserved.Load()
		if cur <= prev || c.maxObserved.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer c.activePolls.Add(-1)

	if c.firstPollEntered != nil {
		c.enterOnce.Do(func() { close(c.firstPollEntered) })
	}
	if c.releaseBatch != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.releaseBatch:
		}
	}
	if c.pollDelay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(c.pollDelay):
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.batches) == 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(20 * time.Millisecond):
			return nil, nil
		}
	}
	batch := c.batches[0]
	if len(batch) <= req.MaxNumberOfMsgs {
		c.batches = c.batches[1:]

		return batch, nil
	}
	out := slices.Clone(batch[:req.MaxNumberOfMsgs])
	c.batches[0] = batch[req.MaxNumberOfMsgs:]

	return out, nil
}

func (c *gatedBatchSQSClient) DeleteMessage(_ context.Context, _, receiptHandle string) error {
	c.mu.Lock()
	c.deleted = append(c.deleted, receiptHandle)
	c.mu.Unlock()

	return nil
}

func (c *gatedBatchSQSClient) ChangeMessageVisibility(_ context.Context, _, _ string, _ int) error {
	return nil
}

func (c *gatedBatchSQSClient) GetQueueDepth(_ context.Context, _ string) (int64, int64, error) {
	return 0, 0, nil
}

func makeSQSObjectBatch(startIdx, count int) []SQSMessage {
	out := make([]SQSMessage, count)
	for i := range count {
		id := startIdx + i
		out[i] = SQSMessage{
			MessageID:     fmt.Sprintf("msg-%d", id),
			ReceiptHandle: fmt.Sprintf("rh-%d", id),
			ReceiveCount:  1,
			Body:          fmt.Sprintf(`{"schema":"lynxdb.lake.object.v1","event":"object_created","source_uri":"s3://my-lake/otel/part-%04d.parquet","size":65536,"etag":"etag-%d"}`, id, id),
		}
	}

	return out
}

func TestSQSWorkQueueCascadesWakeups(t *testing.T) {
	t.Parallel()
	synctest.Test(t, testSQSWorkQueueCascadesWakeups)
}

func testSQSWorkQueueCascadesWakeups(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// All eight workers must park before the first full batch arrives, then
	// take distinct tasks without any worker settling and waking another.
	client := &gatedBatchSQSClient{
		firstPollEntered: make(chan struct{}),
		releaseBatch:     make(chan struct{}),
		batches:          [][]SQSMessage{makeSQSObjectBatch(0, 10)},
	}
	wq, err := NewSQSWorkQueue(SQSWorkQueueOptions{
		Client:            client,
		QueueURL:          "https://sqs.us-east-1.amazonaws.com/123456789012/events",
		SourceBucket:      "my-lake",
		SourcePrefix:      "otel/",
		MaxInflight:       16,
		WaitTime:          time.Second,
		VisibilityTimeout: 30 * time.Second,
		HeartbeatInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewSQSWorkQueue: %v", err)
	}
	defer wq.Close()

	const numWorkers = 8
	gotCh := make(chan string, numWorkers)
	errCh := make(chan error, numWorkers)
	settle := make(chan struct{})
	var workersDone sync.WaitGroup
	workersDone.Add(numWorkers)
	defer func() {
		cancel()
		close(settle)
		workersDone.Wait()
	}()

	for range numWorkers {
		go func() {
			defer workersDone.Done()
			qt, nerr := wq.NextEvent(ctx)
			if nerr != nil {
				errCh <- nerr

				return
			}
			gotCh <- qt.Task.SourceURI
			<-settle
			_ = qt.Settle(context.Background(), AckSuccess, nil)
		}()
	}

	synctest.Wait()
	select {
	case <-client.firstPollEntered:
	default:
		t.Fatal("no worker entered the first poll")
	}
	if calls := client.receiveCalls.Load(); calls != 1 {
		t.Fatalf("idle ReceiveMessages calls = %d, want 1", calls)
	}

	close(client.releaseBatch)
	// Let every runnable worker finish without advancing a wall clock or
	// allowing settlement to release a slot. Missing cascade signals leave
	// workers durably blocked here and make the count fail immediately.
	synctest.Wait()
	if len(errCh) > 0 {
		t.Fatalf("NextEvent failed: %v", <-errCh)
	}
	if got := len(gotCh); got != numWorkers {
		t.Fatalf("workers receiving a task before settlement = %d, want %d", got, numWorkers)
	}
	seen := make(map[string]bool, numWorkers)
	for range numWorkers {
		uri := <-gotCh
		if uri == "" || seen[uri] {
			t.Fatalf("empty or duplicate task URI %q", uri)
		}
		seen[uri] = true
	}
	if calls := client.receiveCalls.Load(); calls != 1 {
		t.Fatalf("ReceiveMessages calls = %d, want 1 while the batch still has pending tasks", calls)
	}
}

func TestSQSWorkQueueBoundedConcurrentPolling(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Deep backlog drain: after an initial full 10-message batch, concurrent
	// pollers scale above 1 and remain bounded by <= 4.
	backlogClient := &gatedBatchSQSClient{
		pollDelay: 25 * time.Millisecond,
		batches: [][]SQSMessage{
			makeSQSObjectBatch(100, 10),
			makeSQSObjectBatch(110, 10),
			makeSQSObjectBatch(120, 10),
			makeSQSObjectBatch(130, 10),
			makeSQSObjectBatch(140, 10),
		},
	}
	wqBacklog, err := NewSQSWorkQueue(SQSWorkQueueOptions{
		Client:            backlogClient,
		QueueURL:          "https://sqs.us-east-1.amazonaws.com/123456789012/events",
		SourceBucket:      "my-lake",
		SourcePrefix:      "otel/",
		MaxInflight:       60,
		WaitTime:          time.Second,
		VisibilityTimeout: 30 * time.Second,
		HeartbeatInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewSQSWorkQueue backlog: %v", err)
	}
	defer wqBacklog.Close()

	var consumed atomic.Int64
	bctx, bcancel := context.WithCancel(ctx)
	defer bcancel()
	var bwg sync.WaitGroup
	for range 20 {
		bwg.Add(1)
		go func() {
			defer bwg.Done()
			for {
				qt, nerr := wqBacklog.NextEvent(bctx)
				if nerr != nil {
					return
				}
				if consumed.Add(1) >= 50 {
					bcancel()
				}
				time.Sleep(40 * time.Millisecond)
				_ = qt.Settle(context.Background(), AckSuccess, nil)
			}
		}()
	}
	bwg.Wait()

	maxPolls := backlogClient.maxObserved.Load()
	if maxPolls < 2 || maxPolls > maxConcurrentSQSPollers {
		t.Fatalf("max concurrent ReceiveMessages = %d, want in [2, %d]", maxPolls, maxConcurrentSQSPollers)
	}
}

func TestSQSWorkQueueBatchDeleteSigV4MultiRecordAndPartialFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var (
		mu                sync.Mutex
		queueMsgs         []SQSMessage
		batchDeleteCalls  int
		singleDeleteCalls int
		deletedHandles    []string
		visZeroHandles    []string
		failHandle        string
	)

	// Enqueue 12 single-record messages + 1 two-record message (14 tasks total).
	queueMsgs = append(queueMsgs, makeSQSObjectBatch(0, 12)...)
	queueMsgs = append(queueMsgs, SQSMessage{
		MessageID:     "msg-multi",
		ReceiptHandle: "rh-multi",
		ReceiveCount:  1,
		Body: `{
			"Records": [
				{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","s3":{"bucket":{"name":"my-lake"},"object":{"key":"otel/m1.parquet","size":1024,"eTag":"e1"}}},
				{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","s3":{"bucket":{"name":"my-lake"},"object":{"key":"otel/m2.parquet","size":1024,"eTag":"e2"}}}
			]
		}`,
	})

	httpClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if authHdr := r.Header.Get("Authorization"); !strings.HasPrefix(authHdr, "AWS4-HMAC-SHA256 Credential=AKIA123/") || !strings.Contains(authHdr, "/us-east-1/sqs/aws4_request") {
				t.Errorf("invalid SigV4 Authorization header: %q", authHdr)
			}
			target := r.Header.Get("X-Amz-Target")
			bodyBytes, _ := io.ReadAll(r.Body)

			mu.Lock()
			defer mu.Unlock()

			respJSON := `{}`
			switch target {
			case "AmazonSQS.ReceiveMessage":
				var req struct {
					MaxNumberOfMessages int `json:"MaxNumberOfMessages"`
				}
				_ = json.Unmarshal(bodyBytes, &req)
				n := min(req.MaxNumberOfMessages, len(queueMsgs))
				out := make([]map[string]any, n)
				for idx := range n {
					m := queueMsgs[idx]
					out[idx] = map[string]any{
						"MessageId":     m.MessageID,
						"ReceiptHandle": m.ReceiptHandle,
						"Body":          m.Body,
					}
				}
				queueMsgs = queueMsgs[n:]
				b, _ := json.Marshal(map[string]any{"Messages": out})
				respJSON = string(b)
			case "AmazonSQS.DeleteMessage":
				singleDeleteCalls++
			case "AmazonSQS.DeleteMessageBatch":
				batchDeleteCalls++
				var req sqsDeleteBatchRequest
				if err := json.Unmarshal(bodyBytes, &req); err != nil {
					t.Errorf("unmarshal DeleteMessageBatch: %v", err)
				}
				if len(req.Entries) == 0 || len(req.Entries) > 10 {
					t.Errorf("DeleteMessageBatch entry count = %d, want 1..10", len(req.Entries))
				}
				var resp sqsDeleteBatchResponse
				for _, entry := range req.Entries {
					if failHandle != "" && entry.ReceiptHandle == failHandle {
						resp.Failed = append(resp.Failed, struct {
							ID          string `json:"Id"`
							Code        string `json:"Code"`
							Message     string `json:"Message"`
							SenderFault bool   `json:"SenderFault"`
						}{
							ID:          entry.ID,
							Code:        "InternalError",
							Message:     "simulated sqs internal error",
							SenderFault: false,
						})
					} else {
						deletedHandles = append(deletedHandles, entry.ReceiptHandle)
						resp.Successful = append(resp.Successful, struct {
							ID string `json:"Id"`
						}{ID: entry.ID})
					}
				}
				b, _ := json.Marshal(resp)
				respJSON = string(b)
			case "AmazonSQS.ChangeMessageVisibility":
				var req struct {
					ReceiptHandle     string `json:"ReceiptHandle"`
					VisibilityTimeout int    `json:"VisibilityTimeout"`
				}
				_ = json.Unmarshal(bodyBytes, &req)
				if req.VisibilityTimeout == 0 {
					visZeroHandles = append(visZeroHandles, req.ReceiptHandle)
				}
			}

			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(respJSON)),
			}, nil
		}),
	}

	sqsClient, err := NewHTTPSQSClient(HTTPSQSClientConfig{
		QueueURL:        "https://sqs.us-east-1.amazonaws.com/123456789012/lynx-events",
		AccessKeyID:     "AKIA123",
		SecretAccessKey: "secret456",
		HTTPClient:      httpClient,
	})
	if err != nil {
		t.Fatalf("NewHTTPSQSClient: %v", err)
	}

	wq, err := NewSQSWorkQueue(SQSWorkQueueOptions{
		Client:            sqsClient,
		QueueURL:          "https://sqs.us-east-1.amazonaws.com/123456789012/lynx-events",
		SourceBucket:      "my-lake",
		SourcePrefix:      "otel/",
		MaxInflight:       32,
		WaitTime:          time.Second,
		VisibilityTimeout: 30 * time.Second,
		HeartbeatInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewSQSWorkQueue: %v", err)
	}
	defer wq.Close()

	tasks := make([]QueuedTask, 14)
	for i := range 14 {
		qt, nerr := wq.NextEvent(ctx)
		if nerr != nil {
			t.Fatalf("NextEvent %d: %v", i, nerr)
		}
		tasks[i] = qt
	}

	// Mark task[0] ("rh-0") as AckRetry individually before batch-settling tasks[1..12]
	// (where task[12] is only record 1 of 2 in "rh-multi", so "rh-multi" must NOT delete yet).
	if err := tasks[0].Settle(ctx, AckRetry, errors.New("transient")); err != nil {
		t.Fatalf("tasks[0] AckRetry: %v", err)
	}
	if err := wq.SettleBatch(ctx, tasks[1:13], AckSuccess); err != nil {
		t.Fatalf("SettleBatch 1..12: %v", err)
	}

	mu.Lock()
	if singleDeleteCalls != 0 || batchDeleteCalls != 2 || len(deletedHandles) != 11 {
		mu.Unlock()
		t.Fatalf("after first SettleBatch: single=%d batch=%d deleted=%d, want single=0 batch=2 deleted=11",
			singleDeleteCalls, batchDeleteCalls, len(deletedHandles))
	}
	if slices.Contains(deletedHandles, "rh-multi") || !slices.Contains(visZeroHandles, "rh-0") {
		mu.Unlock()
		t.Fatalf("unexpected multi/retry handling: deleted=%v visZero=%v", deletedHandles, visZeroHandles)
	}
	// Inject partial failure on "rh-multi" when settling its final record!
	failHandle = "rh-multi"
	mu.Unlock()

	err = wq.SettleBatch(ctx, tasks[13:14], AckSuccess)
	if err == nil || !errors.Is(err, objstore.ErrUnavailable) {
		t.Fatalf("SettleBatch partial failure err = %v, want objstore.ErrUnavailable", err)
	}

	// Clear fault and verify direct DeleteMessageBatch succeeds for rh-multi.
	mu.Lock()
	failHandle = ""
	mu.Unlock()
	if err := sqsClient.DeleteMessageBatch(ctx, "https://sqs.us-east-1.amazonaws.com/123456789012/lynx-events", []string{"rh-multi"}); err != nil {
		t.Fatalf("DeleteMessageBatch retry: %v", err)
	}
}
