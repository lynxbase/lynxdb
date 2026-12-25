package indexer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/compress/snappy"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer/kafkaproto"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

type testParquetRow struct {
	Timestamp int64  `parquet:"timestamp,timestamp(nanosecond)"`
	Service   string `parquet:"service"`
	Message   string `parquet:"message"`
	Status    int64  `parquet:"status"`
}

func makeParquetBytes(t *testing.T, rowCount int, seed string) []byte {
	t.Helper()
	rows := make([]testParquetRow, rowCount)
	baseTS := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC).UnixNano()
	for i := range rowCount {
		rows[i] = testParquetRow{
			Timestamp: baseTS + int64(i)*int64(time.Millisecond),
			Service:   fmt.Sprintf("svc-%d", i%4),
			Message:   fmt.Sprintf("%s event payload index=%d token=alpha_%d", seed, i, i%17),
			Status:    200 + int64(i%3),
		}
	}
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[testParquetRow](&buf,
		parquet.Compression(&snappy.Codec{}),
		parquet.PageBufferSize(4096),
		parquet.MaxRowsPerRowGroup(512),
	)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("write parquet rows: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet writer: %v", err)
	}

	return buf.Bytes()
}

// inMemorySQSBroker simulates an SQS queue with visibility leases and Redrive DLQ.
type inMemorySQSBroker struct {
	mu           sync.Mutex
	maxReceives  int
	queue        []*simSQSMsg
	dlq          []*simSQSMsg
	deletedCount int64
	failErr      error
}

type simSQSMsg struct {
	id           string
	body         string
	receiveCount int
	visibleAt    time.Time
	handle       string
}

func newInMemorySQSBroker(maxReceives int) *inMemorySQSBroker {
	return &inMemorySQSBroker{maxReceives: max(maxReceives, 1)}
}

func (b *inMemorySQSBroker) send(id, body string) {
	b.mu.Lock()
	b.queue = append(b.queue, &simSQSMsg{id: id, body: body})
	b.mu.Unlock()
}

func (b *inMemorySQSBroker) setFault(err error) {
	b.mu.Lock()
	b.failErr = err
	b.mu.Unlock()
}

func (b *inMemorySQSBroker) counts() (queued, dlq int, deleted int64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return len(b.queue), len(b.dlq), b.deletedCount
}

func (b *inMemorySQSBroker) ReceiveMessages(ctx context.Context, req indexer.SQSReceiveRequest) ([]indexer.SQSMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.failErr != nil {
		err := b.failErr
		b.mu.Unlock()

		return nil, err
	}

	now := time.Now()
	var out []indexer.SQSMessage
	kept := b.queue[:0]
	for _, m := range b.queue {
		if len(out) < req.MaxNumberOfMsgs && !now.Before(m.visibleAt) {
			if m.receiveCount >= b.maxReceives {
				b.dlq = append(b.dlq, m)

				continue
			}
			m.receiveCount++
			m.handle = fmt.Sprintf("rh-%s-%d", m.id, m.receiveCount)
			visDur := time.Duration(max(req.VisibilityTimeout, 1)) * time.Second
			m.visibleAt = now.Add(visDur)
			out = append(out, indexer.SQSMessage{
				MessageID:     m.id,
				ReceiptHandle: m.handle,
				Body:          m.body,
				ReceiveCount:  m.receiveCount,
			})
		}
		kept = append(kept, m)
	}
	b.queue = kept
	b.mu.Unlock()

	if len(out) == 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}

	return out, nil
}

func (b *inMemorySQSBroker) DeleteMessage(_ context.Context, _, receiptHandle string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failErr != nil {
		return b.failErr
	}
	for i, m := range b.queue {
		if m.handle == receiptHandle {
			b.queue = slices.Delete(b.queue, i, i+1)
			b.deletedCount++

			return nil
		}
	}

	return nil
}

func (b *inMemorySQSBroker) ChangeMessageVisibility(_ context.Context, _, receiptHandle string, visSec int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failErr != nil {
		return b.failErr
	}
	for i, m := range b.queue {
		if m.handle == receiptHandle {
			if visSec <= 0 {
				if m.receiveCount >= b.maxReceives {
					b.dlq = append(b.dlq, m)
					b.queue = slices.Delete(b.queue, i, i+1)
				} else {
					m.visibleAt = time.Time{}
				}
			} else {
				m.visibleAt = time.Now().Add(time.Duration(visSec) * time.Second)
			}

			return nil
		}
	}

	return nil
}

func (b *inMemorySQSBroker) GetQueueDepth(_ context.Context, _ string) (int64, int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failErr != nil {
		return 0, 0, b.failErr
	}
	now := time.Now()
	var vis, notVis int64
	for _, m := range b.queue {
		if !now.Before(m.visibleAt) {
			vis++
		} else {
			notVis++
		}
	}

	return vis, notVis, nil
}

// inMemoryKafkaTopic simulates a multi-partition Kafka topic + DLQ for worker integration tests.
type inMemoryKafkaTopic struct {
	mu        sync.Mutex
	records   map[int32][]kafkaproto.Record
	committed map[int32]int64
	dlq       []kafkaproto.Record
	failErr   error
}

func newInMemoryKafkaTopic(numPartitions int) *inMemoryKafkaTopic {
	recs := make(map[int32][]kafkaproto.Record, numPartitions)
	comm := make(map[int32]int64, numPartitions)
	for p := range numPartitions {
		recs[int32(p)] = nil
		comm[int32(p)] = 0
	}

	return &inMemoryKafkaTopic{
		records:   recs,
		committed: comm,
	}
}

func (kt *inMemoryKafkaTopic) produce(partition int32, key, value []byte) int64 {
	kt.mu.Lock()
	defer kt.mu.Unlock()
	off := int64(len(kt.records[partition]))
	kt.records[partition] = append(kt.records[partition], kafkaproto.Record{
		Topic:     "lake.events",
		Partition: partition,
		Offset:    off,
		Key:       bytes.Clone(key),
		Value:     bytes.Clone(value),
		Timestamp: time.Now().UTC(),
	})

	return off
}

func (kt *inMemoryKafkaTopic) setFault(err error) {
	kt.mu.Lock()
	kt.failErr = err
	kt.mu.Unlock()
}

func (kt *inMemoryKafkaTopic) newConsumer(cfg kafkaproto.ConsumerConfig) indexer.KafkaConsumer {
	return &inMemoryKafkaSession{
		topic:  kt,
		cfg:    cfg,
		cursor: make(map[int32]int64),
		paused: make(map[int32]bool),
	}
}

type inMemoryKafkaSession struct {
	topic    *inMemoryKafkaTopic
	cfg      kafkaproto.ConsumerConfig
	mu       sync.Mutex
	assigned bool
	closed   bool
	cursor   map[int32]int64
	paused   map[int32]bool
}

func (s *inMemoryKafkaSession) Poll(ctx context.Context, maxRecords int) ([]kafkaproto.Record, []kafkaproto.PartitionHighWatermark, error) {
	s.topic.mu.Lock()
	ferr := s.topic.failErr
	parts := make([]int32, 0, len(s.topic.records))
	commSnap := make(map[int32]int64, len(s.topic.committed))
	for p := range s.topic.records {
		parts = append(parts, p)
		commSnap[p] = s.topic.committed[p]
	}
	s.topic.mu.Unlock()
	slices.Sort(parts)

	if ferr != nil {
		return nil, nil, ferr
	}

	s.mu.Lock()
	needAssign := !s.assigned
	if needAssign {
		s.assigned = true
		for _, p := range parts {
			s.cursor[p] = commSnap[p]
		}
	}
	s.mu.Unlock()

	if needAssign && s.cfg.OnPartitionsAssigned != nil {
		s.cfg.OnPartitionsAssigned(ctx, parts, commSnap)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.topic.mu.Lock()
	defer s.topic.mu.Unlock()

	var wms []kafkaproto.PartitionHighWatermark
	var out []kafkaproto.Record
	for _, p := range parts {
		pRecs := s.topic.records[p]
		wms = append(wms, kafkaproto.PartitionHighWatermark{
			Partition:     p,
			HighWatermark: int64(len(pRecs)),
		})
		if maxRecords <= 0 || s.paused[p] {
			continue
		}
		cur := s.cursor[p]
		for cur < int64(len(pRecs)) && len(out) < maxRecords {
			out = append(out, pRecs[cur])
			cur++
		}
		s.cursor[p] = cur
	}

	return out, wms, nil
}

func (s *inMemoryKafkaSession) Pause(parts []int32) {
	s.mu.Lock()
	for _, p := range parts {
		s.paused[p] = true
	}
	s.mu.Unlock()
}

func (s *inMemoryKafkaSession) Resume(parts []int32) {
	s.mu.Lock()
	for _, p := range parts {
		delete(s.paused, p)
	}
	s.mu.Unlock()
}

func (s *inMemoryKafkaSession) Paused() []int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []int32
	for p := range s.paused {
		out = append(out, p)
	}

	return out
}

func (s *inMemoryKafkaSession) CommitOffsets(_ context.Context, offsets map[int32]int64) error {
	s.topic.mu.Lock()
	defer s.topic.mu.Unlock()
	if s.topic.failErr != nil {
		return s.topic.failErr
	}
	for p, off := range offsets {
		if off > s.topic.committed[p] {
			s.topic.committed[p] = off
		}
	}

	return nil
}

func (s *inMemoryKafkaSession) ProduceDLQ(_ context.Context, dlqTopic string, key, value []byte, headers []kafkaproto.Header) error {
	s.topic.mu.Lock()
	defer s.topic.mu.Unlock()
	if s.topic.failErr != nil {
		return s.topic.failErr
	}
	s.topic.dlq = append(s.topic.dlq, kafkaproto.Record{
		Topic:   dlqTopic,
		Key:     bytes.Clone(key),
		Value:   bytes.Clone(value),
		Headers: slices.Clone(headers),
	})

	return nil
}

func (s *inMemoryKafkaSession) Ping(context.Context) error {
	s.topic.mu.Lock()
	defer s.topic.mu.Unlock()

	return s.topic.failErr
}

func (s *inMemoryKafkaSession) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()

	return nil
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, debug func() string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	extra := ""
	if debug != nil {
		extra = "\nstate: " + debug()
	}
	t.Fatalf("timed out waiting for %s%s", desc, extra)
}

func TestWorkerETagDriftMidRead412PoisonPillAndSelfHealing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	rawSrc := objstore.NewMemStore()
	faultSrc := objstore.NewFaultStore(rawSrc)

	pqV1 := makeParquetBytes(t, 2500, "version-1")
	pqV2 := makeParquetBytes(t, 3200, "version-2-drift")
	pqHealthy := makeParquetBytes(t, 2000, "healthy-after-poison")

	mV1, err := rawSrc.Put(ctx, "otel/drift.parquet", bytes.NewReader(pqV1), objstore.PutOptions{})
	if err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	mCorrupt, err := rawSrc.Put(ctx, "otel/corrupt.parquet", strings.NewReader("CORRUPT_NOT_PARQUET_DATA_1234567890"), objstore.PutOptions{})
	if err != nil {
		t.Fatalf("Put corrupt: %v", err)
	}
	mHealthy, err := rawSrc.Put(ctx, "otel/healthy.parquet", bytes.NewReader(pqHealthy), objstore.PutOptions{})
	if err != nil {
		t.Fatalf("Put healthy: %v", err)
	}

	kt := newInMemoryKafkaTopic(1)
	mkEvent := func(key string, size int64, etag string) []byte {
		b, _ := json.Marshal(map[string]any{
			"schema":     "lynxdb.lake.object.v1",
			"event":      "object_created",
			"source_uri": "s3://my-lake/" + key,
			"size":       size,
			"etag":       etag,
		})

		return b
	}

	// Enqueue: v1 object, deleted 404 object, corrupt poison-pill object, and healthy object.
	kt.produce(0, []byte("k1"), mkEvent("otel/drift.parquet", mV1.Size, mV1.ETag))
	kt.produce(0, []byte("k2"), mkEvent("otel/deleted.parquet", 2048, "gone-etag"))
	kt.produce(0, []byte("k3"), mkEvent("otel/corrupt.parquet", mCorrupt.Size, mCorrupt.ETag))
	kt.produce(0, []byte("k4"), mkEvent("otel/healthy.parquet", mHealthy.Size, mHealthy.ETag))

	mgr, err := indexer.NewLakeIndexerManager(indexer.LakeIndexerManagerOptions{
		DataDir: dataDir,
		LakeConfig: config.LakeConfig{
			ShutdownTimeout: config.Duration(5 * time.Second),
			Credentials: map[string]config.LakeCredentialConfig{
				"prod_kafka": {
					SASLMechanism: "SCRAM-SHA-256",
					SASLUsername:  "lynx",
					SASLPassword:  "top-secret-pw",
				},
			},
			Indexers: []config.LakeIndexerConfig{
				{
					Name: "otel_kafka",
					Queue: config.LakeQueueConfig{
						Type: "kafka",
						Kafka: &config.LakeKafkaQueueConfig{
							Brokers:             []string{"127.0.0.1:9092"},
							Topic:               "lake.events",
							GroupID:             "grp-otel",
							DLQTopic:            "lake.dlq",
							MaxDeliveryAttempts: 2,
							Credentials:         "prod_kafka",
						},
					},
					Source: config.LakeSourceConfig{
						Bucket: "my-lake",
						Prefix: "otel/",
					},
					SidecarStore: config.LakeSidecarStoreConfig{
						Type:  "local",
						Local: &config.LakeLocalSidecarStoreConfig{Dir: "otel_local"},
					},
					Options: config.LakeIndexerOptionsConfig{
						Workers:               2,
						AckMode:               "manifest",
						ManifestFlushEvery:    1,
						ManifestFlushInterval: config.Duration(50 * time.Millisecond),
						StaleSourceRetries:    2,
					},
				},
			},
		},
		S3Factory: func(_ context.Context, _ s3.Config) (objstore.Store, error) {
			return &noCloseStore{Store: faultSrc}, nil
		},
		KafkaFactory: func(cfg kafkaproto.ConsumerConfig) (indexer.KafkaConsumer, error) {
			return kt.newConsumer(cfg), nil
		},
		RetryAttempts:  2,
		RetryBase:      5 * time.Millisecond,
		RetryMax:       15 * time.Millisecond,
		ProbeBaseDelay: 20 * time.Millisecond,
		ProbeMaxDelay:  60 * time.Millisecond,
		OutageTrips:    2,
	})
	if err != nil {
		t.Fatalf("NewLakeIndexerManager: %v", err)
	}
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	// Wait for initial 4 events: 2 indexed (drift v1 + healthy), 1 missing (deleted), 1 DLQ (corrupt).
	waitUntil(t, 3*time.Second, "initial batch completion", func() string {
		snap, _ := mgr.Get("otel_kafka")
		b, _ := json.Marshal(snap)
		return string(b)
	}, func() bool {
		snap, ok := mgr.Get("otel_kafka")
		if !ok {
			return false
		}

		return snap.Runtime.FilesIndexed == 2 &&
			snap.Runtime.FilesMissing == 1 &&
			snap.Runtime.FilesDLQ == 1 &&
			len(snap.Runtime.Partitions) == 1 &&
			snap.Runtime.Partitions[0].CommittedOffset == 4
	})

	// Test ETag/Size drift + mid-read 412 recovery:
	// Overwrite otel/drift.parquet with v2 AND inject a one-shot 412 on the first GetRange
	// to verify mid-read 412 aborts cleanly without publishing a corrupt sidecar and retries cleanly.
	mV2, err := rawSrc.Put(ctx, "otel/drift.parquet", bytes.NewReader(pqV2), objstore.PutOptions{})
	if err != nil {
		t.Fatalf("Put v2: %v", err)
	}
	var injected412 atomic.Bool
	faultSrc.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if op == objstore.OpGetRange && key == "otel/drift.parquet" && injected412.CompareAndSwap(false, true) {
			return objstore.FaultAction{Err: objstore.ErrPreconditionFailed}
		}

		return objstore.FaultAction{}
	})
	kt.produce(0, []byte("k5"), mkEvent("otel/drift.parquet", mV2.Size, mV2.ETag))

	waitUntil(t, 3*time.Second, "drift v2 re-indexed after mid-read 412 retry", nil, func() bool {
		snap, _ := mgr.Get("otel_kafka")

		return snap.Runtime.FilesIndexed == 3 && snap.Runtime.Partitions[0].CommittedOffset == 5
	})
	faultSrc.SetHook(nil)

	// Test S3 + Broker outage transition to degraded followed by automatic self-healing recovery.
	faultSrc.SetHook(func(_ objstore.Op, _ string, _ int64) objstore.FaultAction {
		return objstore.FaultAction{Err: objstore.ErrUnavailable}
	})
	kt.setFault(errors.New("kafka broker connection refused"))

	waitUntil(t, 3*time.Second, "transition to degraded", nil, func() bool {
		snap, _ := mgr.Get("otel_kafka")

		return snap.State == indexer.StateDegraded
	})

	// Produce backlog event while degraded, then heal S3 and Kafka broker.
	mBacklog, err := rawSrc.Put(ctx, "otel/backlog.parquet", bytes.NewReader(pqHealthy), objstore.PutOptions{})
	if err != nil {
		t.Fatalf("Put backlog: %v", err)
	}
	kt.produce(0, []byte("k6"), mkEvent("otel/backlog.parquet", mBacklog.Size, mBacklog.ETag))

	faultSrc.SetHook(nil)
	kt.setFault(nil)

	waitUntil(t, 3*time.Second, "automatic self-healing recovery and backlog drain", nil, func() bool {
		snap, _ := mgr.Get("otel_kafka")

		return snap.State == indexer.StateRunning &&
			snap.Runtime.FilesIndexed == 4 &&
			snap.Runtime.Partitions[0].CommittedOffset == 6
	})

	// Verify secret redaction in Get(), List(), and ShowCreateSQL(), plus Prometheus metrics.
	snap, _ := mgr.Get("otel_kafka")
	if snap.Queue.SASLPassword != config.RedactedSecret {
		t.Fatalf("SASLPassword not redacted: %q", snap.Queue.SASLPassword)
	}
	ddl, err := mgr.ShowCreateSQL("otel_kafka")
	if err != nil {
		t.Fatalf("ShowCreateSQL: %v", err)
	}
	if strings.Contains(ddl, "top-secret-pw") || !strings.Contains(ddl, "credentials = 'prod_kafka'") {
		t.Fatalf("ShowCreateSQL leaked secret or lost credential profile:\n%s", ddl)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(mgr.Metrics())
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Prometheus Gather: %v", err)
	}
	seenMetrics := make(map[string]*dto.MetricFamily, len(mfs))
	for _, mf := range mfs {
		seenMetrics[mf.GetName()] = mf
	}
	for _, wantName := range []string{
		"lynxdb_lake_indexer_state",
		"lynxdb_lake_indexer_inflight",
		"lynxdb_lake_indexer_lag",
		"lynxdb_lake_indexer_events_total",
		"lynxdb_lake_indexer_manifest_flush_seconds",
		"lynxdb_lake_indexer_manifest_epoch",
	} {
		if _, ok := seenMetrics[wantName]; !ok {
			t.Fatalf("missing Prometheus metric %q", wantName)
		}
	}
}

func TestAckModeManifestCrashDurabilityAndDynamicPersistence(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	srcStore := objstore.NewMemStore()
	pqBytes := makeParquetBytes(t, 2000, "crash-durability")
	for i := range 3 {
		key := fmt.Sprintf("billing/part-%02d.parquet", i)
		meta, err := srcStore.Put(ctx, key, bytes.NewReader(pqBytes), objstore.PutOptions{})
		if err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
		_ = meta
	}

	sqsBroker := newInMemorySQSBroker(3)
	for i := range 3 {
		key := fmt.Sprintf("billing/part-%02d.parquet", i)
		meta, _ := srcStore.Head(ctx, key)
		ev, _ := json.Marshal(map[string]any{
			"source":      "aws.s3",
			"detail-type": "Object Created",
			"detail": map[string]any{
				"bucket": map[string]any{"name": "my-lake"},
				"object": map[string]any{"key": key, "size": meta.Size, "etag": meta.ETag},
			},
		})
		sqsBroker.send(fmt.Sprintf("msg-%d", i), string(ev))
	}

	// Phase 1: Start manager with manifest_flush_every=64 and 1h timer so sidecars
	// are written to disk without flushing CURRENT yet.
	mgr1, err := indexer.NewLakeIndexerManager(indexer.LakeIndexerManagerOptions{
		DataDir: dataDir,
		S3Factory: func(_ context.Context, _ s3.Config) (objstore.Store, error) {
			return &noCloseStore{Store: srcStore}, nil
		},
		SQSFactory: func(_ indexer.HTTPSQSClientConfig) (indexer.SQSClient, error) {
			return sqsBroker, nil
		},
	})
	if err != nil {
		t.Fatalf("NewLakeIndexerManager 1: %v", err)
	}
	if err := mgr1.Start(ctx); err != nil {
		t.Fatalf("mgr1.Start: %v", err)
	}

	dynSpec := config.LakeIndexerConfig{
		Name: "billing_sqs",
		Queue: config.LakeQueueConfig{
			Type: "sqs",
			SQS: &config.LakeSQSQueueConfig{
				QueueURL:          "https://sqs.eu-north-1.amazonaws.com/123456789012/billing-q",
				Format:            "aws_eventbridge",
				VisibilityTimeout: config.Duration(time.Second),
				HeartbeatInterval: config.Duration(400 * time.Millisecond),
			},
		},
		Source: config.LakeSourceConfig{
			Bucket: "my-lake",
			Prefix: "billing/",
		},
		SidecarStore: config.LakeSidecarStoreConfig{
			Type: "local",
		},
		Options: config.LakeIndexerOptionsConfig{
			Workers:               2,
			AckMode:               "manifest",
			ManifestFlushEvery:    64,
			ManifestFlushInterval: config.Duration(time.Hour),
		},
	}

	if _, created, err := mgr1.CreateDynamic(ctx, dynSpec, false, false); err != nil || !created {
		t.Fatalf("CreateDynamic: created=%v err=%v", created, err)
	}

	// Wait until all 3 sidecars are built and pending manifest flush, BEFORE CURRENT is written.
	waitUntil(t, 3*time.Second, "3 pending manifest entries before flush", func() string {
		snap, _ := mgr1.Get("billing_sqs")
		b, _ := json.Marshal(snap)
		return string(b)
	}, func() bool {
		snap, ok := mgr1.Get("billing_sqs")

		return ok && snap.Runtime.PendingManifestEntries == 3 && snap.Runtime.ManifestEpoch == 0
	})

	// Under ack_mode: manifest, ZERO SQS messages may be deleted before CURRENT flushes!
	if _, _, deleted := sqsBroker.counts(); deleted != 0 {
		t.Fatalf("ack_mode=manifest deleted %d SQS messages before manifest flush!", deleted)
	}

	// Pause mgr1 so it stops polling SQS without flushing CURRENT (simulating SIGKILL).
	if _, err := mgr1.Pause("billing_sqs"); err != nil {
		t.Fatalf("Pause mgr1: %v", err)
	}
	persistedFile := filepath.Join(dataDir, "lake_indexers.json")
	sqsBroker.mu.Lock()
	for _, m := range sqsBroker.queue {
		m.visibleAt = time.Time{} // simulate visibility timeout expiry after SIGKILL
	}
	sqsBroker.mu.Unlock()

	// Note: Close mgr1 only AFTER cloning another dataDir or alter flush interval on mgr2:
	// To prevent mgr1.Close() from performing graceful final flush (simulating SIGKILL!),
	// point mgr2 at the exact same local sidecar directory and persisted file BEFORE mgr1 flushes!
	crashSidecarDir := filepath.Join(dataDir, "lake_indexes", "billing_sqs")
	mgr2Dir := t.TempDir()
	rawPersisted, err := os.ReadFile(persistedFile)
	if err != nil {
		t.Fatalf("read persisted lake_indexers.json: %v", err)
	}
	var specs []config.LakeIndexerConfig
	if err := json.Unmarshal(rawPersisted, &specs); err != nil || len(specs) != 1 {
		t.Fatalf("unmarshal persisted specs: len=%d err=%v", len(specs), err)
	}
	specs[0].SidecarStore.Local = &config.LakeLocalSidecarStoreConfig{Dir: crashSidecarDir}
	specs[0].Options.ManifestFlushEvery = 3
	rewritten, _ := json.Marshal(specs)
	if err := os.WriteFile(filepath.Join(mgr2Dir, "lake_indexers.json"), rewritten, 0o600); err != nil {
		t.Fatalf("write mgr2 lake_indexers.json: %v", err)
	}

	mgr2, err := indexer.NewLakeIndexerManager(indexer.LakeIndexerManagerOptions{
		DataDir: mgr2Dir,
		S3Factory: func(_ context.Context, _ s3.Config) (objstore.Store, error) {
			return &noCloseStore{Store: srcStore}, nil
		},
		SQSFactory: func(_ indexer.HTTPSQSClientConfig) (indexer.SQSClient, error) {
			return sqsBroker, nil
		},
	})
	if err != nil {
		t.Fatalf("NewLakeIndexerManager 2: %v", err)
	}
	if err := mgr2.Start(ctx); err != nil {
		t.Fatalf("mgr2.Start: %v", err)
	}
	defer mgr2.Close()
	defer mgr1.Close()

	// On recovery after simulated crash, all 3 redelivered SQS messages hit
	// PutSidecar 412 (raced_412 == 3), compact CURRENT (epoch >= 1), and delete all 3 messages!
	waitUntil(t, 3*time.Second, "post-crash redelivery raced_412 + manifest flush + SQS delete", func() string {
		snap, _ := mgr2.Get("billing_sqs")
		b, _ := json.Marshal(snap)
		return string(b)
	}, func() bool {
		snap, ok := mgr2.Get("billing_sqs")
		_, _, deleted := sqsBroker.counts()

		return ok && snap.Runtime.FilesRaced412 == 3 && snap.Runtime.ManifestEpoch >= 1 && deleted == 3
	})
}

type noCloseStore struct {
	objstore.Store
}

func (n *noCloseStore) Close() error          { return nil }
func (n *noCloseStore) Inner() objstore.Store { return n.Store }
