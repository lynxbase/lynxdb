package indexer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func newBenchSQSQueue(b *testing.B, batchSize int, rtt time.Duration) (*SQSWorkQueue, func([]SQSMessage)) {
	b.Helper()
	var (
		mu   sync.Mutex
		msgs []SQSMessage
	)
	enqueue := func(in []SQSMessage) {
		mu.Lock()
		msgs = append(msgs, in...)
		mu.Unlock()
	}

	httpClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			target := r.Header.Get("X-Amz-Target")
			bodyBytes, _ := io.ReadAll(r.Body)
			if rtt > 0 && (target == "AmazonSQS.DeleteMessage" || target == "AmazonSQS.DeleteMessageBatch") {
				time.Sleep(rtt)
			}

			respJSON := `{}`
			switch target {
			case "AmazonSQS.ReceiveMessage":
				var req struct {
					MaxNumberOfMessages int `json:"MaxNumberOfMessages"`
				}
				_ = json.Unmarshal(bodyBytes, &req)
				mu.Lock()
				n := min(req.MaxNumberOfMessages, len(msgs))
				out := make([]map[string]any, n)
				for idx := range n {
					m := msgs[idx]
					out[idx] = map[string]any{
						"MessageId":     m.MessageID,
						"ReceiptHandle": m.ReceiptHandle,
						"Body":          m.Body,
					}
				}
				msgs = msgs[n:]
				mu.Unlock()
				raw, _ := json.Marshal(map[string]any{"Messages": out})
				respJSON = string(raw)
			case "AmazonSQS.DeleteMessageBatch":
				var req sqsDeleteBatchRequest
				_ = json.Unmarshal(bodyBytes, &req)
				var resp sqsDeleteBatchResponse
				for _, e := range req.Entries {
					resp.Successful = append(resp.Successful, struct {
						ID string `json:"Id"`
					}{ID: e.ID})
				}
				raw, _ := json.Marshal(resp)
				respJSON = string(raw)
			}

			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(respJSON)),
			}, nil
		}),
	}

	client, err := NewHTTPSQSClient(HTTPSQSClientConfig{
		QueueURL:        "https://sqs.us-east-1.amazonaws.com/123456789012/bench-events",
		AccessKeyID:     "AKIA1234567890",
		SecretAccessKey: "secret1234567890",
		HTTPClient:      httpClient,
		NowFn:           func() time.Time { return time.Unix(1735000000, 0).UTC() },
	})
	if err != nil {
		b.Fatal(err)
	}
	wq, err := NewSQSWorkQueue(SQSWorkQueueOptions{
		Client:            client,
		QueueURL:          "https://sqs.us-east-1.amazonaws.com/123456789012/bench-events",
		SourceBucket:      "my-lake",
		SourcePrefix:      "otel/",
		MaxInflight:       batchSize * 2,
		WaitTime:          time.Second,
		VisibilityTimeout: 5 * time.Minute,
		HeartbeatInterval: time.Hour,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = wq.Close() })

	return wq, enqueue
}

func BenchmarkSQSWorkQueueSettle(b *testing.B) {
	ctx := context.Background()
	const batchN = 100
	fixture := makeSQSObjectBatch(0, batchN)

	for _, tc := range []struct {
		name  string
		batch bool
		rtt   time.Duration
	}{
		{name: "Single_100_ZeroRTT", batch: false, rtt: 0},
		{name: "Batch_100_ZeroRTT", batch: true, rtt: 0},
		{name: "Single_100_RTT500us", batch: false, rtt: 500 * time.Microsecond},
		{name: "Batch_100_RTT500us", batch: true, rtt: 500 * time.Microsecond},
	} {
		b.Run(tc.name, func(b *testing.B) {
			wq, enqueue := newBenchSQSQueue(b, batchN, tc.rtt)
			tasks := make([]QueuedTask, batchN)
			b.ReportAllocs()

			for b.Loop() {
				b.StopTimer()
				enqueue(fixture)
				for idx := range batchN {
					qt, err := wq.NextEvent(ctx)
					if err != nil {
						b.Fatal(err)
					}
					tasks[idx] = qt
				}
				b.StartTimer()

				if tc.batch {
					if err := wq.SettleBatch(ctx, tasks, AckSuccess); err != nil {
						b.Fatal(err)
					}
				} else {
					for idx := range tasks {
						if err := tasks[idx].Settle(ctx, AckSuccess, nil); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
		})
	}
}
