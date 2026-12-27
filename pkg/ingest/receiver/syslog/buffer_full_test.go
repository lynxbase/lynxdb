package syslog

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/event"
)

type stubBufferFullSink struct {
	attempts atomic.Int32
	failFor  int32
	written  atomic.Int32
}

func (s *stubBufferFullSink) Write(events []*event.Event) error {
	if s.attempts.Add(1) <= s.failFor {
		return &colstore.IngestBufferFullError{Used: 100, Limit: 100, RetryAfter: 10 * time.Millisecond}
	}
	s.written.Add(int32(len(events)))
	return nil
}

func TestSyslogTCPBackpressureAndUDPDropOnBufferFull(t *testing.T) {
	t.Parallel()

	// 1. TCP pauses and retries until buffer space frees without dropping events.
	tcpSink := &stubBufferFullSink{failFor: 2}
	r, err := New(config.DefaultConfig().Syslog, tcpSink, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch := []*event.Event{{Raw: "msg1"}, {Raw: "msg2"}}
	if err := r.processBatch("tcp", batch); err != nil {
		t.Fatalf("tcp processBatch: %v", err)
	}
	if tcpSink.attempts.Load() != 3 || tcpSink.written.Load() != 2 {
		t.Fatalf("tcp attempts=%d written=%d, want 3/2", tcpSink.attempts.Load(), tcpSink.written.Load())
	}

	// 2. UDP returns buffer_full immediately and records dropped count with reason="buffer_full".
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	var droppedSource, droppedReason string
	var droppedCount int
	metrics.RecordDroppedRecords = func(source, reason string, count int) {
		droppedSource, droppedReason, droppedCount = source, reason, count
	}
	udpSink := &stubBufferFullSink{failFor: 10}
	rUDP, err := New(config.DefaultConfig().Syslog, udpSink, nil, nil, nil, metrics)
	if err != nil {
		t.Fatal(err)
	}
	err = rUDP.processBatch("udp", batch)
	if !errors.Is(err, colstore.ErrIngestBufferFull) {
		t.Fatalf("udp processBatch err = %v, want ErrIngestBufferFull", err)
	}
	reason := dropReason(err)
	if reason != "buffer_full" {
		t.Fatalf("dropReason = %q, want buffer_full", reason)
	}
	metrics.AddDropped("udp", reason, len(batch))
	if droppedSource != "syslog" || droppedReason != "buffer_full" || droppedCount != 2 {
		t.Fatalf("RecordDroppedRecords = (%q, %q, %d), want (syslog, buffer_full, 2)", droppedSource, droppedReason, droppedCount)
	}
	var m dto.Metric
	if err := metrics.dropped.WithLabelValues("udp", "buffer_full").Write(&m); err != nil {
		t.Fatal(err)
	}
	if m.GetCounter().GetValue() != 2 {
		t.Fatalf("syslog dropped counter = %v, want 2", m.GetCounter().GetValue())
	}
}

type pressuredSink struct{ calls int }

func (s *pressuredSink) Write([]*event.Event) error {
	s.calls++
	if s.calls < 3 {
		return &colstore.BackpressureError{Reason: "merge_backlog", RetryAfter: 2 * time.Second}
	}
	return nil
}

func TestSyslogMergeBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sink := &pressuredSink{}
		r := Receiver{sink: sink, stop: make(chan struct{})}
		start := time.Now()
		if err := r.writeBatch("udp", nil); err == nil || dropReason(err) != "merge_backlog" || time.Since(start) != 0 {
			t.Fatal(err)
		}
		if err := r.writeBatch("tcp", nil); err != nil || time.Since(start) != 2*time.Second {
			t.Fatalf("tcp error %v after %v", err, time.Since(start))
		}
	})
}
