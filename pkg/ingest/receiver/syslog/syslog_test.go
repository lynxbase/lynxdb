package syslog

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ingest/pipeline"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type memSink struct {
	mu     sync.Mutex
	events []*event.Event
}

func (s *memSink) Write(events []*event.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, events...)
	return nil
}

func (s *memSink) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func (s *memSink) first() *event.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.events) == 0 {
		return nil
	}
	return s.events[0]
}

func TestUDPReceiverLoopback(t *testing.T) {
	cfg := config.DefaultConfig().Syslog
	cfg.UDP = "127.0.0.1:0"
	cfg.TCP = ""
	sink := &memSink{}
	r, err := New(cfg, sink, pipeline.New(), nil, testLogger(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = r.Start(ctx)
	}()
	r.WaitReady()
	if err := r.ReadyError(); err != nil {
		t.Fatal(err)
	}
	defer r.Stop()

	conn, err := net.Dial("udp", r.UDPAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := fmt.Fprint(conn, "<13>Feb  5 17:32:18 host app: hello"); err != nil {
		t.Fatal(err)
	}
	waitForEvents(t, sink, 1)
	if got := sink.first().SourceType; got != "syslog:rfc3164" {
		t.Fatalf("sourcetype = %q", got)
	}
}

func TestTCPReceiverLoopback(t *testing.T) {
	cfg := config.DefaultConfig().Syslog
	cfg.UDP = ""
	cfg.TCP = "127.0.0.1:0"
	sink := &memSink{}
	r, err := New(cfg, sink, pipeline.New(), nil, testLogger(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = r.Start(ctx)
	}()
	r.WaitReady()
	if err := r.ReadyError(); err != nil {
		t.Fatal(err)
	}
	defer r.Stop()

	conn, err := net.Dial("tcp", r.TCPAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	msg := "<34>1 2003-10-11T22:14:15Z host app 1 ID47 - hello"
	if _, err := fmt.Fprintf(conn, "%d %s", len(msg), msg); err != nil {
		t.Fatal(err)
	}
	waitForEvents(t, sink, 1)
	if got := sink.first().Host; got != "host" {
		t.Fatalf("host = %q", got)
	}
}

func TestTCPBatchSkipsOversizedFrame(t *testing.T) {
	cfg := config.DefaultConfig().Syslog
	cfg.Index = "edge"
	cfg.MaxMessageBytes = 5
	cfg.BatchSize = 2
	sink := &memSink{}
	m := NewMetrics(prometheus.NewRegistry())
	var batches, refused int
	m.ObserveBatch = func(time.Duration) { batches++ }
	m.RecordRefused = func(index string, count int) {
		if index != cfg.Index {
			t.Errorf("refused index = %q, want %q", index, cfg.Index)
		}
		refused += count
	}
	r, err := New(cfg, sink, pipeline.New(), nil, testLogger(), m)
	if err != nil {
		t.Fatal(err)
	}
	server, client := net.Pipe()
	go func() {
		defer client.Close()
		fmt.Fprint(client, "3 one6 excess3 two")
	}()
	r.handleTCPConn(server)
	if batches != 1 || refused != 1 || sink.len() != 2 {
		t.Fatalf("batches = %d, refused = %d, submitted = %d", batches, refused, sink.len())
	}
}

func TestParserPanicDropsOnlyOneMessage(t *testing.T) {
	for _, transport := range []string{"udp", "tcp"} {
		t.Run(transport, func(t *testing.T) {
			cfg := config.DefaultConfig().Syslog
			cfg.BatchSize = 2
			if transport == "udp" {
				cfg.UDP = "127.0.0.1:0"
			} else {
				cfg.TCP = "127.0.0.1:0"
			}
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
			sink := &memSink{}
			m := NewMetrics(prometheus.NewRegistry())
			var refused int
			m.RecordRefused = func(_ string, count int) { refused += count }
			r, err := New(cfg, sink, nil, nil, logger, m)
			if err != nil {
				t.Fatal(err)
			}
			// Only the RFC 3164 message calls time.Time.In, which panics on a nil location.
			r.currentConfig().Location = nil
			go func() { _ = r.Start(t.Context()) }()
			r.WaitReady()
			if err := r.ReadyError(); err != nil {
				t.Fatal(err)
			}
			defer r.Stop()
			addr := r.UDPAddr()
			if transport == "tcp" {
				addr = r.TCPAddr()
			}
			conn, err := net.Dial(transport, addr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			before := panicerr.Total()
			for _, msg := range []string{"before", "<13>Feb  5 17:32:18 host app: bad", "after"} {
				if transport == "tcp" {
					msg += "\n"
				}
				if _, err := fmt.Fprint(conn, msg); err != nil {
					t.Fatal(err)
				}
			}
			waitForEvents(t, sink, 2)
			if got := panicerr.Total() - before; got != 1 {
				t.Fatalf("recovered %d panics, want 1", got)
			}
			sink.mu.Lock()
			defer sink.mu.Unlock()
			if refused != 1 || len(sink.events) != 2 || sink.events[0].Raw != "before" || sink.events[1].Raw != "after" {
				t.Fatalf("refused = %d, events = %v", refused, sink.events)
			}
			if got := logs.String(); strings.Count(got, "level=ERROR") != 1 || !strings.Contains(got, "parser.go") {
				t.Fatalf("expected one log with parser stack, got %q", got)
			}
		})
	}
}

type panicSink struct{ memSink }

func (s *panicSink) Write(events []*event.Event) error {
	if events[0].Raw == "bad" {
		panic("sink failed")
	}
	return s.memSink.Write(events)
}

func TestBatchPanicDoesNotReplayFailedBatch(t *testing.T) {
	cfg := config.DefaultConfig().Syslog
	cfg.BatchSize = 2
	sink := &panicSink{}
	m := NewMetrics(prometheus.NewRegistry())
	r, err := New(cfg, sink, nil, nil, testLogger(), m)
	if err != nil {
		t.Fatal(err)
	}
	server, client := net.Pipe()
	go func() {
		defer client.Close()
		fmt.Fprint(client, "bad\nsecond\ngood\n")
	}()
	r.handleTCPConn(server)
	if sink.len() != 1 || sink.first().Raw != "good" {
		t.Fatalf("submitted events = %v", sink.events)
	}
	var metric dto.Metric
	if err := m.dropped.WithLabelValues("tcp", "panic").Write(&metric); err != nil {
		t.Fatal(err)
	}
	if got := metric.GetCounter().GetValue(); got != 2 {
		t.Fatalf("dropped %v messages, want 2", got)
	}
}

func waitForEvents(t *testing.T, sink *memSink, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.len() >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("events = %d, want %d", sink.len(), want)
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}
