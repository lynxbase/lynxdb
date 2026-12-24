// Package otlpgrpc implements the OTLP/gRPC log receiver.
package otlpgrpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/status"
)

const DefaultMaxRecvBytes = 16 << 20

type Metrics interface {
	RecordOTLPRequest(signal, encoding, result string, bytes int)
	RecordOTLPRecords(signal, result string, count int)
	RecordDroppedRecords(source, reason string, count int)
}

type Config struct {
	Listen       string
	MaxRecvBytes int
	// RecordRefused counts decoded records discarded before submission.
	RecordRefused func(count int)
	// ObserveExport measures the handling of each log export, including errors.
	ObserveExport func(elapsed time.Duration)
	// UnaryInterceptor, when set, runs before every call.
	UnaryInterceptor grpc.UnaryServerInterceptor
}

type Receiver struct {
	cfg       Config
	submit    otlpcommon.SubmitBatchFunc
	logger    *slog.Logger
	metrics   Metrics
	server    *grpc.Server
	listen    atomic.Value
	ready     chan struct{}
	readyOnce sync.Once
	startErr  atomic.Value
}

func New(cfg Config, submit otlpcommon.SubmitBatchFunc, logger *slog.Logger, metrics Metrics) (*Receiver, error) {
	if cfg.Listen == "" {
		return nil, nil
	}
	if _, _, err := net.SplitHostPort(cfg.Listen); err != nil {
		return nil, fmt.Errorf("otlp grpc listen: %w", err)
	}
	if cfg.MaxRecvBytes <= 0 {
		cfg.MaxRecvBytes = DefaultMaxRecvBytes
	}
	if logger == nil {
		logger = slog.Default()
	}
	r := &Receiver{
		cfg:     cfg,
		submit:  submit,
		logger:  logger,
		metrics: metrics,
		ready:   make(chan struct{}),
	}
	interceptors := []grpc.UnaryServerInterceptor{r.recoverUnary}
	if cfg.UnaryInterceptor != nil {
		interceptors = append(interceptors, cfg.UnaryInterceptor)
	}
	r.server = grpc.NewServer(grpc.MaxRecvMsgSize(cfg.MaxRecvBytes), grpc.ChainUnaryInterceptor(interceptors...))
	// Only the logs service is registered: an export of traces or metrics
	// fails with Unimplemented.
	logscollector.RegisterLogsServiceServer(r.server, &logsService{receiver: r})
	return r, nil
}

func (r *Receiver) recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if v := recover(); v != nil {
			panicerr.Report(r.logger, "OTLP gRPC request panicked", panicerr.New(v), "method", info.FullMethod)
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	return handler(ctx, req)
}

func (r *Receiver) Start(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", r.cfg.Listen)
	if err != nil {
		r.markReady(err)
		return fmt.Errorf("otlp grpc listen: %w", err)
	}
	r.listen.Store(ln.Addr().String())
	go func() {
		<-ctx.Done()
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = r.Stop(stopCtx)
	}()
	r.markReady(nil)
	r.logger.Info("OTLP gRPC receiver started", "addr", r.Addr())
	if err := r.server.Serve(ln); err != nil {
		return err
	}
	return nil
}

func (r *Receiver) Stop(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		r.server.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		r.server.Stop()
		return ctx.Err()
	}
}

func (r *Receiver) WaitReady() {
	<-r.ready
}

func (r *Receiver) ReadyError() error {
	if v := r.startErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}

func (r *Receiver) Addr() string {
	if v := r.listen.Load(); v != nil {
		return v.(string)
	}
	return r.cfg.Listen
}

func (r *Receiver) markReady(err error) {
	if err != nil {
		r.startErr.Store(err)
	}
	r.readyOnce.Do(func() { close(r.ready) })
}

type logsService struct {
	logscollector.UnimplementedLogsServiceServer
	receiver *Receiver
}

func (s *logsService) Export(ctx context.Context, req *logscollector.ExportLogsServiceRequest) (*logscollector.ExportLogsServiceResponse, error) {
	result := "error"
	defer func() { s.receiver.recordRequest("logs", "protobuf", result, 0) }()
	if observe := s.receiver.cfg.ObserveExport; observe != nil {
		start := time.Now()
		defer func() { observe(time.Since(start)) }()
	}
	var batchBuf [1]otlpcommon.IndexBatch
	batches, mapStats := otlpcommon.MapLogsToBatchesInto(batchBuf[:0], req.GetResourceLogs(), shred.Options{})
	defer otlpcommon.ReleaseBatches(batches)

	if mapStats.EmptyRecords > 0 {
		s.receiver.recordDropped("otlp", "empty_record", mapStats.EmptyRecords)
	}
	if mapStats.InvalidRecords > 0 {
		s.receiver.recordDropped("otlp", "invalid_record", mapStats.InvalidRecords)
	}
	if mapStats.Rejected > 0 && s.receiver.cfg.RecordRefused != nil {
		// Submission can create the destination index for this batch.
		defer s.receiver.cfg.RecordRefused(mapStats.Rejected)
	}

	var accepted, refused int
	var submitReason string
	for _, ib := range batches {
		res, err := s.receiver.submit(ctx, ib.Index, ib.Batch)
		if err != nil {
			if _, ok := status.FromError(err); ok {
				return nil, err
			}
			if errors.Is(err, colstore.ErrIngestBufferFull) {
				return nil, status.Error(codes.ResourceExhausted, err.Error())
			}
			if colstore.IsDiskFull(err) || errors.Is(err, colstore.ErrClosed) {
				return nil, status.Error(codes.Unavailable, err.Error())
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		accepted += res.Accepted
		refused += res.Refused
		submitReason = otlpcommon.JoinRejectionReason(submitReason, res.Reason)
	}

	rejected := mapStats.Rejected + refused
	s.receiver.recordRecords("logs", "accepted", accepted)
	s.receiver.recordRecords("logs", "dropped", mapStats.Rejected)
	s.receiver.recordRecords("logs", "rejected", rejected)

	resp := &logscollector.ExportLogsServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &logscollector.ExportLogsPartialSuccess{
			RejectedLogRecords: int64(rejected),
			ErrorMessage:       otlpcommon.JoinRejectionReason(mapStats.ErrorMessage, submitReason),
		}
	}
	result = "success"
	return resp, nil
}

func (r *Receiver) recordRequest(signal, encoding, result string, bytes int) {
	if r.metrics != nil {
		r.metrics.RecordOTLPRequest(signal, encoding, result, bytes)
	}
}

func (r *Receiver) recordRecords(signal, result string, count int) {
	if r.metrics != nil {
		r.metrics.RecordOTLPRecords(signal, result, count)
	}
}

func (r *Receiver) recordDropped(source, reason string, count int) {
	if r.metrics != nil {
		r.metrics.RecordDroppedRecords(source, reason, count)
	}
}
