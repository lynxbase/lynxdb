// Package otlpgrpc implements the OTLP/gRPC log and trace receiver.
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

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

const DefaultMaxRecvBytes = 64 << 20

type Metrics interface {
	RecordOTLPRequest(signal, encoding, result string, bytes int)
	RecordOTLPRecords(signal, result string, count int)
	RecordDroppedRecords(source, reason string, count int)
}

type Config struct {
	Listen       string
	MaxRecvBytes int
	// Routing configures destination index routing. Nil uses DefaultRoutingConfig.
	Routing *otlpcommon.RoutingConfig
	// MaxIndexesPerRequest caps distinct destination indexes per single OTLP
	// request; 0 uses otlpcommon.DefaultMaxIndexesPerRequest (64).
	MaxIndexesPerRequest int
	// MaxSpanBytes caps a single trace span's payload size before copying into
	// a batch; 0 uses otlpcommon.DefaultMaxSpanBytes (16 MiB).
	MaxSpanBytes int
	// MaxColumns bounds physical columns per batch (0 uses shred.DefaultMaxColumns).
	MaxColumns int
	// FoldIndexedAttributes folds flattened numbered-array attribute keys into
	// KindVariant arrays.
	FoldIndexedAttributes bool
	// AuthorizeIndex, when non-nil, checks whether the request context may write
	// to the resolved destination index (extension hook for index-scoped API keys, #175).
	AuthorizeIndex func(ctx context.Context, index string) bool
	// RecordRefused counts decoded records discarded before submission.
	RecordRefused func(count int)
	// ObserveExport measures the handling of each log export, including errors.
	ObserveExport func(elapsed time.Duration)
	// UnaryInterceptor, when set, runs before every call.
	UnaryInterceptor grpc.UnaryServerInterceptor
}

type Receiver struct {
	cfg       Config
	router    atomic.Pointer[otlpcommon.Router]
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
	routingCfg := otlpcommon.DefaultRoutingConfig()
	if cfg.Routing != nil {
		routingCfg = *cfg.Routing
	}
	router, err := otlpcommon.NewRouter(routingCfg)
	if err != nil {
		return nil, fmt.Errorf("otlp grpc routing: %w", err)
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
	r.router.Store(router)
	interceptors := []grpc.UnaryServerInterceptor{r.recoverUnary}
	if cfg.UnaryInterceptor != nil {
		interceptors = append(interceptors, cfg.UnaryInterceptor)
	}
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(cfg.MaxRecvBytes),
		grpc.ChainUnaryInterceptor(interceptors...),
	}
	// When no auth interceptor precedes routing, reject malformed routing metadata
	// in InTapHandle before protobuf message unmarshaling.
	if cfg.UnaryInterceptor == nil {
		opts = append(opts, grpc.InTapHandle(r.validateHeaderTap))
	}
	r.server = grpc.NewServer(opts...)
	// Logs and traces services are registered; metrics still fails with Unimplemented.
	logscollector.RegisterLogsServiceServer(r.server, &logsService{receiver: r})
	tracecollector.RegisterTraceServiceServer(r.server, &traceService{receiver: r})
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

// ReloadRouting compiles and atomically swaps the active OTLP router.
func (r *Receiver) ReloadRouting(cfg otlpcommon.RoutingConfig) error {
	router, err := otlpcommon.NewRouter(cfg)
	if err != nil {
		return fmt.Errorf("otlp grpc routing: %w", err)
	}
	r.router.Store(router)
	return nil
}

func (r *Receiver) validateHeaderTap(ctx context.Context, info *tap.Info) (context.Context, error) {
	var signal string
	switch info.FullMethodName {
	case logscollector.LogsService_Export_FullMethodName:
		signal = otlpcommon.SignalLogs
	case tracecollector.TraceService_Export_FullMethodName:
		signal = otlpcommon.SignalTraces
	default:
		return ctx, nil
	}
	router := r.router.Load()
	if _, err := extractGRPCMetadataIndex(ctx, router); err != nil {
		r.recordRequest(signal, "protobuf", "error", 0)
		return ctx, status.Error(codes.InvalidArgument, "invalid index metadata: "+err.Error())
	}
	return ctx, nil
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
	router := s.receiver.router.Load()
	headerIdx, err := extractGRPCMetadataIndex(ctx, router)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid index metadata: "+err.Error())
	}
	if headerIdx != "" && s.receiver.cfg.AuthorizeIndex != nil && !s.receiver.cfg.AuthorizeIndex(ctx, headerIdx) {
		return nil, status.Errorf(codes.PermissionDenied, "the API key is not authorized for index %s", headerIdx)
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("x-lynxdb-durability"); len(vals) > 0 && vals[0] != "" {
			d, err := wal.ParseDurability(vals[0])
			if err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
			ctx = wal.WithDurability(ctx, d)
		}
	}
	var batchBuf [1]otlpcommon.IndexBatch
	mapOpts := otlpcommon.MapOptions{
		Shred: shred.Options{
			MaxColumns:            s.receiver.cfg.MaxColumns,
			FoldIndexedAttributes: s.receiver.cfg.FoldIndexedAttributes,
		},
		Router:                router,
		HeaderIndex:           headerIdx,
		MaxIndexesPerRequest:  s.receiver.cfg.MaxIndexesPerRequest,
		FoldIndexedAttributes: s.receiver.cfg.FoldIndexedAttributes,
	}
	if headerIdx == "" && s.receiver.cfg.AuthorizeIndex != nil {
		authFn := s.receiver.cfg.AuthorizeIndex
		mapOpts.AuthorizeIndex = func(index string) bool { return authFn(ctx, index) }
	}
	batches, mapStats := otlpcommon.MapLogsToBatchesWithOptions(batchBuf[:0], req.GetResourceLogs(), mapOpts)
	defer otlpcommon.ReleaseBatches(batches)

	if mapStats.EmptyRecords > 0 {
		s.receiver.recordDropped("otlp", "empty_record", mapStats.EmptyRecords)
	}
	if mapStats.InvalidRecords > 0 {
		s.receiver.recordDropped("otlp", "invalid_record", mapStats.InvalidRecords)
	}
	if mapStats.InvalidIndexRecords > 0 {
		s.receiver.recordDropped("otlp", "invalid_index", mapStats.InvalidIndexRecords)
	}
	if mapStats.IndexLimitRecords > 0 {
		s.receiver.recordDropped("otlp", "index_limit", mapStats.IndexLimitRecords)
	}
	if mapStats.UnauthorizedRecords > 0 {
		s.receiver.recordDropped("otlp", "unauthorized_index", mapStats.UnauthorizedRecords)
		if len(batches) == 0 && mapStats.UnauthorizedRecords == mapStats.Rejected {
			return nil, status.Error(codes.PermissionDenied, "the API key is not authorized for the target index")
		}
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
			if colstore.IsDiskFull(err) || errors.Is(err, colstore.ErrClosed) ||
				errors.Is(err, wal.ErrUnavailable) || errors.Is(err, wal.ErrFenced) {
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

type traceService struct {
	tracecollector.UnimplementedTraceServiceServer
	receiver *Receiver
}

func (s *traceService) Export(ctx context.Context, req *tracecollector.ExportTraceServiceRequest) (*tracecollector.ExportTraceServiceResponse, error) {
	result := "error"
	defer func() { s.receiver.recordRequest(otlpcommon.SignalTraces, "protobuf", result, 0) }()
	if observe := s.receiver.cfg.ObserveExport; observe != nil {
		start := time.Now()
		defer func() { observe(time.Since(start)) }()
	}
	router := s.receiver.router.Load()
	headerIdx, err := extractGRPCMetadataIndex(ctx, router)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid index metadata: "+err.Error())
	}
	if headerIdx != "" && s.receiver.cfg.AuthorizeIndex != nil && !s.receiver.cfg.AuthorizeIndex(ctx, headerIdx) {
		return nil, status.Errorf(codes.PermissionDenied, "the API key is not authorized for index %s", headerIdx)
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("x-lynxdb-durability"); len(vals) > 0 && vals[0] != "" {
			d, err := wal.ParseDurability(vals[0])
			if err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
			ctx = wal.WithDurability(ctx, d)
		}
	}
	submitCtx := otlpcommon.WithSignal(ctx, otlpcommon.SignalTraces)

	var batchBuf [1]otlpcommon.IndexBatch
	mapOpts := otlpcommon.MapOptions{
		Shred: shred.Options{
			MaxColumns:            s.receiver.cfg.MaxColumns,
			FoldIndexedAttributes: true,
		},
		Router:                router,
		HeaderIndex:           headerIdx,
		MaxIndexesPerRequest:  s.receiver.cfg.MaxIndexesPerRequest,
		MaxSpanBytes:          s.receiver.cfg.MaxSpanBytes,
		FoldIndexedAttributes: true,
	}
	if headerIdx == "" && s.receiver.cfg.AuthorizeIndex != nil {
		authFn := s.receiver.cfg.AuthorizeIndex
		mapOpts.AuthorizeIndex = func(index string) bool { return authFn(ctx, index) }
	}
	batches, mapStats := otlpcommon.MapTracesToBatchesWithOptions(batchBuf[:0], req.GetResourceSpans(), mapOpts)
	defer otlpcommon.ReleaseBatches(batches)

	if mapStats.EmptyRecords > 0 {
		s.receiver.recordDropped("otlp", "empty_record", mapStats.EmptyRecords)
	}
	if mapStats.InvalidRecords > 0 {
		s.receiver.recordDropped("otlp", "invalid_record", mapStats.InvalidRecords)
	}
	if mapStats.OversizedRecords > 0 {
		s.receiver.recordDropped("otlp", "oversized_span", mapStats.OversizedRecords)
	}
	if mapStats.InvalidIndexRecords > 0 {
		s.receiver.recordDropped("otlp", "invalid_index", mapStats.InvalidIndexRecords)
	}
	if mapStats.IndexLimitRecords > 0 {
		s.receiver.recordDropped("otlp", "index_limit", mapStats.IndexLimitRecords)
	}
	if mapStats.UnauthorizedRecords > 0 {
		s.receiver.recordDropped("otlp", "unauthorized_index", mapStats.UnauthorizedRecords)
		if len(batches) == 0 && mapStats.UnauthorizedRecords == mapStats.Rejected {
			return nil, status.Error(codes.PermissionDenied, "the API key is not authorized for the target index")
		}
	}
	if mapStats.Rejected > 0 && s.receiver.cfg.RecordRefused != nil {
		defer s.receiver.cfg.RecordRefused(mapStats.Rejected)
	}

	var accepted, refused int
	var submitReason string
	for _, ib := range batches {
		res, err := s.receiver.submit(submitCtx, ib.Index, ib.Batch)
		if err != nil {
			if _, ok := status.FromError(err); ok {
				return nil, err
			}
			if errors.Is(err, colstore.ErrIngestBufferFull) {
				return nil, status.Error(codes.ResourceExhausted, err.Error())
			}
			if colstore.IsDiskFull(err) || errors.Is(err, colstore.ErrClosed) ||
				errors.Is(err, wal.ErrUnavailable) || errors.Is(err, wal.ErrFenced) {
				return nil, status.Error(codes.Unavailable, err.Error())
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		accepted += res.Accepted
		refused += res.Refused
		submitReason = otlpcommon.JoinRejectionReason(submitReason, res.Reason)
	}

	rejected := mapStats.Rejected + refused
	s.receiver.recordRecords(otlpcommon.SignalTraces, "accepted", accepted)
	s.receiver.recordRecords(otlpcommon.SignalTraces, "dropped", mapStats.Rejected)
	s.receiver.recordRecords(otlpcommon.SignalTraces, "rejected", rejected)

	resp := &tracecollector.ExportTraceServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &tracecollector.ExportTracePartialSuccess{
			RejectedSpans: int64(rejected),
			ErrorMessage:  otlpcommon.JoinRejectionReason(mapStats.ErrorMessage, submitReason),
		}
	}
	result = "success"
	return resp, nil
}

func extractGRPCMetadataIndex(ctx context.Context, router *otlpcommon.Router) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", nil
	}
	if vals := md.Get(router.GRPCHeaderKey()); len(vals) > 0 {
		if len(vals) > 1 {
			return "", fmt.Errorf("multiple %s metadata values", router.GRPCHeaderKey())
		}
		if !router.ValidateIndex(vals[0]) {
			return "", otlpcommon.ErrInvalidIndex
		}
		return vals[0], nil
	}
	if router.UseFallbackHeader() {
		if vals := md.Get("x-index"); len(vals) > 0 {
			if len(vals) > 1 {
				return "", fmt.Errorf("multiple x-index metadata values")
			}
			if !router.ValidateIndex(vals[0]) {
				return "", otlpcommon.ErrInvalidIndex
			}
			return vals[0], nil
		}
	}
	return "", nil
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
