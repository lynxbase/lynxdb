package otlpgrpc

import (
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestOTLPGRPCBufferFullReturnsResourceExhausted(t *testing.T) {
	t.Parallel()
	r := &Receiver{
		submit: func(context.Context, string, *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
			return otlpcommon.SubmitBatchResult{}, &colstore.IngestBufferFullError{Used: 100, Limit: 100, RetryAfter: 2 * time.Second}
		},
	}
	svc := &logsService{receiver: r}
	_, err := svc.Export(context.Background(), &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "hello"}},
				}},
			}},
		}},
	})
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.ResourceExhausted {
		t.Fatalf("Export err = %v (code %v), want codes.ResourceExhausted", err, st.Code())
	}
}
