package otlpgrpc

import (
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBackpressureRetryInfo(t *testing.T) {
	err := fmt.Errorf("submit: %w", &colstore.BackpressureError{RetryAfter: 3 * time.Second})
	st := status.Convert(submitError(err))
	if st.Code() != codes.ResourceExhausted || len(st.Details()) != 1 {
		t.Fatal(st)
	}
	info, ok := st.Details()[0].(*errdetails.RetryInfo)
	if !ok || info.GetRetryDelay().AsDuration() != 3*time.Second {
		t.Fatalf("details: %+v", st.Details())
	}
}
