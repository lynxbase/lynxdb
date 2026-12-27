package load

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
)

type pressuredTarget struct {
	Target
	attempts int
}

func (p *pressuredTarget) LoadWithLedger(_ context.Context, _ string, _ int, _ *manifest.LoadLedgerEntry, fill func(*colstore.Loader) (colstore.IngestTotals, error)) error {
	p.attempts++
	if p.attempts == 1 {
		return &colstore.BackpressureError{RetryAfter: time.Second}
	}
	_, err := fill(nil)
	return err
}
func TestLoadBackpressureBeforeFill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := &pressuredTarget{}
		m := Manager{target: target}
		start := time.Now()
		errAfterRead := &colstore.BackpressureError{RetryAfter: time.Second}
		fill := func(*colstore.Loader) (colstore.IngestTotals, error) {
			if target.attempts > 2 {
				t.Fatal("retried a consumed stream")
			}
			return colstore.IngestTotals{}, errAfterRead
		}
		if err := m.loadWithLedger(t.Context(), "logs", 1, nil, fill); err != errAfterRead || target.attempts != 2 || time.Since(start) != time.Second {
			t.Fatalf("err=%v attempts=%d", err, target.attempts)
		}
		target.attempts = 0
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if err := m.loadWithLedger(ctx, "logs", 1, nil, fill); !errors.Is(err, context.DeadlineExceeded) || target.attempts != 1 {
			t.Fatal(err)
		}
	})
}
