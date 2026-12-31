package colstore

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type timedAdmissionContext struct {
	context.Context
	beforeCheck func()
}

func (c timedAdmissionContext) Err() error { c.beforeCheck(); return c.Context.Err() }

type recordedAdmission struct {
	waits   []time.Duration
	rejects []string
}

func (o *recordedAdmission) ObserveIngestBackpressureWait(d time.Duration) {
	o.waits = append(o.waits, d)
}
func (o *recordedAdmission) ObserveIngestRejected(r string) { o.rejects = append(o.rejects, r) }
func TestAdmissionObservationBeforeFirstTimer(t *testing.T) {
	for _, tc := range []struct {
		name      string
		timeout   time.Duration
		wantsWait bool
	}{{"elapsed", time.Millisecond, true}, {"fail-fast", 0, false}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := new(recordedAdmission)
				a := NewIngestAdmission(BackpressureConfig{MaxParts: 1, WaitTimeout: tc.timeout}, nil, o)
				a.change(1, 0)
				// Advance the virtual clock after admission starts, before the first pressure check.
				ctx := timedAdmissionContext{t.Context(), func() { time.Sleep(time.Millisecond) }}
				err := a.Admit(ctx)
				var bp *BackpressureError
				if !errors.As(err, &bp) || bp.Reason != "max_parts" || len(o.rejects) != 1 || o.rejects[0] != "max_parts" {
					t.Fatalf("err=%v rejects=%v", err, o.rejects)
				}
				if tc.wantsWait {
					if len(o.waits) != 1 || o.waits[0] != time.Millisecond {
						t.Fatalf("waits=%v, want [1ms]", o.waits)
					}
				} else if len(o.waits) != 0 {
					t.Fatalf("fail-fast waits=%v", o.waits)
				}
			})
		})
	}
}
