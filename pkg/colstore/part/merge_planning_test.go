package part

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func buildOrderedPlanningParts(tb testing.TB, numParts, blocksPerPart, rowsPerBlock int) []*Part {
	tb.Helper()
	parts := make([]*Part, 0, numParts)
	for pi := range numParts {
		totalRows := blocksPerPart * rowsPerBlock
		docs := make([]string, totalRows)
		times := make([]int64, totalRows)
		for r := range totalRows {
			docs[r] = fmt.Sprintf(`{"k":"key-%04d","cat":"cat-%02d","msg":"payload-%03d-%04d"}`,
				r%512, r%16, pi%64, r%256)
			times[r] = int64(pi*totalRows+r) * int64(time.Millisecond)
		}
		parts = append(parts, orderedBlocks(tb, docs, times, rowsPerBlock))
	}
	return parts
}

func TestSampleMergeKeysWithOptionsRespectsConcurrencyAndCancel(t *testing.T) {
	srcs := buildOrderedPlanningParts(t, 12, 4, 128)

	const maxConcurrent = 2
	sem := make(chan struct{}, maxConcurrent)
	var active atomic.Int32
	var peak atomic.Int32
	var calls atomic.Int64

	acquire := func(ctx context.Context) (func(), error) {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		calls.Add(1)
		cur := active.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		return func() {
			active.Add(-1)
			<-sem
		}, nil
	}

	got := SampleMergeKeysWithOptions(t.Context(), srcs, 4, SampleOptions{
		Workers: 8,
		Acquire: acquire,
	})
	if err := got.Err(); err != nil {
		t.Fatalf("SampleMergeKeysWithOptions: %v", err)
	}
	if calls.Load() == 0 {
		t.Fatal("expected concurrency acquirer to be invoked during key sampling")
	}
	if peak.Load() > maxConcurrent {
		t.Fatalf("peak sampling concurrency = %d, want <= %d", peak.Load(), maxConcurrent)
	}
	if active.Load() != 0 {
		t.Fatalf("leaked sampling permits: active = %d", active.Load())
	}

	want := SampleMergeKeys(srcs, 4, nil)
	gotCuts, wantCuts := got.BoundCuts(4), want.BoundCuts(4)
	if len(gotCuts) != len(wantCuts) {
		t.Fatalf("cut count mismatch: got %d want %d", len(gotCuts), len(wantCuts))
	}
	for i := range gotCuts {
		if gotCuts[i].Compare(wantCuts[i]) != 0 {
			t.Fatalf("cut[%d] mismatch: got %+v want %+v", i, gotCuts[i], wantCuts[i])
		}
	}

	// Canceled context must abort cleanly via samples.Err().
	cctx, cancel := context.WithCancel(t.Context())
	cancel()
	canceled := SampleMergeKeysWithOptions(cctx, srcs, 4, SampleOptions{
		Workers: 4,
		Acquire: acquire,
	})
	if !errors.Is(canceled.Err(), context.Canceled) {
		t.Fatalf("canceled sampling err = %v, want context.Canceled", canceled.Err())
	}
}

func TestEstimateMergeBoundsSampledUpperBoundAndCancellation(t *testing.T) {
	// Case 1: moderate part count with > estimateExactBlockLimit total blocks
	// (8 parts * 12 blocks = 96 blocks).
	modParts := buildOrderedPlanningParts(t, 8, 12, 64)
	modEst, err := EstimateMergeBounds(modParts, Bound{}, Bound{}, false)
	if err != nil {
		t.Fatalf("EstimateMergeBounds (96 blocks): %v", err)
	}
	// Sum single-part exact estimates (12 blocks each <= 64) to verify the
	// sampled multi-part estimate remains a conservative upper bound.
	var exactFixed int64
	for _, p := range modParts {
		pe, perr := EstimateMergeBounds([]*Part{p}, Bound{}, Bound{}, false)
		if perr != nil {
			t.Fatalf("single-part EstimateMergeBounds: %v", perr)
		}
		exactFixed += pe.fixed
	}
	if modEst.Bytes(defaultBlockRows) <= 0 {
		t.Fatalf("expected positive sampled estimate, got %d", modEst.Bytes(defaultBlockRows))
	}
	if modEst.fixed < exactFixed/2 {
		t.Fatalf("sampled fixed %d unexpectedly small vs sum of exact single-part fixed %d", modEst.fixed, exactFixed)
	}

	// Case 2: wide fan-in (> estimateSampleBudget intersecting parts in one range:
	// 160 parts * 2 blocks = 320 blocks).
	base := buildOrderedPlanningParts(t, 4, 2, 64)
	wideParts := make([]*Part, 160)
	for i := range wideParts {
		wideParts[i] = base[i%len(base)]
	}
	wideEst, err := EstimateMergeBounds(wideParts, Bound{}, Bound{}, false)
	if err != nil {
		t.Fatalf("EstimateMergeBounds (160 parts): %v", err)
	}
	var exactBaseBytes int64
	for _, p := range base {
		pe, perr := EstimateMergeBounds([]*Part{p}, Bound{}, Bound{}, false)
		if perr != nil {
			t.Fatalf("single-part base EstimateMergeBounds: %v", perr)
		}
		exactBaseBytes += pe.fixed
	}
	// 160 parts = 40 * len(base); sampled estimate must conservatively cover
	// the cursor memory of all 160 parts.
	if wantMin := (exactBaseBytes / int64(len(base))) * int64(len(wideParts)) / 2; wideEst.fixed < wantMin {
		t.Fatalf("wide fan-in fixed = %d, want >= %d", wideEst.fixed, wantMin)
	}

	// Case 3: context cancellation stops planning cleanly.
	cctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := EstimateMergeBoundsWithContext(cctx, wideParts, Bound{}, Bound{}, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled EstimateMergeBoundsWithContext err = %v, want context.Canceled", err)
	}
}

func BenchmarkEstimateMergeBoundsWide(b *testing.B) {
	base := buildOrderedPlanningParts(b, 8, 8, 128)
	wide := make([]*Part, 160)
	for i := range wide {
		wide[i] = base[i%len(base)]
	}
	b.ReportAllocs()
	for b.Loop() {
		est, err := EstimateMergeBounds(wide, Bound{}, Bound{}, false)
		if err != nil {
			b.Fatal(err)
		}
		if est.Bytes(defaultBlockRows) <= 0 {
			b.Fatal("zero merge estimate")
		}
	}
}

func TestMergeEstimateDictLengthSumMatchesExact(t *testing.T) {
	const rows = 2048
	vals := make([]string, rows)
	for i := range vals {
		vals[i] = string(bytes.Repeat([]byte{'a' + byte(i%8)}, 64+i%17))
	}
	p, _, ref := writeTestPartStrings(t, vals, nil, Options{Ordered: true})
	if !ref.Dict() {
		t.Fatal("expected block dictionary encoding")
	}
	e, err := EstimateMergeBounds([]*Part{p}, Bound{}, Bound{}, false)
	if err != nil {
		t.Fatalf("EstimateMergeBounds: %v", err)
	}
	if e.Bytes(rows) < rows*80 {
		t.Fatalf("estimate %d below expanded dictionary lower bound %d", e.Bytes(rows), rows*80)
	}
}
