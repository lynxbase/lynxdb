package s3

import (
	"math/bits"
	"sync/atomic"
	"time"
)

const (
	numHedgeSizeClasses = 3
	numTTFBBuckets      = 64
	ttfbBucketBaseUnit  = 64 * time.Microsecond // covers 64 us .. 8.38 s across 64 sub-octave buckets
	minSamplesForP95    = 16
	decaySampleCap      = 16384

	// Fixed-point hedge token bucket capping extra hedged GETs to <= 5% of total request rate:
	// +48 credits per primary request, 1000 credits per hedge (4.8% steady-state rate),
	// 1000 initial credits (1 immediate hedge token), 10000 max burst credits (10 hedges).
	hedgeTokenCost    = 1000
	hedgeTokenPerReq  = 48
	hedgeTokenInitial = 1000
	hedgeTokenMax     = 10000
)

// sizeClassForLength maps a range read length into one of the three TTFB
// distribution classes: <= 256 KiB (0), 256 KiB - 2 MiB (1), > 2 MiB (2).
func sizeClassForLength(length int64) int {
	switch {
	case length <= 256<<10:
		return 0
	case length <= 2<<20:
		return 1
	default:
		return 2
	}
}

// log2TTFBBucket maps a TTFB duration into [0, 63] using 4 linear sub-buckets
// per power-of-two octave (~12.5% quantile resolution, zero locks/floats).
func log2TTFBBucket(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	u := uint64(d / ttfbBucketBaseUnit)
	if u < 4 {
		return int(u)
	}
	hi := bits.Len64(u) - 1
	mant := int((u >> (hi - 2)) & 3)
	idx := (hi-1)*4 + mant
	if idx >= numTTFBBuckets {
		return numTTFBBuckets - 1
	}

	return idx
}

func bucketUpperDuration(idx int) time.Duration {
	if idx < 4 {
		return time.Duration(idx+1) * ttfbBucketBaseUnit
	}
	hi := (idx / 4) + 1
	mant := idx & 3
	units := uint64(5+mant) << (hi - 2)

	return time.Duration(units) * ttfbBucketBaseUnit
}

type ttfbHistogram struct {
	buckets  [numTTFBBuckets]atomic.Uint64
	total    atomic.Uint64
	decaying atomic.Bool
}

func (h *ttfbHistogram) record(d time.Duration) {
	b := log2TTFBBucket(d)
	h.buckets[b].Add(1)
	tot := h.total.Add(1)
	if tot >= decaySampleCap && h.decaying.CompareAndSwap(false, true) {
		var newTot uint64
		for i := range numTTFBBuckets {
			cur := h.buckets[i].Load()
			half := cur >> 1
			h.buckets[i].Store(half)
			newTot += half
		}
		h.total.Store(newTot)
		h.decaying.Store(false)
	}
}

func (h *ttfbHistogram) percentile(q float64) (time.Duration, bool) {
	var counts [numTTFBBuckets]uint64
	var sum uint64
	for i := range numTTFBBuckets {
		v := h.buckets[i].Load()
		counts[i] = v
		sum += v
	}
	if sum < minSamplesForP95 {
		return 0, false
	}
	target := uint64(float64(sum)*q + 0.999999)
	if target == 0 {
		target = 1
	}
	var acc uint64
	for i, c := range counts {
		acc += c
		if acc >= target {
			return bucketUpperDuration(i), true
		}
	}

	return bucketUpperDuration(numTTFBBuckets - 1), true
}

// tailHedger tracks per-size-class TTFB distributions, computes adaptive hedge
// delays max(minDelay, 2*p95_TTFB), and enforces the <= 5% hedge token bucket
// plus bounded concurrent hedge slots.
type tailHedger struct {
	enabled  bool
	minDelay time.Duration
	hists    [numHedgeSizeClasses]ttfbHistogram
	tokens   atomic.Int64
	hedgeSem chan struct{}

	hedgesFired atomic.Int64
	hedgesWon   atomic.Int64
}

func newTailHedger(enabled bool, minDelay time.Duration, maxHedgesInFlight int) *tailHedger {
	if minDelay <= 0 {
		minDelay = 150 * time.Millisecond
	}
	if maxHedgesInFlight <= 0 {
		maxHedgesInFlight = 16
	}
	th := &tailHedger{
		enabled:  enabled,
		minDelay: minDelay,
		hedgeSem: make(chan struct{}, maxHedgesInFlight),
	}
	th.tokens.Store(hedgeTokenInitial)

	return th
}

// onPrimaryRequest adds fractional hedge credits (<= 5% steady-state rate).
func (h *tailHedger) onPrimaryRequest() {
	if !h.enabled {
		return
	}
	for {
		cur := h.tokens.Load()
		next := min(hedgeTokenMax, cur+hedgeTokenPerReq)
		if next == cur || h.tokens.CompareAndSwap(cur, next) {
			return
		}
	}
}

// recordTTFB records a completed response header TTFB in the size class histogram.
func (h *tailHedger) recordTTFB(length int64, ttfb time.Duration) {
	h.hists[sizeClassForLength(length)].record(ttfb)
}

// delayFor returns max(minDelay, 2*p95_TTFB) for a range read of length bytes.
func (h *tailHedger) delayFor(length int64) time.Duration {
	d := h.minDelay
	if p95, ok := h.hists[sizeClassForLength(length)].percentile(0.95); ok {
		if twoP95 := 2 * p95; twoP95 > d {
			d = twoP95
		}
	}

	return d
}

// tryAcquireHedge attempts to spend 1 hedge token and claim 1 concurrent hedge slot.
func (h *tailHedger) tryAcquireHedge() bool {
	if !h.enabled {
		return false
	}
	for {
		cur := h.tokens.Load()
		if cur < hedgeTokenCost {
			return false
		}
		if h.tokens.CompareAndSwap(cur, cur-hedgeTokenCost) {
			break
		}
	}
	select {
	case h.hedgeSem <- struct{}{}:
		h.hedgesFired.Add(1)

		return true
	default:
		// Refund token if all concurrent hedge slots are currently occupied.
		for {
			cur := h.tokens.Load()
			next := min(hedgeTokenMax, cur+hedgeTokenCost)
			if h.tokens.CompareAndSwap(cur, next) {
				break
			}
		}

		return false
	}
}

func (h *tailHedger) releaseHedgeSlot() {
	<-h.hedgeSem
}
