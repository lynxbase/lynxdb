package objstore

import "sync/atomic"

const (
	// NumPriorityClasses is the bounded cardinality (4) of PriorityClass labels.
	NumPriorityClasses = 4
	// NumStoreOps is the bounded cardinality (6) of StoreOp labels.
	NumStoreOps = 6
	// NumSizeClasses is the bounded cardinality (3) of SizeClass labels.
	NumSizeClasses = 3
	// NumGetStatuses is the bounded cardinality (6) of GetStatus labels.
	NumGetStatuses = 6
	// NumRetryReasons is the bounded cardinality (5) of RetryReason labels.
	NumRetryReasons = 5
	// NumHedgeOutcomes is the bounded cardinality (3) of HedgeOutcome labels.
	NumHedgeOutcomes = 3
	// NumDurationBuckets is the number of finite upper bounds on request duration histograms.
	NumDurationBuckets = 11
)

// StoreOp enumerates the bounded op label values for object-store metrics.
type StoreOp uint8

const (
	StoreOpGetRange StoreOp = iota
	StoreOpPut
	StoreOpMultipartPut
	StoreOpHead
	StoreOpList
	StoreOpDelete
)

// String returns the Prometheus op label value for op.
func (op StoreOp) String() string {
	switch op {
	case StoreOpGetRange:
		return "get_range"
	case StoreOpPut:
		return "put"
	case StoreOpMultipartPut:
		return "multipart_put"
	case StoreOpHead:
		return "head"
	case StoreOpList:
		return "list"
	case StoreOpDelete:
		return "delete"
	default:
		return "unknown"
	}
}

// SizeClass enumerates the bounded size_class label values for request latency histograms.
type SizeClass uint8

const (
	SizeClassLE256K SizeClass = iota
	SizeClass256K2M
	SizeClassGT2M
)

// SizeClassForBytes maps a transfer byte size into its bounded SizeClass.
func SizeClassForBytes(n int64) SizeClass {
	switch {
	case n <= 256<<10:
		return SizeClassLE256K
	case n <= 2<<20:
		return SizeClass256K2M
	default:
		return SizeClassGT2M
	}
}

// String returns the Prometheus size_class label value for sc.
func (sc SizeClass) String() string {
	switch sc {
	case SizeClassLE256K:
		return "le_256k"
	case SizeClass256K2M:
		return "256k_2m"
	case SizeClassGT2M:
		return "gt_2m"
	default:
		return "unknown"
	}
}

// GetStatus enumerates the bounded status label values for S3 GET counters.
type GetStatus uint8

const (
	GetStatusOK GetStatus = iota
	GetStatus404
	GetStatus412
	GetStatus429
	GetStatus503
	GetStatusErr
)

// String returns the Prometheus status label value for st.
func (st GetStatus) String() string {
	switch st {
	case GetStatusOK:
		return "ok"
	case GetStatus404:
		return "404"
	case GetStatus412:
		return "412"
	case GetStatus429:
		return "429"
	case GetStatus503:
		return "503"
	case GetStatusErr:
		return "err"
	default:
		return "err"
	}
}

// RetryReason enumerates the bounded reason label values for S3 retry counters.
type RetryReason uint8

const (
	RetryReason503SlowDown RetryReason = iota
	RetryReason429
	RetryReason5xx
	RetryReasonTimeout
	RetryReasonReset
)

// String returns the Prometheus reason label value for r.
func (r RetryReason) String() string {
	switch r {
	case RetryReason503SlowDown:
		return "503_slowdown"
	case RetryReason429:
		return "429"
	case RetryReason5xx:
		return "5xx"
	case RetryReasonTimeout:
		return "timeout"
	case RetryReasonReset:
		return "reset"
	default:
		return "reset"
	}
}

// HedgeOutcome enumerates the bounded outcome label values for tail-hedge counters.
type HedgeOutcome uint8

const (
	HedgeOutcomeWon HedgeOutcome = iota
	HedgeOutcomeLost
	HedgeOutcomeAborted
)

// String returns the Prometheus outcome label value for o.
func (o HedgeOutcome) String() string {
	switch o {
	case HedgeOutcomeWon:
		return "won"
	case HedgeOutcomeLost:
		return "lost"
	case HedgeOutcomeAborted:
		return "aborted"
	default:
		return "aborted"
	}
}

// RequestDurationBoundsSeconds defines the finite upper bounds (in seconds) for
// lynxdb_objstore_request_duration_seconds: 5ms, 10ms, 25ms, 50ms, 100ms, 250ms,
// 500ms, 1s, 2.5s, 5s, 10s.
var RequestDurationBoundsSeconds = [NumDurationBuckets]float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

var requestDurationBoundsNS = [NumDurationBuckets]int64{
	5_000_000,
	10_000_000,
	25_000_000,
	50_000_000,
	100_000_000,
	250_000_000,
	500_000_000,
	1_000_000_000,
	2_500_000_000,
	5_000_000_000,
	10_000_000_000,
}

// HistogramSnapshot holds a monotonic cumulative point-in-time snapshot of a
// DurationHistogram for zero-lock Prometheus scraping.
type HistogramSnapshot struct {
	Count      uint64
	SumSeconds float64
	Buckets    [NumDurationBuckets]uint64
}

// DurationHistogram is a fixed-bucket, lock-free atomic latency histogram.
type DurationHistogram struct {
	buckets [NumDurationBuckets + 1]atomic.Uint64
	sumNS   atomic.Uint64
}

// ObserveNS records one latency sample in nanoseconds without locks or allocations.
// Indexing requestDurationBoundsNS by i (rather than 2-var range over the value
// array) avoids copying the 88-byte bounds array onto the caller's stack and
// lets Go's bounds-check prover elide all slice/array bounds checks.
func (h *DurationHistogram) ObserveNS(ns int64) {
	if ns > 0 {
		h.sumNS.Add(uint64(ns))
	} else {
		ns = 0
	}
	for i := range NumDurationBuckets {
		if ns <= requestDurationBoundsNS[i] {
			h.buckets[i].Add(1)

			return
		}
	}
	h.buckets[NumDurationBuckets].Add(1)
}

// Snapshot returns a guaranteed-monotonic cumulative histogram snapshot.
func (h *DurationHistogram) Snapshot() HistogramSnapshot {
	var snap HistogramSnapshot
	var cum uint64
	for i := range NumDurationBuckets {
		cum += h.buckets[i].Load()
		snap.Buckets[i] = cum
	}
	cum += h.buckets[NumDurationBuckets].Load()
	snap.Count = cum
	snap.SumSeconds = float64(h.sumNS.Load()) / 1e9

	return snap
}

func (a HistogramSnapshot) add(b HistogramSnapshot) HistogramSnapshot {
	out := HistogramSnapshot{
		Count:      a.Count + b.Count,
		SumSeconds: a.SumSeconds + b.SumSeconds,
	}
	for i := range NumDurationBuckets {
		out.Buckets[i] = a.Buckets[i] + b.Buckets[i]
	}

	return out
}

// MetricsSnapshot holds a point-in-time copy of process-wide object-store
// operational counters, gauges, and histograms read by Prometheus collectors (#409).
type MetricsSnapshot struct {
	S3Gets             [NumPriorityClasses][NumGetStatuses]int64
	S3BytesFetched     [NumPriorityClasses]int64
	CoalescedHoleBytes [NumPriorityClasses]int64
	S3WaitNS           [NumStoreOps]int64
	RequestDuration    [NumStoreOps][NumSizeClasses]HistogramSnapshot
	Inflight           [NumStoreOps]int64
	AIMDLimit          int64
	Retries            [NumRetryReasons]int64
	Hedges             [NumHedgeOutcomes]int64
}

// Add combines two MetricsSnapshots element-wise, preserving the base AIMDLimit
// when non-zero (used by wrapper stores such as FaultStore).
func (m MetricsSnapshot) Add(other MetricsSnapshot) MetricsSnapshot {
	out := m
	if out.AIMDLimit == 0 {
		out.AIMDLimit = other.AIMDLimit
	}
	for cls := range NumPriorityClasses {
		for st := range NumGetStatuses {
			out.S3Gets[cls][st] += other.S3Gets[cls][st]
		}
		out.S3BytesFetched[cls] += other.S3BytesFetched[cls]
		out.CoalescedHoleBytes[cls] += other.CoalescedHoleBytes[cls]
	}
	for op := range NumStoreOps {
		out.S3WaitNS[op] += other.S3WaitNS[op]
		out.Inflight[op] += other.Inflight[op]
		for sc := range NumSizeClasses {
			out.RequestDuration[op][sc] = out.RequestDuration[op][sc].add(other.RequestDuration[op][sc])
		}
	}
	for r := range NumRetryReasons {
		out.Retries[r] += other.Retries[r]
	}
	for o := range NumHedgeOutcomes {
		out.Hedges[o] += other.Hedges[o]
	}

	return out
}

// MetricsProvider is an optional extension seam on Store implementations
// (implemented by s3.Client and FaultStore) exposing bounded operational
// telemetry to Prometheus collectors (#409).
type MetricsProvider interface {
	MetricsSnapshot() MetricsSnapshot
}

// MetricsRecorder accumulates lock-free, zero-allocation operational counters
// and latency histograms indexed directly by bounded enum values.
type MetricsRecorder struct {
	inflight [NumStoreOps]atomic.Int64
	_        [64 - (NumStoreOps*8)%64]byte

	s3Gets             [NumPriorityClasses][NumGetStatuses]atomic.Int64
	s3BytesFetched     [NumPriorityClasses]atomic.Int64
	coalescedHoleBytes [NumPriorityClasses]atomic.Int64
	s3WaitNS           [NumStoreOps]atomic.Int64
	retries            [NumRetryReasons]atomic.Int64
	hedges             [NumHedgeOutcomes]atomic.Int64
	requestDuration    [NumStoreOps][NumSizeClasses]DurationHistogram
}

// BeginOp increments the active in-flight request gauge for op.
func (r *MetricsRecorder) BeginOp(op StoreOp) {
	if op < NumStoreOps {
		r.inflight[op].Add(1)
	}
}

// EndOp decrements the active in-flight gauge for op, adds waitNS to cumulative
// S3 wait time, and records waitNS in the (op, sc) latency histogram.
func (r *MetricsRecorder) EndOp(op StoreOp, sc SizeClass, waitNS int64) {
	if op >= NumStoreOps {
		return
	}
	r.inflight[op].Add(-1)
	if waitNS > 0 {
		r.s3WaitNS[op].Add(waitNS)
	}
	if sc < NumSizeClasses {
		r.requestDuration[op][sc].ObserveNS(waitNS)
	}
}

// RecordGet increments the S3 GET counter for (cls, status) and adds fetched bytes.
func (r *MetricsRecorder) RecordGet(cls PriorityClass, status GetStatus, bytes int64) {
	if cls >= NumPriorityClasses {
		cls = ClassColumnar
	}
	if status >= NumGetStatuses {
		status = GetStatusErr
	}
	r.s3Gets[cls][status].Add(1)
	if bytes > 0 {
		r.s3BytesFetched[cls].Add(bytes)
	}
}

// AddCoalescedHoleBytes adds extra bridged read-hole bytes for cls.
func (r *MetricsRecorder) AddCoalescedHoleBytes(cls PriorityClass, bytes int64) {
	if bytes <= 0 {
		return
	}
	if cls >= NumPriorityClasses {
		cls = ClassColumnar
	}
	r.coalescedHoleBytes[cls].Add(bytes)
}

// RecordRetry increments the retry counter for reason.
func (r *MetricsRecorder) RecordRetry(reason RetryReason) {
	if reason >= NumRetryReasons {
		reason = RetryReasonReset
	}
	r.retries[reason].Add(1)
}

// RecordHedge increments the tail-hedge counter for outcome.
func (r *MetricsRecorder) RecordHedge(outcome HedgeOutcome) {
	if outcome >= NumHedgeOutcomes {
		outcome = HedgeOutcomeAborted
	}
	r.hedges[outcome].Add(1)
}

// Snapshot reads an atomic point-in-time MetricsSnapshot with aimdLimit.
func (r *MetricsRecorder) Snapshot(aimdLimit int64) MetricsSnapshot {
	snap := MetricsSnapshot{AIMDLimit: aimdLimit}
	for cls := range NumPriorityClasses {
		for st := range NumGetStatuses {
			snap.S3Gets[cls][st] = r.s3Gets[cls][st].Load()
		}
		snap.S3BytesFetched[cls] = r.s3BytesFetched[cls].Load()
		snap.CoalescedHoleBytes[cls] = r.coalescedHoleBytes[cls].Load()
	}
	for op := range NumStoreOps {
		snap.S3WaitNS[op] = r.s3WaitNS[op].Load()
		snap.Inflight[op] = max(int64(0), r.inflight[op].Load())
		for sc := range NumSizeClasses {
			snap.RequestDuration[op][sc] = r.requestDuration[op][sc].Snapshot()
		}
	}
	for rr := range NumRetryReasons {
		snap.Retries[rr] = r.retries[rr].Load()
	}
	for ho := range NumHedgeOutcomes {
		snap.Hedges[ho] = r.hedges[ho].Load()
	}

	return snap
}
