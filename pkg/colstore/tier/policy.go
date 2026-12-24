package tier

import (
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
)

const (
	// DirectionHotToS3 identifies a hot -> S3 partition offload.
	DirectionHotToS3 = "hot_to_s3"
	// DirectionColdToS3 identifies a cold_local -> S3 partition offload.
	DirectionColdToS3 = "cold_to_s3"
)

// S3OffloadPolicy defines when closed partitions qualify for hybrid S3 offload.
type S3OffloadPolicy struct {
	// ColdAfter offloads quiet closed partitions whose End <= now - ColdAfter (0 = disabled).
	ColdAfter time.Duration
	// HotMaxBytes triggers offload of oldest quiet closed partitions while
	// local_hot_bytes > HotMaxBytes * (1 - MoveFactor) (0 = disabled).
	HotMaxBytes int64
	// MoveFactor is the free-space headroom fraction on HotMaxBytes (default 0.2).
	MoveFactor float64
	// MinFreeSpace triggers emergency offload when hot volume free space drops below it.
	MinFreeSpace int64
}

// HighWaterBytes returns the local_hot_bytes threshold HotMaxBytes * (1 - MoveFactor),
// or 0 when hotMaxBytes <= 0.
func HighWaterBytes(hotMaxBytes int64, moveFactor float64) int64 {
	if hotMaxBytes <= 0 {
		return 0
	}
	if moveFactor < 0 {
		moveFactor = 0
	}
	if moveFactor >= 1 {
		moveFactor = 0.99
	}
	return int64(float64(hotMaxBytes) * (1.0 - moveFactor))
}

// EvaluateS3Reason reports whether partition p should be offloaded to S3 under
// policy at time now, returning the trigger reason ("age", "hot_max_bytes", or
// "low_space") and true if eligible.
func EvaluateS3Reason(
	p colstore.PartitionStats,
	store *colstore.Store,
	now time.Time,
	policy S3OffloadPolicy,
	remainingHot int64,
	emergency bool,
) (reason string, ok bool) {
	localBytes := p.LocalHotBytes + p.LocalColdBytes
	if localBytes <= 0 || p.End.After(now) {
		return "", false
	}
	// Emergency low-space offload takes any closed partition holding hot bytes
	// immediately so ingest can resume without waiting for closedQuiet.
	if emergency && p.LocalHotBytes > 0 {
		return "low_space", true
	}
	if store != nil && !store.PartitionQuietForOffload(p.Start, now) {
		return "", false
	}
	if policy.ColdAfter > 0 && !p.End.After(now.Add(-policy.ColdAfter)) {
		return "age", true
	}
	highWater := HighWaterBytes(policy.HotMaxBytes, policy.MoveFactor)
	if highWater > 0 && remainingHot > highWater && p.LocalHotBytes > 0 {
		return "hot_max_bytes", true
	}
	return "", false
}
