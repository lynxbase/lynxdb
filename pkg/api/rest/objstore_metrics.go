package rest

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
)

var (
	objstoreS3GetsDesc = prometheus.NewDesc(
		"lynxdb_objstore_s3_gets_total",
		"Total S3 range and full GET requests by priority class and status.",
		[]string{"class", "status"}, nil,
	)
	objstoreS3BytesFetchedDesc = prometheus.NewDesc(
		"lynxdb_objstore_s3_bytes_fetched_total",
		"Total bytes transferred from S3 by priority class.",
		[]string{"class"}, nil,
	)
	objstoreCoalescedHoleBytesDesc = prometheus.NewDesc(
		"lynxdb_objstore_coalesced_hole_bytes_total",
		"Extra gap bytes read during S3 range coalescing by priority class.",
		[]string{"class"}, nil,
	)
	objstoreS3WaitSecondsDesc = prometheus.NewDesc(
		"lynxdb_objstore_s3_wait_seconds_total",
		"Cumulative goroutine wait time on S3 operations in seconds.",
		[]string{"op"}, nil,
	)
	objstoreRequestDurationDesc = prometheus.NewDesc(
		"lynxdb_objstore_request_duration_seconds",
		"S3 request round-trip and transfer duration in seconds.",
		[]string{"op", "size_class"}, nil,
	)
	objstoreInflightRequestsDesc = prometheus.NewDesc(
		"lynxdb_objstore_inflight_requests",
		"Active in-flight S3 requests by operation.",
		[]string{"op"}, nil,
	)
	objstoreAIMDLimitDesc = prometheus.NewDesc(
		"lynxdb_objstore_aimd_limit",
		"Current AIMD dynamic global concurrency ceiling for S3 requests.",
		nil, nil,
	)
	objstoreRetriesDesc = prometheus.NewDesc(
		"lynxdb_objstore_retries_total",
		"Total S3 request retries by failure reason.",
		[]string{"reason"}, nil,
	)
	objstoreHedgesDesc = prometheus.NewDesc(
		"lynxdb_objstore_hedges_total",
		"Total tail-latency hedged S3 GET requests by outcome.",
		[]string{"outcome"}, nil,
	)

	cacheL1BytesDesc = prometheus.NewDesc(
		"lynxdb_cache_l1_bytes",
		"L1 RAM cache bytes occupied by priority class.",
		[]string{"class"}, nil,
	)
	cacheL1CapacityBytesDesc = prometheus.NewDesc(
		"lynxdb_cache_l1_capacity_bytes",
		"L1 RAM cache configured floor capacity in bytes by priority class.",
		[]string{"class"}, nil,
	)
	cacheL1HitBytesDesc = prometheus.NewDesc(
		"lynxdb_cache_l1_hit_bytes_total",
		"Total L1 RAM cache hit bytes by priority class.",
		[]string{"class"}, nil,
	)
	cacheL1MissBytesDesc = prometheus.NewDesc(
		"lynxdb_cache_l1_miss_bytes_total",
		"Total L1 RAM cache miss bytes by priority class.",
		[]string{"class"}, nil,
	)
	cacheNVMeBytesDesc = prometheus.NewDesc(
		"lynxdb_cache_nvme_bytes",
		"L2 NVMe cache bytes occupied by write stream.",
		[]string{"stream"}, nil,
	)
	cacheNVMeCapacityBytesDesc = prometheus.NewDesc(
		"lynxdb_cache_nvme_capacity_bytes",
		"L2 NVMe cache effective capacity in bytes by write stream.",
		[]string{"stream"}, nil,
	)
	cacheNVMeHitBytesDesc = prometheus.NewDesc(
		"lynxdb_cache_nvme_hit_bytes_total",
		"Total L2 NVMe cache hit bytes by priority class.",
		[]string{"class"}, nil,
	)
	cacheNVMeMissBytesDesc = prometheus.NewDesc(
		"lynxdb_cache_nvme_miss_bytes_total",
		"Total L2 NVMe cache miss bytes by priority class.",
		[]string{"class"}, nil,
	)
	cacheNVMeEvictionsDesc = prometheus.NewDesc(
		"lynxdb_cache_nvme_evictions_total",
		"Total L2 NVMe cache block evictions by stream and S3-FIFO queue.",
		[]string{"stream", "queue"}, nil,
	)
	cacheNVMePromotionsDesc = prometheus.NewDesc(
		"lynxdb_cache_nvme_promotions_total",
		"Total L2 NVMe cache promotions to main queue by stream.",
		[]string{"stream"}, nil,
	)
	cacheNVMeWriteThroughBytesDesc = prometheus.NewDesc(
		"lynxdb_cache_nvme_write_through_bytes_total",
		"Total L2 NVMe write-through bytes by admission status.",
		[]string{"status"}, nil,
	)
	cacheNVMeCorruptDesc = prometheus.NewDesc(
		"lynxdb_cache_nvme_corrupt_total",
		"Total L2 NVMe CRC32C or slot header mismatches recovered from object storage.",
		nil, nil,
	)
	cacheSingleflightDedupedDesc = prometheus.NewDesc(
		"lynxdb_cache_singleflight_deduped_total",
		"Total duplicate cold cache reads collapsed by singleflight by priority class.",
		[]string{"class"}, nil,
	)

	priorityClassOrder = [objstore.NumPriorityClasses]objstore.PriorityClass{
		objstore.ClassMetadata,
		objstore.ClassIndex,
		objstore.ClassColumnar,
		objstore.ClassTextBlob,
	}

	nvmeStreamLabels = [2]string{
		cache.StreamHotControl: "hot_control",
		cache.StreamData:       "data",
	}

	nvmeQueueLabels = [2]string{"small", "main"}
)

func (pm *PrometheusMetrics) registerObjStore(
	store objstore.Store,
	l1 *cache.L1Cache,
	l2 *cache.NVMeCache,
	readers ...*cache.TieredReader,
) {
	if pm == nil || (store == nil && l1 == nil && l2 == nil && len(readers) == 0) {
		return
	}
	if store != nil {
		mp, _ := store.(objstore.MetricsProvider)
		pm.registry.MustRegister(objstoreCollector{provider: mp})
	}
	pm.registry.MustRegister(cacheCollector{
		l1:      l1,
		l2:      l2,
		readers: readers,
	})
}

type objstoreCollector struct {
	provider objstore.MetricsProvider
}

func (c objstoreCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- objstoreS3GetsDesc
	ch <- objstoreS3BytesFetchedDesc
	ch <- objstoreCoalescedHoleBytesDesc
	ch <- objstoreS3WaitSecondsDesc
	ch <- objstoreRequestDurationDesc
	ch <- objstoreInflightRequestsDesc
	ch <- objstoreAIMDLimitDesc
	ch <- objstoreRetriesDesc
	ch <- objstoreHedgesDesc
}

func (c objstoreCollector) Collect(ch chan<- prometheus.Metric) {
	var snap objstore.MetricsSnapshot
	if c.provider != nil {
		snap = c.provider.MetricsSnapshot()
	}

	for _, cls := range priorityClassOrder {
		clsLabel := cls.String()
		ch <- prometheus.MustNewConstMetric(
			objstoreS3GetsDesc,
			prometheus.CounterValue,
			float64(snap.S3Gets[cls][objstore.GetStatusOK]),
			clsLabel,
			objstore.GetStatusOK.String(),
		)
		for st := objstore.GetStatus404; st < objstore.NumGetStatuses; st++ {
			if n := snap.S3Gets[cls][st]; n > 0 {
				ch <- prometheus.MustNewConstMetric(
					objstoreS3GetsDesc,
					prometheus.CounterValue,
					float64(n),
					clsLabel,
					st.String(),
				)
			}
		}
		ch <- prometheus.MustNewConstMetric(
			objstoreS3BytesFetchedDesc,
			prometheus.CounterValue,
			float64(snap.S3BytesFetched[cls]),
			clsLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			objstoreCoalescedHoleBytesDesc,
			prometheus.CounterValue,
			float64(snap.CoalescedHoleBytes[cls]),
			clsLabel,
		)
	}

	for op := range objstore.StoreOp(objstore.NumStoreOps) {
		opLabel := op.String()
		ch <- prometheus.MustNewConstMetric(
			objstoreS3WaitSecondsDesc,
			prometheus.CounterValue,
			float64(snap.S3WaitNS[op])/1e9,
			opLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			objstoreInflightRequestsDesc,
			prometheus.GaugeValue,
			float64(snap.Inflight[op]),
			opLabel,
		)
		for sc := range objstore.SizeClass(objstore.NumSizeClasses) {
			h := snap.RequestDuration[op][sc]
			if h.Count == 0 {
				continue
			}
			buckets := make(map[float64]uint64, objstore.NumDurationBuckets)
			for i, bound := range objstore.RequestDurationBoundsSeconds {
				buckets[bound] = h.Buckets[i]
			}
			ch <- prometheus.MustNewConstHistogram(
				objstoreRequestDurationDesc,
				h.Count,
				h.SumSeconds,
				buckets,
				opLabel,
				sc.String(),
			)
		}
	}

	ch <- prometheus.MustNewConstMetric(
		objstoreAIMDLimitDesc,
		prometheus.GaugeValue,
		float64(snap.AIMDLimit),
	)

	for r := range objstore.RetryReason(objstore.NumRetryReasons) {
		ch <- prometheus.MustNewConstMetric(
			objstoreRetriesDesc,
			prometheus.CounterValue,
			float64(snap.Retries[r]),
			r.String(),
		)
	}

	for o := range objstore.HedgeOutcome(objstore.NumHedgeOutcomes) {
		ch <- prometheus.MustNewConstMetric(
			objstoreHedgesDesc,
			prometheus.CounterValue,
			float64(snap.Hedges[o]),
			o.String(),
		)
	}
}

type cacheCollector struct {
	l1      *cache.L1Cache
	l2      *cache.NVMeCache
	readers []*cache.TieredReader
}

func (c cacheCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- cacheL1BytesDesc
	ch <- cacheL1CapacityBytesDesc
	ch <- cacheL1HitBytesDesc
	ch <- cacheL1MissBytesDesc
	ch <- cacheNVMeBytesDesc
	ch <- cacheNVMeCapacityBytesDesc
	ch <- cacheNVMeHitBytesDesc
	ch <- cacheNVMeMissBytesDesc
	ch <- cacheNVMeEvictionsDesc
	ch <- cacheNVMePromotionsDesc
	ch <- cacheNVMeWriteThroughBytesDesc
	ch <- cacheNVMeCorruptDesc
	ch <- cacheSingleflightDedupedDesc
}

func (c cacheCollector) Collect(ch chan<- prometheus.Metric) {
	l1Snap := c.l1.MetricsSnapshot()
	l2Snap := c.l2.MetricsSnapshot()

	var dedup [objstore.NumPriorityClasses]int64
	for cls := range objstore.NumPriorityClasses {
		dedup[cls] = l1Snap.SingleflightDeduped[cls] + l2Snap.SingleflightDeduped[cls]
	}
	if c.l1 == nil && c.l2 == nil {
		for _, r := range c.readers {
			rs := r.MetricsSnapshot()
			for cls := range objstore.NumPriorityClasses {
				dedup[cls] += rs.SingleflightDeduped[cls]
			}
		}
	}

	for _, cls := range priorityClassOrder {
		clsLabel := cls.String()
		ch <- prometheus.MustNewConstMetric(
			cacheL1BytesDesc,
			prometheus.GaugeValue,
			float64(l1Snap.ClassBytes[cls]),
			clsLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			cacheL1CapacityBytesDesc,
			prometheus.GaugeValue,
			float64(l1Snap.ClassCapacityBytes[cls]),
			clsLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			cacheL1HitBytesDesc,
			prometheus.CounterValue,
			float64(l1Snap.HitBytes[cls]),
			clsLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			cacheL1MissBytesDesc,
			prometheus.CounterValue,
			float64(l1Snap.MissBytes[cls]),
			clsLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			cacheNVMeHitBytesDesc,
			prometheus.CounterValue,
			float64(l2Snap.HitBytes[cls]),
			clsLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			cacheNVMeMissBytesDesc,
			prometheus.CounterValue,
			float64(l2Snap.MissBytes[cls]),
			clsLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			cacheSingleflightDedupedDesc,
			prometheus.CounterValue,
			float64(dedup[cls]),
			clsLabel,
		)
	}

	for stream, streamLabel := range nvmeStreamLabels {
		ch <- prometheus.MustNewConstMetric(
			cacheNVMeBytesDesc,
			prometheus.GaugeValue,
			float64(l2Snap.StreamBytes[stream]),
			streamLabel,
		)
		ch <- prometheus.MustNewConstMetric(
			cacheNVMeCapacityBytesDesc,
			prometheus.GaugeValue,
			float64(l2Snap.StreamCapacityBytes[stream]),
			streamLabel,
		)
		for qIdx, qLabel := range nvmeQueueLabels {
			ch <- prometheus.MustNewConstMetric(
				cacheNVMeEvictionsDesc,
				prometheus.CounterValue,
				float64(l2Snap.Evictions[stream][qIdx]),
				streamLabel,
				qLabel,
			)
		}
		ch <- prometheus.MustNewConstMetric(
			cacheNVMePromotionsDesc,
			prometheus.CounterValue,
			float64(l2Snap.Promotions[stream]),
			streamLabel,
		)
	}

	ch <- prometheus.MustNewConstMetric(
		cacheNVMeWriteThroughBytesDesc,
		prometheus.CounterValue,
		float64(l2Snap.WriteThroughAdmittedBytes),
		"admitted",
	)
	ch <- prometheus.MustNewConstMetric(
		cacheNVMeWriteThroughBytesDesc,
		prometheus.CounterValue,
		float64(l2Snap.WriteThroughDroppedBytes),
		"dropped",
	)
	ch <- prometheus.MustNewConstMetric(
		cacheNVMeCorruptDesc,
		prometheus.CounterValue,
		float64(l2Snap.CorruptTotal),
	)
}
