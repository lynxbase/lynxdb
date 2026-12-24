package rest

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lynxbase/lynxdb/pkg/database"
)

const (
	lowSpaceReason     = "insufficient disk space for ingest"
	writeFailedReason  = "storage write failed"
	writerFencedReason = string(ErrCodeWriterFenced)
)

type healthCheck struct {
	reason, message string
	active          bool
}

func healthChecks(h database.Health) []healthCheck {
	return []healthCheck{
		{"low_disk_space", lowSpaceReason, h.LowSpace},
		{"disk_space_unknown", "cannot check free disk space", h.SpaceUnknown},
		{"cold_volume_low_space", "cold_volume_low_space", h.ColdVolumeLowSpace},
		{"cold_volume_unavailable", "cold_volume_unavailable", h.ColdVolumeUnavailable},
		{"index_unavailable", "index set aside at startup", h.IndexUnavailable},
		{"part_damaged", "damaged part detected at runtime", h.PartDamaged},
		{"write_failed", writeFailedReason, h.WriteFailed},
		{"writer_fenced", writerFencedReason, h.WriterFenced},
		{"retention_failed", "last retention pass failed", h.RetentionFailed},
		{"merge_backlog", "merges falling behind ingest", h.MergesBehind},
		{"s3_unreachable", "s3_unreachable", h.S3Unreachable},
		{"s3_staging_backlog", "s3_staging_backlog", h.S3StagingBacklogBytes > 0},
	}
}

func healthStatus(h database.Health) (string, []string) {
	reasons := []string{}
	for _, check := range healthChecks(h) {
		if check.active {
			reasons = append(reasons, check.message)
		}
	}
	switch {
	case h.WriteFailed || h.WriterFenced:
		return "unhealthy", reasons
	case len(reasons) > 0:
		return "degraded", reasons
	default:
		return "healthy", reasons
	}
}

// Sample all reasons together at scrape time, even if nobody calls /health.
type healthCollector struct {
	db   *database.DB
	desc *prometheus.Desc
}

func (c healthCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desc
}

func (c healthCollector) Collect(ch chan<- prometheus.Metric) {
	for _, check := range healthChecks(c.db.Health()) {
		var value float64
		if check.active {
			value = 1
		}
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, value, check.reason)
	}
}
