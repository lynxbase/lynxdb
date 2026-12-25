package sysdb

import (
	"context"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func lakeIndexersSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "lake_indexers",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Registered event-driven Lake Indexer workers, state, lag, and counters",
		Columns: []ColumnSpec{
			{Name: "name", Kind: vec.KindString, Description: "Indexer worker name"},
			{Name: "origin", Kind: vec.KindString, Description: "Definition origin (config, dynamic)"},
			{Name: "enabled", Kind: vec.KindBool, Description: "Whether the worker is enabled"},
			{Name: "state", Kind: vec.KindString, Description: "Worker lifecycle state (starting, running, degraded, recovering, paused, stopping, stopped)"},
			{Name: "queue_type", Kind: vec.KindString, Description: "Event queue transport (sqs, kafka)"},
			{Name: "source_bucket", Kind: vec.KindString, Description: "Source S3 bucket"},
			{Name: "source_prefix", Kind: vec.KindString, Description: "Source S3 key prefix"},
			{Name: "sidecar_store_type", Kind: vec.KindString, Description: "Sidecar storage destination type (local, s3)"},
			{Name: "sidecar_location", Kind: vec.KindString, Description: "Local sidecar directory or s3:// shadow prefix URI"},
			{Name: "ack_mode", Kind: vec.KindString, Description: "Durability acknowledgement mode (manifest, sidecar)"},
			{Name: "workers", Kind: vec.KindInt, Description: "Configured concurrent indexing worker count"},
			{Name: "in_flight", Kind: vec.KindInt, Description: "Currently executing Parquet indexing tasks"},
			{Name: "pending_manifest_entries", Kind: vec.KindInt, Description: "Published sidecars buffered awaiting manifest flush"},
			{Name: "manifest_epoch", Kind: vec.KindInt, Description: "Latest LXSM v1 sidecar manifest epoch"},
			{Name: "total_lag", Kind: vec.KindInt, Description: "Total partition lag or approximate SQS queue depth"},
			{Name: "files_indexed", Kind: vec.KindInt, Description: "Total Parquet files newly indexed"},
			{Name: "files_skipped_existing", Kind: vec.KindInt, Description: "Total Parquet files skipped via manifest match"},
			{Name: "files_raced_412", Kind: vec.KindInt, Description: "Total conditional PUT 412 idempotent wins"},
			{Name: "files_ignored", Kind: vec.KindInt, Description: "Total filtered non-Parquet, zero-byte, or delete events"},
			{Name: "files_missing", Kind: vec.KindInt, Description: "Total source objects missing (404) at index time"},
			{Name: "files_failed", Kind: vec.KindInt, Description: "Total failed file indexing attempts"},
			{Name: "files_dlq", Kind: vec.KindInt, Description: "Total poison-pill files routed to DLQ"},
			{Name: "started_at", Kind: vec.KindInt, Timestamp: true, Nullable: true, Description: "Worker start timestamp"},
			{Name: "last_manifest_flush_at", Kind: vec.KindInt, Timestamp: true, Nullable: true, Description: "Timestamp of most recent LXSM v1 manifest flush"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			nameFilter := ExtractStringFilter(req.Prune, "name")
			stateFilter := ExtractStringFilter(req.Prune, "state")
			qTypeFilter := ExtractStringFilter(req.Prune, "queue_type")
			originFilter := ExtractStringFilter(req.Prune, "origin")
			if nameFilter.Impossible() || stateFilter.Impossible() || qTypeFilter.Impossible() || originFilter.Impossible() {
				return nil
			}
			wantEnTrue, wantEnFalse := ExtractBoolFilter(req.Prune, "enabled")
			if !wantEnTrue && !wantEnFalse {
				return nil
			}

			snaps := src.lakeIndexers()
			if len(snaps) == 0 {
				return nil
			}

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for i := range snaps {
				s := &snaps[i]
				if !nameFilter.Matches(s.Name) ||
					!stateFilter.Matches(string(s.State)) ||
					!qTypeFilter.Matches(s.Queue.Type) ||
					!originFilter.Matches(string(s.Origin)) {
					continue
				}
				if (s.Enabled && !wantEnTrue) || (!s.Enabled && !wantEnFalse) {
					continue
				}

				b.PutString(0, s.Name)
				b.PutString(1, string(s.Origin))
				b.PutBool(2, s.Enabled)
				b.PutString(3, string(s.State))
				b.PutString(4, s.Queue.Type)
				b.PutString(5, s.Source.Bucket)
				b.PutString(6, s.Source.Prefix)
				b.PutString(7, s.SidecarStore.Type)
				b.PutString(8, formatSidecarLocation(s.SidecarStore))
				b.PutString(9, s.Options.AckMode)
				b.PutInt(10, int64(s.Options.Workers))
				b.PutInt(11, s.Runtime.InFlight)
				b.PutInt(12, int64(s.Runtime.PendingManifestEntries))
				b.PutInt(13, int64(s.Runtime.ManifestEpoch))
				b.PutInt(14, s.Runtime.TotalLag)
				b.PutInt(15, s.Runtime.FilesIndexed)
				b.PutInt(16, s.Runtime.FilesSkippedExisting)
				b.PutInt(17, s.Runtime.FilesRaced412)
				b.PutInt(18, s.Runtime.FilesIgnored)
				b.PutInt(19, s.Runtime.FilesMissing)
				b.PutInt(20, s.Runtime.FilesFailed)
				b.PutInt(21, s.Runtime.FilesDLQ)
				if s.Runtime.StartedAt != nil {
					b.PutTimestamp(22, *s.Runtime.StartedAt)
				}
				if s.Runtime.LastManifestFlushAt != nil {
					b.PutTimestamp(23, *s.Runtime.LastManifestFlushAt)
				}

				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func formatSidecarLocation(st indexer.WorkerSidecarStoreView) string {
	if st.Type == "local" {
		return st.Dir
	}
	if st.Bucket == "" {
		return ""
	}
	pfx := strings.TrimPrefix(st.Prefix, "/")
	if pfx == "" {
		return "s3://" + st.Bucket
	}

	return "s3://" + st.Bucket + "/" + pfx
}

func lakeIndexerOffsetsSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "lake_indexer_offsets",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Per-partition Kafka consumer offsets and lag for Lake Indexer workers",
		Columns: []ColumnSpec{
			{Name: "indexer", Kind: vec.KindString, Description: "Indexer worker name"},
			{Name: "topic", Kind: vec.KindString, Description: "Kafka topic name"},
			{Name: "group_id", Kind: vec.KindString, Description: "Kafka consumer group ID"},
			{Name: "partition", Kind: vec.KindInt, Description: "Kafka partition ID"},
			{Name: "committed_offset", Kind: vec.KindInt, Description: "Highest contiguously committed Kafka offset"},
			{Name: "high_watermark", Kind: vec.KindInt, Description: "Latest known partition high-watermark offset"},
			{Name: "lag", Kind: vec.KindInt, Description: "Uncommitted record lag on this partition"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			idxFilter := ExtractStringFilter(req.Prune, "indexer")
			topicFilter := ExtractStringFilter(req.Prune, "topic")
			if idxFilter.Impossible() || topicFilter.Impossible() {
				return nil
			}

			snaps := src.lakeIndexers()
			if len(snaps) == 0 {
				return nil
			}

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for i := range snaps {
				s := &snaps[i]
				if !idxFilter.Matches(s.Name) {
					continue
				}
				for _, p := range s.Runtime.Partitions {
					topic := p.Topic
					if topic == "" {
						topic = s.Queue.Topic
					}
					if !topicFilter.Matches(topic) {
						continue
					}
					grp := p.GroupID
					if grp == "" {
						grp = s.Queue.GroupID
					}

					b.PutString(0, s.Name)
					b.PutString(1, topic)
					b.PutString(2, grp)
					b.PutInt(3, int64(p.Partition))
					b.PutInt(4, p.CommittedOffset)
					b.PutInt(5, p.HighWatermark)
					b.PutInt(6, p.Lag)
					if err := b.EndRow(ctx); err != nil {
						return err
					}
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func lakeIndexerErrorsSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "lake_indexer_errors",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Recent indexing, retry, and Dead Letter Queue errors across Lake Indexer workers",
		Columns: []ColumnSpec{
			{Name: "ts", Kind: vec.KindInt, Timestamp: true, Description: "Error timestamp"},
			{Name: "indexer", Kind: vec.KindString, Description: "Indexer worker name"},
			{Name: "source_uri", Kind: vec.KindString, Description: "Source Parquet object URI"},
			{Name: "attempts", Kind: vec.KindInt, Description: "Delivery attempt number"},
			{Name: "action", Kind: vec.KindString, Description: "Recovery or DLQ action taken"},
			{Name: "error", Kind: vec.KindString, Description: "Error message"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			idxFilter := ExtractStringFilter(req.Prune, "indexer")
			actionFilter := ExtractStringFilter(req.Prune, "action")
			if idxFilter.Impossible() || actionFilter.Impossible() {
				return nil
			}

			snaps := src.lakeIndexers()
			if len(snaps) == 0 {
				return nil
			}

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for i := range snaps {
				s := &snaps[i]
				if !idxFilter.Matches(s.Name) {
					continue
				}
				for _, e := range s.Runtime.RecentErrors {
					if !actionFilter.Matches(e.Action) {
						continue
					}
					b.PutTimestamp(0, e.TS)
					b.PutString(1, s.Name)
					b.PutString(2, e.SourceURI)
					b.PutInt(3, int64(e.Attempts))
					b.PutString(4, e.Action)
					b.PutString(5, e.Error)
					if err := b.EndRow(ctx); err != nil {
						return err
					}
				}
			}

			return b.Flush()
		}),
	}

	return spec
}
