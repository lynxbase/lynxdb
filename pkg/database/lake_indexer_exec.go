package database

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var (
	// ErrLakeIndexerForbidden is returned when a non-admin caller executes a
	// mutating Lake Indexer SQL DDL or SYSTEM lifecycle command.
	ErrLakeIndexerForbidden = errors.New("lake indexer mutations require admin scope")
	// ErrLakeIndexerUnavailable is returned when LakeIndexerManager is not attached.
	ErrLakeIndexerUnavailable = errors.New("lake indexer manager is not configured")
)

func buildLakeIndexerConfigFromSQL(name string, s sql.LakeIndexerCreateSpec) (config.LakeIndexerConfig, error) {
	enabled := true
	cfg := config.LakeIndexerConfig{
		Name:    name,
		Enabled: &enabled,
		Queue: config.LakeQueueConfig{
			Type: s.QueueType,
		},
		Source: config.LakeSourceConfig{
			Bucket:          s.SourceBucket,
			Prefix:          s.SourcePrefix,
			Region:          s.SourceRegion,
			Endpoint:        s.SourceEndpoint,
			ForcePathStyle:  s.SourceForcePathStyle,
			Anonymous:       s.SourceAnonymous,
			Credentials:     s.SourceCredentials,
			AccessKeyID:     s.SourceAccessKeyID,
			SecretAccessKey: s.SourceSecretKey,
			SessionToken:    s.SourceSessionToken,
		},
		SidecarStore: config.LakeSidecarStoreConfig{
			Type: s.SidecarStoreType,
		},
	}

	switch s.QueueType {
	case "kafka":
		cfg.Queue.Kafka = &config.LakeKafkaQueueConfig{
			Brokers:               slices.Clone(s.Brokers),
			Topic:                 s.Topic,
			GroupID:               s.GroupID,
			Format:                s.QueueFormat,
			StartOffset:           s.StartOffset,
			DLQTopic:              s.DLQTopic,
			MaxDeliveryAttempts:   s.MaxDeliveryAttempts,
			Credentials:           s.QueueCredentials,
			SASLMechanism:         s.SASLMechanism,
			SASLUsername:          s.SASLUsername,
			SASLPassword:          s.SASLPassword,
			TLSEnabled:            s.TLSEnabled,
			TLSCAFile:             s.TLSCAFile,
			TLSCertFile:           s.TLSCertFile,
			TLSKeyFile:            s.TLSKeyFile,
			TLSInsecureSkipVerify: s.TLSInsecureSkipVerify,
			TLSKeyPEM:             s.TLSKeyPEM,
		}
	case "sqs":
		cfg.Queue.SQS = &config.LakeSQSQueueConfig{
			QueueURL:            s.QueueURL,
			Region:              s.QueueRegion,
			Endpoint:            s.QueueEndpoint,
			Format:              s.QueueFormat,
			WaitTime:            config.Duration(s.WaitTime),
			VisibilityTimeout:   config.Duration(s.VisibilityTimeout),
			HeartbeatInterval:   config.Duration(s.HeartbeatInterval),
			MaxLeaseDuration:    config.Duration(s.MaxLeaseDuration),
			MaxDeliveryAttempts: s.MaxDeliveryAttempts,
			Anonymous:           s.QueueAnonymous,
			Credentials:         s.QueueCredentials,
			AccessKeyID:         s.QueueAccessKeyID,
			SecretAccessKey:     s.QueueSecretKey,
			SessionToken:        s.QueueSessionToken,
		}
	}

	switch s.SidecarStoreType {
	case "local":
		cfg.SidecarStore.Local = &config.LakeLocalSidecarStoreConfig{
			Dir: s.LocalDir,
		}
	case "s3":
		cfg.SidecarStore.S3 = &config.LakeS3SidecarStoreConfig{
			Bucket:          s.SidecarBucket,
			Prefix:          s.SidecarPrefix,
			Region:          s.SidecarRegion,
			Endpoint:        s.SidecarEndpoint,
			ForcePathStyle:  s.SidecarForcePathStyle,
			Anonymous:       s.SidecarAnonymous,
			Credentials:     s.SidecarCredentials,
			AccessKeyID:     s.SidecarAccessKeyID,
			SecretAccessKey: s.SidecarSecretKey,
			SessionToken:    s.SidecarSessionToken,
		}
	}

	if err := applyLakeIndexerSettings(&cfg, s.Settings); err != nil {
		return config.LakeIndexerConfig{}, err
	}

	return cfg, nil
}

func applyLakeIndexerSettings(cfg *config.LakeIndexerConfig, settings []sql.LakeIndexerSetting) error {
	for _, st := range settings {
		switch st.Key {
		case "enabled":
			b := st.Bool
			cfg.Enabled = &b
		case "workers":
			cfg.Options.Workers = int(st.Int)
		case "max_memory":
			cfg.Options.MaxMemory = config.ByteSize(st.Int)
		case "max_overhead":
			cfg.Options.MaxOverhead = st.Float
		case "vblock_rows":
			cfg.Options.VBlockRows = uint32(st.Int)
		case "puffin":
			cfg.Options.Puffin = st.Bool
		case "binary_as_string":
			cfg.Options.BinaryAsString = st.Bool
		case "time_fields":
			cfg.Options.TimeFields = slices.Clone(st.Strs)
		case "ack_mode":
			cfg.Options.AckMode = st.Str
		case "manifest_flush_every":
			cfg.Options.ManifestFlushEvery = int(st.Int)
		case "manifest_flush_interval":
			cfg.Options.ManifestFlushInterval = config.Duration(st.Int)
		case "stale_source_retries":
			cfg.Options.StaleSourceRetries = int(st.Int)
		case "dlq_topic", "queue.dlq_topic":
			if cfg.Queue.Kafka == nil {
				return fmt.Errorf("dlq_topic is only supported on kafka lake indexers")
			}
			cfg.Queue.Kafka.DLQTopic = st.Str
		case "credentials", "queue.credentials":
			if cfg.Queue.Kafka != nil {
				cfg.Queue.Kafka.Credentials = st.Str
			} else if cfg.Queue.SQS != nil {
				cfg.Queue.SQS.Credentials = st.Str
			}
		case "source.credentials":
			cfg.Source.Credentials = st.Str
		case "visibility_timeout":
			if cfg.Queue.SQS == nil {
				return fmt.Errorf("visibility_timeout is only supported on sqs lake indexers")
			}
			cfg.Queue.SQS.VisibilityTimeout = config.Duration(st.Int)
		case "heartbeat_interval":
			if cfg.Queue.SQS == nil {
				return fmt.Errorf("heartbeat_interval is only supported on sqs lake indexers")
			}
			cfg.Queue.SQS.HeartbeatInterval = config.Duration(st.Int)
		case "max_lease_duration":
			if cfg.Queue.SQS == nil {
				return fmt.Errorf("max_lease_duration is only supported on sqs lake indexers")
			}
			cfg.Queue.SQS.MaxLeaseDuration = config.Duration(st.Int)
		case "wait_time":
			if cfg.Queue.SQS == nil {
				return fmt.Errorf("wait_time is only supported on sqs lake indexers")
			}
			cfg.Queue.SQS.WaitTime = config.Duration(st.Int)
		case "max_delivery_attempts":
			if cfg.Queue.Kafka != nil {
				cfg.Queue.Kafka.MaxDeliveryAttempts = int(st.Int)
			} else if cfg.Queue.SQS != nil {
				cfg.Queue.SQS.MaxDeliveryAttempts = int(st.Int)
			}
		default:
			return fmt.Errorf("unknown lake indexer setting %q", st.Key)
		}
	}

	return nil
}

func (db *DB) execLakeIndexerOp(
	ctx context.Context,
	op *sql.LakeIndexerOp,
) (*exec.Result, ir.Schema, []string, error) {
	if op.IsMutation() {
		if p := auth.PrincipalFromContext(ctx); p != nil && !p.IsRoot && !p.Allows(auth.ScopeAdmin) {
			return nil, ir.Schema{}, nil, ErrLakeIndexerForbidden
		}
	}

	mgr := db.LakeIndexerManager()

	switch op.Kind {
	case sql.LakeIndexerOpShow:
		schema := ir.ClosedSchema(
			ir.Column{Name: "name", Type: ir.String},
			ir.Column{Name: "origin", Type: ir.String},
			ir.Column{Name: "queue_type", Type: ir.String},
			ir.Column{Name: "state", Type: ir.String},
			ir.Column{Name: "in_flight", Type: ir.Int},
			ir.Column{Name: "total_lag", Type: ir.Int},
			ir.Column{Name: "files_indexed", Type: ir.Int},
			ir.Column{Name: "files_dlq", Type: ir.Int},
			ir.Column{Name: "manifest_epoch", Type: ir.Int},
		)
		cols := schema.Names()
		var snaps []indexer.WorkerSnapshot
		if mgr != nil {
			snaps = mgr.List()
		}
		if op.Like != "" && len(snaps) > 0 {
			filtered := snaps[:0]
			for i := range snaps {
				if matchSQLLikePattern(snaps[i].Name, op.Like) {
					filtered = append(filtered, snaps[i])
				}
			}
			snaps = filtered
		}
		n := len(snaps)
		cName := make([]exec.Value, n)
		cOrigin := make([]exec.Value, n)
		cQType := make([]exec.Value, n)
		cState := make([]exec.Value, n)
		cInflight := make([]exec.Value, n)
		cLag := make([]exec.Value, n)
		cIndexed := make([]exec.Value, n)
		cDLQ := make([]exec.Value, n)
		cEpoch := make([]exec.Value, n)
		for i := range snaps {
			s := &snaps[i]
			cName[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(s.Name)}
			cOrigin[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(s.Origin)}
			cQType[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(s.Queue.Type)}
			cState[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(s.State)}
			cInflight[i] = exec.Value{Kind: vec.KindInt, Int: s.Runtime.InFlight}
			cLag[i] = exec.Value{Kind: vec.KindInt, Int: s.Runtime.TotalLag}
			cIndexed[i] = exec.Value{Kind: vec.KindInt, Int: s.Runtime.FilesIndexed}
			cDLQ[i] = exec.Value{Kind: vec.KindInt, Int: s.Runtime.FilesDLQ}
			cEpoch[i] = exec.Value{Kind: vec.KindInt, Int: int64(s.Runtime.ManifestEpoch)}
		}
		tbl := &exec.Result{
			Columns: []exec.Column{
				exec.NewColumn("name", false, cName),
				exec.NewColumn("origin", false, cOrigin),
				exec.NewColumn("queue_type", false, cQType),
				exec.NewColumn("state", false, cState),
				exec.NewColumn("in_flight", false, cInflight),
				exec.NewColumn("total_lag", false, cLag),
				exec.NewColumn("files_indexed", false, cIndexed),
				exec.NewColumn("files_dlq", false, cDLQ),
				exec.NewColumn("manifest_epoch", false, cEpoch),
			},
			Rows: n,
		}

		return tbl, schema, cols, nil

	case sql.LakeIndexerOpShowCreate:
		if mgr == nil {
			return nil, ir.Schema{}, nil, ErrLakeIndexerUnavailable
		}
		stmtStr, err := mgr.ShowCreateSQL(op.Name)
		if err != nil {
			return nil, ir.Schema{}, nil, err
		}
		schema := ir.ClosedSchema(ir.Column{Name: "statement", Type: ir.String})
		tbl := &exec.Result{
			Columns: []exec.Column{
				exec.NewColumn("statement", false, []exec.Value{
					{Kind: vec.KindString, Bytes: []byte(stmtStr)},
				}),
			},
			Rows: 1,
		}

		return tbl, schema, schema.Names(), nil

	case sql.LakeIndexerOpCreate:
		if mgr == nil {
			return nil, ir.Schema{}, nil, ErrLakeIndexerUnavailable
		}
		cfg, err := buildLakeIndexerConfigFromSQL(op.Name, op.Create)
		if err != nil {
			return nil, ir.Schema{}, nil, fmt.Errorf("%w: %w", indexer.ErrInvalidIndexer, err)
		}
		snap, _, err := mgr.CreateDynamic(ctx, cfg, op.OrReplace, op.IfNotExists)
		if err != nil {
			return nil, ir.Schema{}, nil, err
		}

		return buildLakeMutationTable(op.Name, string(snap.State))

	case sql.LakeIndexerOpAlter:
		if mgr == nil {
			return nil, ir.Schema{}, nil, ErrLakeIndexerUnavailable
		}
		snap, err := mgr.AlterDynamic(ctx, op.Name, func(cfg *config.LakeIndexerConfig) error {
			return applyLakeIndexerSettings(cfg, op.Alter)
		})
		if err != nil {
			return nil, ir.Schema{}, nil, err
		}

		return buildLakeMutationTable(op.Name, string(snap.State))

	case sql.LakeIndexerOpDrop:
		if mgr == nil {
			return nil, ir.Schema{}, nil, ErrLakeIndexerUnavailable
		}
		if err := mgr.DeleteDynamic(ctx, op.Name, op.IfExists); err != nil {
			return nil, ir.Schema{}, nil, err
		}

		return buildLakeMutationTable(op.Name, "dropped")

	case sql.LakeIndexerOpPause:
		if mgr == nil {
			return nil, ir.Schema{}, nil, ErrLakeIndexerUnavailable
		}
		snap, err := mgr.Pause(op.Name)
		if err != nil {
			return nil, ir.Schema{}, nil, err
		}

		return buildLakeMutationTable(op.Name, string(snap.State))

	case sql.LakeIndexerOpResume:
		if mgr == nil {
			return nil, ir.Schema{}, nil, ErrLakeIndexerUnavailable
		}
		snap, err := mgr.Resume(op.Name)
		if err != nil {
			return nil, ir.Schema{}, nil, err
		}

		return buildLakeMutationTable(op.Name, string(snap.State))

	case sql.LakeIndexerOpFlush:
		if mgr == nil {
			return nil, ir.Schema{}, nil, ErrLakeIndexerUnavailable
		}
		if _, err := mgr.Flush(ctx, op.Name); err != nil {
			return nil, ir.Schema{}, nil, err
		}

		return buildLakeMutationTable(op.Name, "flushed")

	case sql.LakeIndexerOpBackfill:
		if mgr == nil {
			return nil, ir.Schema{}, nil, ErrLakeIndexerUnavailable
		}
		sum, err := mgr.Backfill(ctx, op.Name)
		if err != nil {
			return nil, ir.Schema{}, nil, err
		}
		schema := ir.ClosedSchema(
			ir.Column{Name: "indexer", Type: ir.String},
			ir.Column{Name: "status", Type: ir.String},
			ir.Column{Name: "files_scanned", Type: ir.Int},
			ir.Column{Name: "files_indexed", Type: ir.Int},
			ir.Column{Name: "files_skipped_existing", Type: ir.Int},
			ir.Column{Name: "files_failed", Type: ir.Int},
		)
		var scanned, indexed, skipped, failed int64
		if sum != nil {
			scanned = sum.FilesScanned
			indexed = sum.FilesIndexed
			skipped = sum.FilesSkippedExisting
			failed = sum.FilesFailed
		}
		tbl := &exec.Result{
			Columns: []exec.Column{
				exec.NewColumn("indexer", false, []exec.Value{{Kind: vec.KindString, Bytes: []byte(op.Name)}}),
				exec.NewColumn("status", false, []exec.Value{{Kind: vec.KindString, Bytes: []byte("completed")}}),
				exec.NewColumn("files_scanned", false, []exec.Value{{Kind: vec.KindInt, Int: scanned}}),
				exec.NewColumn("files_indexed", false, []exec.Value{{Kind: vec.KindInt, Int: indexed}}),
				exec.NewColumn("files_skipped_existing", false, []exec.Value{{Kind: vec.KindInt, Int: skipped}}),
				exec.NewColumn("files_failed", false, []exec.Value{{Kind: vec.KindInt, Int: failed}}),
			},
			Rows: 1,
		}

		return tbl, schema, schema.Names(), nil

	default:
		return nil, ir.Schema{}, nil, errors.New("unknown lake indexer SQL operation")
	}
}

func buildLakeMutationTable(name, status string) (*exec.Result, ir.Schema, []string, error) {
	schema := ir.ClosedSchema(
		ir.Column{Name: "indexer", Type: ir.String},
		ir.Column{Name: "status", Type: ir.String},
	)
	tbl := &exec.Result{
		Columns: []exec.Column{
			exec.NewColumn("indexer", false, []exec.Value{{Kind: vec.KindString, Bytes: []byte(name)}}),
			exec.NewColumn("status", false, []exec.Value{{Kind: vec.KindString, Bytes: []byte(status)}}),
		},
		Rows: 1,
	}

	return tbl, schema, schema.Names(), nil
}

func matchSQLLikePattern(s, pattern string) bool {
	si, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		switch {
		case pi < len(pattern) && (pattern[pi] == '_' || pattern[pi] == s[si]):
			si++
			pi++
		case pi < len(pattern) && pattern[pi] == '%':
			starIdx = pi
			matchIdx = si
			pi++
		case starIdx != -1:
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		default:
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '%' {
		pi++
	}

	return pi == len(pattern)
}
