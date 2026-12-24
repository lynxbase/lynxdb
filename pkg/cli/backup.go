package cli

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/output"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/colstore/backup"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

func newBackupCmd() *cobra.Command {
	var (
		indexes        []string
		backupID       string
		concurrency    int
		bandwidthLimit string
		noSync         bool
		includeConfig  bool
		async          bool
		timeout        time.Duration
		endpoint       string
		region         string
		forcePathStyle bool
	)

	cmd := &cobra.Command{
		Use:   "backup <target>",
		Short: "Create, list, or verify online backups",
		Long: `Create an online consistent backup to a local directory or s3://bucket/prefix,
list existing backups, or run offline checksum verification.`,
		Example: `  lynxdb backup /mnt/backups/lynxdb
  lynxdb backup s3://my-bucket/lynxdb-backups --index web,api
  lynxdb backup verify /mnt/backups/lynxdb
  lynxdb backup list s3://my-bucket/lynxdb-backups`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if timeout < 0 {
				return usageError("--timeout cannot be negative")
			}
			syncBefore := !noSync
			req := client.BackupRequest{
				Target:         args[0],
				Indexes:        splitIndexArgs(indexes),
				BackupID:       backupID,
				SyncBeforePin:  &syncBefore,
				Concurrency:    concurrency,
				BandwidthLimit: bandwidthLimit,
				IncludeConfig:  includeConfig,
				Async:          async,
				Endpoint:       endpoint,
				Region:         region,
				ForcePathStyle: forcePathStyle,
			}
			c := newAPIClient(client.WithTimeout(timeout))
			if async {
				job, err := c.StartBackupJob(cmd.Context(), req)
				if err != nil {
					return err
				}
				if !humanOutputActive() {
					return printJSON(job)
				}
				fmt.Printf("Backup job %s started (%s)\n", job.JobID, job.Status)
				return nil
			}
			sum, err := c.CreateBackup(cmd.Context(), req)
			if err != nil {
				return err
			}
			if !humanOutputActive() {
				return printJSON(sum)
			}
			return renderBackupSummary(sum)
		},
	}

	cmd.Flags().StringSliceVar(&indexes, "index", nil, "Index name(s) to back up (comma-separated or repeated; empty = all)")
	cmd.Flags().StringVar(&backupID, "backup-id", "", "Explicit backup ID (defaults to monotonic ULID)")
	cmd.Flags().IntVar(&concurrency, "concurrency", backup.DefaultConcurrency, "Concurrent part copy workers")
	cmd.Flags().StringVar(&bandwidthLimit, "bandwidth-limit", "", "Throttle backup transfer bandwidth (e.g. 200MB)")
	cmd.Flags().BoolVar(&noSync, "no-sync", false, "Skip flushing buffered rows before pinning snapshot")
	cmd.Flags().BoolVar(&includeConfig, "include-config", false, "Opt-in export of auth keys, TLS certs, and config.yaml")
	cmd.Flags().BoolVar(&async, "async", false, "Start backup asynchronously and return job ID")
	cmd.Flags().DurationVar(&timeout, "timeout", 0, "Maximum time to wait for the server (0 = no timeout)")
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "S3-compatible endpoint override")
	cmd.Flags().StringVar(&region, "region", "", "S3 region override")
	cmd.Flags().BoolVar(&forcePathStyle, "force-path-style", false, "Use S3 path-style addressing")

	cmd.AddCommand(newBackupVerifyCmd(), newBackupListCmd())
	return cmd
}

func newBackupVerifyCmd() *cobra.Command {
	var (
		backupID       string
		concurrency    int
		endpoint       string
		region         string
		forcePathStyle bool
		anonymous      bool
	)
	cmd := &cobra.Command{
		Use:     "verify <target>",
		Short:   "Verify backup integrity offline without a running server",
		Example: "  lynxdb backup verify /mnt/backups/lynxdb\n  lynxdb backup verify s3://my-bucket/lynxdb --backup-id 01J...",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			tgt, err := backup.ParseTarget(args[0])
			if err != nil {
				return usageError(err.Error())
			}
			if tgt.S3Prefix != "" {
				tgt.S3Config = &s3.Config{
					URI:            tgt.S3Prefix,
					Endpoint:       endpoint,
					Region:         region,
					ForcePathStyle: forcePathStyle,
					Anonymous:      anonymous,
				}
			}
			res, err := backup.Verify(cmd.Context(), tgt, backup.VerifyOptions{
				BackupID:    backupID,
				Concurrency: concurrency,
			}, nil)
			if err != nil {
				return err
			}
			if !humanOutputActive() {
				return printJSON(res)
			}
			cols := []output.Column{
				{Key: "name", Header: "INDEX"},
				{Key: "parts", Header: "PARTS"},
				{Key: "events", Header: "EVENTS"},
				{Key: "bytes", Header: "BYTES"},
				{Key: "first_event", Header: "FIRST"},
				{Key: "last_event", Header: "LAST"},
			}
			rows := make([][]any, 0, len(res.Indexes))
			for _, ix := range res.Indexes {
				first, last := "", ""
				if !ix.FirstEvent.IsZero() {
					first = ix.FirstEvent.UTC().Format(time.RFC3339)
				}
				if !ix.LastEvent.IsZero() {
					last = ix.LastEvent.UTC().Format(time.RFC3339)
				}
				rows = append(rows, []any{ix.Name, ix.Parts, ix.Events, ix.Bytes, first, last})
			}
			if err := renderTabular(os.Stdout, cols, rows, ui.Stdout); err != nil {
				return err
			}
			fmt.Printf("\nVerified backup %s (%d parts, %s, %dms)\n",
				res.BackupID, res.Parts, formatBytes(res.Bytes), res.DurationMS)
			return nil
		},
	}
	cmd.Flags().StringVar(&backupID, "backup-id", "", "Backup ID to verify (defaults to latest complete)")
	cmd.Flags().IntVar(&concurrency, "concurrency", backup.DefaultConcurrency, "Concurrent verification workers")
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "S3-compatible endpoint override")
	cmd.Flags().StringVar(&region, "region", "", "S3 region override")
	cmd.Flags().BoolVar(&forcePathStyle, "force-path-style", false, "Use S3 path-style addressing")
	cmd.Flags().BoolVar(&anonymous, "anonymous", false, "Use unsigned anonymous S3 requests")
	return cmd
}

func newBackupListCmd() *cobra.Command {
	var (
		endpoint       string
		region         string
		forcePathStyle bool
	)
	cmd := &cobra.Command{
		Use:     "list [target]",
		Short:   "List complete backups and recent backup/restore jobs",
		Example: "  lynxdb backup list /mnt/backups/lynxdb",
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			target := ""
			if len(args) == 1 {
				target = args[0]
			}
			resp, err := apiClient().ListBackups(cmd.Context(), target, endpoint, region, forcePathStyle)
			if err != nil {
				return err
			}
			if !humanOutputActive() {
				return printJSON(resp)
			}
			cols := []output.Column{
				{Key: "backup_id", Header: "BACKUP_ID"},
				{Key: "created_at", Header: "CREATED_AT"},
				{Key: "indexes", Header: "INDEXES"},
				{Key: "parts_copied", Header: "COPIED"},
				{Key: "parts_reused", Header: "REUSED"},
				{Key: "bytes_copied", Header: "BYTES_COPIED"},
			}
			rows := make([][]any, 0, len(resp.Backups))
			for _, b := range resp.Backups {
				rows = append(rows, []any{
					b.BackupID,
					b.CreatedAt.UTC().Format(time.RFC3339),
					len(b.Indexes),
					b.PartsCopied,
					b.PartsReused,
					b.BytesCopied,
				})
			}
			return renderTabular(os.Stdout, cols, rows, ui.Stdout)
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "S3-compatible endpoint override")
	cmd.Flags().StringVar(&region, "region", "", "S3 region override")
	cmd.Flags().BoolVar(&forcePathStyle, "force-path-style", false, "Use S3 path-style addressing")
	return cmd
}

func newRestoreCmd() *cobra.Command {
	var (
		backupID       string
		indexes        []string
		asName         string
		concurrency    int
		bandwidthLimit string
		async          bool
		timeout        time.Duration
		endpoint       string
		region         string
		forcePathStyle bool
	)
	cmd := &cobra.Command{
		Use:   "restore <source>",
		Short: "Restore one or all indexes from a backup into a running server",
		Example: `  lynxdb restore /mnt/backups/lynxdb
  lynxdb restore s3://my-bucket/lynxdb --index web --as web-restored`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if timeout < 0 {
				return usageError("--timeout cannot be negative")
			}
			req := client.RestoreRequest{
				Source:         args[0],
				BackupID:       backupID,
				Indexes:        splitIndexArgs(indexes),
				As:             asName,
				Concurrency:    concurrency,
				BandwidthLimit: bandwidthLimit,
				Async:          async,
				Endpoint:       endpoint,
				Region:         region,
				ForcePathStyle: forcePathStyle,
			}
			c := newAPIClient(client.WithTimeout(timeout))
			if async {
				job, err := c.StartRestoreJob(cmd.Context(), req)
				if err != nil {
					return err
				}
				if !humanOutputActive() {
					return printJSON(job)
				}
				fmt.Printf("Restore job %s started (%s)\n", job.JobID, job.Status)
				return nil
			}
			sum, err := c.Restore(cmd.Context(), req)
			if err != nil {
				return err
			}
			if !humanOutputActive() {
				return printJSON(sum)
			}
			cols := []output.Column{
				{Key: "name", Header: "INDEX"},
				{Key: "parts", Header: "PARTS"},
				{Key: "events", Header: "EVENTS"},
				{Key: "bytes", Header: "BYTES"},
			}
			rows := make([][]any, 0, len(sum.Indexes))
			for _, ix := range sum.Indexes {
				rows = append(rows, []any{ix.Name, ix.Parts, ix.Events, ix.Bytes})
			}
			if err := renderTabular(os.Stdout, cols, rows, ui.Stdout); err != nil {
				return err
			}
			fmt.Printf("\nRestored backup %s (%d parts, %s, %dms)\n",
				sum.BackupID, sum.PartsRestored, formatBytes(sum.BytesRestored), sum.DurationMS)
			return nil
		},
	}
	cmd.Flags().StringVar(&backupID, "backup-id", "", "Backup ID to restore (defaults to latest complete)")
	cmd.Flags().StringSliceVar(&indexes, "index", nil, "Index name(s) to restore (empty = all)")
	cmd.Flags().StringVar(&asName, "as", "", "Restore a single index under a new name")
	cmd.Flags().IntVar(&concurrency, "concurrency", backup.DefaultConcurrency, "Concurrent restore workers")
	cmd.Flags().StringVar(&bandwidthLimit, "bandwidth-limit", "", "Throttle restore transfer bandwidth (e.g. 200MB)")
	cmd.Flags().BoolVar(&async, "async", false, "Start restore asynchronously and return job ID")
	cmd.Flags().DurationVar(&timeout, "timeout", 0, "Maximum time to wait for the server (0 = no timeout)")
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "S3-compatible endpoint override")
	cmd.Flags().StringVar(&region, "region", "", "S3 region override")
	cmd.Flags().BoolVar(&forcePathStyle, "force-path-style", false, "Use S3 path-style addressing")
	return cmd
}

func renderBackupSummary(sum *backup.Summary) error {
	cols := []output.Column{
		{Key: "name", Header: "INDEX"},
		{Key: "parts", Header: "PARTS"},
		{Key: "events", Header: "EVENTS"},
		{Key: "bytes", Header: "BYTES"},
	}
	rows := make([][]any, 0, len(sum.Indexes))
	for _, ix := range sum.Indexes {
		rows = append(rows, []any{ix.Name, ix.Parts, ix.Events, ix.Bytes})
	}
	if err := renderTabular(os.Stdout, cols, rows, ui.Stdout); err != nil {
		return err
	}
	fmt.Printf("\nBackup %s complete (copied %d parts / %s, reused %d parts / %s, %dms)\n",
		sum.BackupID, sum.PartsCopied, formatBytes(sum.BytesCopied),
		sum.PartsReused, formatBytes(sum.BytesReused), sum.DurationMS)
	return nil
}

func splitIndexArgs(raw []string) []string {
	var out []string
	for _, item := range raw {
		for _, part := range strings.Split(item, ",") {
			if s := strings.TrimSpace(part); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}
