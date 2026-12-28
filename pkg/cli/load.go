package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/load"
)

func newLoadCmd() *cobra.Command {
	var (
		index          string
		format         string
		compression    string
		binaryAsString bool
		delimiter      string
		cores          int
		resume         bool
		force          bool
		checkpointRGs  int
		s3Endpoint     string
		s3Region       string
		anonymous      bool
		follow         bool
		cancelOnExit   bool
	)

	cmd := &cobra.Command{
		Use:   "load <source...>",
		Short: "Load files directly on the server from local paths, S3, or HTTPS",
		Long: `Submit a server-side load job so the LynxDB server reads Parquet, NDJSON, JSON,
CSV, Elasticsearch bulk, or raw text files (plain, .gz, or .zst) directly from
local paths, S3 buckets/globs, or HTTPS URLs without client HTTP spooling.`,
		Example: `  lynxdb load 's3://archive/otel/*.parquet' --index otel_logs --resume --follow
  lynxdb load '/mnt/data/logs/*.ndjson.zst' --index app_logs --follow
  lynxdb load https://public-pme.s3.eu-west-3.amazonaws.com/text_bench/part_000.parquet --index otel --follow`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			resumeVal := resume
			spec := load.SourceSpec{
				Sources:        args,
				Index:          index,
				Format:         format,
				Compression:    compression,
				BinaryAsString: binaryAsString,
				Delimiter:      delimiter,
				Cores:          cores,
				Resume:         &resumeVal,
				Force:          force,
				CheckpointRGs:  checkpointRGs,
				S3Endpoint:     s3Endpoint,
				S3Region:       s3Region,
				Anonymous:      anonymous,
			}
			return runServerLoad(cmd, spec, follow, cancelOnExit)
		},
	}

	cmd.Flags().StringVar(&index, "index", "main", "target index name")
	cmd.Flags().StringVar(&format, "format", "auto", "input format: auto, parquet, ndjson, json, csv, esbulk, text")
	cmd.Flags().StringVar(&compression, "compression", "auto", "compression: auto, none, gzip, zstd")
	cmd.Flags().BoolVar(&binaryAsString, "binary-as-string", false, "read unannotated Parquet binary columns as UTF-8 text")
	cmd.Flags().StringVar(&delimiter, "delimiter", "", "field delimiter for CSV input (default comma)")
	cmd.Flags().IntVar(&cores, "cores", 0, "worker concurrency cap on the server (0 = all cores)")
	cmd.Flags().BoolVar(&resume, "resume", true, "skip files and row-group slices already committed in the index ledger")
	cmd.Flags().BoolVar(&force, "force", false, "reload sources even if already recorded in the ledger")
	cmd.Flags().IntVar(&checkpointRGs, "checkpoint-row-groups", 0, "row groups per atomic checkpoint slice for >= 4 GiB Parquet files (0 = server default)")
	cmd.Flags().StringVar(&s3Endpoint, "s3-endpoint", "", "custom S3-compatible endpoint URL")
	cmd.Flags().StringVar(&s3Region, "s3-region", "", "AWS region override for S3 sources")
	cmd.Flags().BoolVar(&anonymous, "anonymous", false, "use unsigned S3 requests for public buckets")
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "poll and render live progress until the load completes")
	cmd.Flags().BoolVar(&cancelOnExit, "cancel-on-exit", false, "cancel the server-side load job on Ctrl-C when following")

	cmd.AddCommand(
		newLoadStatusCmd(),
		newLoadCancelCmd(),
		newLoadListCmd(),
	)

	return cmd
}

func newLoadStatusCmd() *cobra.Command {
	var follow bool
	var cancelOnExit bool
	cmd := &cobra.Command{
		Use:   "status <job-id>",
		Short: "Show status of a server-side load job",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c := apiClient()
			if follow {
				return followLoadJob(cmd, args[0], cancelOnExit)
			}
			snap, err := c.GetLoad(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return printLoadSnapshot(snap)
		},
	}
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "poll until the load completes")
	cmd.Flags().BoolVar(&cancelOnExit, "cancel-on-exit", false, "cancel the server-side job on Ctrl-C")
	return cmd
}

func newLoadCancelCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "cancel <job-id>",
		Short: "Cancel a running server-side load job",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			snap, err := apiClient().CancelLoad(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return printLoadSnapshot(snap)
		},
	}
}

func newLoadListCmd() *cobra.Command {
	var status string
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List active and recent server-side load jobs",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			jobs, err := apiClient().ListLoads(cmd.Context(), status)
			if err != nil {
				return err
			}
			if globalFormat == "json" {
				enc := json.NewEncoder(os.Stdout)
				enc.SetIndent("", "  ")
				return enc.Encode(map[string]any{"jobs": jobs})
			}
			if len(jobs) == 0 {
				fmt.Println("No load jobs found.")
				return nil
			}
			for _, j := range jobs {
				fmt.Printf("%s  %-9s  index=%-16s  files=%d/%d (skipped=%d failed=%d)  rows=%d  %.1f MB/s\n",
					j.ID, j.Status, j.Index, j.FilesDone, j.FilesTotal, j.FilesSkipped, j.FilesFailed, j.RowsLoaded, j.ThroughputMBS)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&status, "status", "", "filter by status: running, canceling, done, error, canceled")
	return cmd
}

func runServerLoad(cmd *cobra.Command, spec load.SourceSpec, follow, cancelOnExit bool) error {
	c := apiClient()
	snap, err := c.StartLoad(cmd.Context(), spec)
	if err != nil {
		return err
	}
	if !follow {
		return printLoadSnapshot(snap)
	}
	if !globalQuiet && isTTY() {
		fmt.Fprintf(os.Stderr, "Started load job %s (index=%s, files=%d, skipped=%d)\n",
			snap.ID, snap.Index, snap.FilesTotal, snap.FilesSkipped)
	}
	return followLoadJob(cmd, snap.ID, cancelOnExit)
}

func followLoadJob(cmd *cobra.Command, jobID string, cancelOnExit bool) error {
	c := apiClient()
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		snap, err := c.GetLoad(ctx, jobID)
		if err != nil {
			if ctx.Err() != nil {
				return handleLoadDetachOrCancel(jobID, cancelOnExit)
			}
			return err
		}
		renderLoadProgress(snap)
		switch snap.Status {
		case load.StatusDone:
			clearProgressLine()
			return printLoadSnapshot(snap)
		case load.StatusError:
			clearProgressLine()
			_ = printLoadSnapshot(snap)
			return fmt.Errorf("load job %s failed: %s", snap.ID, snap.Error)
		case load.StatusCanceled:
			clearProgressLine()
			return printLoadSnapshot(snap)
		}

		select {
		case <-ctx.Done():
			return handleLoadDetachOrCancel(jobID, cancelOnExit)
		case <-ticker.C:
		}
	}
}

func handleLoadDetachOrCancel(jobID string, cancelOnExit bool) error {
	clearProgressLine()
	if cancelOnExit {
		cancelCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		snap, err := apiClient().CancelLoad(cancelCtx, jobID)
		if err != nil {
			return fmt.Errorf("cancel load job %s: %w", jobID, err)
		}
		_ = printLoadSnapshot(snap)
		return context.Canceled
	}
	if !globalQuiet {
		fmt.Fprintf(os.Stderr, "Detached from load job %s (still running on server; inspect with `lynxdb load status %s`)\n", jobID, jobID)
	}
	return nil
}

func renderLoadProgress(snap *load.JobSnapshot) {
	if globalQuiet || !isTTY() {
		return
	}
	var eta string
	if snap.ETASeconds > 0 {
		eta = fmt.Sprintf(" eta=%s", (time.Duration(snap.ETASeconds) * time.Second).Round(time.Second))
	}
	remoteGets := snap.S3Gets + snap.HTTPGets
	remoteRetries := snap.S3Retries + snap.HTTPRetries
	fmt.Fprintf(os.Stderr, "\r  %s  files %d/%d (skip %d fail %d)  rows %d  %.1f MB/s  gets %d (retries %d)%s   ",
		snap.ID, snap.FilesDone, snap.FilesTotal, snap.FilesSkipped, snap.FilesFailed,
		snap.RowsLoaded, snap.ThroughputMBS, remoteGets, remoteRetries, eta)
}

func clearProgressLine() {
	if globalQuiet || !isTTY() {
		return
	}
	fmt.Fprint(os.Stderr, "\r"+strings.Repeat(" ", 100)+"\r")
}

func printLoadSnapshot(snap *load.JobSnapshot) error {
	if globalFormat == "json" {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(snap)
	}
	fmt.Printf("Job:      %s\n", snap.ID)
	fmt.Printf("Index:    %s\n", snap.Index)
	fmt.Printf("Status:   %s\n", snap.Status)
	fmt.Printf("Files:    %d total (%d done, %d skipped, %d failed, %d left)\n",
		snap.FilesTotal, snap.FilesDone, snap.FilesSkipped, snap.FilesFailed, snap.FilesLeft)
	fmt.Printf("Rows:     %d loaded, %d expired", snap.RowsLoaded, snap.RowsExpired)
	if snap.RowsFailed > 0 {
		fmt.Printf(", %d failed", snap.RowsFailed)
	}
	fmt.Println()
	remoteGets := snap.S3Gets + snap.HTTPGets
	remoteRetries := snap.S3Retries + snap.HTTPRetries
	if remoteGets > 0 || remoteRetries > 0 {
		fmt.Printf("Remote:   %d GETs, %d retries\n", remoteGets, remoteRetries)
	}
	if snap.ThroughputMBS > 0 {
		fmt.Printf("Rate:     %.1f MB/s\n", snap.ThroughputMBS)
	}
	if snap.Error != "" {
		fmt.Printf("Error:    %s\n", snap.Error)
	}
	return nil
}
