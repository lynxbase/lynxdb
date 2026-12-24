package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/output"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
)

func newStatusCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "status",
		Aliases: []string{"st"},
		Short:   "Show server status",
		Long: `Show the server's version, uptime, health, storage and indexes. Exits
non-zero when the server cannot be reached or is not healthy.`,
		Example: `  lynxdb status
  lynxdb status --format json
  lynxdb status --quiet > /dev/null || echo "server down"`,
		RunE: runStatus,
	}
}

func newIndexesCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "indexes",
		Short: "List indexes and their retention or delete an index",
		Args:  cobra.NoArgs,
		RunE:  runIndexes,
	}
	var yes bool
	var timeout time.Duration
	remove := &cobra.Command{
		Use:     "delete <name>",
		Short:   "Permanently remove an index, its events and its settings",
		Example: "  lynxdb indexes delete old-staging --yes",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if timeout < 0 {
				return usageError("--timeout cannot be negative")
			}
			if !yes {
				if !isStdinTTY() {
					return usageError("deleting an index without a terminal requires --yes")
				}
				if !confirmAction(fmt.Sprintf("Permanently delete index %q and all its events?", args[0])) {
					fmt.Fprintln(os.Stderr, "  Aborted.")
					return nil
				}
			}
			result, err := newAPIClient(client.WithTimeout(timeout)).DeleteIndex(cmd.Context(), args[0])
			if errors.Is(err, context.DeadlineExceeded) {
				return &queryStopError{
					cause:   err,
					message: fmt.Sprintf("timed out waiting for deletion of index %q. The server may still finish deleting it.", args[0]),
				}
			}
			if err != nil {
				return err
			}
			cols := []output.Column{
				{Key: "index", Header: "INDEX"},
				{Key: "events", Header: "EVENTS"},
				{Key: "bytes", Header: "BYTES"},
			}
			return renderTabular(os.Stdout, cols, [][]any{{result.Index, result.Events, result.Bytes}}, ui.Stdout)
		},
	}
	remove.Flags().BoolVarP(&yes, "yes", "y", false, "Skip the confirmation prompt")
	remove.Flags().DurationVar(&timeout, "timeout", 0, "Maximum time to wait for the server (0 = no timeout)")
	cmd.AddCommand(remove)
	return cmd
}

func runStatus(_ *cobra.Command, _ []string) error {
	stopAnimation := startStatusLynxAnimation()
	defer stopAnimation()

	ctx := context.Background()
	c := apiClient()

	stats, err := c.Stats(ctx)
	if err != nil {
		return err
	}

	h, healthErr := c.Health(ctx)
	if healthErr != nil {
		h = &client.HealthResult{Status: "unknown"}
	}

	stopAnimation()
	if err := printStatus(stats, h); err != nil {
		return err
	}
	if healthErr != nil {
		return fmt.Errorf("health check: %w", healthErr)
	}
	if h.Status != "healthy" {
		return fmt.Errorf("server is %s", h.Status)
	}

	return nil
}

// statusJSON is the JSON object lynxdb status prints.
type statusJSON struct {
	UptimeSeconds         int                `json:"uptime_seconds"`
	StorageBytes          int64              `json:"storage_bytes"`
	TotalEvents           int64              `json:"total_events"`
	IndexCount            int                `json:"index_count"`
	UnavailableIndexCount int                `json:"unavailable_index_count"`
	PartCount             int                `json:"part_count"`
	QueryMemoryUsedBytes  int64              `json:"query_memory_used_bytes"`
	QueryMemoryLimitBytes int64              `json:"query_memory_limit_bytes"`
	OldestEvent           string             `json:"oldest_event"`
	NewestEvent           string             `json:"newest_event"`
	Health                string             `json:"health"`
	Reasons               []string           `json:"reasons"`
	Indexes               []client.IndexInfo `json:"indexes"`
}

// printStatus prints the statistics and health of the server.
func printStatus(stats *client.StatsResult, h *client.HealthResult) error {
	if jsonOutput() {
		indexes := stats.Indexes
		if indexes == nil {
			indexes = []client.IndexInfo{}
		}
		return printJSON(statusJSON{
			UptimeSeconds:         stats.UptimeSeconds,
			StorageBytes:          stats.StorageBytes,
			TotalEvents:           stats.TotalEvents,
			IndexCount:            stats.IndexCount,
			UnavailableIndexCount: stats.UnavailableIndexCount,
			PartCount:             stats.PartCount,
			QueryMemoryUsedBytes:  stats.QueryMemoryUsedBytes,
			QueryMemoryLimitBytes: stats.QueryMemoryLimitBytes,
			OldestEvent:           stats.OldestEvent,
			NewestEvent:           stats.NewestEvent,
			Health:                h.Status,
			Reasons:               h.Reasons,
			Indexes:               indexes,
		})
	}

	if !humanOutputActive() {
		rows := [][2]any{
			{"uptime_seconds", stats.UptimeSeconds},
			{"storage_bytes", stats.StorageBytes},
			{"total_events", stats.TotalEvents},
			{"index_count", stats.IndexCount},
			{"unavailable_index_count", stats.UnavailableIndexCount},
			{"part_count", stats.PartCount},
			{"query_memory_used_bytes", stats.QueryMemoryUsedBytes},
			{"query_memory_limit_bytes", stats.QueryMemoryLimitBytes},
			{"oldest_event", stats.OldestEvent},
			{"newest_event", stats.NewestEvent},
			{"health", h.Status},
			{"reasons", strings.Join(h.Reasons, ", ")},
		}
		return renderKeyValues(os.Stdout, rows, ui.Stdout)
	}

	t := ui.Stdout

	uptimeStr := formatDuration(int64(stats.UptimeSeconds))

	fmt.Printf("\n  %s — uptime %s — %s\n\n",
		t.Bold.Render(fmt.Sprintf("LynxDB %s", buildinfo.Version)),
		uptimeStr,
		healthLine(t, h.Status, h.Reasons))

	metrics := []ui.Metric{
		{Label: "Storage", Value: formatBytes(stats.StorageBytes)},
		{Label: "Events", Value: formatCountHuman(stats.TotalEvents) + " total"},
		{Label: "Parts", Value: formatCount(int64(stats.PartCount))},
		{Label: "Indexes", Value: formatCount(int64(stats.IndexCount))},
	}
	if stats.UnavailableIndexCount > 0 {
		metrics = append(metrics, ui.Metric{
			Label: "Failed Indexes",
			Value: t.Error.Render(formatCount(int64(stats.UnavailableIndexCount))),
		})
	}
	if stats.QueryMemoryLimitBytes > 0 {
		metrics = append(metrics, ui.Metric{
			Label: "Query Mem",
			Value: fmt.Sprintf("%s / %s", formatBytes(stats.QueryMemoryUsedBytes), formatBytes(stats.QueryMemoryLimitBytes)),
		})
	}
	fmt.Println(t.MetricGrid(metrics, globalCompact))

	if len(stats.Indexes) > 0 {
		parts := make([]string, 0, len(stats.Indexes))
		for _, ix := range stats.Indexes {
			if ix.State == "failed" {
				parts = append(parts, fmt.Sprintf("%s (%s)", ix.Name, t.Error.Render("failed")))
			} else if stats.TotalEvents > 0 {
				pct := float64(ix.Events) / float64(stats.TotalEvents) * 100
				parts = append(parts, fmt.Sprintf("%s (%.0f%%)", ix.Name, pct))
			} else {
				parts = append(parts, ix.Name)
			}
		}

		fmt.Println(t.KeyValue("Indexes", strings.Join(parts, ", ")))
	}

	if stats.OldestEvent != "" {
		fmt.Println(t.KeyValue("Oldest", t.Dim.Render(stats.OldestEvent)))
	}
	if stats.NewestEvent != "" {
		fmt.Println(t.KeyValue("Newest", t.Dim.Render(stats.NewestEvent)))
	}

	fmt.Println()

	if stats.TotalEvents == 0 {
		printNextSteps(
			"lynxdb ingest <file>                     Ingest a log file",
			"cat app.log | lynxdb ingest              Pipe from stdin",
		)
	}

	return nil
}

var statusLynxFrames = []string{
	"  .        \n /\\_/\\     \n( o.o )    \n > ^ <     ",
	"    .      \n /\\_/\\     \n( o.- )    \n > ^ <     ",
	"      .    \n /\\_/\\     \n( o.o )    \n > v <     ",
	"    .      \n /\\_/\\     \n( -.o )    \n > ^ <     ",
}

func startStatusLynxAnimation() func() {
	if globalQuiet || !isTTY() || !humanOutputActive() {
		return func() {}
	}

	done := make(chan struct{})
	started := make(chan struct{})
	var wg sync.WaitGroup
	var once sync.Once
	start := time.Now()

	wg.Add(1)
	go func() {
		defer wg.Done()

		t := ui.Stdout
		frameLines := strings.Count(statusLynxFrames[0], "\n") + 2
		ticker := time.NewTicker(140 * time.Millisecond)
		defer ticker.Stop()

		render := func(frame string) {
			lines := strings.Split(frame, "\n")
			for i, line := range lines {
				switch i {
				case 1:
					lines[i] = t.Success.Render(line)
				case 2:
					lines[i] = t.Info.Render(line)
				case 3:
					lines[i] = t.Accent.Render(line)
				default:
					lines[i] = t.Dim.Render(line)
				}
			}

			fmt.Fprint(os.Stdout, strings.Join(lines, "\n"))
			fmt.Fprintf(os.Stdout, "\n%s\n", t.Dim.Render("Checking LynxDB status..."))
		}

		clear := func() {
			fmt.Fprintf(os.Stdout, "\x1b[%dA", frameLines)
			for i := 0; i < frameLines; i++ {
				fmt.Fprint(os.Stdout, "\x1b[2K\r")
				if i < frameLines-1 {
					fmt.Fprint(os.Stdout, "\n")
				}
			}
			fmt.Fprintf(os.Stdout, "\x1b[%dA", frameLines-1)
		}

		render(statusLynxFrames[0])
		close(started)
		frame := 1

		for {
			select {
			case <-done:
				clear()

				return
			case <-ticker.C:
				clear()
				render(statusLynxFrames[frame%len(statusLynxFrames)])
				frame++
			}
		}
	}()

	return func() {
		once.Do(func() {
			<-started
			if remaining := 700*time.Millisecond - time.Since(start); remaining > 0 {
				time.Sleep(remaining)
			}
			close(done)
			wg.Wait()
		})
	}
}

func healthLine(t *ui.Theme, status string, reasons []string) string {
	line := colorizeHealthStatus(t, status)
	if len(reasons) > 0 {
		line += " (" + strings.Join(reasons, ", ") + ")"
	}

	return line
}

// colorizeHealthStatus applies color to the health status string.
func colorizeHealthStatus(t *ui.Theme, status string) string {
	switch status {
	case "healthy", "ready":
		return t.Success.Render(status)
	case "degraded":
		return t.Warning.Render(status)
	case "unhealthy", "not ready":
		return t.Error.Render(status)
	default:
		return t.Dim.Render(status)
	}
}

func runIndexes(cmd *cobra.Command, _ []string) error {
	indexes, err := apiClient().Indexes(cmd.Context())
	if err != nil {
		return err
	}

	hasError := false
	for _, idx := range indexes {
		if idx.Error != "" {
			hasError = true
			break
		}
	}
	header := []output.Column{
		{Key: "name", Header: "NAME"},
		{Key: "state", Header: "STATE"},
		{Key: "events", Header: "EVENTS"},
		{Key: "bytes", Header: "BYTES"},
		{Key: "local_hot_bytes", Header: "HOT_BYTES"},
		{Key: "local_cold_bytes", Header: "COLD_BYTES"},
		{Key: "s3_bytes", Header: "S3_BYTES"},
		{Key: "parts", Header: "PARTS"},
		{Key: "retention", Header: "RETENTION"},
		{Key: "first_event", Header: "FIRST"},
		{Key: "last_event", Header: "LAST"},
	}
	if hasError {
		header = append(header, output.Column{Key: "error", Header: "ERROR"})
	}
	if len(indexes) == 0 {
		if !humanOutputActive() {
			return renderTabular(os.Stdout, header, nil, ui.Stdout)
		}
		fmt.Println("No indexes found.")
		printNextSteps(
			"lynxdb ingest <file>                     Ingest data to create an index",
		)

		return nil
	}

	t := ui.Stdout
	rows := make([][]any, 0, len(indexes))
	for _, idx := range indexes {
		state := idx.State
		if state == "" {
			state = "active"
		}
		row := []any{idx.Name, state, idx.Events, idx.Bytes, idx.LocalHotBytes, idx.LocalColdBytes, idx.S3Bytes, idx.Parts, idx.Retention, idx.FirstEvent, idx.LastEvent}
		if hasError {
			row = append(row, idx.Error)
		}
		rows = append(rows, row)
	}
	if err := renderTabular(os.Stdout, header, rows, t); err != nil {
		return err
	}
	if humanOutputActive() {
		fmt.Printf("\n%s\n", t.Dim.Render(fmt.Sprintf("%d indexes", len(indexes))))
	}

	return nil
}

// isJSONFormat reports whether --format is json or ndjson.
func isJSONFormat() bool {
	return globalFormat == formatJSON || globalFormat == formatNDJSON
}
