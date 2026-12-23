package main

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/internal/output"
	"github.com/lynxbase/lynxdb/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
)

func init() {
	rootCmd.AddCommand(newJobsCmd())
}

func newJobsCmd() *cobra.Command {
	var (
		status string
		cancel bool
	)

	cmd := &cobra.Command{
		Use:   "jobs [job_id]",
		Short: "List or manage async query jobs",
		Long:  `List running and completed query jobs. Optionally inspect or cancel a specific job.`,
		Example: `  lynxdb jobs                            List all jobs
  lynxdb jobs --status running           Only running jobs
  lynxdb jobs qry_9c1d4e                 Show specific job
  lynxdb jobs qry_9c1d4e --cancel        Cancel a running job`,
		ValidArgsFunction: completeJobIDs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) > 0 {
				jobID := args[0]
				if cancel {
					return runJobCancel(jobID)
				}

				return runJobDetail(jobID)
			}

			return runJobsList(status)
		},
	}

	f := cmd.Flags()
	f.StringVar(&status, "status", "", "Filter by status: queued, running, canceling, canceled, done, error")
	f.BoolVar(&cancel, "cancel", false, "Cancel a queued or running job")

	return cmd
}

func runJobsList(statusFilter string) error {
	ctx := context.Background()

	result, err := apiClient().ListJobsFiltered(ctx, statusFilter)
	if err != nil {
		return err
	}

	if jsonOutput() {
		for _, j := range result.Jobs {
			if err := printJSON(j); err != nil {
				return err
			}
		}

		return nil
	}

	if len(result.Jobs) == 0 {
		if !humanOutputActive() {
			return renderTabular(os.Stdout, jobColumns, nil, ui.Stdout)
		}
		fmt.Println("No jobs found.")

		return nil
	}

	rows := make([][]any, 0, len(result.Jobs))
	for _, j := range result.Jobs {
		waitCell := any(j.QueueWaitMS)
		keyCell := jobKeyLabel(j.KeyName, j.KeyID)
		if humanOutputActive() {
			waitCell = fmt.Sprintf("%dms", j.QueueWaitMS)
			if keyCell == "" {
				keyCell = "-"
			}
		}
		rows = append(rows, []any{j.JobID, keyCell, j.Status, waitCell, j.CreatedAt, j.Query})
	}

	return renderTabular(os.Stdout, jobColumns, rows, ui.Stdout)
}

func jobKeyLabel(keyName, keyID string) string {
	if keyName != "" {
		return keyName
	}
	return keyID
}

var jobColumns = []output.Column{
	{Key: "job_id", Header: "ID"},
	{Key: "key", Header: "KEY"},
	{Key: "status", Header: "STATUS"},
	{Key: "queue_wait_ms", Header: "QUEUE WAIT"},
	{Key: "created_at", Header: "CREATED"},
	{Key: "query", Header: "QUERY"},
}

func runJobDetail(jobID string) error {
	ctx := context.Background()

	job, err := apiClient().GetJob(ctx, jobID)
	if err != nil {
		return err
	}

	if jsonOutput() {
		return printJSON(job)
	}

	if !humanOutputActive() {
		rows := [][2]any{
			{"job", job.JobID},
			{"status", job.Status},
			{"query", job.Query},
			{"queue_wait_ms", job.QueueWaitMS},
		}
		if job.KeyID != "" {
			rows = append(rows, [2]any{"key_id", job.KeyID})
		}
		if job.KeyName != "" {
			rows = append(rows, [2]any{"key_name", job.KeyName})
		}
		if job.Progress != nil {
			rows = append(rows, [2]any{"elapsed_ms", job.Progress.ElapsedMS})
		}
		if job.Error != nil && job.Error.Message != "" {
			rows = append(rows, [2]any{"error", job.Error.Message})
		}
		return renderKeyValues(os.Stdout, rows, ui.Stdout)
	}

	t := ui.Stdout
	fmt.Println()
	fmt.Println(t.KeyValue("Job", job.JobID))
	if keyLabel := jobKeyLabel(job.KeyName, job.KeyID); keyLabel != "" {
		if job.KeyName != "" && job.KeyID != "" {
			fmt.Println(t.KeyValue("Key", fmt.Sprintf("%s (%s)", job.KeyName, job.KeyID)))
		} else {
			fmt.Println(t.KeyValue("Key", keyLabel))
		}
	}
	fmt.Println(t.KeyValue("Status", job.Status))
	fmt.Println(t.KeyValue("Query", job.Query))

	if job.QueueWaitMS > 0 {
		fmt.Println(t.KeyValue("Queue Wait", fmt.Sprintf("%dms", job.QueueWaitMS)))
	}
	if job.Progress != nil && job.Progress.ElapsedMS > 0 {
		fmt.Println(t.KeyValue("Elapsed", fmt.Sprintf("%dms", job.Progress.ElapsedMS)))
	}

	if job.Error != nil && job.Error.Message != "" {
		fmt.Println(t.KeyValue("Error", t.Error.Render(job.Error.Message)))
	}

	fmt.Println()

	return nil
}

func runJobCancel(jobID string) error {
	ctx := context.Background()

	result, err := apiClient().CancelJob(ctx, jobID)
	if err != nil {
		return err
	}

	if isJSONFormat() {
		return printJSON(result)
	}
	printMeta("Job %s %s", jobID, cancelMessage(result))

	return nil
}

func cancelMessage(result *client.CancelJobResult) string {
	switch result.Status {
	case "canceled":
		return "was canceled"
	case "queued", "running", "canceling":
		return "is still stopping"
	case "done", "error":
		return "already finished (" + result.Status + ")"
	default:
		return "has an unknown cancellation status"
	}
}
