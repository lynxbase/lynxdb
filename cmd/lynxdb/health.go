package main

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
)

// An HTTP error from a probe is a failed check, even when the response
// carries an API error that other commands give a distinct exit code.
type healthResponseError string

func (e healthResponseError) Error() string { return string(e) }

func init() {
	rootCmd.AddCommand(newHealthCmd())
}

func newHealthCmd() *cobra.Command {
	var timeout time.Duration
	var ready bool
	cmd := &cobra.Command{
		Use:   "health",
		Short: "Check server health without an API key",
		Long: `Check GET /health or, with --ready, GET /ready. Exit 0 for healthy
or ready, 3 if unreachable, 5 on timeout and 1 for any other response.
Use --quiet to suppress all output.`,
		Example: `  lynxdb health
  lynxdb health --ready --quiet --timeout 3s`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if timeout <= 0 {
				return usageError("--timeout requires a positive duration")
			}
			// A redirect to a different server cannot establish this one's health.
			hc := &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			}}
			opts := append([]client.Option{client.WithHTTPClient(hc)}, connectionOptions()...)
			c := client.NewClient(opts...)
			if ready {
				r, err := c.Ready(cmd.Context())
				if err != nil {
					return probeError(err)
				}
				status := "not ready"
				if r.Ready {
					status = "ready"
				}
				return printProbe(r, status, r.Reasons, r.Ready)
			}
			h, err := c.Health(cmd.Context())
			if err != nil {
				return probeError(err)
			}
			if h.Status == "" {
				return healthResponseError("missing health status")
			}
			return printProbe(h, h.Status, h.Reasons, h.Status == "healthy")
		},
	}
	cmd.Flags().BoolVar(&ready, "ready", false, "Check readiness to take traffic at /ready")
	cmd.Flags().DurationVar(&timeout, "timeout", 5*time.Second, "Maximum time to wait for the server")
	return cmd
}

func probeError(err error) error {
	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		return healthResponseError(apiErr.Error())
	}
	return err
}

func printProbe(data any, status string, reasons []string, ok bool) error {
	if !globalQuiet {
		if jsonOutput() {
			if err := printJSON(data); err != nil {
				return err
			}
		} else {
			fmt.Println(healthLine(ui.Stdout, status, reasons))
		}
	}
	if !ok {
		return healthResponseError("server is " + status)
	}
	return nil
}
