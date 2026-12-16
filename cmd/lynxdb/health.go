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
	cmd := &cobra.Command{
		Use:   "health",
		Short: "Check server health without an API key",
		Long: `Check GET /health. Exit 0 for healthy, 3 if unreachable, 5 on timeout
and 1 for any other response. Use --quiet to suppress all output.`,
		Example: `  lynxdb health
  lynxdb health --quiet --timeout 3s`,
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
			h, err := client.NewClient(opts...).Health(cmd.Context())
			if err != nil {
				var apiErr *client.APIError
				if errors.As(err, &apiErr) {
					return healthResponseError(apiErr.Error())
				}
				return err
			}
			if h.Status == "" {
				return healthResponseError("missing health status")
			}
			if !globalQuiet {
				if jsonOutput() {
					if err := printJSON(h); err != nil {
						return err
					}
				} else {
					fmt.Println(healthLine(ui.Stdout, h))
				}
			}
			if h.Status != "healthy" {
				return healthResponseError("server is " + h.Status)
			}
			return nil
		},
	}
	cmd.Flags().DurationVar(&timeout, "timeout", 5*time.Second, "Maximum time to wait for the server")
	return cmd
}
