package cli

import (
	"context"
	"errors"
	"os"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/api/rest"
	"github.com/lynxbase/lynxdb/pkg/config"
)

// ServerHook runs during server startup to inject rest.ServerOption hooks,
// start background services (gossip, gRPC leaf server, compactor), and register
// graceful shutdown callbacks.
type ServerHook func(ctx context.Context, cfg *config.Config) ([]rest.ServerOption, func(context.Context) error, error)

// App configures the Cobra CLI command tree and server startup lifecycle.
type App struct {
	binaryName         string
	serverHooks        []ServerHook
	extraCommands      []*cobra.Command
	extraConfigLoaders []func(path string) error
}

// AppOption customizes an App constructed by NewRootCmd or Execute.
type AppOption func(*App)

// WithBinaryName sets the root command's Use name and CLI display binary name.
func WithBinaryName(name string) AppOption {
	return func(a *App) {
		if name != "" {
			a.binaryName = name
		}
	}
}

// WithServerHook registers a lifecycle hook invoked during `server` startup.
// Returned rest.ServerOption values are passed to rest.PrepareServerWithOptions,
// and non-nil shutdown callbacks run in reverse order during graceful shutdown.
func WithServerHook(h ServerHook) AppOption {
	return func(a *App) {
		if h != nil {
			a.serverHooks = append(a.serverHooks, h)
		}
	}
}

// WithExtraCommands attaches additional top-level subcommands to the root command.
func WithExtraCommands(cmds ...*cobra.Command) AppOption {
	return func(a *App) {
		for _, c := range cmds {
			if c != nil {
				a.extraCommands = append(a.extraCommands, c)
			}
		}
	}
}

// WithExtraConfigLoader registers an additional config loader invoked with the
// resolved config file path on server startup, SIGHUP reload, and config validate.
func WithExtraConfigLoader(fn func(path string) error) AppOption {
	return func(a *App) {
		if fn != nil {
			a.extraConfigLoaders = append(a.extraConfigLoaders, fn)
		}
	}
}

func (a *App) binName() string {
	if a != nil && a.binaryName != "" {
		return a.binaryName
	}
	return "lynxdb"
}

func (a *App) runExtraConfigLoaders(path string) error {
	if a == nil {
		return nil
	}
	for _, fn := range a.extraConfigLoaders {
		if err := fn(path); err != nil {
			return err
		}
	}
	return nil
}

// NewRootCmd constructs the full Cobra command tree shared by cmd/lynxdb and
// external binaries.
func NewRootCmd(opts ...AppOption) *cobra.Command {
	app := &App{binaryName: "lynxdb"}
	for _, opt := range opts {
		if opt != nil {
			opt(app)
		}
	}

	root := &cobra.Command{
		Use:   app.binName(),
		Short: "LynxDB - log analytics in a single binary",
		Long:  `LynxDB is a columnar log storage and search engine queried with PPL.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runRootCommand(app, cmd, args)
		},
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			if err := initTheme(cmd); err != nil {
				return err
			}
			return checkOutputFormat(cmd, args)
		},
		Args:          cobra.ArbitraryArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	root.SuggestionsMinimumDistance = 2
	// Custom help layout: Examples before Usage for better discoverability.
	// Separate usage template avoids Long description appearing twice —
	// the default help template prints Long then calls UsageString.
	root.SetHelpTemplate(helpTemplate)
	root.SetUsageTemplate(usageTemplate)

	bindRootPersistentFlags(root)
	root.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		readFormatFlag(cmd, os.Args[1:])
		return err
	})

	root.AddCommand(
		newAuthCmd(),
		newBackupCmd(),
		newCompletionCmd(),
		newConfigCmd(app),
		newExplainCmd(),
		newFieldsCmd(),
		newHealthCmd(),
		newIndexLakeCmd(),
		newIndexesCmd(),
		newIngestCmd(),
		newJobsCmd(),
		newLoadCmd(),
		newLoginCmd(),
		newLogoutCmd(),
		newPartitionsCmd(),
		newQueryCmd(),
		newRestoreCmd(),
		newSQLCmd(),
		newServerCmd(app),
		newStatusCmd(),
		newVersionCmd(),
	)
	for _, c := range app.extraCommands {
		root.AddCommand(c)
	}

	activeRootCmd = root
	return root
}

// HandleError renders err (unless --quiet or noResultsError) and returns the
// standard CLI exit code for cmd.
func HandleError(cmd *cobra.Command, err error) int {
	if err == nil {
		return 0
	}
	// PersistentPreRunE only runs on successful command resolution.
	// On flag parse failures, initTheme was never called and ui.Stderr is
	// nil — which would panic in renderError.
	ensureThemeInit()

	// noResultsError is a clean exit with a specific code; already printed.
	var noRes noResultsError
	if errors.As(err, &noRes) {
		return exitNoResults
	}

	code := exitGeneral
	var unknown unknownCommandError
	var usage usageError
	var health healthResponseError
	switch {
	case errors.As(err, &health):
		code = exitGeneral
	case errors.Is(err, context.Canceled):
		code = exitInterrupted
	case errors.Is(err, context.DeadlineExceeded):
		code = exitQueryTimeout
	case isRequiredFlagError(err), errors.As(err, &unknown), errors.As(err, &usage):
		code = exitUsage
	case isConnectionError(err):
		code = exitConnection
	case isQueryParseError(err):
		code = exitQueryParse
	case isTimeoutError(err):
		code = exitQueryTimeout
	case isAuthError(err):
		code = exitAuth
	}
	if globalQuiet {
		return code
	}
	if jsonErrors() {
		writeJSONError(os.Stderr, err, code)
	} else {
		renderErrorFor(cmd, err)
	}
	return code
}

// Execute builds the root command with opts, runs it, and exits with the
// corresponding exit code on error.
func Execute(opts ...AppOption) {
	cmd := NewRootCmd(opts...)
	if err := cmd.Execute(); err != nil {
		os.Exit(HandleError(cmd, err))
	}
}
