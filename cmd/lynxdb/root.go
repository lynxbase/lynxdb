package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/internal/buildinfo"
	"github.com/lynxbase/lynxdb/internal/output"
	"github.com/lynxbase/lynxdb/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/config"
)

// Output format constants to satisfy goconst.
const (
	formatJSON   = "json"
	formatNDJSON = "ndjson"
)

// Global flags accessible by all subcommands.
var (
	flagConfigPath      string
	globalServer        string
	globalToken         string
	globalFormat        string
	globalProfile       string
	globalQuiet         bool
	globalVerbose       bool
	globalNoStats       bool
	globalNoColor       bool
	globalTheme         string
	globalCompact       bool
	globalMaxRows       int
	globalNullValue     string
	globalMaxWidth      int
	globalDebug         bool
	globalTLSSkipVerify bool

	// projectRC holds the nearest .lynxdbrc (if any) loaded during initTheme.
	// Subcommands consult it for flag-specific defaults like --since and --source.
	projectRC *config.ProjectRC
)

var rootCmd = &cobra.Command{
	Use:               "lynxdb",
	Short:             "LynxDB - log analytics in a single binary",
	Long:              `LynxDB is a columnar log storage and search engine queried with PPL.`,
	RunE:              runRootCommand,
	PersistentPreRunE: checkOutputFormat,
	Args:              cobra.ArbitraryArgs,
	SilenceUsage:      true,
	SilenceErrors:     true,
}

// checkOutputFormat rejects an unknown --format, or default_format of
// .lynxdbrc, before any command runs, and parquet for a command other than
// a query.
func checkOutputFormat(cmd *cobra.Command, _ []string) error {
	f, err := output.ParseFormat(globalFormat)
	if err != nil {
		return err
	}
	if f == output.FormatParquet && cmd.HasParent() && cmd.Name() != "query" {
		return usageError(fmt.Sprintf("%s cannot write parquet; only lynxdb query writes it", cmd.CommandPath()))
	}
	globalFormat = string(f)

	return nil
}

func init() {
	rootCmd.SuggestionsMinimumDistance = 2
	// Custom help layout: Examples before Usage for better discoverability.
	// Separate usage template avoids Long description appearing twice —
	// the default help template prints Long then calls UsageString.
	rootCmd.SetHelpTemplate(helpTemplate)
	rootCmd.SetUsageTemplate(usageTemplate)
	cobra.OnInitialize(initTheme)

	pf := rootCmd.PersistentFlags()
	pf.StringVar(&flagConfigPath, "config", "", "Path to config file")
	pf.StringVar(&globalServer, "server", envOrDefault("LYNXDB_SERVER", "http://localhost:3100"), "LynxDB server address")
	pf.StringVar(&globalToken, "token", envOrDefault("LYNXDB_TOKEN", ""), "API key for authentication")
	pf.StringVarP(&globalProfile, "profile", "p", envOrDefault("LYNXDB_PROFILE", ""), "Connection profile name")
	pf.StringVarP(&globalFormat, "format", "F", "auto", "Output format: auto, json, ndjson, table, markdown, csv, tsv, raw, parquet (query only)")
	pf.BoolVarP(&globalQuiet, "quiet", "q", false, "Suppress non-data output")
	pf.BoolVarP(&globalVerbose, "verbose", "v", false, "Show extra detail")
	pf.BoolVar(&globalNoStats, "no-stats", false, "Suppress query statistics")
	pf.BoolVar(&globalNoColor, "no-color", false, "Disable colored output")
	pf.StringVar(&globalTheme, "theme", "auto", "Human output theme: auto, dark, light, plain")
	pf.BoolVar(&globalCompact, "compact", false, "Use compact human output")
	pf.IntVar(&globalMaxRows, "max-rows", 0, "Maximum rows to show in human table output (0 = all)")
	pf.StringVar(&globalNullValue, "null-value", "", "Placeholder for null or empty values in human table output")
	pf.IntVar(&globalMaxWidth, "max-width", 0, "Maximum width for human table output (0 = terminal width)")
	pf.BoolVar(&globalDebug, "debug", false, "Enable debug logging to stderr")
	pf.BoolVar(&globalTLSSkipVerify, "tls-skip-verify", envBool("LYNXDB_TLS_SKIP_VERIFY"), "Skip TLS certificate verification")
}

func initTheme() {
	ui.InitEnvWithMode(globalNoColor, globalTheme)
	applyProjectRC()
	applyProfile()
}

// applyProjectRC loads the nearest .lynxdbrc and applies its values
// as defaults — only if the corresponding CLI flag was not explicitly set.
// The loaded rc is also stashed in projectRC so subcommands can apply
// flag-specific defaults (--since, --source) for flags that are not
// persistent on the root command.
func applyProjectRC() {
	rc, path, err := config.LoadProjectRC()
	if err != nil || rc == nil {
		return
	}

	projectRC = rc
	for _, key := range rc.Ignored {
		printWarning("%s: %s is ignored; choose the server with --server, LYNXDB_SERVER or a profile", path, key)
	}

	pf := rootCmd.PersistentFlags()

	if rc.DefaultFormat != "" && !pf.Changed("format") {
		globalFormat = rc.DefaultFormat
	}
	if rc.Profile != "" && !pf.Changed("profile") {
		globalProfile = rc.Profile
	}
}

// applyProfile resolves the --profile flag to a server URL.
func applyProfile() {
	if globalProfile == "" {
		return
	}

	pf := rootCmd.PersistentFlags()

	// Don't override if --server was explicitly set.
	if pf.Changed("server") {
		return
	}

	p, err := config.GetProfile(flagConfigPath, globalProfile)
	if err != nil {
		// Best-effort: don't fail init, the error will show at command time.
		return
	}

	if p.URL != "" {
		globalServer = p.URL
	}
}

func runWelcome(_ *cobra.Command, _ []string) error {
	renderWelcomeLogo()
	fmt.Fprintf(os.Stdout, "\n  %s - log analytics in a single binary\n\n",
		ui.Stdout.Bold.Render(fmt.Sprintf("LynxDB %s", buildinfo.Version)))
	fmt.Fprint(os.Stdout, `  Quick start:
    lynxdb query --file app.log 'search error'   Query a local file
    cat app.log | lynxdb 'stats count()'         Query standard input
    lynxdb server                                Start server on :3100

  Run 'lynxdb --help' for all commands.
  Run 'lynxdb <command> --help' for command details.
`)

	return nil
}

func renderWelcomeLogo() {
	ui.WriteLynxMark(os.Stdout, ui.Stdout, ui.LynxAlert, shouldAnimateLynx())
}

func shouldAnimateLynx() bool {
	return isTTY() &&
		!globalNoColor &&
		globalTheme != string(ui.ThemePlain) &&
		os.Getenv("NO_COLOR") == "" &&
		os.Getenv("TERM") != "dumb"
}

// runRootCommand handles bare `lynxdb` invocation: without arguments it
// shows the welcome message, and with one argument that is a query it runs
// the query over standard input.
func runRootCommand(cmd *cobra.Command, args []string) error {
	if len(args) == 0 {
		return runWelcome(cmd, args)
	}
	// A lone word, or several arguments, is a command name that does not
	// exist: read as a query it would search standard input for the word and
	// succeed, whatever the caller meant.
	if len(args) > 1 || commandWord.MatchString(args[0]) {
		if s := cmd.SuggestionsFor(args[0]); len(s) > 0 {
			return unknownCommandError(fmt.Sprintf("unknown command %q for \"lynxdb\"; did you mean %s?", args[0], strings.Join(s, ", ")))
		}
		return unknownCommandError(fmt.Sprintf("unknown command %q for \"lynxdb\"; a query over standard input is one quoted argument", args[0]))
	}
	if isStdinTTY() {
		return fmt.Errorf("bare query requires piped stdin. Use: cat file | lynxdb '%s'", args[0])
	}
	if err := checkParquetStdout(""); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := runQueryStdin(ctx, localQuery{query: args[0]})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// commandWord matches an argument that has the shape of a command name.
var commandWord = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]*$`)

// unknownCommandError reports arguments that name no command; it exits with
// the usage code, not with that of a query that does not compile.
type unknownCommandError string

func (e unknownCommandError) Error() string { return string(e) }

// usageError reports flags that cannot be used together or a flag value
// that is not valid; it exits with the usage code.
type usageError string

func (e usageError) Error() string { return string(e) }

// Execute runs the root command and exits with an appropriate code.
func Execute() {
	if err := rootCmd.Execute(); err != nil {
		// cobra.OnInitialize callbacks only run on successful command resolution.
		// On flag parse failures, initTheme was never called and ui.Stderr is
		// nil — which would panic in renderError.
		ensureThemeInit()

		// noResultsError is a clean exit with a specific code; already printed.
		var noRes noResultsError
		if errors.As(err, &noRes) {
			os.Exit(exitNoResults)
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
		if !globalQuiet {
			renderError(err)
		}
		os.Exit(code)
	}
}

// ensureThemeInit initializes ui.Stdout/ui.Stderr if they haven't been set
// yet. This covers error paths that fire before cobra's OnInitialize runs
// (e.g. unknown flags, flag-parse errors).
func ensureThemeInit() {
	if ui.Stderr == nil {
		ui.Init(globalNoColor || os.Getenv("NO_COLOR") != "")
	}
}

// globalHTTPClient is the lazily-initialized shared API client.
var globalHTTPClient *client.Client

// apiClient returns the shared *client.Client, initializing it on first call.
// Must be called after cobra flag parsing (globalServer is finalized).
// Token resolution order: --token flag > LYNXDB_TOKEN env > credentials file > none.
func apiClient() *client.Client {
	if globalHTTPClient == nil {
		globalHTTPClient = newAPIClient()
	}
	return globalHTTPClient
}

func newAPIClient(options ...client.Option) *client.Client {
	opts := append(connectionOptions(), client.WithAuthToken(resolveToken()))
	return client.NewClient(append(opts, options...)...)
}

func connectionOptions() []client.Option {
	opts := []client.Option{client.WithBaseURL(globalServer)}

	if globalTLSSkipVerify {
		opts = append(opts, client.WithInsecureSkipVerify())
		if !globalQuiet {
			fmt.Fprintln(os.Stderr, "Warning: TLS verification disabled. Connection is encrypted but not authenticated.")
		}
	} else if strings.HasPrefix(globalServer, "https://") {
		if tc := buildTOFUTLSConfig(globalServer); tc != nil {
			opts = append(opts, client.WithTLSConfig(tc))
		}
	}

	return opts
}

// resolveToken determines the auth token using the precedence cascade:
// --token flag > LYNXDB_TOKEN env > credentials.yaml (by server URL) > empty.
func resolveToken() string {
	// Explicit --token flag (already populated from LYNXDB_TOKEN env as default).
	if globalToken != "" {
		return globalToken
	}

	// Credentials file lookup by server URL.
	token, err := auth.LoadToken(globalServer)
	if err != nil {
		if globalDebug {
			fmt.Fprintf(os.Stderr, "debug: credentials load: %v\n", err)
		}

		return ""
	}

	return token
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}

	return fallback
}

// envBool returns true if the environment variable is set to a truthy value.
func envBool(key string) bool {
	v := strings.ToLower(os.Getenv(key))

	return v == "true" || v == "1" || v == "yes"
}

// buildTOFUTLSConfig builds a TLS config that verifies the server certificate
// against a saved fingerprint from the credentials file (TOFU model).
// Returns nil if no fingerprint is saved (falls back to system CA verification).
func buildTOFUTLSConfig(serverURL string) *tls.Config {
	_, fingerprint, err := auth.LoadCredentials(serverURL)
	if err != nil || fingerprint == "" {
		return nil
	}

	// Custom TLS config that verifies the peer cert fingerprint.
	return &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec // TOFU: we verify the fingerprint ourselves below.
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return fmt.Errorf("tls: server presented no certificates")
			}

			cert, parseErr := x509.ParseCertificate(rawCerts[0])
			if parseErr != nil {
				return fmt.Errorf("tls: parse server certificate: %w", parseErr)
			}

			got := certFingerprintFromRaw(cert.Raw)
			if got != fingerprint {
				return fmt.Errorf(
					"TLS certificate fingerprint mismatch for %s\n\n"+
						"  Expected: %s\n"+
						"  Got:      %s\n\n"+
						"This could indicate a man-in-the-middle attack, or the server's\n"+
						"certificate was regenerated. If expected, run:\n"+
						"  lynxdb logout --server %s\n"+
						"  lynxdb login --server %s",
					serverURL, fingerprint, got, serverURL, serverURL)
			}

			return nil
		},
		MinVersion: tls.VersionTLS12,
	}
}

// certFingerprintFromRaw computes the SHA-256 fingerprint of DER-encoded cert bytes.
func certFingerprintFromRaw(raw []byte) string {
	hash := sha256.Sum256(raw)

	var sb strings.Builder
	sb.WriteString("SHA-256:")

	for i, b := range hash {
		if i > 0 {
			sb.WriteByte(':')
		}

		fmt.Fprintf(&sb, "%02x", b)
	}

	return sb.String()
}

// helpTemplate is used for `--help` output. It prints Long once, then
// Examples before Usage for better discoverability.
// Cobra's default help template prints {{.Long}} and then calls
// {{.UsageString}}, causing Long to appear twice. The replacement template
// prints Long exactly once.
const helpTemplate = `{{with (or .Long .Short)}}{{. | trimTrailingWhitespaces}}
{{end}}{{if .HasExample}}
Examples:
{{.Example}}
{{end}}{{if .Runnable}}Usage:
  {{.UseLine}}
{{end}}{{if .HasAvailableSubCommands}}  {{.CommandPath}} [command]
{{end}}{{if gt (len .Aliases) 0}}
Aliases:
  {{.NameAndAliases}}
{{end}}{{if .HasAvailableSubCommands}}{{$cmds := .Commands}}{{if eq (len .Groups) 0}}
Available Commands:{{range $cmds}}{{if (or .IsAvailableCommand (eq .Name "help"))}}
  {{rpad .Name .NamePadding }} {{.Short}}{{end}}{{end}}{{else}}{{range $group := .Groups}}

{{.Title}}{{range $cmds}}{{if (and (eq .GroupID $group.ID) (or .IsAvailableCommand (eq .Name "help")))}}
  {{rpad .Name .NamePadding }} {{.Short}}{{end}}{{end}}{{end}}{{if not .AllChildCommandsHaveGroup}}

Additional Commands:{{range $cmds}}{{if (and (eq .GroupID "") (or .IsAvailableCommand (eq .Name "help")))}}
  {{rpad .Name .NamePadding }} {{.Short}}{{end}}{{end}}{{end}}{{end}}{{end}}{{if .HasAvailableLocalFlags}}

Flags:
{{.LocalFlags.FlagUsages | trimTrailingWhitespaces}}{{end}}{{if .HasAvailableInheritedFlags}}

Global Flags:
{{.InheritedFlags.FlagUsages | trimTrailingWhitespaces}}{{end}}{{if .HasAvailableSubCommands}}

Use "{{.CommandPath}} [command] --help" for more information about a command.{{end}}

Exit Codes: 0=ok 1=error 2=usage 3=connection 4=parse 5=timeout 6=empty 7=auth 130=interrupted
`

// usageTemplate is the shorter form shown on argument/flag errors.
// It intentionally omits Long and Examples to keep error output concise.
const usageTemplate = `{{if .Runnable}}Usage:
  {{.UseLine}}
{{end}}{{if .HasAvailableSubCommands}}  {{.CommandPath}} [command]
{{end}}{{if .HasAvailableLocalFlags}}

Flags:
{{.LocalFlags.FlagUsages | trimTrailingWhitespaces}}{{end}}{{if .HasAvailableInheritedFlags}}

Global Flags:
{{.InheritedFlags.FlagUsages | trimTrailingWhitespaces}}{{end}}{{if .HasAvailableSubCommands}}

Use "{{.CommandPath}} [command] --help" for more information about a command.{{end}}
`
