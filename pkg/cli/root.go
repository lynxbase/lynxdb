package cli

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/output"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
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

	// activeRootCmd tracks the most recently constructed root command for
	// error helpers invoked without an explicit *cobra.Command handle.
	activeRootCmd *cobra.Command
)

// checkOutputFormat rejects an unknown --format, or default_format of
// .lynxdbrc, before any command runs, and parquet for a command other than
// a query.
func checkOutputFormat(cmd *cobra.Command, _ []string) error {
	f, err := output.ParseFormat(globalFormat)
	if err != nil {
		return err
	}
	if f == output.FormatParquet && cmd.HasParent() && cmd.Name() != "query" && cmd.Name() != "sql" {
		return usageError(fmt.Sprintf("%s cannot write parquet; only lynxdb query writes it (or lynxdb sql)", cmd.CommandPath()))
	}
	globalFormat = string(f)

	return nil
}

func bindRootPersistentFlags(root *cobra.Command) {
	pf := root.PersistentFlags()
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

func initTheme(cmd *cobra.Command) error {
	ui.InitEnvWithMode(globalNoColor, globalTheme)
	root := cmd.Root()
	applyProjectRC(root)
	// Local config commands must remain available to repair a missing
	// profile, including when a project file or environment selects it.
	if cmd.Name() == "config" || (cmd.HasParent() && cmd.Parent().Name() == "config") {
		return nil
	}
	return applyProfile(root)
}

// applyProjectRC loads the nearest .lynxdbrc and applies its values
// as defaults — only if the corresponding CLI flag was not explicitly set.
// The loaded rc is also stashed in projectRC so subcommands can apply
// flag-specific defaults (--since, --source) for flags that are not
// persistent on the root command.
func applyProjectRC(root *cobra.Command) {
	rc, path, err := config.LoadProjectRC()
	if err != nil || rc == nil {
		return
	}

	projectRC = rc
	for _, key := range rc.Ignored {
		printWarning("%s: %s is ignored; choose the server with --server, LYNXDB_SERVER or a profile", path, key)
	}

	pf := root.PersistentFlags()

	if rc.DefaultFormat != "" && !pf.Changed("format") {
		globalFormat = rc.DefaultFormat
	}
	if rc.Profile != "" && !pf.Changed("profile") {
		globalProfile = rc.Profile
	}
}

// applyProfile resolves the selected profile before any server request.
func applyProfile(root *cobra.Command) error {
	if globalProfile == "" {
		return nil
	}

	p, err := config.GetProfile(flagConfigPath, globalProfile)
	if err != nil {
		return usageError(err.Error())
	}

	pf := root.PersistentFlags()
	if p.URL != "" && !pf.Changed("server") {
		globalServer = p.URL
	}
	// A profile token belongs only to its own server. In particular, an
	// explicit --server override must not send a different profile's token.
	// Match the trailing-slash normalization used by the credentials store.
	if p.Token != "" && p.URL != "" && !pf.Changed("token") &&
		strings.TrimRight(p.URL, "/") == strings.TrimRight(globalServer, "/") {
		globalToken = p.Token
	}

	return nil
}

func runWelcome(app *App, _ *cobra.Command, _ []string) error {
	bin := app.binName()
	renderWelcomeLogo()
	fmt.Fprintf(os.Stdout, "\n  %s - log analytics in a single binary\n\n",
		ui.Stdout.Bold.Render(fmt.Sprintf("LynxDB %s", buildinfo.Version)))
	fmt.Fprintf(os.Stdout, `  Quick start:
    %s query --file app.log 'search error'   Query a local file
    cat app.log | %s 'stats count()'         Query standard input
    %s server                                Start server on :3100

  Run '%s --help' for all commands.
  Run '%s <command> --help' for command details.
`, bin, bin, bin, bin, bin)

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
func runRootCommand(app *App, cmd *cobra.Command, args []string) error {
	bin := app.binName()
	if len(args) == 0 {
		return runWelcome(app, cmd, args)
	}
	// A lone word, or several arguments, is a command name that does not
	// exist: read as a query it would search standard input for the word and
	// succeed, whatever the caller meant.
	if len(args) > 1 || commandWord.MatchString(args[0]) {
		if s := cmd.SuggestionsFor(args[0]); len(s) > 0 {
			return unknownCommandError(fmt.Sprintf("unknown command %q for %q; did you mean %s?", args[0], bin, strings.Join(s, ", ")))
		}
		return unknownCommandError(fmt.Sprintf("unknown command %q for %q; a query over standard input is one quoted argument", args[0], bin))
	}
	if isStdinTTY() {
		return fmt.Errorf("bare query requires piped stdin. Use: cat file | %s '%s'", bin, args[0])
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

// ensureThemeInit initializes ui.Stdout/ui.Stderr if they haven't been set
// yet. This covers error paths that fire before PersistentPreRunE runs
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
// Token resolution order: --token flag > matching profile > LYNXDB_TOKEN env > credentials file > none.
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
// --token flag > matching profile > LYNXDB_TOKEN env > credentials.yaml > empty.
func resolveToken() string {
	// Explicit flag, matching profile, or the environment default.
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
