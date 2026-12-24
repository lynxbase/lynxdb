package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/output"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
)

var (
	flagAuthKeyName       string
	flagAuthScope         string
	flagAuthExpires       string
	flagAuthDescription   string
	flagAuthMaxConcurrent int
	flagAuthIndexes       []string
	flagAuthReadIndexes   []string
	flagAuthWriteIndexes  []string
	flagAuthYes           bool
)

func newAuthCmd() *cobra.Command {
	authCmd := &cobra.Command{
		Use:   "auth",
		Short: "Manage API keys",
	}

	authCreateKeyCmd := &cobra.Command{
		Use:   "create",
		Short: "Create a new API key",
		Example: `  lynxdb auth create --name web-01 --scope ingest --indexes 'app-*'
  lynxdb auth create --name dashboards --scope query --read-indexes 'app-*,metrics' --expires 90d
  lynxdb auth create --name agent --scope query --max-concurrent 4
  lynxdb auth create --name ci-pipeline
  lynxdb auth create --name web-01 --scope ingest --format json | jq -r .api_key`,
		RunE: runAuthCreateKey,
	}

	authUpdateKeyCmd := &cobra.Command{
		Use:   "update <id>",
		Short: "Update an API key's settings",
		Example: `  lynxdb auth update ak_7fA3mNpQ9xKv --max-concurrent 4
  lynxdb auth update ak_7fA3mNpQ9xKv --max-concurrent 0`,
		Args: cobra.ExactArgs(1),
		RunE: runAuthUpdateKey,
	}

	authListKeysCmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List all API keys",
		RunE:    runAuthListKeys,
	}

	authRevokeKeyCmd := &cobra.Command{
		Use:   "revoke <id>",
		Short: "Revoke an API key",
		Args:  cobra.ExactArgs(1),
		RunE:  runAuthRevokeKey,
	}

	authRotateRootCmd := &cobra.Command{
		Use:   "rotate-root",
		Short: "Rotate the root key",
		RunE:  runAuthRotateRoot,
	}

	authStatusCmd := &cobra.Command{
		Use:   "status",
		Short: "Show current authentication state",
		RunE:  runAuthStatus,
	}

	authCreateKeyCmd.Flags().StringVar(&flagAuthKeyName, "name", "", "Human-readable name (required)")
	_ = authCreateKeyCmd.MarkFlagRequired("name")
	authCreateKeyCmd.Flags().StringVar(&flagAuthScope, "scope", "full", "Scope: ingest|query|admin|full")
	authCreateKeyCmd.Flags().StringVar(&flagAuthExpires, "expires", "never", "Expiration: 30d|90d|1y|never")
	authCreateKeyCmd.Flags().StringVar(&flagAuthDescription, "description", "", "Optional description")
	authCreateKeyCmd.Flags().IntVar(&flagAuthMaxConcurrent, "max-concurrent", 0, "Strict concurrent query limit for this key (0 = server default)")
	authCreateKeyCmd.Flags().StringSliceVar(&flagAuthIndexes, "indexes", nil, "Index glob allowlist (read for query, write for ingest, both for full/admin)")
	authCreateKeyCmd.Flags().StringSliceVar(&flagAuthReadIndexes, "read-indexes", nil, "Read index glob allowlist (comma-separated or repeated)")
	authCreateKeyCmd.Flags().StringSliceVar(&flagAuthWriteIndexes, "write-indexes", nil, "Write index glob allowlist (comma-separated or repeated)")

	authUpdateKeyCmd.Flags().IntVar(&flagAuthMaxConcurrent, "max-concurrent", 0, "Strict concurrent query limit for this key (0 = server default)")
	_ = authUpdateKeyCmd.MarkFlagRequired("max-concurrent")

	authRevokeKeyCmd.Flags().BoolVarP(&flagAuthYes, "yes", "y", false, "Skip confirmation prompt")
	authRotateRootCmd.Flags().BoolVarP(&flagAuthYes, "yes", "y", false, "Skip confirmation prompt")

	authCmd.AddCommand(authCreateKeyCmd)
	authCmd.AddCommand(authUpdateKeyCmd)
	authCmd.AddCommand(authListKeysCmd)
	authCmd.AddCommand(authRevokeKeyCmd)
	authCmd.AddCommand(authRotateRootCmd)
	authCmd.AddCommand(authStatusCmd)

	return authCmd
}

func runAuthCreateKey(_ *cobra.Command, _ []string) error {
	if !auth.ValidScope(flagAuthScope) {
		return fmt.Errorf("invalid scope %q: must be one of ingest, query, admin, full", flagAuthScope)
	}
	if flagAuthMaxConcurrent < 0 {
		return fmt.Errorf("invalid --max-concurrent %d: must not be negative", flagAuthMaxConcurrent)
	}
	if len(flagAuthIndexes) > 0 && (len(flagAuthReadIndexes) > 0 || len(flagAuthWriteIndexes) > 0) {
		return fmt.Errorf("cannot combine --indexes with --read-indexes or --write-indexes")
	}

	input := client.CreateKeyInput{
		Name:          flagAuthKeyName,
		Scope:         flagAuthScope,
		Description:   flagAuthDescription,
		MaxConcurrent: flagAuthMaxConcurrent,
		Indexes:       flagAuthIndexes,
		ReadIndexes:   flagAuthReadIndexes,
		WriteIndexes:  flagAuthWriteIndexes,
	}
	if flagAuthExpires != "" && flagAuthExpires != "never" {
		input.ExpiresIn = flagAuthExpires
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	created, err := apiClient().AuthCreateKeyWithOpts(ctx, input)
	if err != nil {
		return err
	}

	if globalFormat == formatJSON {
		return json.NewEncoder(os.Stdout).Encode(created)
	}

	t := ui.Stderr

	printSuccess("API key created\n")
	fmt.Fprintln(os.Stderr)
	fmt.Fprintln(os.Stderr, t.KeyValue("Name", created.Name))
	fmt.Fprintln(os.Stderr, t.KeyValue("ID", created.ID))
	fmt.Fprintln(os.Stderr, t.KeyValue("Scope", string(created.Scope)))

	if !created.ExpiresAt.IsZero() {
		remaining := time.Until(created.ExpiresAt)
		days := int(remaining.Hours() / 24)
		fmt.Fprintln(os.Stderr, t.KeyValue("Expires", fmt.Sprintf("%s (%dd)", created.ExpiresAt.Format("2006-01-02"), days)))
	} else {
		fmt.Fprintln(os.Stderr, t.KeyValue("Expires", "never"))
	}
	if created.Description != "" {
		fmt.Fprintln(os.Stderr, t.KeyValue("Description", created.Description))
	}
	if created.MaxConcurrent > 0 {
		fmt.Fprintln(os.Stderr, t.KeyValue("Max Concurrent", fmt.Sprintf("%d", created.MaxConcurrent)))
	}
	if !created.Indexes.IsEmpty() {
		fmt.Fprintln(os.Stderr, t.KeyValue("Indexes", formatKeyIndexes(created.Indexes)))
	}

	fmt.Fprintln(os.Stderr)
	fmt.Fprintf(os.Stderr, "  Token (shown once — save it now):\n")
	fmt.Fprintf(os.Stderr, "    %s\n", t.Bold.Render(created.Token))

	scope := created.Scope
	switch scope {
	case "ingest":
		printFilebeatSnippet(t, created)
	case "query":
		printQuerySnippet(t, created)
	}

	fmt.Fprintln(os.Stderr)

	return nil
}

// printFilebeatSnippet prints a ready-to-paste filebeat.yml snippet.
func printFilebeatSnippet(t *ui.Theme, created *client.AuthCreatedKey) {
	fmt.Fprintln(os.Stderr)
	fmt.Fprintf(os.Stderr, "  %s filebeat.yml %s\n",
		t.Dim.Render("───"),
		t.Dim.Render("─────────────────────────────────────────"))

	host := strings.TrimRight(globalServer, "/")

	fmt.Fprintf(os.Stderr, "  output.elasticsearch:\n")
	fmt.Fprintf(os.Stderr, "    hosts: [\"%s\"]\n", host)
	fmt.Fprintf(os.Stderr, "    api_key: \"%s\"\n", created.APIKeyComposite)
	fmt.Fprintf(os.Stderr, "    allow_older_versions: true\n")
	fmt.Fprintln(os.Stderr)
	fmt.Fprintf(os.Stderr, "  setup.ilm.enabled: false\n")
	fmt.Fprintf(os.Stderr, "  setup.template.enabled: false\n")

	fmt.Fprintf(os.Stderr, "  %s\n",
		t.Dim.Render("─────────────────────────────────────────────────────────────"))
}

// printQuerySnippet prints usage hints for query-scoped keys.
func printQuerySnippet(t *ui.Theme, created *client.AuthCreatedKey) {
	fmt.Fprintln(os.Stderr)
	fmt.Fprintf(os.Stderr, "  %s Usage %s\n",
		t.Dim.Render("───"),
		t.Dim.Render("───────────────────────────────────────────"))
	fmt.Fprintf(os.Stderr, "  CLI:      lynxdb query 'search source=main error' --token %s\n", truncateStr(created.Token, 20)+"...")
	fmt.Fprintf(os.Stderr, "  Header:   Authorization: Bearer %s\n", truncateStr(created.Token, 20)+"...")
	fmt.Fprintf(os.Stderr, "  %s\n",
		t.Dim.Render("─────────────────────────────────────────────────────────────"))
}

var authKeyColumns = []output.Column{
	{Key: "id", Header: "ID"},
	{Key: "name", Header: "NAME"},
	{Key: "scope", Header: "SCOPE"},
	{Key: "indexes", Header: "INDEXES"},
	{Key: "max_concurrent", Header: "MAX CONCURRENT"},
	{Key: "expires", Header: "EXPIRES"},
	{Key: "last_used", Header: "LAST USED"},
	{Key: "created", Header: "CREATED"},
}

func formatKeyIndexes(access auth.IndexAccess) string {
	if access.IsEmpty() {
		return "*"
	}
	if slices.Equal(access.Read, access.Write) {
		return strings.Join(access.Read, ",")
	}
	var parts []string
	if len(access.Read) > 0 {
		parts = append(parts, "r:"+strings.Join(access.Read, ","))
	}
	if len(access.Write) > 0 {
		parts = append(parts, "w:"+strings.Join(access.Write, ","))
	}
	return strings.Join(parts, " ")
}

func runAuthUpdateKey(_ *cobra.Command, args []string) error {
	if flagAuthMaxConcurrent < 0 {
		return fmt.Errorf("invalid --max-concurrent %d: must not be negative", flagAuthMaxConcurrent)
	}
	limit := flagAuthMaxConcurrent

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	updated, err := apiClient().AuthUpdateKey(ctx, args[0], client.UpdateKeyInput{
		MaxConcurrent: &limit,
	})
	if err != nil {
		return err
	}

	if globalFormat == formatJSON {
		return json.NewEncoder(os.Stdout).Encode(updated)
	}

	if updated.MaxConcurrent > 0 {
		printSuccess("Updated key %s (max_concurrent=%d)", updated.ID, updated.MaxConcurrent)
	} else {
		printSuccess("Updated key %s (max_concurrent=default)", updated.ID)
	}

	return nil
}

func runAuthListKeys(_ *cobra.Command, _ []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	keys, err := apiClient().AuthListKeys(ctx)
	if err != nil {
		return err
	}

	if jsonOutput() {
		for _, k := range keys {
			if err := printJSON(k); err != nil {
				return err
			}
		}

		return nil
	}

	if len(keys) == 0 {
		if !humanOutputActive() {
			return renderTabular(os.Stdout, authKeyColumns, nil, ui.Stdout)
		}
		printMeta("No API keys configured.")

		return nil
	}

	t := ui.Stdout
	rows := make([][]any, 0, len(keys))

	expiresSoon := 0
	for _, k := range keys {
		age := formatRelativeTime(k.CreatedAt.Format(time.RFC3339))
		lastUsed := "—"

		if !k.LastUsedAt.IsZero() {
			lastUsed = formatRelativeTime(k.LastUsedAt.Format(time.RFC3339))
		}

		name := k.Name
		if k.IsRoot {
			name = "[root]"
		}

		scope := k.Scope
		if scope == "" {
			scope = "full"
		}

		expires := "never"
		if !k.ExpiresAt.IsZero() {
			expires = k.ExpiresAt.Format("2006-01-02")
			if time.Until(k.ExpiresAt) < 30*24*time.Hour {
				expiresSoon++
			}
		}

		idValue := k.ID
		nameValue := name
		if humanOutputActive() {
			idValue = truncateStr(k.ID, 18)
			nameValue = truncateStr(name, 18)
		}

		maxConc := any(k.MaxConcurrent)
		if humanOutputActive() {
			if k.MaxConcurrent > 0 {
				maxConc = fmt.Sprintf("%d", k.MaxConcurrent)
			} else {
				maxConc = "default"
			}
		}

		indexesValue := formatKeyIndexes(k.Indexes)
		if humanOutputActive() {
			indexesValue = truncateStr(indexesValue, 24)
		}

		rows = append(rows, []any{
			idValue,
			nameValue,
			scope,
			indexesValue,
			maxConc,
			expires,
			lastUsed,
			age,
		})
	}
	if err := renderTabular(os.Stdout, authKeyColumns, rows, t); err != nil {
		return err
	}

	if humanOutputActive() {
		summary := fmt.Sprintf("  %d keys", len(keys))
		if expiresSoon > 0 {
			summary += fmt.Sprintf("  •  %d expires soon (< 30d)", expiresSoon)
		}
		fmt.Fprintf(os.Stderr, "\n%s\n", summary)
	}

	return nil
}

func runAuthRevokeKey(_ *cobra.Command, args []string) error {
	id := args[0]

	if !flagAuthYes && isStdinTTY() {
		if !confirmAction(fmt.Sprintf("Revoke key %s? This will immediately reject all requests using this key.", id)) {
			fmt.Fprintln(os.Stderr, "  Aborted.")

			return nil
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := apiClient().AuthRevokeKey(ctx, id); err != nil {
		return err
	}

	printSuccess("Key revoked")

	return nil
}

func runAuthRotateRoot(_ *cobra.Command, _ []string) error {
	if !flagAuthYes && isStdinTTY() {
		msg := "This will generate a new root key and revoke the current one.\n" +
			"  All clients using the current root key will lose access."
		if !confirmAction(msg) {
			fmt.Fprintln(os.Stderr, "  Aborted.")

			return nil
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	result, err := apiClient().AuthRotateRoot(ctx)
	if err != nil {
		return err
	}

	t := ui.Stderr
	printSuccess("New root key:\n")
	fmt.Fprintf(os.Stderr, "\n    %s\n\n", t.Bold.Render(result.Token))
	fmt.Fprintf(os.Stderr, "  %s\n", t.Dim.Render("Save this key now. It will NOT be shown again."))
	fmt.Fprintf(os.Stderr, "  %s\n", t.Dim.Render(fmt.Sprintf("Old root key (%s) has been revoked.", result.RevokedKeyID)))

	if err := auth.SaveToken(globalServer, result.Token); err != nil {
		printWarning("Could not update credentials file: %v", err)
	}

	return nil
}

func runAuthStatus(_ *cobra.Command, _ []string) error {
	t := ui.Stderr
	fmt.Fprintln(os.Stderr, t.KeyValue("Server", globalServer))

	if strings.HasPrefix(globalServer, "https://") {
		_, fp, loadErr := auth.LoadCredentials(globalServer)
		if loadErr == nil && fp != "" {
			fmt.Fprintln(os.Stderr, t.KeyValue("TLS", "TOFU (fingerprint saved)"))
			fmt.Fprintln(os.Stderr, t.KeyValue("Fingerprint", fp))
		} else if globalTLSSkipVerify {
			fmt.Fprintln(os.Stderr, t.KeyValue("TLS", t.Warning.Render("skip-verify (insecure)")))
		} else {
			fmt.Fprintln(os.Stderr, t.KeyValue("TLS", "CA-verified"))
		}
	} else {
		fmt.Fprintln(os.Stderr, t.KeyValue("TLS", t.Dim.Render("off")))
	}

	token := resolveToken()
	if token == "" {
		fmt.Fprintln(os.Stderr, t.KeyValue("Auth", t.Dim.Render("unknown (no saved credentials)")))

		return nil
	}

	c := client.NewClient(
		client.WithBaseURL(globalServer),
		client.WithAuthToken(token),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := c.Status(ctx)
	if err != nil {
		if client.IsAuthRequired(err) {
			fmt.Fprintln(os.Stderr, t.KeyValue("Auth", "enabled"))
			fmt.Fprintln(os.Stderr, t.KeyValue("Status", t.Error.Render("invalid credentials")))

			return nil
		}

		return fmt.Errorf("connect to %s: %w", globalServer, err)
	}

	prefix := auth.KeyPrefix(token)
	fmt.Fprintln(os.Stderr, t.KeyValue("Your key", prefix+"..."))
	fmt.Fprintln(os.Stderr, t.KeyValue("Status", t.Success.Render("authenticated")))

	return nil
}

// formatRelativeTime renders an RFC 3339 timestamp as an age such as "5m ago".
func formatRelativeTime(iso string) string {
	t, err := time.Parse(time.RFC3339Nano, iso)
	if err != nil {
		t, err = time.Parse(time.RFC3339, iso)
		if err != nil {
			return iso
		}
	}

	d := time.Since(t)

	switch {
	case d < time.Minute:
		return "just now"
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	case d < 30*24*time.Hour:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	default:
		return fmt.Sprintf("%dmo ago", int(d.Hours()/(24*30)))
	}
}
