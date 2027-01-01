package cli

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/output"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

var (
	flagInitSystem    bool
	configSetDryRun   bool
	configResetDryRun bool
	profileURL        string
	profileToken      string
)

// Shared CLI override flags — used by both "server" and "config" commands.
var (
	flagAddr     string
	flagDataDir  string
	flagLogLevel string
)

func newConfigCmd(app *App) *cobra.Command {
	configCmd := &cobra.Command{
		Use:   "config",
		Short: "Show current configuration",
		RunE:  runConfigShow,
	}

	configInitCmd := &cobra.Command{
		Use:   "init",
		Short: "Create default config file",
		RunE:  runConfigInit,
	}

	configValidateCmd := &cobra.Command{
		Use:   "validate",
		Short: "Validate config file",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runConfigValidate(app, cmd, args)
		},
	}

	configReloadCmd := &cobra.Command{
		Use:   "reload",
		Short: "Reload server config (sends SIGHUP)",
		RunE:  runConfigReload,
	}

	configGetCmd := &cobra.Command{
		Use:   "get <key>",
		Short: "Show a single config value",
		Example: `  lynxdb config get retention
  lynxdb config get storage.partition
  lynxdb config get listen`,
		Args: cobra.ExactArgs(1),
		RunE: runConfigGet,
		ValidArgsFunction: func(_ *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
			return config.KnownKeyNames(), cobra.ShellCompDirectiveNoFileComp
		},
	}

	configSetCmd := &cobra.Command{
		Use:   "set <key> <value>",
		Short: "Set a config value in the config file",
		Example: `  lynxdb config set retention 30d
  lynxdb config set storage.partition 1h
  lynxdb config set log_level debug
  lynxdb config set retention 1d --dry-run`,
		Args: cobra.ExactArgs(2),
		RunE: runConfigSet,
		ValidArgsFunction: func(_ *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
			if len(args) == 0 {
				return config.KnownKeyNames(), cobra.ShellCompDirectiveNoFileComp
			}

			return nil, cobra.ShellCompDirectiveNoFileComp
		},
	}

	configEditCmd := &cobra.Command{
		Use:   "edit",
		Short: "Open config file in $EDITOR",
		RunE:  runConfigEdit,
	}

	configPathCmd := &cobra.Command{
		Use:   "path",
		Short: "Print config file path",
		RunE:  runConfigPath,
	}

	configResetCmd := &cobra.Command{
		Use:   "reset",
		Short: "Reset config file to defaults (with confirmation)",
		RunE:  runConfigReset,
	}

	configAddProfileCmd := &cobra.Command{
		Use:   "add-profile <name>",
		Short: "Add or update a connection profile",
		Example: `  lynxdb config add-profile prod --url https://lynxdb.company.com --token xxx
  lynxdb config add-profile staging --url https://staging.company.com`,
		Args: cobra.ExactArgs(1),
		RunE: runConfigAddProfile,
	}

	configListProfilesCmd := &cobra.Command{
		Use:   "list-profiles",
		Short: "List all connection profiles",
		RunE:  runConfigListProfiles,
	}

	configRemoveProfileCmd := &cobra.Command{
		Use:   "remove-profile <name>",
		Short: "Remove a connection profile",
		Args:  cobra.ExactArgs(1),
		RunE:  runConfigRemoveProfile,
	}

	configAddProfileCmd.Flags().StringVar(&profileURL, "url", "", "Server URL for the profile (required)")
	configAddProfileCmd.Flags().StringVar(&profileToken, "token", "", "Authentication token (optional)")
	_ = configAddProfileCmd.MarkFlagRequired("url")

	// Override flags available on config and its subcommands (show, validate).
	configCmd.PersistentFlags().StringVar(&flagAddr, "addr", "", "Listen address override")
	configCmd.PersistentFlags().StringVar(&flagDataDir, "data-dir", "", "Data directory override")
	configCmd.PersistentFlags().StringVar(&flagLogLevel, "log-level", "", "Log level override")

	configInitCmd.Flags().BoolVar(&flagInitSystem, "system", false, "Write to /etc/lynxdb/config.yaml")
	configSetCmd.Flags().BoolVar(&configSetDryRun, "dry-run", false, "Show what would change without applying")
	configResetCmd.Flags().BoolVar(&configResetDryRun, "dry-run", false, "Show what would be reset without applying")
	configCmd.AddCommand(configInitCmd)
	configCmd.AddCommand(configValidateCmd)
	configCmd.AddCommand(configReloadCmd)
	configCmd.AddCommand(configGetCmd)
	configCmd.AddCommand(configSetCmd)
	configCmd.AddCommand(configEditCmd)
	configCmd.AddCommand(configPathCmd)
	configCmd.AddCommand(configResetCmd)
	configCmd.AddCommand(configAddProfileCmd)
	configCmd.AddCommand(configListProfilesCmd)
	configCmd.AddCommand(configRemoveProfileCmd)

	return configCmd
}

// sectionForKey returns the section prefix for a dotted config key.
func sectionForKey(key string) string {
	if idx := strings.IndexByte(key, '.'); idx >= 0 {
		return key[:idx]
	}

	return ""
}

// applyCLIOverrides applies explicitly-set CLI flags to cfg and returns both
// the CLIOverride list (for config show) and the flag name list (for startup banner).
// Parse errors for duration/bytesize flags are propagated instead of silently ignored.
func applyCLIOverrides(cmd *cobra.Command, cfg *config.Config) ([]config.CLIOverride, []string, error) {
	var cli []config.CLIOverride
	var flags []string

	checkStr := func(flagName, key, value string, apply func()) {
		if cmd.Flags().Changed(flagName) {
			apply()
			cli = append(cli, config.CLIOverride{Key: key, Value: value, Flag: "--" + flagName})
			flags = append(flags, "--"+flagName)
		}
	}

	checkStr("addr", "listen", flagAddr, func() { cfg.Listen = flagAddr })
	checkStr("data-dir", "data_dir", flagDataDir, func() { cfg.DataDir = flagDataDir })
	checkStr("log-level", "log_level", flagLogLevel, func() { cfg.LogLevel = flagLogLevel })
	checkStr("auth-root-key-file", "auth.root_key_file", flagAuthRootKeyFile, func() { cfg.Auth.RootKeyFile = flagAuthRootKeyFile })

	if cmd.Flags().Changed("ingest-es-enabled") {
		cfg.Ingest.ESCompat.Enabled = flagIngestESEnabled
		cli = append(cli, config.CLIOverride{Key: "ingest.es_compat.enabled", Value: strconv.FormatBool(flagIngestESEnabled), Flag: "--ingest-es-enabled"})
		flags = append(flags, "--ingest-es-enabled")
	}
	checkStr("ingest-es-version", "ingest.es_compat.advertised_version", flagIngestESVersion, func() {
		cfg.Ingest.ESCompat.AdvertisedVersion = flagIngestESVersion
	})
	checkStr("otlp-http-listen", "ingest.otlp.http_listen", flagOTLPHTTPListen, func() {
		cfg.Ingest.OTLP.HTTPListen = flagOTLPHTTPListen
	})
	checkStr("otlp-grpc-listen", "ingest.otlp.grpc_listen", flagOTLPGRPCListen, func() {
		cfg.Ingest.OTLP.GRPCListen = flagOTLPGRPCListen
	})
	checkStr("ch-http-addr", "http.ch_listen", flagCHHTTPAddr, func() {
		cfg.HTTP.CHListen = flagCHHTTPAddr
	})
	if cmd.Flags().Changed("otlp-grpc-max-recv-bytes") {
		b, err := config.ParseByteSize(flagOTLPGRPCMaxRecvBytes)
		if err != nil {
			return nil, nil, err
		}
		cfg.Ingest.OTLP.GRPCMaxRecvBytes = b
		cli = append(cli, config.CLIOverride{Key: "ingest.otlp.grpc_max_recv_bytes", Value: b.String(), Flag: "--otlp-grpc-max-recv-bytes"})
		flags = append(flags, "--otlp-grpc-max-recv-bytes")
	}
	if cmd.Flags().Changed("otlp-max-span-bytes") {
		b, err := config.ParseByteSize(flagOTLPMaxSpanBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --otlp-max-span-bytes: %w", err)
		}
		cfg.Ingest.OTLP.MaxSpanBytes = b
		cli = append(cli, config.CLIOverride{Key: "ingest.otlp.max_span_bytes", Value: b.String(), Flag: "--otlp-max-span-bytes"})
		flags = append(flags, "--otlp-max-span-bytes")
	}
	if cmd.Flags().Changed("ingest-max-compressed-body-bytes") {
		b, err := config.ParseByteSize(flagIngestMaxCompressedBodyBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --ingest-max-compressed-body-bytes: %w", err)
		}
		cfg.Ingest.Limits.MaxCompressedBodyBytes = b
		cli = append(cli, config.CLIOverride{Key: "ingest.limits.max_compressed_body_bytes", Value: b.String(), Flag: "--ingest-max-compressed-body-bytes"})
		flags = append(flags, "--ingest-max-compressed-body-bytes")
	}
	if cmd.Flags().Changed("ingest-max-decompressed-body-bytes") {
		b, err := config.ParseByteSize(flagIngestMaxDecompressedBodyBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --ingest-max-decompressed-body-bytes: %w", err)
		}
		cfg.Ingest.Limits.MaxDecompressedBodyBytes = b
		cli = append(cli, config.CLIOverride{Key: "ingest.limits.max_decompressed_body_bytes", Value: b.String(), Flag: "--ingest-max-decompressed-body-bytes"})
		flags = append(flags, "--ingest-max-decompressed-body-bytes")
	}
	if cmd.Flags().Changed("ingest-max-buffer-bytes") {
		b, err := config.ParseByteSize(flagIngestMaxBufferBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --ingest-max-buffer-bytes: %w", err)
		}
		cfg.Ingest.MaxBufferBytes = b
		cli = append(cli, config.CLIOverride{Key: "ingest.max_buffer_bytes", Value: b.String(), Flag: "--ingest-max-buffer-bytes"})
		flags = append(flags, "--ingest-max-buffer-bytes")
	}
	if cmd.Flags().Changed("ingest-buffer-wait-timeout") {
		d, err := config.ParseDuration(flagIngestBufferWaitTimeout)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --ingest-buffer-wait-timeout: %w", err)
		}
		cfg.Ingest.BufferWaitTimeout = d
		cli = append(cli, config.CLIOverride{Key: "ingest.buffer_wait_timeout", Value: d.String(), Flag: "--ingest-buffer-wait-timeout"})
		flags = append(flags, "--ingest-buffer-wait-timeout")
	}
	for _, opt := range []struct {
		key string
		dst *int
	}{
		{"throttle_runs_to_merge", &cfg.Ingest.ThrottleRunsToMerge},
		{"max_runs_to_merge", &cfg.Ingest.MaxRunsToMerge},
		{"throttle_parts", &cfg.Ingest.ThrottleParts},
		{"max_parts", &cfg.Ingest.MaxParts},
	} {
		name := "ingest-" + strings.ReplaceAll(opt.key, "_", "-")
		if cmd.Flags().Changed(name) {
			n, err := cmd.Flags().GetInt(name)
			if err != nil {
				return nil, nil, err
			}
			*opt.dst = n
			cli = append(cli, config.CLIOverride{Key: "ingest." + opt.key, Value: strconv.Itoa(n), Flag: "--" + name})
			flags = append(flags, "--"+name)
		}
	}
	if cmd.Flags().Changed("ingest-backpressure-wait-timeout") {
		d, err := config.ParseDuration(cmd.Flags().Lookup("ingest-backpressure-wait-timeout").Value.String())
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --ingest-backpressure-wait-timeout: %w", err)
		}
		cfg.Ingest.BackpressureWaitTimeout = d
		cli = append(cli, config.CLIOverride{Key: "ingest.backpressure_wait_timeout", Value: d.String(), Flag: "--ingest-backpressure-wait-timeout"})
		flags = append(flags, "--ingest-backpressure-wait-timeout")
	}
	if cmd.Flags().Changed("ingest-max-indexes") {
		cfg.Ingest.MaxIndexes = flagIngestMaxIndexes
		cli = append(cli, config.CLIOverride{Key: "ingest.max_indexes", Value: strconv.Itoa(flagIngestMaxIndexes), Flag: "--ingest-max-indexes"})
		flags = append(flags, "--ingest-max-indexes")
	}
	if cmd.Flags().Changed("storage-merge-memory") {
		b, err := config.ParseByteSize(flagStorageMergeMemory)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-merge-memory: %w", err)
		}
		cfg.Storage.MergeMemory = b
		cli = append(cli, config.CLIOverride{Key: "storage.merge_memory", Value: b.String(), Flag: "--storage-merge-memory"})
		flags = append(flags, "--storage-merge-memory")
	}
	for _, item := range []struct {
		key   string
		dst   *int
		value int
	}{
		{"merge_workers", &cfg.Storage.MergeWorkers, flagStorageMergeWorkers},
		{"merge_fan_in", &cfg.Storage.MergeFanIn, flagStorageMergeFanIn},
		{"merge_max_concurrent", &cfg.Storage.MergeMaxConcurrent, flagStorageMergeMaxConcurrent},
		{"merge_backlog", &cfg.Storage.MergeBacklog, flagStorageMergeBacklog},
		{"merge_boost_workers", &cfg.Storage.MergeBoostWorkers, flagStorageMergeBoostWorkers},
		{"lone_rewrite_workers", &cfg.Storage.LoneRewriteWorkers, flagStorageLoneRewriteWorkers},
		{"merge_defer_word_index_tier", &cfg.Storage.MergeDeferWordIndexTier, flagStorageMergeDeferWordIndexTier},
		{"max_open_fds", &cfg.Storage.MaxOpenFDs, flagStorageMaxOpenFDs},
		{"max_mapped_parts", &cfg.Storage.MaxMappedParts, flagStorageMaxMappedParts},
		{"flush_part_min_rows", &cfg.Storage.FlushPartMinRows, flagStorageFlushPartMinRows},
		{"flush_max_parts", &cfg.Storage.FlushMaxParts, flagStorageFlushMaxParts},
	} {
		name := "storage-" + strings.ReplaceAll(item.key, "_", "-")
		if cmd.Flags().Changed(name) {
			*item.dst = item.value
			cli = append(cli, config.CLIOverride{Key: "storage." + item.key, Value: strconv.Itoa(item.value), Flag: "--" + name})
			flags = append(flags, "--"+name)
		}
	}
	if cmd.Flags().Changed("storage-flush-interval") {
		d, err := config.ParseDuration(flagStorageFlushInterval)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-flush-interval: %w", err)
		}
		cfg.Storage.FlushInterval = d
		cli = append(cli, config.CLIOverride{Key: "storage.flush_interval", Value: d.String(), Flag: "--storage-flush-interval"})
		flags = append(flags, "--storage-flush-interval")
	}
	if cmd.Flags().Changed("storage-flush-bytes") {
		b, err := config.ParseByteSize(flagStorageFlushBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-flush-bytes: %w", err)
		}
		cfg.Storage.FlushBytes = b
		cli = append(cli, config.CLIOverride{Key: "storage.flush_bytes", Value: b.String(), Flag: "--storage-flush-bytes"})
		flags = append(flags, "--storage-flush-bytes")
	}
	if cmd.Flags().Changed("storage-buffer-bytes") {
		b, err := config.ParseByteSize(flagStorageBufferBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-buffer-bytes: %w", err)
		}
		cfg.Storage.BufferBytes = b
		cli = append(cli, config.CLIOverride{Key: "storage.buffer_bytes", Value: b.String(), Flag: "--storage-buffer-bytes"})
		flags = append(flags, "--storage-buffer-bytes")
	}
	if cmd.Flags().Changed("storage-spill-dir") {
		cfg.Storage.SpillDir = flagStorageSpillDir
		cli = append(cli, config.CLIOverride{Key: "storage.spill_dir", Value: flagStorageSpillDir, Flag: "--storage-spill-dir"})
		flags = append(flags, "--storage-spill-dir")
	}
	if cmd.Flags().Changed("storage-max-spill-bytes") {
		b, err := config.ParseByteSize(flagStorageMaxSpillBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-max-spill-bytes: %w", err)
		}
		cfg.Storage.MaxSpillBytes = b
		cli = append(cli, config.CLIOverride{Key: "storage.max_spill_bytes", Value: b.String(), Flag: "--storage-max-spill-bytes"})
		flags = append(flags, "--storage-max-spill-bytes")
	}
	if cmd.Flags().Changed("storage-cold-local-dir") {
		cfg.Storage.ColdLocalDir = flagStorageColdLocalDir
		cli = append(cli, config.CLIOverride{Key: "storage.cold_local_dir", Value: flagStorageColdLocalDir, Flag: "--storage-cold-local-dir"})
		flags = append(flags, "--storage-cold-local-dir")
	}
	if cmd.Flags().Changed("storage-cold-local-after") {
		d, err := config.ParseDuration(flagStorageColdLocalAfter)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-cold-local-after: %w", err)
		}
		cfg.Storage.ColdLocalAfter = d
		cli = append(cli, config.CLIOverride{Key: "storage.cold_local_after", Value: d.String(), Flag: "--storage-cold-local-after"})
		flags = append(flags, "--storage-cold-local-after")
	}
	if cmd.Flags().Changed("storage-cold-local-on-missing") {
		cfg.Storage.ColdLocalOnMissing = flagStorageColdLocalOnMissing
		cli = append(cli, config.CLIOverride{Key: "storage.cold_local_on_missing", Value: flagStorageColdLocalOnMissing, Flag: "--storage-cold-local-on-missing"})
		flags = append(flags, "--storage-cold-local-on-missing")
	}
	if cmd.Flags().Changed("storage-hot-max-bytes") {
		b, err := config.ParseByteSize(flagStorageHotMaxBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-hot-max-bytes: %w", err)
		}
		cfg.Storage.HotMaxBytes = b
		cli = append(cli, config.CLIOverride{Key: "storage.hot_max_bytes", Value: b.String(), Flag: "--storage-hot-max-bytes"})
		flags = append(flags, "--storage-hot-max-bytes")
	}
	if cmd.Flags().Changed("storage-move-factor") {
		cfg.Storage.MoveFactor = flagStorageMoveFactor
		cli = append(cli, config.CLIOverride{Key: "storage.move_factor", Value: strconv.FormatFloat(flagStorageMoveFactor, 'f', -1, 64), Flag: "--storage-move-factor"})
		flags = append(flags, "--storage-move-factor")
	}
	if cmd.Flags().Changed("storage-staging-max-bytes") {
		b, err := config.ParseByteSize(flagStorageStagingMaxBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-staging-max-bytes: %w", err)
		}
		cfg.Storage.StagingMaxBytes = b
		cli = append(cli, config.CLIOverride{Key: "storage.staging_max_bytes", Value: b.String(), Flag: "--storage-staging-max-bytes"})
		flags = append(flags, "--storage-staging-max-bytes")
	}
	if cmd.Flags().Changed("storage-tier-bandwidth-limit") {
		b, err := config.ParseByteSize(flagStorageTierBandwidthLimit)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-tier-bandwidth-limit: %w", err)
		}
		cfg.Storage.TierBandwidthLimit = b
		cli = append(cli, config.CLIOverride{Key: "storage.tier_bandwidth_limit", Value: b.String(), Flag: "--storage-tier-bandwidth-limit"})
		flags = append(flags, "--storage-tier-bandwidth-limit")
	}
	if cmd.Flags().Changed("storage-mode") {
		cfg.Storage.Mode = flagStorageMode
		cli = append(cli, config.CLIOverride{Key: "storage.mode", Value: flagStorageMode, Flag: "--storage-mode"})
		flags = append(flags, "--storage-mode")
	}
	if cmd.Flags().Changed("storage-s3-bucket") {
		cfg.Storage.S3.Bucket = flagStorageS3Bucket
		cli = append(cli, config.CLIOverride{Key: "storage.s3.bucket", Value: flagStorageS3Bucket, Flag: "--storage-s3-bucket"})
		flags = append(flags, "--storage-s3-bucket")
	}
	if cmd.Flags().Changed("storage-s3-prefix") {
		cfg.Storage.S3.Prefix = flagStorageS3Prefix
		cli = append(cli, config.CLIOverride{Key: "storage.s3.prefix", Value: flagStorageS3Prefix, Flag: "--storage-s3-prefix"})
		flags = append(flags, "--storage-s3-prefix")
	}
	if cmd.Flags().Changed("storage-s3-endpoint") {
		cfg.Storage.S3.Endpoint = flagStorageS3Endpoint
		cli = append(cli, config.CLIOverride{Key: "storage.s3.endpoint", Value: flagStorageS3Endpoint, Flag: "--storage-s3-endpoint"})
		flags = append(flags, "--storage-s3-endpoint")
	}
	if cmd.Flags().Changed("storage-s3-region") {
		cfg.Storage.S3.Region = flagStorageS3Region
		cli = append(cli, config.CLIOverride{Key: "storage.s3.region", Value: flagStorageS3Region, Flag: "--storage-s3-region"})
		flags = append(flags, "--storage-s3-region")
	}
	if cmd.Flags().Changed("storage-s3-cold-after") {
		d, err := config.ParseDuration(flagStorageS3ColdAfter)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --storage-s3-cold-after: %w", err)
		}
		cfg.Storage.S3.ColdAfter = d
		cli = append(cli, config.CLIOverride{Key: "storage.s3.cold_after", Value: d.String(), Flag: "--storage-s3-cold-after"})
		flags = append(flags, "--storage-s3-cold-after")
	}
	if cmd.Flags().Changed("storage-s3-on-unavailable") {
		cfg.Storage.S3.OnUnavailable = flagStorageS3OnUnavailable
		cli = append(cli, config.CLIOverride{Key: "storage.s3.on_unavailable", Value: flagStorageS3OnUnavailable, Flag: "--storage-s3-on-unavailable"})
		flags = append(flags, "--storage-s3-on-unavailable")
	}
	if cmd.Flags().Changed("query-max-memory") {
		b, err := config.ParseByteSize(flagQueryMaxMemory)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --query-max-memory: %w", err)
		}
		cfg.Query.MaxMemory = b
		cli = append(cli, config.CLIOverride{Key: "query.max_memory", Value: b.String(), Flag: "--query-max-memory"})
		flags = append(flags, "--query-max-memory")
	}
	if cmd.Flags().Changed("query-max-total-memory") {
		b, err := config.ParseByteSize(flagQueryMaxTotalMemory)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid --query-max-total-memory: %w", err)
		}
		cfg.Query.MaxTotalMemory = b
		cli = append(cli, config.CLIOverride{Key: "query.max_total_memory", Value: b.String(), Flag: "--query-max-total-memory"})
		flags = append(flags, "--query-max-total-memory")
	}
	if cmd.Flags().Changed("query-max-workers") {
		cfg.Query.MaxWorkers = flagQueryMaxWorkers
		cli = append(cli, config.CLIOverride{Key: "query.max_workers", Value: strconv.Itoa(flagQueryMaxWorkers), Flag: "--query-max-workers"})
		flags = append(flags, "--query-max-workers")
	}

	return cli, flags, nil
}

func runConfigShow(cmd *cobra.Command, args []string) error {
	cfg, cfgPath, _, warnings, err := config.LoadWithOverrides(flagConfigPath)
	if err != nil {
		return err
	}

	t := ui.Stdout

	// Print warnings for unknown keys.
	for _, w := range warnings {
		printWarning("%s", w)
	}

	// Collect and apply CLI overrides.
	cli, _, err := applyCLIOverrides(cmd, cfg)
	if err != nil {
		return err
	}

	entries := config.EntriesWithCLI(flagConfigPath, cli)

	// Print header.
	if cfgPath != "" {
		fmt.Printf("  %s %s\n\n", t.Bold.Render("Config file:"), cfgPath)
	} else {
		fmt.Printf("  %s\n\n", t.Dim.Render("No config file found (using defaults)"))
	}

	// Group entries by section with blank-line separators.
	prevSection := "\x00" // sentinel: no section yet
	for _, e := range entries {
		section := sectionForKey(e.Key)
		if section != prevSection {
			if prevSection != "\x00" {
				fmt.Println()
			}
			switch section {
			case "":
				fmt.Printf("  %s\n", t.Bold.Render("Server"))
			case "storage":
				fmt.Printf("  %s\n", t.Bold.Render("Storage"))
			case "query":
				fmt.Printf("  %s\n", t.Bold.Render("Query"))
			case "ingest":
				fmt.Printf("  %s\n", t.Bold.Render("Ingest"))
			case "http":
				fmt.Printf("  %s\n", t.Bold.Render("HTTP"))
			}
			prevSection = section
		}
		fmt.Printf("  %-40s %-25s %s\n", e.Key+":", e.Value, t.Dim.Render(fmt.Sprintf("(%s)", e.Source)))
	}
	rootPool := mem.NewRootPool(mem.EffectiveMemoryLimit())
	if strings.TrimSpace(cfg.Storage.EffectiveObjectStore().URI) == "" {
		rootPool.DisableCachePool()
	}
	if cfg.Query.MaxTotalMemory > 0 {
		rootPool.ConfigureQueryLimit(int64(cfg.Query.MaxTotalMemory))
	}
	if cfg.Ingest.MaxBufferBytes > 0 {
		rootPool.ConfigureIngestLimit(int64(cfg.Ingest.MaxBufferBytes))
	}
	mergeClamped := false
	if cfg.Storage.MergeMemory > 0 {
		mergeClamped = rootPool.ConfigureMergeLimit(int64(cfg.Storage.MergeMemory))
	}
	if rootPool.EffectiveLimit > 0 || rootPool.Query.Limit() > 0 || rootPool.Ingest.Limit() > 0 || rootPool.Merge.Limit() > 0 {
		if prevSection != "\x00" {
			fmt.Println()
		}
		memSource := "auto"
		if mem.HasGOMEMLIMIT() && os.Getenv("GOMEMLIMIT") != "off" {
			memSource = "GOMEMLIMIT"
		}
		fmt.Printf("  %s\n", t.Bold.Render("Memory"))
		printMemRow := func(key, val, src string) {
			fmt.Printf("  %-40s %-25s %s\n", key+":", val, t.Dim.Render(fmt.Sprintf("(%s)", src)))
		}
		if rootPool.EffectiveLimit > 0 {
			printMemRow("memory.effective_limit", formatBytes(rootPool.EffectiveLimit), memSource)
		}
		ingestPoolSrc := "15%"
		if cfg.Ingest.MaxBufferBytes > 0 {
			ingestPoolSrc = "ingest.max_buffer_bytes"
		}
		if rootPool.Ingest.Limit() > 0 {
			printMemRow("memory.pool.ingest", formatBytes(rootPool.Ingest.Limit()), ingestPoolSrc)
		}
		mergePoolSrc := "20%"
		if cfg.Storage.MergeMemory > 0 {
			mergePoolSrc = "storage.merge_memory"
			if mergeClamped {
				mergePoolSrc = "clamped to effective memory"
			}
		}
		if rootPool.Merge.Limit() > 0 {
			printMemRow("memory.pool.merge", formatBytes(rootPool.Merge.Limit()), mergePoolSrc)
		}
		if rootPool.EffectiveLimit > 0 {
			if rootPool.CachePoolDisabled() {
				printMemRow("memory.pool.cache", "0", "disabled (local mode)")
			} else {
				printMemRow("memory.pool.cache", formatBytes(rootPool.Cache.Limit()), "20%, 5% floor")
			}
		}
		queryPoolSrc := "45%, elastic 60%"
		if rootPool.CachePoolDisabled() {
			queryPoolSrc = "65% (local mode)"
		}
		if cfg.Query.MaxTotalMemory > 0 {
			queryPoolSrc = "query.max_total_memory"
		}
		printMemRow("memory.pool.query", formatBytes(rootPool.Query.Limit()), queryPoolSrc)

		var effPerQuery int64
		perQuerySrc := "auto: min(32gb, 80% of query pool)"
		if cfg.Query.MaxMemory > 0 {
			effPerQuery = int64(cfg.Query.MaxMemory)
			perQuerySrc = "query.max_memory"
			if elastic := rootPool.Query.ElasticLimit(); elastic > 0 && effPerQuery > elastic {
				effPerQuery = elastic
				perQuerySrc = "capped by query pool"
			}
		} else {
			effPerQuery = mem.AutoQueryMaxMemory(rootPool.Query.ElasticLimit())
		}
		if effPerQuery > 0 {
			printMemRow("memory.query.max_memory", formatBytes(effPerQuery), perQuerySrc)
		}
	}
	fmt.Println()

	return nil
}

func runConfigInit(cmd *cobra.Command, args []string) error {
	path := flagConfigPath
	if path == "" {
		if flagInitSystem {
			path = "/etc/lynxdb/config.yaml"
		} else {
			path = config.DefaultConfigFilePath()
		}
	}

	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("config file already exists: %s", path)
	}

	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create config directory: %w", err)
		}
	}

	if err := os.WriteFile(path, config.DefaultsTemplate, 0o600); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	fmt.Printf("  %s Created config template at %s\n", ui.Stdout.IconOK(), path)

	return nil
}

// printConfigError prints err with the setting or the line of the file it is
// about. With JSON output, the error that the command returns is enough.
func printConfigError(err error, path string) {
	if jsonErrors() {
		return
	}
	fmt.Fprintln(os.Stderr, config.FormatConfigError(err, path))
}

func runConfigValidate(app *App, cmd *cobra.Command, args []string) error {
	cfg, path, _, warnings, err := config.LoadWithOverrides(flagConfigPath)
	if err != nil {
		printConfigError(err, path)

		return err
	}
	if err := app.runExtraConfigLoaders(path); err != nil {
		printConfigError(err, path)

		return err
	}

	t := ui.Stdout

	// Print warnings for unknown keys.
	for _, w := range warnings {
		printWarning("%s", w)
	}

	// Collect and apply CLI overrides before validation.
	cli, _, err := applyCLIOverrides(cmd, cfg)
	if err != nil {
		return err
	}

	if err := cfg.Validate(); err != nil {
		printConfigError(err, path)

		return err
	}
	for _, w := range cfg.ValidateWarnings(mem.EffectiveMemoryLimit()) {
		printWarning("%s", w)
	}

	if path != "" {
		fmt.Printf("  %s Config file %s is valid.\n", t.IconOK(), path)
	} else {
		fmt.Printf("  %s Using defaults (no config file), configuration is valid.\n", t.IconOK())
	}

	// Show non-default values.
	entries := config.EntriesWithCLI(flagConfigPath, cli)
	var nonDefault []config.Entry
	for _, e := range entries {
		if e.Source != "default" {
			nonDefault = append(nonDefault, e)
		}
	}
	if len(nonDefault) > 0 {
		fmt.Printf("\n  %s\n", t.Bold.Render("Non-default values:"))
		for _, e := range nonDefault {
			fmt.Printf("  %-40s %-15s %s\n", e.Key+":", e.Value, t.Dim.Render(fmt.Sprintf("(%s)", e.Source)))
		}
	}

	return nil
}

func runConfigReload(cmd *cobra.Command, args []string) error {
	pid, err := findServerPID()
	if err != nil {
		return fmt.Errorf("find server process: %w", err)
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return fmt.Errorf("find process %d: %w", pid, err)
	}
	if err := proc.Signal(syscall.SIGHUP); err != nil {
		return fmt.Errorf("send SIGHUP to %d: %w", pid, err)
	}
	printSuccess("Sent SIGHUP to LynxDB server (PID %d)", pid)

	return nil
}

func runConfigGet(_ *cobra.Command, args []string) error {
	key := args[0]

	value, source, err := config.GetValue(flagConfigPath, key)
	if err != nil {
		return err
	}

	if isJSONFormat() {
		fmt.Printf("{\"key\":%q,\"value\":%q,\"source\":%q}\n", key, value, source)

		return nil
	}

	fmt.Printf("%s %s\n", value, ui.Stdout.Dim.Render(fmt.Sprintf("(%s)", source)))

	return nil
}

func runConfigSet(_ *cobra.Command, args []string) error {
	key, value := args[0], args[1]

	// Resolve config file path.
	path := flagConfigPath
	if path == "" {
		path = config.DefaultConfigFilePath()
	}

	if configSetDryRun {
		t := ui.Stdout
		// Show what would change without applying.
		current, source, _ := config.GetValue(flagConfigPath, key)
		fmt.Printf("  %s\n", t.Bold.Render("Would change:"))
		fmt.Printf("    %s: %s → %s\n", key, current, value)
		if source != "" {
			fmt.Printf("    %s\n", t.Dim.Render(fmt.Sprintf("(current source: %s)", source)))
		}
		fmt.Printf("\n  %s\n", t.Dim.Render("Run without --dry-run to apply."))

		return nil
	}

	if err := config.SetValueInFile(path, key, value); err != nil {
		return err
	}

	printSuccess("Set %s = %s in %s", key, value, path)

	// Hint about reload if server might be running.
	printHint("Run 'lynxdb config reload' to apply changes to a running server.")

	return nil
}

func runConfigEdit(_ *cobra.Command, _ []string) error {
	editor := os.Getenv("EDITOR")
	if editor == "" {
		editor = os.Getenv("VISUAL")
	}
	if editor == "" {
		return fmt.Errorf("$EDITOR is not set; set EDITOR or VISUAL environment variable")
	}

	path := flagConfigPath
	if path == "" {
		path = config.DefaultConfigFilePath()
	}

	if _, err := os.Stat(path); os.IsNotExist(err) {
		dir := filepath.Dir(path)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create config directory: %w", err)
		}
		if err := os.WriteFile(path, config.DefaultsTemplate, 0o600); err != nil {
			return fmt.Errorf("create config: %w", err)
		}
		printMeta("Created config template at %s", path)
	}

	// Launch editor — $EDITOR is user-controlled by design.
	cmd := exec.Command(editor, path) //nolint:gosec // $EDITOR is intentionally user-provided
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	return cmd.Run()
}

func runConfigPath(_ *cobra.Command, _ []string) error {
	path := flagConfigPath
	if path == "" {
		path = config.DefaultConfigFilePath()
	}

	fmt.Println(path)

	return nil
}

func runConfigReset(_ *cobra.Command, _ []string) error {
	path := flagConfigPath
	if path == "" {
		path = config.DefaultConfigFilePath()
	}

	if _, err := os.Stat(path); os.IsNotExist(err) {
		return fmt.Errorf("no config file at %s", path)
	}

	if configResetDryRun {
		t := ui.Stdout
		fmt.Printf("  %s\n", t.Bold.Render("Would reset:"))
		fmt.Println(t.KeyValue("File", path))
		fmt.Println(t.KeyValue("Action", "overwrite with default values"))
		fmt.Printf("\n  %s\n", t.Dim.Render("Run without --dry-run to apply."))

		return nil
	}

	if !confirmDestructive(
		fmt.Sprintf("This will overwrite %s with default values.", path),
		"reset",
	) {
		fmt.Fprintln(os.Stderr, "  Aborted.")

		return nil
	}

	if err := os.WriteFile(path, config.DefaultsTemplate, 0o600); err != nil {
		return fmt.Errorf("write config: %w", err)
	}

	printSuccess("Reset %s to defaults", path)

	return nil
}

func runConfigAddProfile(_ *cobra.Command, args []string) error {
	name := args[0]

	if err := config.AddProfile(flagConfigPath, name, profileURL, profileToken); err != nil {
		return err
	}

	printSuccess("Added profile %q (url=%s)", name, profileURL)
	printNextSteps(
		fmt.Sprintf("lynxdb query 'search source=main error' --profile %s   Use this profile", name),
		"lynxdb config list-profiles                    List all profiles",
	)

	return nil
}

func runConfigListProfiles(_ *cobra.Command, _ []string) error {
	profiles, err := config.ListProfiles(flagConfigPath)
	if err != nil {
		return err
	}

	// Collect and sort names for stable output.
	names := make([]string, 0, len(profiles))
	for name := range profiles {
		names = append(names, name)
	}
	sort.Strings(names)

	if jsonOutput() {
		for _, name := range names {
			p := profiles[name]
			if err := printJSON(profileJSON{Name: name, URL: p.URL, Auth: p.Token != ""}); err != nil {
				return err
			}
		}

		return nil
	}

	if len(profiles) == 0 {
		if !humanOutputActive() {
			return renderTabular(os.Stdout, profileColumns, nil, ui.Stdout)
		}
		fmt.Println("No profiles configured.")
		printNextSteps(
			"lynxdb config add-profile <name> --url <url>   Add a profile",
		)

		return nil
	}

	t := ui.Stdout
	rows := make([][]any, 0, len(names))
	for _, name := range names {
		p := profiles[name]
		authHint := ""
		if p.Token != "" {
			authHint = "****"
		}

		rows = append(rows, []any{name, p.URL, authHint})
	}

	return renderTabular(os.Stdout, profileColumns, rows, t)
}

var profileColumns = []output.Column{{Key: "name", Header: "NAME"}, {Key: "url", Header: "URL"}, {Key: "auth", Header: "AUTH"}}

// profileJSON is a profile as list-profiles prints it in JSON: whether it
// holds a token, never the token.
type profileJSON struct {
	Name string `json:"name"`
	URL  string `json:"url"`
	Auth bool   `json:"auth"`
}

func runConfigRemoveProfile(_ *cobra.Command, args []string) error {
	name := args[0]

	if err := config.RemoveProfile(flagConfigPath, name); err != nil {
		return err
	}

	printSuccess("Removed profile %q", name)

	return nil
}

func findServerPID() (int, error) {
	cfg, _, err := config.Load(flagConfigPath)
	if err != nil {
		return 0, fmt.Errorf("load config: %w", err)
	}

	pidPath := config.PIDFilePath(cfg.DataDir)
	data, err := os.ReadFile(pidPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, fmt.Errorf("no PID file found at %s (is the server running?)", pidPath)
		}

		return 0, fmt.Errorf("read PID file %s: %w", pidPath, err)
	}

	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return 0, fmt.Errorf("invalid PID in %s: %w", pidPath, err)
	}

	proc, err := os.FindProcess(pid)
	if err != nil {
		return 0, fmt.Errorf("stale PID file %s: process %d not found", pidPath, pid)
	}
	if err := proc.Signal(syscall.Signal(0)); err != nil {
		return 0, fmt.Errorf("stale PID file %s: process %d is not running", pidPath, pid)
	}

	return pid, nil
}
