package cli

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/api/rest"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

var (
	flagAuthEnabled                    bool
	flagAuthRootKeyFile                string
	flagTLSEnabled                     bool
	flagTLSCert                        string
	flagTLSKey                         string
	flagProfileRuntime                 bool
	flagSyslog                         string
	flagSyslogUDP                      string
	flagSyslogTCP                      string
	flagSyslogTLS                      bool
	flagSyslogParser                   string
	flagSyslogIndex                    string
	flagIngestESEnabled                bool
	flagIngestESVersion                string
	flagOTLPHTTPListen                 string
	flagOTLPGRPCListen                 string
	flagCHHTTPAddr                     string
	flagOTLPGRPCMaxRecvBytes           string
	flagOTLPMaxSpanBytes               string
	flagIngestMaxCompressedBodyBytes   string
	flagIngestMaxDecompressedBodyBytes string
	flagIngestMaxBufferBytes           string
	flagIngestBufferWaitTimeout        string
	flagIngestMaxIndexes               int
	flagStorageMergeWorkers            int
	flagStorageMergeMemory             string
	flagStorageMergeFanIn              int
	flagStorageMergeMaxConcurrent      int
	flagStorageMergeBacklog            int
	flagStorageMergeBoostWorkers       int
	flagStorageLoneRewriteWorkers      int
	flagStorageMergeDeferWordIndexTier int
	flagStorageMaxOpenFDs              int
	flagStorageMaxMappedParts          int
	flagStorageFlushInterval           string
	flagStorageFlushBytes              string
	flagStorageBufferBytes             string
	flagStorageFlushPartMinRows        int
	flagStorageFlushMaxParts           int
	flagStorageSpillDir                string
	flagStorageMaxSpillBytes           string
	flagStorageColdLocalDir            string
	flagStorageColdLocalAfter          string
	flagStorageColdLocalOnMissing      string
	flagStorageHotMaxBytes             string
	flagStorageMoveFactor              float64
	flagStorageStagingMaxBytes         string
	flagStorageTierBandwidthLimit      string
	flagStorageMode                    string
	flagStorageS3Bucket                string
	flagStorageS3Prefix                string
	flagStorageS3Endpoint              string
	flagStorageS3Region                string
	flagStorageS3ColdAfter             string
	flagStorageS3OnUnavailable         string
	flagQueryMaxMemory                 string
	flagQueryMaxTotalMemory            string
	flagQueryMaxWorkers                int
)

func newServerCmd(app *App) *cobra.Command {
	serverCmd := &cobra.Command{
		Use:   "server",
		Short: "Start the LynxDB server",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runServer(app, cmd, args)
		},
	}

	serverCmd.Flags().StringVar(&flagAddr, "addr", "", "Listen address (overrides config)")
	serverCmd.Flags().StringVar(&flagDataDir, "data-dir", "", "Root directory for data storage (overrides config)")
	serverCmd.Flags().StringVar(&flagLogLevel, "log-level", "", "Log level: debug, info, warn, error")
	serverCmd.Flags().BoolVar(&flagAuthEnabled, "auth", false, "Enable API key authentication")
	serverCmd.Flags().StringVar(&flagAuthRootKeyFile, "auth-root-key-file", "", "Path to a file holding the initial root API key")
	serverCmd.Flags().BoolVar(&flagTLSEnabled, "tls", false, "Enable TLS (auto-generates self-signed cert if no --tls-cert)")
	serverCmd.Flags().StringVar(&flagTLSCert, "tls-cert", "", "Path to TLS certificate PEM file")
	serverCmd.Flags().StringVar(&flagTLSKey, "tls-key", "", "Path to TLS private key PEM file")
	serverCmd.Flags().BoolVar(&flagProfileRuntime, "profile-runtime", false, "Enable mutex and block profiling (~2-5% overhead)")
	serverCmd.Flags().StringVar(&flagSyslog, "syslog", "", "Enable UDP and TCP syslog on address (default port 5514 when omitted)")
	serverCmd.Flags().StringVar(&flagSyslogUDP, "syslog-udp", "", "Enable UDP syslog on address")
	serverCmd.Flags().StringVar(&flagSyslogTCP, "syslog-tcp", "", "Enable TCP syslog on address")
	serverCmd.Flags().BoolVar(&flagSyslogTLS, "syslog-tls", false, "Wrap TCP syslog with server TLS (default port 6514 when omitted)")
	serverCmd.Flags().StringVar(&flagSyslogParser, "syslog-parser", "", "Syslog parser dialect: auto, rfc5424, rfc3164, raw")
	serverCmd.Flags().StringVar(&flagSyslogIndex, "syslog-index", "", "Target index for syslog events")
	serverCmd.Flags().BoolVar(&flagIngestESEnabled, "ingest-es-enabled", true, "Enable Elasticsearch-compatible bulk endpoint")
	serverCmd.Flags().StringVar(&flagIngestESVersion, "ingest-es-version", "", "ES version advertised in handshake")
	serverCmd.Flags().StringVar(&flagOTLPHTTPListen, "otlp-http-listen", "", "OTLP HTTP listen address (empty disables)")
	serverCmd.Flags().StringVar(&flagOTLPGRPCListen, "otlp-grpc-listen", "", "OTLP gRPC listen address (empty disables)")
	serverCmd.Flags().StringVar(&flagCHHTTPAddr, "ch-http-addr", "", "Dedicated ClickHouse HTTP listen address (empty = /ch on main listener only)")
	serverCmd.Flags().StringVar(&flagOTLPGRPCMaxRecvBytes, "otlp-grpc-max-recv-bytes", "", "OTLP gRPC max receive message size")
	serverCmd.Flags().StringVar(&flagOTLPMaxSpanBytes, "otlp-max-span-bytes", "", "OTLP max byte size of a single trace span")
	serverCmd.Flags().StringVar(&flagIngestMaxCompressedBodyBytes, "ingest-max-compressed-body-bytes", "", "Max compressed shipper body size")
	serverCmd.Flags().StringVar(&flagIngestMaxDecompressedBodyBytes, "ingest-max-decompressed-body-bytes", "", "Max decompressed shipper body size")
	serverCmd.Flags().StringVar(&flagIngestMaxBufferBytes, "ingest-max-buffer-bytes", "", "Max combined ingest buffer memory across all indexes (0 = auto 15% RAM)")
	serverCmd.Flags().StringVar(&flagIngestBufferWaitTimeout, "ingest-buffer-wait-timeout", "", "Max wait for ingest buffer headroom before 429 (0 = reject immediately)")
	serverCmd.Flags().Int("ingest-throttle-runs-to-merge", 0, "Pace ingest above this many committed runs due for merge (0 = disabled)")
	serverCmd.Flags().Int("ingest-max-runs-to-merge", 0, "Pause ingest at this many committed runs due for merge (0 = disabled)")
	serverCmd.Flags().Int("ingest-throttle-parts", 0, "Pace ingest above this many committed parts (0 = disabled)")
	serverCmd.Flags().Int("ingest-max-parts", 0, "Pause ingest at this many committed parts (0 = disabled)")
	serverCmd.Flags().String("ingest-backpressure-wait-timeout", "5s", "Maximum wait for compaction before 429 (0 = immediate)")
	serverCmd.Flags().IntVar(&flagIngestMaxIndexes, "ingest-max-indexes", 0, "Optional safety cap on total indexes (0 = unlimited)")
	serverCmd.Flags().IntVar(&flagStorageMergeWorkers, "storage-merge-workers", 0, "Server-wide concurrent merge worker cap (0 = auto)")
	serverCmd.Flags().StringVar(&flagStorageMergeMemory, "storage-merge-memory", "", "Shared merge memory budget across all indexes (0 = auto)")
	serverCmd.Flags().IntVar(&flagStorageMergeFanIn, "storage-merge-fan-in", 0, "Runs per tiered merge (0 = 16, otherwise 2..64)")
	serverCmd.Flags().IntVar(&flagStorageMergeMaxConcurrent, "storage-merge-max-concurrent", 0, "Max concurrent merge jobs per index and per partition (0 = auto)")
	serverCmd.Flags().IntVar(&flagStorageMergeBacklog, "storage-merge-backlog", 0, "Schedulable runs before full merge boost (0 = 64, ramps from half)")
	serverCmd.Flags().IntVar(&flagStorageMergeBoostWorkers, "storage-merge-boost-workers", 0, "Busy worker ceiling under backlog in auto mode (0 = half of CPUs)")
	serverCmd.Flags().IntVar(&flagStorageLoneRewriteWorkers, "storage-lone-rewrite-workers", 0, "Concurrent single-run rewrites across indexes (0 = up to 2)")
	serverCmd.Flags().IntVar(&flagStorageMergeDeferWordIndexTier, "storage-merge-defer-word-index-tier", 0, "Build word lists, n-grams, and dicts at this output tier or on final rewrite (0 = always)")
	serverCmd.Flags().IntVar(&flagStorageMaxOpenFDs, "storage-max-open-fds", 0, "Max open local part and sidecar file descriptors across all indexes (0 = unlimited)")
	serverCmd.Flags().IntVar(&flagStorageMaxMappedParts, "storage-max-mapped-parts", 0, "Bounded admission target for active local mapped parts and sidecars; merges/sidecars may temporarily overshoot (0 = unlimited)")
	serverCmd.Flags().StringVar(&flagStorageFlushInterval, "storage-flush-interval", "", "Max wait before timed flush (0 = 1s)")
	serverCmd.Flags().StringVar(&flagStorageFlushBytes, "storage-flush-bytes", "", "Buffered input byte threshold triggering an async flush (0 = follow buffer_bytes)")
	serverCmd.Flags().StringVar(&flagStorageBufferBytes, "storage-buffer-bytes", "", "Per-index buffered input cap before backpressure (0 = 8 * flush_bytes, clamped to ingest pool)")
	serverCmd.Flags().IntVar(&flagStorageFlushPartMinRows, "storage-flush-part-min-rows", 0, "Minimum rows per Tier-0 part cut from a flushed run (0 = 65536)")
	serverCmd.Flags().IntVar(&flagStorageFlushMaxParts, "storage-flush-max-parts", 0, "Maximum Tier-0 parts cut from one flushed partition run (0 = 4 * GOMAXPROCS)")
	serverCmd.Flags().StringVar(&flagStorageSpillDir, "storage-spill-dir", "", "Scratch directory for out-of-core spill files (empty = <data_dir>/spill)")
	serverCmd.Flags().StringVar(&flagStorageMaxSpillBytes, "storage-max-spill-bytes", "", "Max disk bytes for out-of-core spill files (0 = auto)")
	serverCmd.Flags().StringVar(&flagStorageColdLocalDir, "storage-cold-local-dir", "", "Second local volume directory for older partitions (empty = disabled)")
	serverCmd.Flags().StringVar(&flagStorageColdLocalAfter, "storage-cold-local-after", "", "Move closed partitions older than this to cold_local_dir (0 = disabled)")
	serverCmd.Flags().StringVar(&flagStorageColdLocalOnMissing, "storage-cold-local-on-missing", "", "Behavior if cold_local_dir is missing at startup: fail or set_aside")
	serverCmd.Flags().StringVar(&flagStorageHotMaxBytes, "storage-hot-max-bytes", "", "Trigger hot-to-cold offload above hot_max_bytes*(1-move_factor) (0 = disabled)")
	serverCmd.Flags().Float64Var(&flagStorageMoveFactor, "storage-move-factor", 0.2, "Free-space headroom fraction for hot_max_bytes (0.0 <= move_factor < 1.0)")
	serverCmd.Flags().StringVar(&flagStorageStagingMaxBytes, "storage-staging-max-bytes", "", "Max local NVMe staging backlog during S3 outages in s3_primary mode")
	serverCmd.Flags().StringVar(&flagStorageTierBandwidthLimit, "storage-tier-bandwidth-limit", "", "Optional copy throughput limit in bytes/sec during partition moves (0 = unlimited)")
	serverCmd.Flags().StringVar(&flagStorageMode, "storage-mode", "", "Storage mode: local, hybrid, or s3_primary")
	serverCmd.Flags().StringVar(&flagStorageS3Bucket, "storage-s3-bucket", "", "S3 bucket name for hybrid or s3_primary storage")
	serverCmd.Flags().StringVar(&flagStorageS3Prefix, "storage-s3-prefix", "", "Optional S3 key prefix")
	serverCmd.Flags().StringVar(&flagStorageS3Endpoint, "storage-s3-endpoint", "", "Custom S3 endpoint URL for R2, MinIO, or GCS")
	serverCmd.Flags().StringVar(&flagStorageS3Region, "storage-s3-region", "", "AWS region for S3 storage")
	serverCmd.Flags().StringVar(&flagStorageS3ColdAfter, "storage-s3-cold-after", "", "Offload quiet closed partitions older than this to S3 in hybrid mode")
	serverCmd.Flags().StringVar(&flagStorageS3OnUnavailable, "storage-s3-on-unavailable", "", "Query behavior when cold S3 parts are unreachable: fail or partial")
	serverCmd.Flags().StringVar(&flagQueryMaxMemory, "query-max-memory", "", "Max memory a single query may hold (0 = auto)")
	serverCmd.Flags().StringVar(&flagQueryMaxTotalMemory, "query-max-total-memory", "", "Max memory all running queries may hold together (0 = auto)")
	serverCmd.Flags().IntVar(&flagQueryMaxWorkers, "query-max-workers", 0, "Per-query scan worker cap (0 = auto)")

	return serverCmd
}

func runServer(app *App, cmd *cobra.Command, args []string) error {
	effectiveMem := mem.EffectiveMemoryLimit()
	defer mem.ConfigureRuntime(effectiveMem)()
	rootPool := mem.NewRootPool(effectiveMem)

	cfg, cfgPath, envOverrides, warnings, err := config.LoadWithOverrides(flagConfigPath)
	if err != nil {
		return err
	}
	if err := app.runExtraConfigLoaders(cfgPath); err != nil {
		return err
	}

	for _, w := range warnings {
		fmt.Fprintf(os.Stderr, "Warning: %s\n", w)
	}

	cliOverrideEntries, cliOverrides, err := applyCLIOverrides(cmd, cfg)
	if err != nil {
		return err
	}

	// Apply syslog CLI flag overrides.
	if cmd.Flags().Changed("syslog") {
		addr := normalizeSyslogAddr(flagSyslog, "5514")
		cfg.Syslog.UDP = addr
		cfg.Syslog.TCP = addr
		cliOverrides = append(cliOverrides, "--syslog")
	}
	if cmd.Flags().Changed("syslog-udp") {
		cfg.Syslog.UDP = normalizeSyslogAddr(flagSyslogUDP, "5514")
		cliOverrides = append(cliOverrides, "--syslog-udp")
	}
	if cmd.Flags().Changed("syslog-tcp") {
		defaultPort := "5514"
		if cfg.Syslog.TLS || flagSyslogTLS {
			defaultPort = "6514"
		}
		cfg.Syslog.TCP = normalizeSyslogAddr(flagSyslogTCP, defaultPort)
		cliOverrides = append(cliOverrides, "--syslog-tcp")
	}
	if cmd.Flags().Changed("syslog-tls") {
		cfg.Syslog.TLS = flagSyslogTLS
		cliOverrides = append(cliOverrides, "--syslog-tls")
	}
	if cmd.Flags().Changed("syslog-parser") {
		cfg.Syslog.Parser = flagSyslogParser
		cliOverrides = append(cliOverrides, "--syslog-parser")
	}
	if cmd.Flags().Changed("syslog-index") {
		cfg.Syslog.Index = flagSyslogIndex
		cliOverrides = append(cliOverrides, "--syslog-index")
	}

	if flagAuthEnabled {
		cfg.Auth.Enabled = true
	}
	if cmd.Flags().Changed("auth") {
		cliOverrides = append(cliOverrides, "--auth")
	}

	if err := cfg.Validate(); err != nil {
		return err
	}
	for _, w := range cfg.ValidateWarnings(rootPool.EffectiveLimit) {
		fmt.Fprintf(os.Stderr, "Warning: %s\n", w)
	}

	if cfg.Query.MaxTotalMemory > 0 {
		rootPool.ConfigureQueryLimit(int64(cfg.Query.MaxTotalMemory))
	}
	if cfg.Ingest.MaxBufferBytes > 0 {
		rootPool.ConfigureIngestLimit(int64(cfg.Ingest.MaxBufferBytes))
	}
	if cfg.Storage.MergeMemory > 0 {
		rootPool.ConfigureMergeLimit(int64(cfg.Storage.MergeMemory))
	}

	if cmd.Flags().Changed("tls") {
		cliOverrides = append(cliOverrides, "--tls")
	}
	if cmd.Flags().Changed("tls-cert") {
		cliOverrides = append(cliOverrides, "--tls-cert")
	}
	if cmd.Flags().Changed("tls-key") {
		cliOverrides = append(cliOverrides, "--tls-key")
	}

	// Hold the data directory before touching anything in it, so a second
	// server on the same directory exits here and leaves the PID file and
	// the part files to the first one. An empty data_dir is a temporary
	// directory of its own, so there is nothing to share.
	if cfg.DataDir != "" {
		lock, err := acquireDataDirLock(cfg.DataDir)
		if err != nil {
			return err
		}
		defer func() {
			if err := lock.Close(); err != nil {
				slog.Warn("failed to release the data directory lock", "path", cfg.DataDir, "error", err)
			}
		}()
	}

	pidPath := config.PIDFilePath(cfg.DataDir)
	if err := writePIDFile(pidPath); err != nil {
		return err
	}
	defer removePIDFile(pidPath)

	printStartupBanner(cfgPath, cfg, envOverrides, cliOverrides, rootPool)

	var keyStore *auth.KeyStore

	if cfg.Auth.Enabled {
		keyStore, err = bootstrapAuth(cfg.DataDir, cfg.Auth)
		if err != nil {
			return fmt.Errorf("auth init: %w", err)
		}
		defer func() {
			if err := keyStore.Close(); err != nil {
				slog.Warn("failed to close the key store", "error", err)
			}
		}()
	}

	var tlsCfg *tls.Config

	tlsCfg, err = bootstrapTLS(cmd, cfg)
	if err != nil {
		return fmt.Errorf("tls init: %w", err)
	}

	var levelVar slog.LevelVar
	levelVar.Set(parseLogLevel(cfg.LogLevel))
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: &levelVar}))

	if flagProfileRuntime {
		runtime.SetMutexProfileFraction(5)
		runtime.SetBlockProfileRate(1000)
		logger.Info("runtime profiling enabled", "mutex_fraction", 5, "block_rate_ns", 1000)
	}

	var storageIOBudget *tier.StorageIOBudget
	if cfg.Storage.ColdLocalDir != "" || cfg.Storage.EffectiveMode() != "local" {
		storageIOBudget = tier.NewStorageIOBudget(
			tier.DefaultIOBudgetBytes,
			rootPool.Merge,
			cfg.Storage.TierBandwidthLimit.Int64(),
		)
	}

	baseCtx := cmd.Context()
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(baseCtx)
	defer cancel()

	var restOpts []rest.ServerOption
	var hookShutdowns []func(context.Context) error
	defer func() {
		if len(hookShutdowns) == 0 {
			return
		}
		timeout := time.Duration(cfg.HTTP.ShutdownTimeout)
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		shutCtx, shutCancel := context.WithTimeout(context.Background(), timeout)
		defer shutCancel()
		for i := len(hookShutdowns) - 1; i >= 0; i-- {
			if shutErr := hookShutdowns[i](shutCtx); shutErr != nil {
				logger.Error("server hook shutdown error", "error", shutErr)
			}
		}
	}()
	if app != nil {
		for _, hook := range app.serverHooks {
			opts, shutdownFn, hookErr := hook(ctx, cfg)
			if hookErr != nil {
				return fmt.Errorf("server hook: %w", hookErr)
			}
			restOpts = append(restOpts, opts...)
			if shutdownFn != nil {
				hookShutdowns = append(hookShutdowns, shutdownFn)
			}
		}
	}

	srv, err := rest.PrepareServerWithOptions(rest.Config{
		Addr:            cfg.Listen,
		DataDir:         cfg.DataDir,
		Retention:       time.Duration(cfg.Retention),
		RuntimeConfig:   cfg,
		ConfigPath:      cfgPath,
		CLIOverrides:    cliOverrideEntries,
		KeyStore:        keyStore,
		TLSConfig:       tlsCfg,
		RootPool:        rootPool,
		StorageIOBudget: storageIOBudget,
		Logger:          logger,
		LevelVar:        &levelVar,
		Storage:         cfg.Storage,
		Query:           cfg.Query,
		Ingest:          cfg.Ingest,
		Export:          cfg.Export,
		HTTP:            cfg.HTTP,
		Syslog:          cfg.Syslog,
		SystemTables:    cfg.SystemTables,
		Lake:            cfg.Lake,
	}, restOpts...)
	if err != nil {
		return fmt.Errorf("server init: %w", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigCh)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case sig := <-sigCh:
				if sig == syscall.SIGHUP {
					logger.Info("SIGHUP received, reloading config")
					newCfg, reloadPath, reloadErr := config.Load(flagConfigPath)
					if reloadErr != nil {
						logger.Error("config reload failed", "error", reloadErr)

						continue
					}
					if reloadErr := app.runExtraConfigLoaders(reloadPath); reloadErr != nil {
						logger.Error("extra config reload failed", "error", reloadErr)

						continue
					}
					restartRequired, reloadErr := srv.ReloadConfig(newCfg)
					if reloadErr != nil {
						logger.Error("config reload failed", "error", reloadErr)

						continue
					}
					if len(restartRequired) > 0 {
						logger.Warn("config reload left restart-required changes unapplied", "fields", restartRequired)
					}
					cfg = newCfg

					continue
				}
				logger.Info("received signal, shutting down", "signal", sig)
				cancel()

				return
			}
		}
	}()

	printNextSteps(
		"lynxdb ingest access.log         Ingest a log file",
	)

	logAttrs := []any{"version", buildinfo.Version, "addr", cfg.Listen}
	if cfgPath != "" {
		logAttrs = append(logAttrs, "config", cfgPath)
	}
	if tlsCfg != nil {
		logAttrs = append(logAttrs, "tls", true)
	}
	if cfg.Auth.Enabled {
		logAttrs = append(logAttrs, "auth", true)
	}
	if rootPool.EffectiveLimit > 0 {
		logAttrs = append(logAttrs, "effective_memory_bytes", rootPool.EffectiveLimit)
	}
	logger.Info("starting LynxDB", logAttrs...)
	loadProgram()

	return srv.Start(ctx)
}

// loadProgram reads the executable into the page cache before the server
// listens. The code and tables that the first requests run are then mapped
// from memory; read on demand they cost a request tens of reads from the
// disk, one per fault.
func loadProgram() {
	path, err := os.Executable()
	if err != nil {
		return
	}
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = io.Copy(io.Discard, f)
}

func writePIDFile(path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create PID file directory: %w", err)
	}

	return os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0o600)
}

func removePIDFile(path string) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		slog.Warn("failed to remove PID file", "path", path, "error", err)
	}
}

func printStartupBanner(cfgPath string, cfg *config.Config, envOverrides []config.Override, cliFlags []string, rootPool *mem.RootPool) {
	t := ui.Stdout

	if cfgPath != "" {
		fmt.Println(t.KeyValue("Config", cfgPath))
	} else {
		fmt.Println(t.KeyValue("Config", t.Dim.Render("(defaults)")))
	}

	var overrideNames []string
	for _, o := range envOverrides {
		overrideNames = append(overrideNames, o.Source)
	}
	overrideNames = append(overrideNames, cliFlags...)
	if len(overrideNames) > 0 {
		fmt.Println(t.KeyValue("Overrides", strings.Join(overrideNames, ", ")))
	}

	if cfg.DataDir != "" {
		fmt.Println(t.KeyValue("Data", cfg.DataDir))
	} else {
		fmt.Println(t.KeyValue("Data", t.Dim.Render("(temporary directory)")))
	}

	fmt.Println(t.KeyValue("Listen", cfg.Listen))
	if rootPool != nil && rootPool.EffectiveLimit > 0 {
		fmt.Println(t.KeyValue("Memory", formatMemorySummary(rootPool)))
	}
	fmt.Println()
}

func formatMemorySummary(root *mem.RootPool) string {
	return fmt.Sprintf("%s (ingest %s, merge %s, cache %s, query %s)",
		formatBytes(root.EffectiveLimit),
		formatBytes(root.Ingest.Limit()),
		formatBytes(root.Merge.Limit()),
		formatBytes(root.Cache.Limit()),
		formatBytes(root.Query.Limit()),
	)
}

func parseLogLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func normalizeSyslogAddr(addr, defaultPort string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ":" + defaultPort
	}
	if _, _, err := net.SplitHostPort(addr); err == nil {
		return addr
	}
	if strings.HasPrefix(addr, ":") {
		return addr + defaultPort
	}
	if _, err := strconv.Atoi(addr); err == nil {
		return ":" + addr
	}
	if strings.Contains(addr, ":") {
		return addr
	}
	return net.JoinHostPort(addr, defaultPort)
}

// resolveConfiguredRootKey reads and validates any bootstrap root key
// configured via auth.root_key or auth.root_key_file. Errors always name the
// setting and never include key material.
func resolveConfiguredRootKey(authCfg config.AuthConfig) (token, setting string, err error) {
	if authCfg.RootKey != "" && authCfg.RootKeyFile != "" {
		return "", "auth.root_key", fmt.Errorf("auth.root_key and auth.root_key_file cannot both be set")
	}
	switch {
	case authCfg.RootKey != "":
		setting = "auth.root_key"
		token = authCfg.RootKey
	case authCfg.RootKeyFile != "":
		setting = "auth.root_key_file"
		raw, readErr := os.ReadFile(authCfg.RootKeyFile)
		if readErr != nil {
			return "", setting, fmt.Errorf("%s: %w", setting, readErr)
		}
		s := string(raw)
		s = strings.TrimSuffix(s, "\n")
		s = strings.TrimSuffix(s, "\r")
		token = s
	default:
		return "", "", nil
	}
	if _, ok := auth.ValidateRootToken(token); !ok {
		return "", setting, fmt.Errorf("%s: invalid root key (must match lynx_rk_<12 alnum>_<32 alnum>)", setting)
	}
	return token, setting, nil
}

// bootstrapAuth opens the key store and either imports a configured initial
// root key or generates and prints one when no keys exist.
func bootstrapAuth(dataDir string, authCfg config.AuthConfig) (*auth.KeyStore, error) {
	configuredToken, setting, err := resolveConfiguredRootKey(authCfg)
	if err != nil {
		return nil, err
	}

	authDir := filepath.Join(dataDir, "auth")
	if err := os.MkdirAll(authDir, 0o700); err != nil {
		return nil, fmt.Errorf("create auth dir: %w", err)
	}

	ks, err := auth.OpenKeyStore(authDir)
	if err != nil {
		return nil, err
	}

	if ks.IsEmpty() {
		if configuredToken != "" {
			if _, importErr := ks.ImportRootKey("root", configuredToken); importErr != nil {
				return nil, fmt.Errorf("%s: %w", setting, importErr)
			}
			if ui.Stderr != nil {
				fmt.Fprintln(os.Stderr, ui.Stderr.KeyValue("Auth", fmt.Sprintf("enabled (root key from %s)", setting)))
			}
			return ks, nil
		}

		created, createErr := ks.CreateKey("root", true)
		if createErr != nil {
			return nil, fmt.Errorf("generate root key: %w", createErr)
		}

		t := ui.Stderr
		fmt.Fprintln(os.Stderr)
		t.PrintWarning(false, "Auth enabled — no API keys exist. Generated root key:")
		fmt.Fprintf(os.Stderr, "\n    %s\n\n", t.Bold.Render(created.Token))
		fmt.Fprintf(os.Stderr, "  %s\n", t.Dim.Render("Save this key now. It will NOT be shown again."))
		fmt.Fprintf(os.Stderr, "  %s\n", t.Dim.Render("Use it to authenticate:  lynxdb login"))
		fmt.Fprintf(os.Stderr, "  %s\n\n", t.Dim.Render("Or generate new keys:    lynxdb auth create"))
	} else {
		if configuredToken != "" {
			matched, idConflict := ks.MatchesToken(configuredToken)
			if idConflict {
				return nil, fmt.Errorf("%s: key ID collides with an existing key in %s with a different secret",
					setting, filepath.Join(authDir, "keys.json"))
			}
			if !matched {
				slog.Info("auth: key store already initialized; ignoring configured bootstrap root key",
					"setting", setting)
			}
		}
		if ui.Stderr != nil {
			fmt.Fprintln(os.Stderr, ui.Stderr.KeyValue("Auth", fmt.Sprintf("enabled (%d keys)", ks.Len())))
		}
	}

	return ks, nil
}

// bootstrapTLS sets up TLS based on CLI flags and config.
// Returns nil if TLS is not enabled.
func bootstrapTLS(cmd *cobra.Command, cfg *config.Config) (*tls.Config, error) {
	hasCertFlag := cmd.Flags().Changed("tls-cert") || cmd.Flags().Changed("tls-key")
	tlsEnabled := flagTLSEnabled || cfg.TLS.Enabled || hasCertFlag

	if !tlsEnabled {
		return nil, nil
	}

	certFile := cfg.TLS.CertFile
	keyFile := cfg.TLS.KeyFile

	if cmd.Flags().Changed("tls-cert") {
		certFile = flagTLSCert
	}
	if cmd.Flags().Changed("tls-key") {
		keyFile = flagTLSKey
	}

	if (certFile == "") != (keyFile == "") {
		return nil, fmt.Errorf("both --tls-cert and --tls-key must be provided together")
	}

	t := ui.Stdout

	if certFile != "" && keyFile != "" {
		tlsCert, err := auth.LoadCertificate(certFile, keyFile)
		if err != nil {
			return nil, err
		}

		leaf, parseErr := parseCertLeaf(&tlsCert)
		if parseErr != nil {
			return nil, parseErr
		}

		fp := auth.CertFingerprint(leaf)
		fmt.Println(t.KeyValue("TLS", certFile))
		fmt.Println(t.KeyValue("Fingerprint", fp))

		return &tls.Config{
			Certificates: []tls.Certificate{tlsCert},
			MinVersion:   tls.VersionTLS12,
		}, nil
	}

	// Auto-generate self-signed cert.
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("--tls requires --data-dir (needed to persist self-signed certificate)")
	}

	tlsCert, fp, err := auth.LoadOrGenerateCert(cfg.DataDir)
	if err != nil {
		return nil, err
	}

	fmt.Println(t.KeyValue("TLS", "self-signed"))
	fmt.Println(t.KeyValue("Fingerprint", fp))
	fmt.Println(t.KeyValue("Certificate", filepath.Join(cfg.DataDir, "tls", "server.crt")))

	return &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// parseCertLeaf parses the leaf certificate from a tls.Certificate.
func parseCertLeaf(cert *tls.Certificate) (*x509.Certificate, error) {
	if cert.Leaf != nil {
		return cert.Leaf, nil
	}

	if len(cert.Certificate) == 0 {
		return nil, fmt.Errorf("tls: certificate chain is empty")
	}

	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("tls: parse leaf certificate: %w", err)
	}

	cert.Leaf = leaf

	return leaf, nil
}
