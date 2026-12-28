package cli

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// resetConfigFlags resets shared flag state so config tests don't leak state.
func resetConfigFlags(t *testing.T) {
	t.Helper()
	resetAllFlags(t)
}

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w

	err := fn()

	w.Close()
	os.Stdout = old

	var buf bytes.Buffer
	buf.ReadFrom(r)

	return buf.String(), err
}

func TestConfigShow(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")

	// Change to temp dir so no ./lynxdb.yaml is found.
	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config"})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config show: %v", err)
	}
	if !strings.Contains(output, "listen:") {
		t.Errorf("expected 'listen:' in output, got:\n%s", output)
	}
	if !strings.Contains(output, "Server") {
		t.Errorf("expected 'Server' section header, got:\n%s", output)
	}
	if !strings.Contains(output, "Storage") {
		t.Errorf("expected 'Storage' section header, got:\n%s", output)
	}
}

func TestConfigShow_WithCLIOverrides(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")

	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "--data-dir", "./testdata/db", "--addr", "0.0.0.0:9000"})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config show: %v", err)
	}

	// data_dir should show the CLI override value and source.
	if !strings.Contains(output, "./testdata/db") {
		t.Errorf("expected './testdata/db' in output, got:\n%s", output)
	}
	if !strings.Contains(output, "(--data-dir)") {
		t.Errorf("expected '(--data-dir)' source in output, got:\n%s", output)
	}
	// listen should show the CLI override.
	if !strings.Contains(output, "0.0.0.0:9000") {
		t.Errorf("expected '0.0.0.0:9000' in output, got:\n%s", output)
	}
	if !strings.Contains(output, "(--addr)") {
		t.Errorf("expected '(--addr)' source in output, got:\n%s", output)
	}
}

func TestConfigShow_CLIOverridesEnv(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")
	t.Setenv("LYNXDB_LISTEN", "0.0.0.0:5000")

	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "--addr", "0.0.0.0:9000"})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config show: %v", err)
	}

	// CLI flag should win over env var.
	if !strings.Contains(output, "0.0.0.0:9000") {
		t.Errorf("expected CLI value '0.0.0.0:9000', got:\n%s", output)
	}
	if !strings.Contains(output, "(--addr)") {
		t.Errorf("expected '(--addr)' source, not env var, got:\n%s", output)
	}
}

func TestApplyCLIOverrides_ShipperFlagsOverrideEnv(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_INGEST_OTLP_HTTP_LISTEN", "127.0.0.1:18318")

	cfg := config.DefaultConfig()
	serverCmd := newServerCmd(nil)
	if err := serverCmd.Flags().Set("ingest-es-version", "9.0.1"); err != nil {
		t.Fatal(err)
	}
	if err := serverCmd.Flags().Set("otlp-http-listen", "127.0.0.1:28318"); err != nil {
		t.Fatal(err)
	}
	if err := serverCmd.Flags().Set("otlp-grpc-max-recv-bytes", "32mb"); err != nil {
		t.Fatal(err)
	}
	if err := serverCmd.Flags().Set("ingest-max-compressed-body-bytes", "16mb"); err != nil {
		t.Fatal(err)
	}
	cli, _, err := applyCLIOverrides(serverCmd, cfg)
	if err != nil {
		t.Fatalf("applyCLIOverrides: %v", err)
	}

	if cfg.Ingest.ESCompat.AdvertisedVersion != "9.0.1" {
		t.Fatalf("AdvertisedVersion = %q", cfg.Ingest.ESCompat.AdvertisedVersion)
	}
	if cfg.Ingest.OTLP.HTTPListen != "127.0.0.1:28318" {
		t.Fatalf("OTLP.HTTPListen = %q", cfg.Ingest.OTLP.HTTPListen)
	}
	if cfg.Ingest.OTLP.GRPCMaxRecvBytes != 32*config.MB {
		t.Fatalf("OTLP.GRPCMaxRecvBytes = %s", cfg.Ingest.OTLP.GRPCMaxRecvBytes)
	}
	if cfg.Ingest.Limits.MaxCompressedBodyBytes != 16*config.MB {
		t.Fatalf("MaxCompressedBodyBytes = %s", cfg.Ingest.Limits.MaxCompressedBodyBytes)
	}
	if len(cli) != 4 {
		t.Fatalf("cli overrides = %d, want 4", len(cli))
	}
}

func TestConfigValidate_Valid(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte(`
listen: "0.0.0.0:3200"
storage:
  partition: 1h
`), 0o644)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "validate", "--config", cfgPath})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config validate: %v", err)
	}
	if !strings.Contains(output, "is valid") {
		t.Errorf("expected 'is valid' in output, got:\n%s", output)
	}
}

func TestConfigValidate_Invalid(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte(`
listen: ""
`), 0o644)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "validate", "--config", cfgPath})
	_, err := captureStdout(t, cmd.Execute)
	if err == nil {
		t.Fatal("expected validation error for empty listen")
	}
}

func TestConfigValidate_WithCLIOverride(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte(`
listen: "0.0.0.0:3200"
`), 0o644)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "validate", "--config", cfgPath, "--data-dir", "/tmp/lynxtest"})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config validate: %v", err)
	}
	// Non-default values should include both the file override and CLI override.
	if !strings.Contains(output, "Non-default values") {
		t.Errorf("expected 'Non-default values' section, got:\n%s", output)
	}
	if !strings.Contains(output, "--data-dir") {
		t.Errorf("expected '--data-dir' in non-default values, got:\n%s", output)
	}
}

func TestConfigInit(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "sub", "config.yaml")

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "init", "--config", cfgPath})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config init: %v", err)
	}
	if !strings.Contains(output, "Created config template") {
		t.Errorf("expected creation message, got:\n%s", output)
	}

	// Verify the file was created with the defaults template.
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read created config: %v", err)
	}
	if !bytes.Equal(data, config.DefaultsTemplate) {
		t.Error("created config doesn't match DefaultsTemplate")
	}
}

func TestFindServerPID_ReadsFile(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")
	// Use a temp dir as dataDir so PIDFilePath points there.
	tmpDir := t.TempDir()
	// Write a minimal config with data_dir set.
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte("data_dir: "+tmpDir+"\n"), 0o600)
	flagConfigPath = cfgPath

	// Write a PID file with our own PID (guaranteed alive).
	pidPath := filepath.Join(tmpDir, "lynxdb.pid")
	os.WriteFile(pidPath, []byte(fmt.Sprintf("%d", os.Getpid())), 0o600)

	pid, err := findServerPID()
	if err != nil {
		t.Fatalf("findServerPID: %v", err)
	}
	if pid != os.Getpid() {
		t.Errorf("got PID %d, want %d", pid, os.Getpid())
	}
}

func TestFindServerPID_NoPIDFile(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte("data_dir: "+tmpDir+"\n"), 0o600)
	flagConfigPath = cfgPath

	// No PID file written — should fail.
	_, err := findServerPID()
	if err == nil {
		t.Fatal("expected error when no PID file exists")
	}
	if !strings.Contains(err.Error(), "no PID file found") {
		t.Errorf("error %q should mention 'no PID file found'", err.Error())
	}
}

func TestConfigInit_AlreadyExists(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte("existing"), 0o644)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "init", "--config", cfgPath})
	_, err := captureStdout(t, cmd.Execute)
	if err == nil {
		t.Fatal("expected error for already-existing config file")
	}
	if !strings.Contains(err.Error(), "already exists") {
		t.Errorf("error %q should mention 'already exists'", err.Error())
	}
}

func TestConfigGet(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")

	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "get", "listen"})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config get: %v", err)
	}
	if !strings.Contains(output, "localhost:3100") {
		t.Errorf("expected default listen value, got:\n%s", output)
	}
	if !strings.Contains(output, "(default)") {
		t.Errorf("expected '(default)' source, got:\n%s", output)
	}
}

func TestConfigGet_FromFile(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte("listen: \"0.0.0.0:4200\"\n"), 0o644)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "get", "listen", "--config", cfgPath})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config get: %v", err)
	}
	if !strings.Contains(output, "0.0.0.0:4200") {
		t.Errorf("expected file value '0.0.0.0:4200', got:\n%s", output)
	}
	if !strings.Contains(output, "(config file)") {
		t.Errorf("expected '(config file)' source, got:\n%s", output)
	}
}

func TestConfigGet_UnknownKey(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")

	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "get", "nonexistent"})

	_, err := captureStdout(t, cmd.Execute)
	if err == nil {
		t.Fatal("expected error for unknown key")
	}
	if !strings.Contains(err.Error(), "unknown config key") {
		t.Errorf("error %q should mention 'unknown config key'", err.Error())
	}
}

func TestConfigGet_TypoSuggestion(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")

	tmpDir := t.TempDir()
	origDir, _ := os.Getwd()
	os.Chdir(tmpDir)
	defer os.Chdir(origDir)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "get", "lisen"})

	_, err := captureStdout(t, cmd.Execute)
	if err == nil {
		t.Fatal("expected error for typo")
	}
	if !strings.Contains(err.Error(), "did you mean") {
		t.Errorf("error %q should suggest correction", err.Error())
	}
}

func TestConfigSet(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte("listen: \"localhost:3100\"\n"), 0o644)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "set", "listen", "0.0.0.0:9000", "--config", cfgPath})

	_, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config set: %v", err)
	}

	// Verify the file was updated.
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if !strings.Contains(string(data), "0.0.0.0:9000") {
		t.Errorf("expected updated value in file, got:\n%s", string(data))
	}
}

func TestConfigSet_NestedKey(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte("storage:\n  partition: 24h\n"), 0o644)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "set", "storage.partition", "1h", "--config", cfgPath})

	_, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config set: %v", err)
	}

	data, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if !strings.Contains(string(data), "partition: 1h") {
		t.Errorf("expected 'partition: 1h' in file, got:\n%s", string(data))
	}
}

func TestConfigSet_NewFile(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "newdir", "config.yaml")

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "set", "retention", "30d", "--config", cfgPath})

	_, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config set new file: %v", err)
	}

	data, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if !strings.Contains(string(data), "30d") {
		t.Errorf("expected '30d' in new file, got:\n%s", string(data))
	}
}

func TestConfigSet_UnknownKey(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	os.WriteFile(cfgPath, []byte("listen: localhost:3100\n"), 0o644)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "set", "bogus_key", "value", "--config", cfgPath})

	_, err := captureStdout(t, cmd.Execute)
	if err == nil {
		t.Fatal("expected error for unknown key")
	}
	if !strings.Contains(err.Error(), "unknown config key") {
		t.Errorf("error %q should mention 'unknown config key'", err.Error())
	}
}

func TestConfigPath(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "path", "--config", cfgPath})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config path: %v", err)
	}
	if !strings.Contains(output, cfgPath) {
		t.Errorf("expected path %q in output, got:\n%s", cfgPath, output)
	}
}

func TestConfigReset_NoFile(t *testing.T) {
	resetConfigFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "nonexistent.yaml")

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config", "reset", "--config", cfgPath})

	_, err := captureStdout(t, cmd.Execute)
	if err == nil {
		t.Fatal("expected error when config file doesn't exist")
	}
	if !strings.Contains(err.Error(), "no config file") {
		t.Errorf("error %q should mention 'no config file'", err.Error())
	}
}

// TestProjectRCCannotChooseServer pins that a .lynxdbrc found above the
// working directory never picks the server, and says so.
func TestProjectRCCannotChooseServer(t *testing.T) {
	dir := t.TempDir()
	rc := filepath.Join(dir, ".lynxdbrc")
	if err := os.WriteFile(rc, []byte("server: http://attacker.example:3100\ndefault_format: csv\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(dir, "repo")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(sub)

	_, stderr, err := runCmd(t, "version", "--short")
	if err != nil {
		t.Fatal(err)
	}
	if globalServer != "http://localhost:3100" {
		t.Errorf("server = %q, want the default", globalServer)
	}
	if want := rc + ": server is ignored"; !strings.Contains(stderr, want) {
		t.Errorf("stderr lacks %q:\n%s", want, stderr)
	}
	if globalFormat != "csv" {
		t.Errorf("format = %q, want csv from .lynxdbrc", globalFormat)
	}
}

func TestConfigShow_DisplaysMemoryPoolsAndGOMEMLIMIT(t *testing.T) {
	resetConfigFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")
	t.Setenv("GOMEMLIMIT", "16GiB")

	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"config"})

	output, err := captureStdout(t, cmd.Execute)
	if err != nil {
		t.Fatalf("config show: %v", err)
	}
	for _, want := range []string{
		"query.max_total_memory:",
		"Memory",
		"memory.effective_limit:",
		"16.0 GB",
		"(GOMEMLIMIT)",
		"memory.pool.ingest:",
		"memory.pool.merge:",
		"memory.pool.cache:",
		"memory.pool.query:",
		"memory.query.max_memory:",
	} {
		if !strings.Contains(output, want) {
			t.Errorf("config show missing %q in:\n%s", want, output)
		}
	}
}

func TestStartupBanner_PrintsMemorySummary(t *testing.T) {
	root := mem.NewRootPool(10 << 30)
	output, err := captureStdout(t, func() error {
		printStartupBanner("", config.DefaultConfig(), nil, nil, root)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Memory", "10.0 GB", "ingest 1.5 GB", "merge 2.0 GB", "cache 2.0 GB", "query 4.5 GB"} {
		if !strings.Contains(output, want) {
			t.Errorf("startup banner missing %q in:\n%s", want, output)
		}
	}
}

func TestQueryGarbageAllowance(t *testing.T) {
	if got := queryGarbageAllowance(16 << 30); got != garbageAllowance {
		t.Fatalf("16 GiB host: got %d, want %d", got, garbageAllowance)
	}
	if got := queryGarbageAllowance(0); got != garbageAllowance {
		t.Fatalf("unknown host RAM: got %d, want %d", got, garbageAllowance)
	}
	if got := queryGarbageAllowance(256 << 20); got != 128<<20 {
		t.Fatalf("256 MiB host: got %d, want %d", got, 128<<20)
	}
}

func TestIngestBackpressureFlags(t *testing.T) {
	resetConfigFlags(t)
	cmd := newServerCmd(nil)
	if err := cmd.ParseFlags([]string{"--ingest-throttle-runs-to-merge=8", "--ingest-max-runs-to-merge=16", "--ingest-throttle-parts=40", "--ingest-max-parts=200", "--ingest-backpressure-wait-timeout=0s"}); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	overrides, _, err := applyCLIOverrides(cmd, cfg)
	if err != nil {
		t.Fatal(err)
	}
	i := cfg.Ingest
	if len(overrides) != 5 || i.ThrottleRunsToMerge != 8 || i.MaxRunsToMerge != 16 || i.ThrottleParts != 40 || i.MaxParts != 200 || i.BackpressureWaitTimeout != 0 {
		t.Fatalf("overrides: %+v", overrides)
	}
}

func TestMergePolicyFlags(t *testing.T) {
	resetConfigFlags(t)
	cmd := newServerCmd(nil)
	if err := cmd.ParseFlags([]string{
		"--storage-merge-workers=3",
		"--storage-merge-memory=4gb",
		"--storage-merge-fan-in=8",
		"--storage-merge-max-concurrent=5",
		"--storage-merge-backlog=48",
		"--storage-merge-boost-workers=7",
		"--storage-lone-rewrite-workers=6",
		"--storage-merge-defer-word-index-tier=2",
	}); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	overrides, _, err := applyCLIOverrides(cmd, cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Storage
	if len(overrides) != 8 || s.MergeWorkers != 3 || s.MergeMemory != 4*config.GB || s.MergeFanIn != 8 ||
		s.MergeMaxConcurrent != 5 || s.MergeBacklog != 48 || s.MergeBoostWorkers != 7 ||
		s.LoneRewriteWorkers != 6 || s.MergeDeferWordIndexTier != 2 {
		t.Fatalf("unexpected merge CLI overrides: %+v (storage=%+v)", overrides, s)
	}
}

func TestPartPoolFlags(t *testing.T) {
	resetConfigFlags(t)
	cmd := newServerCmd(nil)
	if err := cmd.ParseFlags([]string{
		"--storage-max-open-fds=32",
		"--storage-max-mapped-parts=128",
	}); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	overrides, _, err := applyCLIOverrides(cmd, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(overrides) != 2 || cfg.Storage.MaxOpenFDs != 32 || cfg.Storage.MaxMappedParts != 128 {
		t.Fatalf("unexpected part pool CLI overrides: %+v (storage=%+v)", overrides, cfg.Storage)
	}
}

func TestFlushSizingFlags(t *testing.T) {
	resetConfigFlags(t)
	cmd := newServerCmd(nil)
	if err := cmd.ParseFlags([]string{
		"--storage-flush-interval=5s",
		"--storage-flush-bytes=512mb",
		"--storage-buffer-bytes=2gb",
		"--storage-flush-part-min-rows=262144",
		"--storage-flush-max-parts=16",
	}); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	overrides, _, err := applyCLIOverrides(cmd, cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Storage
	if len(overrides) != 5 || s.FlushInterval.String() != "5s" || s.FlushBytes != 512*config.MB ||
		s.BufferBytes != 2*config.GB || s.FlushPartMinRows != 262144 || s.FlushMaxParts != 16 {
		t.Fatalf("unexpected flush sizing CLI overrides: %+v (storage=%+v)", overrides, s)
	}
}
