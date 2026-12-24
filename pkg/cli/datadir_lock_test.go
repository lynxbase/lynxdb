package cli

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/spf13/cobra"
)

func TestDataDirLockRefusesSecondHolder(t *testing.T) {
	dir := t.TempDir()

	first, err := acquireDataDirLock(dir)
	if err != nil {
		t.Fatalf("first acquire: unexpected error: %v", err)
	}

	second, err := acquireDataDirLock(dir)
	if err == nil {
		_ = second.Close()
		t.Fatalf("second acquire on a held data directory: got no error, want refusal")
	}
	if !strings.Contains(err.Error(), dir) {
		t.Errorf("second acquire error %q does not name the data directory %q", err, dir)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("release first hold: %v", err)
	}

	third, err := acquireDataDirLock(dir)
	if err != nil {
		t.Fatalf("acquire after release: unexpected error: %v", err)
	}
	_ = third.Close()
}

// TestRunServerRefusesHeldDataDir drives runServer itself, so it fails if the
// lock call is missing from the start path or placed after the PID file. The
// PID file is seeded with a holder PID that is not this process, so the test
// sees a refused server leave the file unchanged.
func TestRunServerRefusesHeldDataDir(t *testing.T) {
	dir := t.TempDir()

	first, err := acquireDataDirLock(dir)
	if err != nil {
		t.Fatalf("first holder: unexpected error: %v", err)
	}
	defer func() { _ = first.Close() }()

	holderPID := os.Getpid() + 1
	pidPath := config.PIDFilePath(dir)
	seed := []byte(strconv.Itoa(holderPID) + "\n")
	if err := os.WriteFile(pidPath, seed, 0o600); err != nil {
		t.Fatalf("seed PID file: %v", err)
	}

	cmd := &cobra.Command{Use: "server"}
	cmd.Flags().StringVar(&flagAddr, "addr", "", "")
	cmd.Flags().StringVar(&flagDataDir, "data-dir", "", "")
	cmd.Flags().StringVar(&flagLogLevel, "log-level", "", "")
	cmd.Flags().BoolVar(&flagAuthEnabled, "auth", false, "")
	cmd.Flags().BoolVar(&flagTLSEnabled, "tls", false, "")
	if err := cmd.Flags().Set("data-dir", dir); err != nil {
		t.Fatalf("set data-dir: %v", err)
	}
	if err := cmd.Flags().Set("addr", "127.0.0.1:0"); err != nil {
		t.Fatalf("set addr: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- runServer(nil, cmd, nil) }()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("runServer on a held data directory: got no error, want refusal")
		}
		if !strings.Contains(err.Error(), "in use by another LynxDB server") {
			t.Errorf("runServer error %q does not say the directory is in use", err)
		}
		if !strings.Contains(err.Error(), dir) {
			t.Errorf("runServer error %q does not name the data directory %q", err, dir)
		}
		if want := fmt.Sprintf("(pid %d)", holderPID); !strings.Contains(err.Error(), want) {
			t.Errorf("runServer error %q does not name the holder %s", err, want)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("runServer on a held data directory did not return; it started serving instead of refusing")
	}

	got, err := os.ReadFile(pidPath)
	if err != nil {
		t.Fatalf("read PID file after refusal: %v (a refused server must not remove it)", err)
	}
	if string(got) != string(seed) {
		t.Errorf("refused server changed the PID file: got %q, want %q", got, seed)
	}
}

// lockHolderDirEnv names the directory that TestDataDirLockHolderProcess locks.
const lockHolderDirEnv = "LYNXDB_TEST_LOCK_HOLDER_DIR"

// lockHolder keeps the helper process's lock referenced, so the file is not
// closed by the garbage collector while the helper sleeps.
var lockHolder *dataDirLock

// TestDataDirLockHolderProcess is the helper process for
// TestDataDirLockReleasedWhenHolderKilled. It only runs when the parent sets
// lockHolderDirEnv.
func TestDataDirLockHolderProcess(t *testing.T) {
	dir := os.Getenv(lockHolderDirEnv)
	if dir == "" {
		t.Skip("helper process; run by TestDataDirLockReleasedWhenHolderKilled")
	}

	l, err := acquireDataDirLock(dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	lockHolder = l
	fmt.Println("locked")
	time.Sleep(time.Hour)
}

// TestDataDirLockReleasedWhenHolderKilled starts a holder in a separate
// process, kills it without any Close, and checks that the directory can be
// taken again. The kernel releases the hold with the process, so a crash
// needs no cleanup.
func TestDataDirLockReleasedWhenHolderKilled(t *testing.T) {
	dir := t.TempDir()

	cmd := exec.Command(os.Args[0], "-test.run=^TestDataDirLockHolderProcess$")
	cmd.Env = append(os.Environ(), lockHolderDirEnv+"="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start holder process: %v", err)
	}
	killed := false
	defer func() {
		if !killed {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	ready := false
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		if scanner.Text() == "locked" {
			ready = true

			break
		}
	}
	if !ready {
		t.Fatal("holder process did not take the lock")
	}

	if l, err := acquireDataDirLock(dir); err == nil {
		_ = l.Close()
		t.Fatal("second holder got the lock while the holder process is alive")
	}

	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill holder process: %v", err)
	}
	killed = true
	_ = cmd.Wait() // a killed process reports its signal; that is expected here

	l, err := acquireDataDirLock(dir)
	if err != nil {
		t.Fatalf("acquire after the holder was killed: unexpected error: %v", err)
	}
	_ = l.Close()
}
