package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/config"
)

// dataDirLockName is the file that a running server holds for its data
// directory. It is never removed, so a stale file after a crash holds no lock.
const dataDirLockName = "lynxdb.lock"

// errDataDirHeld reports that another running server holds the data directory.
var errDataDirHeld = errors.New("held by another running server")

// errLockUnsupported reports that the filesystem refuses file locks, as some
// NFS and FUSE mounts do. The server then runs without the hold, as it did
// before the hold existed.
var errLockUnsupported = errors.New("filesystem does not support file locks")

// dataDirLock is an exclusive hold on a data directory. The hold ends when
// the lock is closed or its process exits, however it exits. A nil file means
// the filesystem does not support locks, so there is no hold to end.
type dataDirLock struct {
	f *os.File
}

// acquireDataDirLock takes the exclusive hold on dataDir. When another running
// server holds it, the error names the directory and, when the PID file tells,
// the PID of that server.
func acquireDataDirLock(dataDir string) (*dataDirLock, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}

	path := filepath.Join(dataDir, dataDirLockName)
	f, err := lockFile(path)
	if err != nil {
		if errors.Is(err, errLockUnsupported) {
			slog.Warn("data directory filesystem does not support file locks; another server on it would not be refused", "path", dataDir, "error", err)

			return &dataDirLock{}, nil
		}
		if !errors.Is(err, errDataDirHeld) {
			return nil, fmt.Errorf("lock data directory %s: %w", dataDir, err)
		}

		holder := ""
		if pid := readHolderPID(config.PIDFilePath(dataDir)); pid > 0 {
			holder = fmt.Sprintf(" (pid %d)", pid)
		}

		return nil, fmt.Errorf("data directory %s is in use by another LynxDB server%s; stop it or use another --data-dir", dataDir, holder)
	}

	return &dataDirLock{f: f}, nil
}

// Close releases the hold.
func (l *dataDirLock) Close() error {
	if l.f == nil {
		return nil
	}

	return l.f.Close()
}

// readHolderPID returns the PID in the PID file, or 0 when it cannot be read.
func readHolderPID(path string) int {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		return 0
	}

	return pid
}
