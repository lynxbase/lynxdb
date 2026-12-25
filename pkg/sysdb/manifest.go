package sysdb

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

// ManifestVersion is the schema version of <data_dir>/system/manifest.json.
const ManifestVersion = 1

// ManifestFileName is the filename of the system catalog manifest under <data_dir>/system/.
const ManifestFileName = "manifest.json"

// Manifest records persisted and disabled system table state on disk under
// <data_dir>/system/manifest.json.
type Manifest struct {
	ManifestVersion int                           `json:"manifest_version"`
	LynxDBVersion   string                        `json:"lynxdb_version"`
	UpdatedAt       string                        `json:"updated_at"`
	Tables          map[string]ManifestTableEntry `json:"tables"`
}

// ManifestTableEntry records the on-disk state and schema version of one
// persisted system log table.
type ManifestTableEntry struct {
	Mode          TableMode `json:"mode"`
	Format        string    `json:"format"`
	SchemaVersion uint32    `json:"schema_version"`
	Dir           string    `json:"dir"`
	Partition     string    `json:"partition"`
	Retention     string    `json:"retention"`
	MaxBytes      int64     `json:"max_bytes"`
	SortKey       []string  `json:"sort_key"`
	WordIndex     bool      `json:"word_index"`
	NgramFilter   bool      `json:"ngram_filter"`
	CreatedAt     string    `json:"created_at"`
}

// LoadManifest reads <systemDir>/manifest.json. When the file does not exist,
// LoadManifest returns (nil, false, nil).
func LoadManifest(systemDir string) (*Manifest, bool, error) {
	p := filepath.Join(systemDir, ManifestFileName)
	data, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}

		return nil, false, fmt.Errorf("sysdb: read manifest: %w", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, true, fmt.Errorf("sysdb: decode manifest: %w", err)
	}
	if m.ManifestVersion != ManifestVersion {
		return nil, true, fmt.Errorf("sysdb: unsupported manifest_version %d", m.ManifestVersion)
	}
	if m.Tables == nil {
		m.Tables = make(map[string]ManifestTableEntry)
	}

	return &m, true, nil
}

// WriteManifestAtomic writes m to <systemDir>/manifest.json atomically via a
// temporary sibling file, fsync, rename, and parent directory fsync.
func WriteManifestAtomic(systemDir string, m *Manifest) error {
	if err := os.MkdirAll(systemDir, 0o755); err != nil {
		return fmt.Errorf("sysdb: create system dir: %w", err)
	}
	if m.Tables == nil {
		m.Tables = make(map[string]ManifestTableEntry)
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("sysdb: encode manifest: %w", err)
	}
	data = append(data, '\n')

	target := filepath.Join(systemDir, ManifestFileName)
	f, err := os.CreateTemp(systemDir, ".manifest.json.tmp-*")
	if err != nil {
		return fmt.Errorf("sysdb: create temp manifest: %w", err)
	}
	tmpPath := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := f.Write(data); err != nil {
		_ = f.Close()

		return fmt.Errorf("sysdb: write temp manifest: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()

		return fmt.Errorf("sysdb: sync temp manifest: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("sysdb: close temp manifest: %w", err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return fmt.Errorf("sysdb: rename manifest: %w", err)
	}
	cleanup = false

	return syncDir(systemDir)
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}

	return closeErr
}
