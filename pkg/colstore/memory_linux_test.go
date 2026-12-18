package colstore

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCgroupMemory(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "jobs", "lynxdb"), 0o755); err != nil {
		t.Fatal(err)
	}
	for dir, limit := range map[string]string{"": "8192", "jobs": "4096", "jobs/lynxdb": "max"} {
		if err := os.WriteFile(filepath.Join(root, dir, "memory.max"), []byte(limit+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, tt := range []struct {
		membership string
		ram, want  uint64
	}{
		{"0::/\n", 16384, 8192},
		{"2:cpu:/\n0::/jobs/lynxdb\n", 16384, 4096},
		{"0::/jobs/lynxdb\n", 2048, 2048},
		{"", 16384, 8192},
	} {
		if got := cgroupMemory(root, tt.membership, tt.ram); got != tt.want {
			t.Errorf("membership %q, RAM %d: got %d, want %d", tt.membership, tt.ram, got, tt.want)
		}
	}
}
