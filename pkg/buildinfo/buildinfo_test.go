package buildinfo

import (
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

func TestDefaults(t *testing.T) {
	if Version != "dev" {
		t.Errorf("default Version = %q, want %q", Version, "dev")
	}
	if Commit != "unknown" {
		t.Errorf("default Commit = %q, want %q", Commit, "unknown")
	}
	if Date != "unknown" {
		t.Errorf("default Date = %q, want %q", Date, "unknown")
	}
	if Edition != "oss" {
		t.Errorf("default Edition = %q, want %q", Edition, "oss")
	}
}

func TestInfo(t *testing.T) {
	info := Info()

	requiredKeys := []string{"version", "commit", "date", "edition", "go", "os", "arch", "simd", "isa", "pgo"}
	for _, key := range requiredKeys {
		if _, ok := info[key]; !ok {
			t.Errorf("Info() missing key %q", key)
		}
	}

	if info["version"] != Version {
		t.Errorf("Info()[version] = %q, want %q", info["version"], Version)
	}
	if info["edition"] != Edition {
		t.Errorf("Info()[edition] = %q, want %q", info["edition"], Edition)
	}
	if info["go"] != runtime.Version() {
		t.Errorf("Info()[go] = %q, want %q", info["go"], runtime.Version())
	}
	if info["os"] != runtime.GOOS {
		t.Errorf("Info()[os] = %q, want %q", info["os"], runtime.GOOS)
	}
	if info["arch"] != runtime.GOARCH {
		t.Errorf("Info()[arch] = %q, want %q", info["arch"], runtime.GOARCH)
	}
	if info["simd"] != "on" && info["simd"] != "off" {
		t.Errorf("Info()[simd] = %q, want on or off", info["simd"])
	}
	switch info["isa"] {
	case "avx512", "avx2", "avx", "neon", "scalar":
	default:
		t.Errorf("Info()[isa] = %q, unexpected ISA", info["isa"])
	}
	if info["pgo"] != "on" && info["pgo"] != "off" {
		t.Errorf("Info()[pgo] = %q, want on or off", info["pgo"])
	}
	if info["simd"] == "off" && info["isa"] != "scalar" {
		t.Errorf("Info()[simd]=off but isa=%q, want scalar", info["isa"])
	}
}

func TestRuntime(t *testing.T) {
	got := Runtime()
	if !strings.Contains(got, runtime.Version()) {
		t.Errorf("Runtime() = %q, missing Go version", got)
	}
	if !strings.Contains(got, runtime.GOOS) {
		t.Errorf("Runtime() = %q, missing GOOS", got)
	}
}

func TestPGOFromSettings(t *testing.T) {
	tests := []struct {
		name     string
		settings []debug.BuildSetting
		want     string
	}{
		{name: "absent", settings: nil, want: "off"},
		{name: "off", settings: []debug.BuildSetting{{Key: "-pgo", Value: "off"}}, want: "off"},
		{name: "empty", settings: []debug.BuildSetting{{Key: "-pgo", Value: ""}}, want: "off"},
		{name: "enabled", settings: []debug.BuildSetting{{Key: "-pgo", Value: "/path/default.pgo"}}, want: "on"},
	}
	for _, tc := range tests {
		if got := pgoFromSettings(tc.settings); got != tc.want {
			t.Errorf("%s: pgoFromSettings = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestSIMDWidthProbe exercises package initialization (including stdlib simd's
// GODEBUG=simd=... check) so test-simd-widths.sh can detect supported widths.
func TestSIMDWidthProbe(t *testing.T) {
	_ = ISA()
}
