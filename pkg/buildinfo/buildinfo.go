// Package buildinfo exposes build-time metadata (version, commit, date, edition)
// injected via -ldflags at compile time. All other packages should import
// this package instead of maintaining their own version variables.
//
//	go build -ldflags "-X github.com/lynxbase/lynxdb/pkg/buildinfo.Version=26.11.1.80
//	  -X github.com/lynxbase/lynxdb/pkg/buildinfo.Commit=abc1234def56
//	  -X github.com/lynxbase/lynxdb/pkg/buildinfo.Date=2026-11-24T12:00:00Z
//	  -X github.com/lynxbase/lynxdb/pkg/buildinfo.Edition=oss"
//	  ./cmd/lynxdb/
//
// tools/dist/ldflags.sh prints these flags for the current tree. A version
// reads year.month.patch.build; a build between releases adds its distance
// from the last one and its commit: 26.11.1.80+5.gabc1234.
package buildinfo

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

// Version, Commit, Date, and Edition are set at build time via -ldflags.
// They default to safe values for development builds.
var (
	Version = "dev"
	Commit  = "unknown"
	Date    = "unknown"
	Edition = "oss"
)

// Runtime returns Go version and platform info,
// e.g. "go1.27.4 linux/amd64".
func Runtime() string {
	return fmt.Sprintf("%s %s/%s", runtime.Version(), runtime.GOOS, runtime.GOARCH)
}

// PGO reports whether the binary was compiled with profile-guided optimization
// ("on" or "off"), detected from the embedded Go build settings.
func PGO() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "off"
	}

	return pgoFromSettings(bi.Settings)
}

func pgoFromSettings(settings []debug.BuildSetting) string {
	for _, s := range settings {
		if s.Key == "-pgo" {
			if s.Value != "" && s.Value != "off" {
				return "on"
			}

			return "off"
		}
	}

	return "off"
}

// Info returns a structured map of build information suitable for JSON
// serialization. Keys: name, version, commit, date, edition, go, os, arch, simd, isa, pgo.
func Info() map[string]string {
	return map[string]string{
		"name":    "LynxDB",
		"version": Version,
		"commit":  Commit,
		"date":    Date,
		"edition": Edition,
		"go":      runtime.Version(),
		"os":      runtime.GOOS,
		"arch":    runtime.GOARCH,
		"simd":    SIMD(),
		"isa":     ISA(),
		"pgo":     PGO(),
	}
}
