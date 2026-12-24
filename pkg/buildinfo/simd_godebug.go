//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package buildinfo

import (
	"os"
	"strconv"
	"strings"
)

// parseGodebugSIMDMaxBits parses the optional "simd=" entry from a GODEBUG
// string, returning (bits, true) when set.
func parseGodebugSIMDMaxBits(godebug string) (int, bool) {
	if godebug == "" {
		return 0, false
	}
	maxBits := 0
	found := false
	for godebug != "" {
		var entry string
		if i := strings.IndexByte(godebug, ','); i >= 0 {
			entry, godebug = godebug[:i], godebug[i+1:]
		} else {
			entry, godebug = godebug, ""
		}
		val, ok := strings.CutPrefix(entry, "simd=")
		if !ok {
			continue
		}
		val = strings.TrimPrefix(val, "+")
		if val == "" {
			continue
		}
		n, err := strconv.Atoi(val)
		if err != nil || n < 0 {
			continue
		}
		maxBits = n
		found = true
	}

	return maxBits, found
}

func godebugSIMDMaxBits() (int, bool) {
	return parseGodebugSIMDMaxBits(os.Getenv("GODEBUG"))
}
