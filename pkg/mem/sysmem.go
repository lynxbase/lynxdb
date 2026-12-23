package mem

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const defaultHeadroomPct = 85

// EffectiveMemoryLimit returns the process-wide memory ceiling in bytes.
// When GOMEMLIMIT is set to a finite byte limit, it returns that value without
// applying additional headroom; otherwise it returns 85% of PhysicalMemory(),
// or 0 when physical memory cannot be determined.
func EffectiveMemoryLimit() int64 {
	return effectiveMemoryLimit(os.Getenv("GOMEMLIMIT"), PhysicalMemory())
}

// HasGOMEMLIMIT reports whether the operator configured a valid GOMEMLIMIT
// environment variable (including "off").
func HasGOMEMLIMIT() bool {
	_, set := parseGOMEMLIMIT(os.Getenv("GOMEMLIMIT"))
	return set
}

func effectiveMemoryLimit(gomemlimit string, hostBytes uint64) int64 {
	if limit, set := parseGOMEMLIMIT(gomemlimit); set && limit > 0 && limit < math.MaxInt64 {
		return limit
	}
	if hostBytes == 0 {
		return 0
	}
	capped := int64(min(hostBytes, uint64(math.MaxInt64)))

	return pctOf(capped, defaultHeadroomPct)
}

// pctOf returns floor(total * pct / 100) without int64 overflow or float64
// rounding drift for any total >= 0 and 0 <= pct <= 100.
func pctOf(total, pct int64) int64 {
	if total <= 0 || pct <= 0 {
		return 0
	}
	if pct >= 100 {
		return total
	}

	return (total/100)*pct + ((total%100)*pct)/100
}

// parseGOMEMLIMIT parses the Go runtime GOMEMLIMIT syntax (non-negative byte
// counts with optional B, KiB, MiB, GiB, or TiB suffix, plus "off").
// It returns (math.MaxInt64, true) for "off" and (0, false) when unset or malformed.
func parseGOMEMLIMIT(s string) (int64, bool) {
	if s == "" {
		return 0, false
	}
	if s == "off" {
		return math.MaxInt64, true
	}
	last := s[len(s)-1]
	if last >= '0' && last <= '9' {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n < 0 {
			return 0, false
		}

		return n, true
	}
	if last != 'B' || len(s) < 2 {
		return 0, false
	}
	if c := s[len(s)-2]; c >= '0' && c <= '9' {
		n, err := strconv.ParseInt(s[:len(s)-1], 10, 64)
		if err != nil || n < 0 {
			return 0, false
		}

		return n, true
	} else if c != 'i' || len(s) < 4 {
		return 0, false
	}
	var mult uint64
	switch s[len(s)-3] {
	case 'K':
		mult = 1 << 10
	case 'M':
		mult = 1 << 20
	case 'G':
		mult = 1 << 30
	case 'T':
		mult = 1 << 40
	default:
		return 0, false
	}
	n, err := strconv.ParseInt(s[:len(s)-3], 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	un := uint64(n)
	if un > uint64(math.MaxInt64)/mult {
		return 0, false
	}

	return int64(un * mult), true
}

// cgroupMemory walks the cgroup v2 hierarchy from the process's group up to
// root so an unlimited child group still inherits every ancestor's memory.max.
func cgroupMemory(root, membership string, total uint64) uint64 {
	group := "/"
	for line := range strings.SplitSeq(membership, "\n") {
		if name, ok := strings.CutPrefix(line, "0::"); ok {
			group = filepath.Clean("/" + name)
			break
		}
	}
	for {
		if limit, err := os.ReadFile(filepath.Join(root, group, "memory.max")); err == nil {
			if n, err := strconv.ParseUint(strings.TrimSpace(string(limit)), 10, 64); err == nil && n > 0 {
				total = min(total, n)
			}
		}
		if group == "/" {
			return total
		}
		group = filepath.Dir(group)
	}
}
