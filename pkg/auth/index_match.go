package auth

import (
	"fmt"
	"slices"
	"strings"
)

// SystemNamespacePrefix is the reserved index prefix for virtual system tables (#486).
const SystemNamespacePrefix = "system."

// IsSystemIndex reports whether name belongs to the reserved system.* namespace.
func IsSystemIndex(name string) bool {
	return len(name) >= len(SystemNamespacePrefix) &&
		strings.EqualFold(name[:len(SystemNamespacePrefix)], SystemNamespacePrefix)
}

// IndexAccess controls which indexes a key may read and/or write.
// Empty Read and Write slices mean unrestricted (backward-compatible default).
// Patterns use glob matching with '*' matching zero or more characters.
type IndexAccess struct {
	Read  []string `json:"read,omitempty"`
	Write []string `json:"write,omitempty"`
}

// IsEmpty reports whether neither read nor write index restrictions are set.
func (a IndexAccess) IsEmpty() bool {
	return len(a.Read) == 0 && len(a.Write) == 0
}

// Clone returns a deep copy of a so callers cannot mutate backing slices.
func (a IndexAccess) Clone() IndexAccess {
	return IndexAccess{
		Read:  slices.Clone(a.Read),
		Write: slices.Clone(a.Write),
	}
}

// MatchIndex reports whether indexName matches any glob pattern in patterns.
// If patterns is empty, all indexes are allowed for that direction.
func MatchIndex(patterns []string, indexName string) bool {
	if len(patterns) == 0 {
		return true
	}
	for i := range patterns {
		if matchGlob(patterns[i], indexName) {
			return true
		}
	}
	return false
}

// matchGlob matches s against pattern where '*' matches zero or more bytes.
// It performs zero heap allocations.
func matchGlob(pattern, s string) bool {
	if pattern == "*" {
		return true
	}
	star := strings.IndexByte(pattern, '*')
	if star < 0 {
		return pattern == s
	}
	if star == len(pattern)-1 {
		return strings.HasPrefix(s, pattern[:star])
	}
	if star == 0 {
		rest := pattern[1:]
		if strings.IndexByte(rest, '*') < 0 {
			return strings.HasSuffix(s, rest)
		}
	}
	return matchGlobMulti(pattern, s)
}

// matchGlobMulti is an iterative two-pointer glob matcher supporting arbitrary
// '*' wildcards in O(1) extra space and zero heap allocations.
func matchGlobMulti(pattern, s string) bool {
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	pLen, sLen := len(pattern), len(s)

	for si < sLen {
		if pi < pLen && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if pi < pLen && pattern[pi] == s[si] {
			pi++
			si++
		} else if starIdx >= 0 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < pLen && pattern[pi] == '*' {
		pi++
	}
	return pi == pLen
}

type patternKind uint8

const (
	patExact patternKind = iota
	patAny
	patPrefix
	patSuffix
	patPrefixSuffix
	patMulti
)

type compiledPattern struct {
	kind   patternKind
	prefix string
	suffix string
	raw    string
}

func compilePattern(p string) compiledPattern {
	if p == "*" {
		return compiledPattern{kind: patAny, raw: p}
	}
	first := strings.IndexByte(p, '*')
	if first < 0 {
		return compiledPattern{kind: patExact, prefix: p, raw: p}
	}
	last := strings.LastIndexByte(p, '*')
	if first == last {
		switch {
		case first == len(p)-1:
			return compiledPattern{kind: patPrefix, prefix: p[:first], raw: p}
		case first == 0:
			return compiledPattern{kind: patSuffix, suffix: p[1:], raw: p}
		default:
			return compiledPattern{kind: patPrefixSuffix, prefix: p[:first], suffix: p[first+1:], raw: p}
		}
	}
	return compiledPattern{kind: patMulti, raw: p}
}

func (cp compiledPattern) match(s string) bool {
	switch cp.kind {
	case patExact:
		return s == cp.prefix
	case patAny:
		return true
	case patPrefix:
		return strings.HasPrefix(s, cp.prefix)
	case patSuffix:
		return strings.HasSuffix(s, cp.suffix)
	case patPrefixSuffix:
		return len(s) >= len(cp.prefix)+len(cp.suffix) &&
			strings.HasPrefix(s, cp.prefix) &&
			strings.HasSuffix(s, cp.suffix)
	default:
		return matchGlobMulti(cp.raw, s)
	}
}

type compiledIndexAccess struct {
	read  []compiledPattern
	write []compiledPattern
}

func compileIndexAccess(a IndexAccess) *compiledIndexAccess {
	if len(a.Read) == 0 && len(a.Write) == 0 {
		return nil
	}
	c := &compiledIndexAccess{}
	if len(a.Read) > 0 {
		c.read = make([]compiledPattern, len(a.Read))
		for i, p := range a.Read {
			c.read[i] = compilePattern(p)
		}
	}
	if len(a.Write) > 0 {
		c.write = make([]compiledPattern, len(a.Write))
		for i, p := range a.Write {
			c.write[i] = compilePattern(p)
		}
	}
	return c
}

func (c *compiledIndexAccess) matchRead(name string) bool {
	if c == nil || len(c.read) == 0 {
		return true
	}
	for i := range c.read {
		if c.read[i].match(name) {
			return true
		}
	}
	return false
}

func (c *compiledIndexAccess) matchWrite(name string) bool {
	if c == nil || len(c.write) == 0 {
		return true
	}
	for i := range c.write {
		if c.write[i].match(name) {
			return true
		}
	}
	return false
}

// ValidateIndexPattern validates a single index name or '*' glob pattern.
func ValidateIndexPattern(pattern string) error {
	if pattern == "" || len(pattern) > 255 {
		return fmt.Errorf("%w: pattern %q must be between 1 and 255 characters", ErrInvalidIndexPattern, pattern)
	}
	if pattern[0] == '.' || strings.Contains(pattern, "..") {
		return fmt.Errorf("%w: pattern %q must not start with '.' or contain '..'", ErrInvalidIndexPattern, pattern)
	}
	for i := 0; i < len(pattern); i++ {
		c := pattern[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '-', c == '_', c == '*':
		default:
			return fmt.Errorf("%w: pattern %q contains unsupported character %q", ErrInvalidIndexPattern, pattern, c)
		}
	}
	return nil
}

// ValidateIndexAccess validates read and write index allowlist patterns and
// rejects any explicit write pattern targeting the reserved system.* namespace.
func ValidateIndexAccess(access IndexAccess) error {
	for _, p := range access.Read {
		if err := ValidateIndexPattern(p); err != nil {
			return err
		}
	}
	for _, p := range access.Write {
		if err := ValidateIndexPattern(p); err != nil {
			return err
		}
		if IsSystemIndex(p) {
			return fmt.Errorf("%w: pattern %q targets reserved system.* namespace", ErrSystemIndexWrite, p)
		}
	}
	return nil
}
