package parser

import "strings"

var statementKeywords = []string{
	"SELECT",
	"WITH",
	"EXPLAIN",
	"DESCRIBE",
	"DESC",
	"SHOW",
}

var clauseKeywords = []string{
	"FROM",
	"WHERE",
	"GROUP",
	"HAVING",
	"WINDOW",
	"QUALIFY",
	"UNION",
	"INTERSECT",
	"EXCEPT",
	"ORDER",
	"LIMIT",
	"OFFSET",
	"JOIN",
	"INNER",
	"LEFT",
	"RIGHT",
	"FULL",
	"CROSS",
	"SEMI",
	"ANTI",
	"NATURAL",
	"ON",
	"USING",
}

// suggestKeyword returns the closest uppercase SQL keyword from candidates
// within restricted Damerau-Levenshtein (OSA) edit distance <= 2, or "" if
// none is close enough.
func suggestKeyword(raw string, candidates []string) string {
	if len(raw) < 2 || len(raw) > 24 {
		return ""
	}
	var buf [24]byte
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		} else if (c < 'A' || c > 'Z') && c != '_' {
			return ""
		}
		buf[i] = c
	}
	upper := string(buf[:len(raw)])

	best := ""
	bestDist := 3
	for _, kw := range candidates {
		limit := 2
		if len(kw) <= 3 {
			limit = 1
		}
		d := osaDistance(upper, kw, limit)
		if d > 0 && d <= limit && (d < bestDist || (d == bestDist && strings.Compare(kw, best) < 0)) {
			best = kw
			bestDist = d
		}
	}
	return best
}

// formatHint returns a "did you mean KEYWORD?" hint if raw is a likely typo
// for one of candidates, or "" otherwise.
func formatHint(raw string, candidates []string) string {
	if kw := suggestKeyword(raw, candidates); kw != "" {
		return "did you mean " + kw + "?"
	}
	return ""
}

// osaDistance returns the restricted Damerau-Levenshtein (optimal string
// alignment) distance between two ASCII strings, or limit+1 if it exceeds limit.
func osaDistance(a, b string, limit int) int {
	la, lb := len(a), len(b)
	diff := la - lb
	if diff < 0 {
		diff = -diff
	}
	if diff > limit {
		return limit + 1
	}
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}

	var prev2Buf, prevBuf, currBuf [32]int
	var prev2, prev, curr []int
	if lb+1 <= len(currBuf) {
		prev2, prev, curr = prev2Buf[:lb+1], prevBuf[:lb+1], currBuf[:lb+1]
	} else {
		prev2, prev, curr = make([]int, lb+1), make([]int, lb+1), make([]int, lb+1)
	}
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		rowMin := i
		ai := a[i-1]
		for j := 1; j <= lb; j++ {
			cost := 1
			if ai == b[j-1] {
				cost = 0
			}
			v := min(prev[j]+1, curr[j-1]+1, prev[j-1]+cost)
			if i > 1 && j > 1 && ai == b[j-2] && a[i-2] == b[j-1] {
				v = min(v, prev2[j-2]+1)
			}
			curr[j] = v
			if v < rowMin {
				rowMin = v
			}
		}
		if rowMin > limit {
			return limit + 1
		}
		prev2, prev, curr = prev, curr, prev2
	}
	return prev[lb]
}
