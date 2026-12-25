package parser

import (
	"slices"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/ppl/lexer"
)

// splunkCommands lists Splunk SPL commands that LynxDB does not implement
// and that are unlikely to appear as bare leading search terms in local
// queries. Splunk commands that overlap with common log words (such as
// delete, format, cluster, extract, from, set, map, return) are omitted so
// leading searches for those words continue to work.
var splunkCommands = map[string]bool{
	"accum":          true,
	"addinfo":        true,
	"anomalies":      true,
	"anomalousvalue": true,
	"autoregress":    true,
	"bucket":         true,
	"collect":        true,
	"contingency":    true,
	"cooccurrence":   true,
	"correlate":      true,
	"datamodel":      true,
	"dbinspect":      true,
	"erex":           true,
	"eventcount":     true,
	"fieldsummary":   true,
	"filldown":       true,
	"folderize":      true,
	"fromjson":       true,
	"gentimes":       true,
	"geom":           true,
	"geomfilter":     true,
	"geostats":       true,
	"iconify":        true,
	"inputcsv":       true,
	"inputlookup":    true,
	"iplocation":     true,
	"kvform":         true,
	"loadjob":        true,
	"localize":       true,
	"localop":        true,
	"makecontinuous": true,
	"makemv":         true,
	"mcatalog":       true,
	"metasearch":     true,
	"mpreview":       true,
	"mstats":         true,
	"multikv":        true,
	"outputcsv":      true,
	"outputlookup":   true,
	"outputtext":     true,
	"predict":        true,
	"rangemap":       true,
	"reltime":        true,
	"savedsearch":    true,
	"selfjoin":       true,
	"sendalert":      true,
	"sendemail":      true,
	"setfields":      true,
	"sichart":        true,
	"sirare":         true,
	"sistats":        true,
	"sitimechart":    true,
	"sitop":          true,
	"strcat":         true,
	"tail":           true,
	"tojson":         true,
	"transaction":    true,
	"tscollect":      true,
	"tstats":         true,
	"typeahead":      true,
	"uniq":           true,
	"untable":        true,
	"walklex":        true,
	"xmlkv":          true,
	"xmlunescape":    true,
	"xpath":          true,
}

// joinModifiers are keywords accepted before "join" in command(), plus
// sink-only commands that cannot start a local query ("into" is also 1 edit
// from the common log level search term "info").
var joinModifiers = map[string]bool{
	"inner": true,
	"left":  true,
	"right": true,
	"full":  true,
	"cross": true,
	"outer": true,
	"semi":  true,
	"anti":  true,
	"into":  true,
}

// sourceCommandNames lists standalone source commands and query prefixes
// eligible for leading-word typo matching.
var sourceCommandNames = []string{
	"search",
	"describe",
	"makeresults",
	"multisearch",
	"explain",
}

// typoCommandNames holds all standalone command names of length >= 4 in
// sorted order for deterministic typo suggestions.
var typoCommandNames []string

func init() {
	seen := make(map[string]bool, len(commandNames)+len(unsupportedCommands)+len(sourceCommandNames))
	add := func(name string) {
		if len(name) < 4 || joinModifiers[name] || seen[name] {
			return
		}
		seen[name] = true
		typoCommandNames = append(typoCommandNames, name)
	}
	for name := range commandNames {
		add(name)
	}
	for name := range unsupportedCommands {
		add(name)
	}
	for _, name := range sourceCommandNames {
		add(name)
	}
	slices.Sort(typoCommandNames)
}

// leadingBadCommand reports whether the next token at the start of a local
// query looks like an unsupported Splunk command or a misspelled known
// command rather than a leading search term.
func (p *parser) leadingBadCommand() (bad, isSplunk bool, suggestions []string) {
	t := p.peek()
	if t.Kind != lexer.Ident {
		return false, false, nil
	}
	if p.isSearchFieldStart() || p.isSearchTermContinuation() {
		return false, false, nil
	}
	if p.peekAt(1).Is("or") || p.peekAt(1).Is("and") {
		return false, false, nil
	}
	if !isASCIIWord(t.Text) {
		return false, false, nil
	}
	name := strings.ToLower(t.Text)
	if splunkCommands[name] {
		return true, true, nil
	}
	if s := suggestCommands(name); len(s) > 0 {
		return true, false, s
	}
	return false, false, nil
}

// isSearchTermContinuation reports whether the token directly after the
// current token continues it as one unquoted search term (for example
// tail.log, tail:8080, tail/path or wher?).
func (p *parser) isSearchTermContinuation() bool {
	nt := p.peekAt(1)
	if nt.SpaceBefore {
		return false
	}
	switch nt.Kind {
	case lexer.Ident, lexer.NumericIdent, lexer.Integer, lexer.Decimal, lexer.Double, lexer.Float, lexer.Span,
		lexer.Dot, lexer.Minus, lexer.Plus, lexer.Colon, lexer.Star, lexer.Question, lexer.Slash, lexer.TimeSnap:
		return true
	}
	return false
}

// isASCIIWord reports whether s is a non-empty string of ASCII letters.
func isASCIIWord(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i] | 0x20
		if c < 'a' || c > 'z' {
			return false
		}
	}
	return true
}

const maxCommandSuggestions = 3

// suggestCommands returns up to three known command names close to word
// (lowercased ASCII), ordered by edit distance and then name.
func suggestCommands(word string) []string {
	type match struct {
		name string
		dist int
	}
	var matches []match
	for _, cmd := range typoCommandNames {
		limit := maxCommandEditDistance(len(word), len(cmd))
		if limit == 0 {
			continue
		}
		d := osaDistance(word, cmd, limit)
		if d > 0 && d <= limit {
			matches = append(matches, match{name: cmd, dist: d})
		}
	}
	if len(matches) == 0 {
		return nil
	}
	slices.SortFunc(matches, func(a, b match) int {
		if a.dist != b.dist {
			return a.dist - b.dist
		}
		return strings.Compare(a.name, b.name)
	})
	if len(matches) > maxCommandSuggestions {
		matches = matches[:maxCommandSuggestions]
	}
	out := make([]string, len(matches))
	for i, m := range matches {
		out[i] = m.name
	}
	return out
}

// maxCommandEditDistance bounds how far word may be from cmd to count as a
// typo rather than a search term: 1 edit for 4-6 letter commands, 2 edits
// for commands of 7+ letters when word has at least 6 letters.
func maxCommandEditDistance(wordLen, cmdLen int) int {
	if cmdLen < 4 {
		return 0
	}
	if cmdLen >= 7 && wordLen >= 6 {
		return 2
	}
	return 1
}

// osaDistance returns the restricted Damerau-Levenshtein (optimal string
// alignment) distance between two ASCII strings, or limit+1 when the
// distance exceeds limit.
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
