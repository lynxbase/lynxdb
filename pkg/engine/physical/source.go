package physical

import (
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

// Hints are the storage-level facts a scan offers for skipping data: every
// row the query keeps lies in [MinTime, MaxTime), contains each of Terms as
// a whole token of its raw text, has a token matching each TokenGlobs
// pattern, and satisfies each of FieldEquals.
type Hints struct {
	Sources     []ir.Source
	MinTime     time.Time
	MaxTime     time.Time
	Terms       []string
	TokenGlobs  []string
	FieldEquals []FieldEqual
	Columns     []string
}

// FieldEqual is a column that must equal a string value.
type FieldEqual struct {
	Field string
	Value string
}

// ScanHints derives storage hints from a scan for reference time now.
func ScanHints(scan *ir.Scan, now time.Time) Hints {
	h := Hints{Sources: scan.Sources, Columns: scan.Columns}
	// A scan of several sources keeps the index column, which tells its
	// rows apart from those of the other sources a storage engine returns.
	if h.Columns != nil && (len(scan.Sources) > 1 || (len(scan.Sources) == 1 && scan.Sources[0].Pattern)) &&
		!slices.Contains(h.Columns, "index") {
		h.Columns = append(slices.Clip(h.Columns), "index")
	}
	h.MinTime, h.MaxTime = scan.Time.Resolve(now)
	for _, p := range scan.Prune {
		addPruneHint(&h, p)
	}
	return h
}

func addPruneHint(h *Hints, p ir.Expr) {
	switch x := p.(type) {
	case *ir.Search:
		if x.Field != "" {
			return
		}
		switch x.Mode {
		case ir.SearchWord, ir.SearchPhrase:
			h.Terms = append(h.Terms, Tokenize(x.Pattern)...)
		case ir.SearchPhrasePrefix:
			// The last token of the phrase may be the start of a longer one.
			if tokens := Tokenize(x.Pattern); len(tokens) != 0 {
				h.Terms = append(h.Terms, tokens[:len(tokens)-1]...)
				h.TokenGlobs = append(h.TokenGlobs, tokens[len(tokens)-1]+"*")
			}
		case ir.SearchPrefix:
			h.TokenGlobs = append(h.TokenGlobs, strings.ToLower(x.Pattern)+"*")
		case ir.SearchGlob:
			h.TokenGlobs = append(h.TokenGlobs, strings.ToLower(x.Pattern))
		}
	case *ir.Binary:
		if x.Op != ir.OpEq {
			return
		}
		f, ok := x.L.(*ir.FieldRef)
		lit, ok2 := x.R.(*ir.Literal)
		if !ok || !ok2 {
			return
		}
		if s, isStr := lit.V.(string); isStr {
			h.FieldEquals = append(h.FieldEquals, FieldEqual{Field: f.Name, Value: s})
		}
	}
}

// Tokenize splits text into lower-case index tokens: maximal runs of
// letters and digits.
func Tokenize(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}
