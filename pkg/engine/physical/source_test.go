package physical

import (
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestScanHintsOfSearches(t *testing.T) {
	cases := []struct {
		s     *ir.Search
		terms []string
		globs []string
	}{
		{&ir.Search{Mode: ir.SearchWord, Pattern: "ERROR"}, []string{"error"}, nil},
		{&ir.Search{Mode: ir.SearchPhrase, Pattern: "Failed order", Slop: 2}, []string{"failed", "order"}, nil},
		{&ir.Search{Mode: ir.SearchPhrasePrefix, Pattern: "Connection Ref"}, []string{"connection"}, []string{"ref*"}},
		{&ir.Search{Mode: ir.SearchPrefix, Pattern: "Conn"}, nil, []string{"conn*"}},
		{&ir.Search{Mode: ir.SearchPhrase, Field: "message", Pattern: "failed order"}, nil, nil},
		{&ir.Search{Mode: ir.SearchSubstring, Pattern: "--"}, nil, nil},
	}
	for _, c := range cases {
		h := ScanHints(&ir.Scan{Prune: []ir.Expr{c.s}}, time.Time{})
		if !slices.Equal(h.Terms, c.terms) || !slices.Equal(h.TokenGlobs, c.globs) {
			t.Errorf("%s: terms %q, globs %q, want %q and %q", c.s, h.Terms, h.TokenGlobs, c.terms, c.globs)
		}
	}
}
