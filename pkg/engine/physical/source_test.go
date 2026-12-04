package physical

import (
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestScanHintsOfSearches(t *testing.T) {
	cases := []struct {
		s          ir.Expr
		terms      []string
		globs      []string
		fieldTerms []FieldEqual
	}{
		{&ir.Search{Mode: ir.SearchWord, Pattern: "ERROR"}, []string{"error"}, nil, nil},
		{&ir.Search{Mode: ir.SearchPhrase, Pattern: "Failed order", Slop: 2}, []string{"failed", "order"}, nil, nil},
		{&ir.Search{Mode: ir.SearchPhrasePrefix, Pattern: "Connection Ref"}, []string{"connection"}, []string{"ref*"}, nil},
		{&ir.Search{Mode: ir.SearchPrefix, Pattern: "Conn"}, nil, []string{"conn*"}, nil},
		{&ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "payment"}, nil, nil, []FieldEqual{{Field: "Body", Value: "payment"}}},
		{&ir.Search{Mode: ir.SearchPhrase, Field: "message", Pattern: "failed order"}, nil, nil, []FieldEqual{{Field: "message", Value: "failed"}, {Field: "message", Value: "order"}}},
		{&ir.Search{Mode: ir.SearchPhrasePrefix, Field: "message", Pattern: "Connection Ref"}, nil, nil, []FieldEqual{{Field: "message", Value: "connection"}}},
		{&ir.Search{Mode: ir.SearchPrefix, Field: "Body", Pattern: "charg"}, nil, nil, nil},
		{&ir.Search{Mode: ir.SearchGlob, Field: "Body", Pattern: "*tion"}, nil, nil, nil},
		{
			&ir.Binary{
				Op: ir.OpOr,
				L:  &ir.Search{Mode: ir.SearchWord, Field: "level", Pattern: "WARN"},
				R:  &ir.Search{Mode: ir.SearchWord, Field: "level", Pattern: "ERROR"},
				T:  ir.Bool,
			},
			nil,
			nil,
			[]FieldEqual{{Field: "level", Value: "warn"}, {Field: "level", Value: "error"}},
		},
		{&ir.Search{Mode: ir.SearchSubstring, Pattern: "--"}, nil, nil, nil},
	}
	for _, c := range cases {
		h := ScanHints(&ir.Scan{Prune: []ir.Expr{c.s}}, time.Time{})
		if !slices.Equal(h.Terms, c.terms) || !slices.Equal(h.TokenGlobs, c.globs) || !slices.Equal(h.FieldTerms, c.fieldTerms) {
			t.Errorf("%s: terms %q, globs %q, fieldTerms %+v, want %q, %q, %+v", c.s, h.Terms, h.TokenGlobs, h.FieldTerms, c.terms, c.globs, c.fieldTerms)
		}
	}
}
