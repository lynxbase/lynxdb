package ir

import (
	"slices"
	"testing"
)

func TestCanonicalizeSearch(t *testing.T) {
	cases := []struct {
		name string
		in   *Search
		want string
		ok   bool
	}{
		// SearchTokenRegex -> SearchWord
		{
			name: "token regex literal",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: "payment"},
			want: `SEARCH_WORD(Body, "payment")`,
			ok:   true,
		},
		{
			name: "token regex anchored literal",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `^Error$`},
			want: `SEARCH_WORD(Body, "error")`,
			ok:   true,
		},
		{
			name: "token regex non-capturing and multiline anchors",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `(?m:\A(?:Failed)\z)`},
			want: `SEARCH_WORD(Body, "failed")`,
			ok:   true,
		},
		{
			name: "token regex literal with i is safe",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: "timeout"},
			want: `SEARCH_WORD(Body, "timeout")`,
			ok:   true,
		},
		{
			name: "token regex single-letter char class and repeat",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `[cC]a{3}2`},
			want: `SEARCH_WORD(Body, "caaa2")`,
			ok:   true,
		},
		{
			name: "token regex digits ignore case flag",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `(?-i:500)`},
			want: `SEARCH_WORD(Body, "500")`,
			ok:   true,
		},

		// SearchTokenRegex -> SearchPrefix
		{
			name: "token regex prefix conn",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: "conn.*"},
			want: `SEARCH_PREFIX(Body, "conn")`,
			ok:   true,
		},
		{
			name: "token regex prefix charg anchored",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `^charg.*$`},
			want: `SEARCH_PREFIX(Body, "charg")`,
			ok:   true,
		},
		{
			name: "token regex prefix with dotall and group",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `(?s)(?:ord).*`},
			want: `SEARCH_PREFIX(Body, "ord")`,
			ok:   true,
		},
		{
			name: "token regex prefix with repeated dot-star",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `conn.*.*`},
			want: `SEARCH_PREFIX(Body, "conn")`,
			ok:   true,
		},

		// SearchTokenRegex -> SearchGlob
		{
			name: "token regex prefix plus",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `conn.+`},
			want: `SEARCH_GLOB(Body, "conn?*")`,
			ok:   true,
		},
		{
			name: "token regex single char wildcard",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `c.che`},
			want: `SEARCH_GLOB(Body, "c?che")`,
			ok:   true,
		},
		{
			name: "token regex suffix",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `.*tion`},
			want: `SEARCH_GLOB(Body, "*tion")`,
			ok:   true,
		},
		{
			name: "token regex contains",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `.*nnec.*`},
			want: `SEARCH_GLOB(Body, "*nnec*")`,
			ok:   true,
		},
		{
			name: "token regex bounded dot repeat",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `c.{2}n.{1,}`},
			want: `SEARCH_GLOB(Body, "c??n?*")`,
			ok:   true,
		},

		// SearchTokenRegex rejected cases (Unicode folding, flags, syntax, semantics)
		{
			name: "token regex containing k is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: "kafka.*"},
			ok:   false,
		},
		{
			name: "token regex containing K is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: "OK"},
			ok:   false,
		},
		{
			name: "token regex containing s is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: "status.*"},
			ok:   false,
		},
		{
			name: "token regex containing S is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: "Server"},
			ok:   false,
		},
		{
			name: "token regex case-sensitive letter is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `(?-i:Conn).*`},
			ok:   false,
		},
		{
			name: "token regex non-ascii is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: "café.*"},
			ok:   false,
		},
		{
			name: "token regex ascii char class is not wildcard",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `conn[A-Za-z0-9]*`},
			ok:   false,
		},
		{
			name: "token regex optional char is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `conn.?`},
			ok:   false,
		},
		{
			name: "token regex interior anchor is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `foo^bar`},
			ok:   false,
		},
		{
			name: "token regex word boundary is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `\bconn.*`},
			ok:   false,
		},
		{
			name: "token regex empty anchors only is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `^$`},
			ok:   false,
		},
		{
			name: "token regex underscore is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `foo_bar`},
			ok:   false,
		},
		{
			name: "token regex alternation stays for opt expansion",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `conn.*|charg.*`},
			ok:   false,
		},
		{
			name: "token regex invalid syntax is rejected",
			in:   &Search{Mode: SearchTokenRegex, Field: "Body", Pattern: `conn(`},
			ok:   false,
		},

		// SearchGlob canonicalizations
		{
			name: "glob without wildcards single token",
			in:   &Search{Mode: SearchGlob, Field: "Body", Pattern: "payment"},
			want: `SEARCH_WORD(Body, "payment")`,
			ok:   true,
		},
		{
			name: "glob without wildcards with separator stays glob",
			in:   &Search{Mode: SearchGlob, Field: "Body", Pattern: "web-01"},
			ok:   false,
		},
		{
			name: "glob prefix with star",
			in:   &Search{Mode: SearchGlob, Field: "Body", Pattern: "conn*"},
			want: `SEARCH_PREFIX(Body, "conn")`,
			ok:   true,
		},
		{
			name: "glob prefix with double star",
			in:   &Search{Mode: SearchGlob, Field: "Body", Pattern: "conn**"},
			want: `SEARCH_PREFIX(Body, "conn")`,
			ok:   true,
		},
		{
			name: "glob collapses interior double stars",
			in:   &Search{Mode: SearchGlob, Field: "Body", Pattern: "**nnec**"},
			want: `SEARCH_GLOB(Body, "*nnec*")`,
			ok:   true,
		},
		{
			name: "glob with separator prefix stays glob",
			in:   &Search{Mode: SearchGlob, Field: "Body", Pattern: "web-0*"},
			ok:   false,
		},

		// SearchPhrase & SearchPhrasePrefix canonicalizations
		{
			name: "single token phrase with slop",
			in:   &Search{Mode: SearchPhrase, Field: "Body", Pattern: "error", Slop: 2},
			want: `SEARCH_WORD(Body, "error")`,
			ok:   true,
		},
		{
			name: "underscore phrase has two tokens and stays phrase",
			in:   &Search{Mode: SearchPhrase, Field: "Body", Pattern: "foo_bar", Slop: 2},
			ok:   false,
		},
		{
			name: "single token phrase prefix with slop",
			in:   &Search{Mode: SearchPhrasePrefix, Field: "Body", Pattern: "conn", Slop: 1},
			want: `SEARCH_PREFIX(Body, "conn")`,
			ok:   true,
		},
		{
			name: "multi token phrase stays phrase",
			in:   &Search{Mode: SearchPhrase, Field: "Body", Pattern: "failed order", Slop: 1},
			ok:   false,
		},

		// SearchWord normalization and deduplication
		{
			name: "duplicate tokens in SearchWord collapse",
			in:   &Search{Mode: SearchWord, Field: "Body", Pattern: "error ERROR error"},
			want: `SEARCH_WORD(Body, "error")`,
			ok:   true,
		},
		{
			name: "single token with punctuation in SearchWord normalizes",
			in:   &Search{Mode: SearchWord, Field: "Body", Pattern: "  error! "},
			want: `SEARCH_WORD(Body, "error")`,
			ok:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := CanonicalizeSearch(tc.in)
			if ok != tc.ok {
				t.Fatalf("CanonicalizeSearch(%s): ok=%v (got %s), want ok=%v", tc.in, ok, got, tc.ok)
			}
			if tc.ok && got.String() != tc.want {
				t.Fatalf("CanonicalizeSearch(%s) = %s, want %s", tc.in, got, tc.want)
			}
		})
	}
}

func TestExpandTokenRegexAlternation(t *testing.T) {
	cases := []struct {
		name string
		pat  string
		want []string
		ok   bool
	}{
		{
			name: "two prefix branches",
			pat:  `^(?:conn.*|charg.*)$`,
			want: []string{`SEARCH_PREFIX(Body, "conn")`, `SEARCH_PREFIX(Body, "charg")`},
			ok:   true,
		},
		{
			name: "mixed word prefix glob branches",
			pat:  `^error|failed|conn.*|c.che$`,
			want: []string{
				`SEARCH_WORD(Body, "error")`,
				`SEARCH_WORD(Body, "failed")`,
				`SEARCH_PREFIX(Body, "conn")`,
				`SEARCH_GLOB(Body, "c?che")`,
			},
			ok: true,
		},
		{
			name: "nested capturing alternation",
			pat:  `(conn.*|charg.*)|ord.*`,
			want: []string{
				`SEARCH_PREFIX(Body, "conn")`,
				`SEARCH_PREFIX(Body, "charg")`,
				`SEARCH_PREFIX(Body, "ord")`,
			},
			ok: true,
		},
		{
			name: "unsafe branch rejects whole alternation",
			pat:  `conn.*|status.*`,
			ok:   false,
		},
		{
			name: "single branch is not alternation",
			pat:  `conn.*`,
			ok:   false,
		},
		{
			name: "over branch limit rejected",
			pat:  `a|b|c|d|e`,
			ok:   false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limit := MaxTokenRegexAlternationBranches
			if tc.name == "over branch limit rejected" {
				limit = 4
			}
			got, ok := ExpandTokenRegexAlternation(&Search{Mode: SearchTokenRegex, Field: "Body", Pattern: tc.pat}, limit)
			if ok != tc.ok {
				t.Fatalf("ExpandTokenRegexAlternation(%q): ok=%v, want %v", tc.pat, ok, tc.ok)
			}
			if !tc.ok {
				return
			}
			var gotStrs []string
			for _, s := range got {
				gotStrs = append(gotStrs, s.String())
			}
			if !slices.Equal(gotStrs, tc.want) {
				t.Fatalf("got %v, want %v", gotStrs, tc.want)
			}
		})
	}
}
