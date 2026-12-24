package tokenfilter

import "testing"

func TestWordPatternClassification(t *testing.T) {
	t.Parallel()

	mustGlob := func(s string) Pattern {
		t.Helper()
		p, err := Glob(s)
		if err != nil {
			t.Fatalf("Glob(%q): %v", s, err)
		}

		return p
	}
	mustTokenRe := func(s string) Pattern {
		t.Helper()
		p, err := TokenRegexp(s)
		if err != nil {
			t.Fatalf("TokenRegexp(%q): %v", s, err)
		}

		return p
	}
	mustRe := func(s string) Pattern {
		t.Helper()
		p, err := Regexp(s)
		if err != nil {
			t.Fatalf("Regexp(%q): %v", s, err)
		}

		return p
	}

	cases := []struct {
		name      string
		pat       Pattern
		wantOK    bool
		wantKind  WordPatternKind
		wantPfx   string
		wantHasIK bool
	}{
		{"exact_word", Word("cache").IgnoreCase(), false, WordPatNone, "", false},
		{"prefix", Prefix("charg").IgnoreCase(), false, WordPatNone, "", false},
		{"glob_prefix_lowers_to_prefix", mustGlob("charg*"), false, WordPatNone, "", false},
		{"glob_qmark", mustGlob("c?che"), true, WordPatGlob, "c", false},
		{"glob_suffix_tion", mustGlob("*tion"), true, WordPatGlob, "", true},
		{"glob_suffix_failed", mustGlob("*failed"), true, WordPatGlob, "", true},
		{"glob_inside_nnec", mustGlob("*nnec*"), true, WordPatGlob, "", false},
		{"glob_prefix_and_suffix", mustGlob("con*tion"), true, WordPatGlob, "con", true},
		{"glob_with_separator_not_single_token", mustGlob("foo-bar*"), false, WordPatNone, "", false},
		{"glob_with_space_not_single_token", mustGlob("*foo bar*"), false, WordPatNone, "", false},
		{"substring_fold_single_token", Substring("nnec").IgnoreCase(), true, WordPatSubstring, "", false},
		{"substring_fold_ik", Substring("tion").IgnoreCase(), true, WordPatSubstring, "", true},
		{"substring_case_sensitive", Substring("nnec"), false, WordPatNone, "", false},
		{"substring_with_space", Substring("a b").IgnoreCase(), false, WordPatNone, "", false},
		{"fuzzy_1", Fuzzy("connection", 1, 0, true), true, WordPatFuzzy, "", true},
		{"fuzzy_2_prefixed", Fuzzy("connection", 2, 4, true), true, WordPatFuzzy, "conn", true},
		{"fuzzy_no_ik", Fuzzy("cache", 1, 0, true), true, WordPatFuzzy, "", false},
		{"fuzzy_nonascii_no_ik", Fuzzy("café", 1, 0, true), true, WordPatFuzzy, "", false},
		{"fuzzy_nonascii_with_ik_falls_back", Fuzzy("aié", 1, 0, true), false, WordPatNone, "", false},
		{"token_re_simple", mustTokenRe("c.che"), true, WordPatRegexp, "c", true},
		{"token_re_prefix_stops_before_s", mustTokenRe("as.*"), true, WordPatRegexp, "a", true},
		{"token_re_prefix_stops_before_k", mustTokenRe("ak.*"), true, WordPatRegexp, "a", true},
		{"token_re_case_sensitive_override", mustTokenRe("(?-i:Cache)"), false, WordPatNone, "", false},
		{"full_value_regexp", mustRe("(?i)(?s)^.*tion$"), false, WordPatNone, "", false},
		{"phrase", Phrase("connection reset", 0), false, WordPatNone, "", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			info, ok := tc.pat.WordPattern()
			if ok != tc.wantOK {
				t.Fatalf("WordPattern() ok=%v, want %v (info=%+v)", ok, tc.wantOK, info)
			}
			if !ok {
				return
			}
			if info.Kind != tc.wantKind {
				t.Errorf("Kind=%v, want %v", info.Kind, tc.wantKind)
			}
			if string(info.Prefix) != tc.wantPfx {
				t.Errorf("Prefix=%q, want %q", info.Prefix, tc.wantPfx)
			}
			if info.HasIK != tc.wantHasIK {
				t.Errorf("HasIK=%v, want %v", info.HasIK, tc.wantHasIK)
			}
		})
	}
}

func TestMatchWordAgreesWithMatch(t *testing.T) {
	t.Parallel()

	g1, _ := Glob("c?che")
	g2, _ := Glob("*tion")
	g3, _ := Glob("*nnec*")
	g4, _ := Glob("con*tion")
	tr1, _ := TokenRegexp("c.che")
	tr2, _ := TokenRegexp("conn[a-z]+")

	patterns := []Pattern{
		g1, g2, g3, g4,
		Substring("nnec").IgnoreCase(),
		Substring("café").IgnoreCase(),
		Fuzzy("connection", 1, 0, true),
		Fuzzy("connection", 2, 0, true),
		Fuzzy("connection", 2, 4, true),
		Fuzzy("connection", 1, 0, false),
		tr1, tr2,
	}
	words := []string{
		"cache", "Cache", "coche", "cäche", "cached",
		"connection", "Connection", "connections", "ocnnection", "conenction", "connectoin", "conneciton",
		"connected", "disconnect", "action", "operation", "café", "CAFÉ", "failed", "alpha",
	}

	for _, pat := range patterns {
		m := pat.WordMatcher()
		for _, raw := range words {
			folded := AppendFolded(nil, []byte(raw))
			got := m.MatchWord(folded)
			want := pat.Match([]byte(raw))
			if got != want {
				t.Errorf("pat=%q raw=%q folded=%q: MatchWord=%v, Match=%v", string(pat.AppendKey(nil)), raw, folded, got, want)
			}
		}
		m.Close()
	}
}
