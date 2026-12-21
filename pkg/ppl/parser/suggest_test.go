package parser

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestSplunkCommandsDisjoint(t *testing.T) {
	sourceSet := make(map[string]bool, len(sourceCommandNames))
	for _, name := range sourceCommandNames {
		sourceSet[name] = true
	}
	for name := range splunkCommands {
		if !isASCIIWord(name) || strings.ToLower(name) != name {
			t.Errorf("splunkCommands entry %q must be lowercase ASCII letters", name)
		}
		if commandNames[name] || unsupportedCommands[name] || sourceSet[name] {
			t.Errorf("splunkCommands entry %q overlaps a known PPL command", name)
		}
	}
}

func TestOSADistance(t *testing.T) {
	cases := []struct {
		a, b  string
		limit int
		want  int
	}{
		{"where", "where", 2, 0},
		{"wher", "where", 1, 1},
		{"whree", "where", 1, 1}, // adjacent transposition
		{"wheer", "where", 1, 1}, // adjacent transposition
		{"stast", "stats", 1, 1}, // adjacent transposition
		{"fiedls", "fields", 1, 1},
		{"timchrt", "timechart", 2, 2},
		{"strmstats", "streamstats", 2, 2},
		{"error", "where", 2, 3}, // exceeds limit -> limit+1
	}
	for _, c := range cases {
		if got := osaDistance(c.a, c.b, c.limit); got != c.want {
			t.Errorf("osaDistance(%q, %q, %d) = %d, want %d", c.a, c.b, c.limit, got, c.want)
		}
	}
}

func TestSuggestCommands(t *testing.T) {
	cases := []struct {
		word string
		want []string
	}{
		{"wher", []string{"where"}},
		{"wheer", []string{"where"}},
		{"heads", []string{"head"}},
		{"stast", []string{"stats"}},
		{"feilds", []string{"fields"}},
		{"serch", []string{"search"}},
		{"explian", []string{"explain"}},
		{"desribe", []string{"describe"}},
		{"timechrt", []string{"timechart"}},
		{"timchrt", []string{"timechart"}},
		{"strmstats", []string{"streamstats"}},
		{"filnul", []string{"fillnull"}},
		{"appendcols", []string{"appendcol"}},
		// Common log search words must not be matched.
		{"error", nil},
		{"warn", nil},
		{"info", nil},
		{"debug", nil},
		{"fatal", nil},
		{"oom", nil},
		{"eof", nil},
		{"timeout", nil},
		{"failed", nil},
		{"grace", nil},
		{"delete", nil},
		{"null", nil},
		{"start", nil},
		{"stop", nil},
		{"tcp", nil},
		{"http", nil},
		{"place", nil},
		{"plain", nil},
	}
	for _, c := range cases {
		got := suggestCommands(c.word)
		if !slices.Equal(got, c.want) {
			t.Errorf("suggestCommands(%q) = %v, want %v", c.word, got, c.want)
		}
	}
}

func TestLeadingBadCommand_LocalMode(t *testing.T) {
	opts := Options{DefaultSource: "main"}

	refused := []struct {
		q    string
		col  int
		msg  string
		hint string
	}{
		{"wher level=ERROR", 1, `unknown command "wher"`, "where"},
		{"WHER level=ERROR", 1, `unknown command "WHER"`, "where"},
		{"wher", 1, `unknown command "wher"`, "where"},
		{"wher | stats count()", 1, `unknown command "wher"`, "where"},
		{"wher(level=ERROR)", 1, `unknown command "wher"`, "where"},
		{"heads 3", 1, `unknown command "heads"`, "head"},
		{"stast count()", 1, `unknown command "stast"`, "stats"},
		{"feilds host, level", 1, `unknown command "feilds"`, "fields"},
		{"timechrt span=5m count()", 1, `unknown command "timechrt"`, "timechart"},
		{"serch error", 1, `unknown command "serch"`, "search"},
		{"explian where x > 1", 1, `unknown command "explian"`, "explain"},
		{"explain wher level=ERROR", 9, `unknown command "wher"`, "where"},
		{"explain tail 3", 9, `unknown command "tail"`, ""},
		{"tail 3", 1, `unknown command "tail"`, ""},
		{"TAIL 3", 1, `unknown command "TAIL"`, ""},
		{"tail", 1, `unknown command "tail"`, ""},
		{"tail | stats count()", 1, `unknown command "tail"`, ""},
		{"tstats count where index=main by host", 1, `unknown command "tstats"`, ""},
		{"transaction host", 1, `unknown command "transaction"`, ""},
		{"bucket _time span=5m", 1, `unknown command "bucket"`, ""},
		{"makemv delim=',' x", 1, `unknown command "makemv"`, ""},
		{"iplocation ip", 1, `unknown command "iplocation"`, ""},
		{"inputlookup users.csv", 1, `unknown command "inputlookup"`, ""},
		{"outputlookup users.csv", 1, `unknown command "outputlookup"`, ""},
		{"collect index=summary", 1, `unknown command "collect"`, ""},
	}
	for _, c := range refused {
		_, err := ParseWith(c.q, opts)
		var se *SyntaxError
		if !errors.As(err, &se) {
			t.Errorf("%q: got %v, want *SyntaxError", c.q, err)
			continue
		}
		if se.Pos.Line != 1 || se.Pos.Col != c.col {
			t.Errorf("%q: pos = %d:%d, want 1:%d", c.q, se.Pos.Line, se.Pos.Col, c.col)
		}
		if se.Msg != c.msg {
			t.Errorf("%q: msg = %q, want %q", c.q, se.Msg, c.msg)
		}
		if se.Hint != c.hint {
			t.Errorf("%q: hint = %q, want %q", c.q, se.Hint, c.hint)
		}
	}

	allowed := []string{
		"error timeout",
		"error | stats count()",
		"ERROR | stats count()",
		"WARN | stats count()",
		"INFO | stats count()",
		"DEBUG | stats count()",
		"OOM | fields _time, _raw | head 20",
		"DELETE | stats count()",
		"level=ERROR | stats count()",
		"tail=3",
		"tail!=3 | stats count()",
		"tail IN (1, 2)",
		"wher=1",
		"bucket=prod | head 5",
		"transaction=abc | head 5",
		"search tail 3",
		"search wher level=ERROR",
		`"tail" 3`,
		`'tail' 3`,
		`"wher" level=ERROR`,
		"`tail` 3",
		"tail.log",
		"tail:8080",
		"tail/api",
		"wher?",
		"stats*",
		"head-1",
		"tail OR error",
		"tail AND error",
		"(tail OR error)",
		"NOT tail",
	}
	for _, q := range allowed {
		if _, err := ParseWith(q, opts); err != nil {
			t.Errorf("%q: unexpected error: %v", q, err)
		}
	}
}

func TestLeadingBadCommand_ServerModeUnchanged(t *testing.T) {
	for _, q := range []string{"tail 3", "wher level=ERROR", "tstats count", "heads 3"} {
		_, err := Parse(q)
		if err == nil || !strings.Contains(err.Error(), "missing source") {
			t.Errorf("server mode %q: got %v, want missing source", q, err)
		}
	}
}
