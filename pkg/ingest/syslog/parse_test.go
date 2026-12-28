package syslog

import (
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/event"
)

func TestDetect(t *testing.T) {
	for line, want := range map[string]string{
		"<34>1 2003-10-11T22:14:15.003Z host app - - - hi": RFC5424,
		"<13>Feb  5 17:32:18 host app: hi":                 RFC3164,
		"Feb  5 17:32:18 host app: hi":                     RFC3164,
		"Feb 5 17:32:18 host app[45]: hi":                  RFC3164,
		"Feb 30 17:32:18 host app: hi":                     Raw,
		"Feb  5 17:32:18 plain text":                       Raw,
		"Feb  5 17:32:18 host https://example.com":         Raw,
		"<>1 x": Raw,
	} {
		if got := Detect(line); got != want {
			t.Errorf("%q: %s, want %s", line, got, want)
		}
	}
}

func TestParseReadsTheRFC5424TimeAsRFC3339(t *testing.T) {
	at := time.Date(2003, 10, 11, 22, 14, 15, 3_000_000, time.UTC)
	for stamp, want := range map[string]time.Time{
		"2003-10-11T22:14:15.003Z":        at,
		"2003-10-11T15:14:15.003-07:00":   at,
		"2003-10-11T23:14:15.003000+0100": at,
		"2003-10-11T22:14:15.003":         at,
	} {
		e := event.NewEvent(time.Time{}, "")
		line := "<34>1 " + stamp + " host app - - - hi"
		if err := Parse(e, line, RFC5424, time.UTC, 2026); err != nil {
			t.Fatalf("%s: %v", stamp, err)
		}
		if !e.Time.Equal(want) {
			t.Errorf("%s: time %v, want %v", stamp, e.Time, want)
		}
	}
	received := time.Unix(10, 0)
	e := event.NewEvent(received, "")
	if err := Parse(e, "<34>1 - host app - - - hi", RFC5424, time.UTC, 2026); err != nil || !e.Time.Equal(received) {
		t.Fatalf("nil time: %v, time %v", err, e.Time)
	}
}

func TestParseLeavesTheEventAsItWasOnAnError(t *testing.T) {
	at := time.Unix(10, 0)
	for _, line := range []string{
		"not syslog",
		"<13>Feb  5 17:32:18",
		`<34>1 2003-10-11T22:14:15.003Z host app - - [unterminated`,
		"<34>1 yesterday host app - - - message",
	} {
		e := event.NewEvent(at, line)
		e.Host = "given"
		if err := Parse(e, line, Detect(line), time.UTC, 2026); err == nil {
			t.Errorf("%q: no error", line)
		}
		if !e.Time.Equal(at) || e.Host != "given" || len(e.Fields) != 0 {
			t.Errorf("%q: event changed: time %v host %q fields %v", line, e.Time, e.Host, e.Fields)
		}
	}
}

func TestParseTakesTheYearAndZoneOfAnRFC3164Time(t *testing.T) {
	e := event.NewEvent(time.Time{}, "")
	line := "<13>Feb 29 17:32:18 host app: leap"
	if err := Parse(e, line, Detect(line), time.UTC, 2024); err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2024, 2, 29, 17, 32, 18, 0, time.UTC); !e.Time.Equal(want) {
		t.Fatalf("time %v, want %v", e.Time, want)
	}
}

func TestRFC3164WithoutPriority(t *testing.T) {
	zone := time.FixedZone("west", -7*3600)
	received := time.Date(2026, 11, 24, 0, 0, 0, 0, zone)
	want := time.Date(2025, 12, 10, 6, 55, 46, 0, zone)
	for prefix, level := range map[string]string{"": "notice", "<34>": "crit"} {
		line := prefix + "Dec 10 06:55:46 LabSZ sshd[24200]: Invalid user webmaster"
		e := event.NewEvent(time.Time{}, line)
		if err := ParseAt(e, line, Detect(line), received); err != nil {
			t.Fatal(err)
		}
		if !e.Time.Equal(want) || e.Host != "LabSZ" {
			t.Errorf("%q: time %v, host %q, want %v on LabSZ", line, e.Time, e.Host, want)
		}
		for k, want := range map[string]string{
			"app_name": "sshd", "procid": "24200", "message": "Invalid user webmaster", "level": level,
		} {
			if got := e.GetField(k).AsString(); got != want {
				t.Errorf("%q: %s = %q, want %q", line, k, got, want)
			}
		}
	}
}

func TestRFC5424StructuredDataEscapesAndQuotedBrackets(t *testing.T) {
	const header = "<165>1 2026-12-28T02:00:00.123456+02:00 h app 7 ID "
	wantTime := time.Date(2026, 12, 28, 0, 0, 0, 123456000, time.UTC)

	for _, tc := range []struct {
		name   string
		sd     string
		fields map[string]string
	}{
		{
			name:   "escaped closing bracket",
			sd:     `[x@32473 p="a\]b"]`,
			fields: map[string]string{"sd_x_32473_p": "a]b"},
		},
		{
			name: "escaped quote bracket backslash",
			sd:   `[x@32473 q="a\"b" k="a\]b" z="a\\b"]`,
			fields: map[string]string{
				"sd_x_32473_q": `a"b`,
				"sd_x_32473_k": `a]b`,
				"sd_x_32473_z": `a\b`,
			},
		},
		{
			name:   "unescaped opening bracket in quotes",
			sd:     `[x@32473 p="["]`,
			fields: map[string]string{"sd_x_32473_p": "["},
		},
		{
			name: "multiple elements with quoted bracket",
			sd:   `[a@1 p="arr[0\]"][b@2 q="ok"]`,
			fields: map[string]string{
				"sd_a_1_p": "arr[0]",
				"sd_b_2_q": "ok",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			line := header + tc.sd + " test"
			e := event.NewEvent(time.Time{}, line)
			if err := Parse(e, line, RFC5424, time.UTC, 2026); err != nil {
				t.Fatalf("Parse(%q): %v", line, err)
			}
			if !e.Time.Equal(wantTime) {
				t.Errorf("time = %v, want %v", e.Time, wantTime)
			}
			if e.Host != "h" || e.GetField("message").AsString() != "test" {
				t.Errorf("host=%q message=%q, want h / test", e.Host, e.GetField("message").AsString())
			}
			for k, want := range tc.fields {
				if got := e.GetField(k).AsString(); got != want {
					t.Errorf("field %s = %q, want %q", k, got, want)
				}
			}
		})
	}
}
