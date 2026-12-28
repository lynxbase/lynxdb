// Package syslog reads syslog messages, RFC 5424 and RFC 3164, into events.
package syslog

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
)

// The dialects of a syslog message.
const (
	RFC5424 = "rfc5424"
	RFC3164 = "rfc3164"
	Raw     = "raw"
)

var facilityLabels = []string{
	"kern", "user", "mail", "daemon", "auth", "syslog", "lpr", "news",
	"uucp", "cron", "authpriv", "ftp", "ntp", "security", "console", "solaris-cron",
	"local0", "local1", "local2", "local3", "local4", "local5", "local6", "local7",
}

var severityLabels = []string{
	"emerg", "alert", "crit", "err", "warning", "notice", "info", "debug",
}

// Detect returns the syslog dialect of line, or Raw. Without a priority,
// require a timestamp, host and tag ending in ':' to distinguish RFC 3164
// from other timestamped log text.
func Detect(line string) string {
	if !strings.HasPrefix(line, "<") {
		if HasBSDHeader(line) {
			return RFC3164
		}
		return Raw
	}
	end := strings.IndexByte(line, '>')
	if end <= 1 {
		return Raw
	}
	after := end + 1
	if after+1 < len(line) && line[after] >= '1' && line[after] <= '9' && line[after+1] == ' ' {
		return RFC5424
	}
	return RFC3164
}

// HasBSDHeader reports whether line starts with a BSD syslog header
// without a priority.
func HasBSDHeader(line string) bool {
	// A leap year admits every valid month and day.
	_, n, ok := timestamp.Syslog(line, 2000, time.Time{})
	if !ok || n == len(line) || line[n] != ' ' {
		return false
	}
	_, rest, ok := cutToken(line[n:])
	tag, _, _ := cutToken(rest)
	return ok && len(tag) > 1 && strings.HasSuffix(tag, ":")
}

// Parse reads an RFC 5424 or RFC 3164 message into e. The time of an RFC
// 3164 message is taken in year and loc. An error leaves e as it was.
func Parse(e *event.Event, line, dialect string, loc *time.Location, year int) error {
	if dialect == RFC3164 {
		return parseRFC3164(e, line, year, time.Time{}.In(loc))
	}
	return ParseAt(e, line, dialect, time.Time{})
}

// ParseAt is like Parse but takes an RFC 3164 time as its latest occurrence
// at or before receivedAt in that time zone.
func ParseAt(e *event.Event, line, dialect string, receivedAt time.Time) error {
	switch dialect {
	case RFC5424:
		return parseRFC5424(e, line)
	case RFC3164:
		return parseRFC3164(e, line, 0, receivedAt)
	}
	return errNotParsed
}

var errNotParsed = errors.New("syslog: not an RFC 5424 or RFC 3164 message")

// parseRFC5424 reads an RFC 5424 message into e, changing e only when it
// reads the whole message; a message without a time keeps the time of e.
func parseRFC5424(e *event.Event, line string) error {
	pri, rest, err := parsePRI(line)
	if err != nil {
		return err
	}
	tokens := splitN(rest, ' ', 7)
	if len(tokens) != 7 {
		return fmt.Errorf("rfc5424: too few header fields")
	}
	if tokens[0] == "" || tokens[0][0] < '1' || tokens[0][0] > '9' {
		return fmt.Errorf("rfc5424: invalid version")
	}

	ts := e.Time
	if tokens[1] != "-" {
		ns, ok := timestamp.Parse(tokens[1])
		if !ok {
			return fmt.Errorf("rfc5424: invalid timestamp %q", tokens[1])
		}
		ts = time.Unix(0, ns).UTC()
	}
	sd, msg, err := splitStructuredDataAndMessage(tokens[6])
	if err != nil {
		return err
	}

	e.Time = ts
	e.Host = nilValue(tokens[2], e.Host)
	setPRIFields(e, pri)
	setIfNotNil(e, "app_name", tokens[3])
	setIfNotNil(e, "procid", tokens[4])
	setIfNotNil(e, "msgid", tokens[5])
	parseStructuredData(e, sd)
	msg = strings.TrimPrefix(msg, "\xef\xbb\xbf")
	e.SetField("message", event.StringValue(msg))

	return nil
}

// parseRFC3164 reads an RFC 3164 message into e, changing e only when it
// reads the whole message.
func parseRFC3164(e *event.Event, line string, year int, receivedAt time.Time) error {
	// RFC 3164 section 4.3.3 assigns user.notice when PRI is absent.
	pri, rest := 13, line
	if strings.HasPrefix(line, "<") {
		var err error
		pri, rest, err = parsePRI(line)
		if err != nil {
			return err
		}
	}

	ts, n, ok := timestamp.Syslog(rest, year, receivedAt)
	if !ok || n == len(rest) || rest[n] != ' ' {
		return fmt.Errorf("rfc3164: invalid timestamp")
	}
	remain := strings.TrimSpace(rest[n:])
	host, remain, ok := cutToken(remain)
	if !ok {
		return fmt.Errorf("rfc3164: missing host")
	}

	app := ""
	procid := ""
	msg := remain
	if tag, body, found := strings.Cut(remain, ":"); found {
		msg = strings.TrimLeft(body, " ")
		app = tag
		if i := strings.IndexByte(app, '['); i >= 0 && strings.HasSuffix(app, "]") {
			procid = strings.TrimSuffix(app[i+1:], "]")
			app = app[:i]
		}
	} else if tag, body, found := strings.Cut(remain, " "); found {
		app = tag
		msg = strings.TrimLeft(body, " ")
	}

	e.Time = ts
	e.Host = nilValue(host, e.Host)
	setPRIFields(e, pri)
	setIfNotNil(e, "app_name", app)
	setIfNotNil(e, "procid", procid)
	e.SetField("message", event.StringValue(msg))

	return nil
}

func parsePRI(line string) (int, string, error) {
	if !strings.HasPrefix(line, "<") {
		return 0, "", fmt.Errorf("missing pri")
	}
	end := strings.IndexByte(line, '>')
	if end <= 1 {
		return 0, "", fmt.Errorf("missing pri terminator")
	}
	pri, err := strconv.Atoi(line[1:end])
	if err != nil || pri < 0 || pri > 191 {
		return 0, "", fmt.Errorf("invalid pri")
	}
	return pri, line[end+1:], nil
}

func setPRIFields(e *event.Event, pri int) {
	facility := pri / 8
	severity := pri % 8
	e.SetField("facility", event.IntValue(int64(facility)))
	e.SetField("severity", event.IntValue(int64(severity)))
	if facility >= 0 && facility < len(facilityLabels) {
		e.SetField("facility_label", event.StringValue(facilityLabels[facility]))
	}
	if severity >= 0 && severity < len(severityLabels) {
		label := severityLabels[severity]
		e.SetField("severity_label", event.StringValue(label))
		e.SetField("level", event.StringValue(label))
	}
}

func splitStructuredDataAndMessage(s string) (string, string, error) {
	if s == "" {
		return "", "", nil
	}
	if s[0] == '-' {
		if len(s) == 1 {
			return "-", "", nil
		}
		if s[1] != ' ' {
			return "", "", fmt.Errorf("rfc5424: invalid nil structured data")
		}
		return "-", s[2:], nil
	}
	if s[0] != '[' {
		return "", "", fmt.Errorf("rfc5424: missing structured data")
	}
	depth := 0
	inQuote := false
	escaped := false
	for i, r := range s {
		if inQuote {
			if escaped {
				escaped = false
				continue
			}
			switch r {
			case '\\':
				escaped = true
			case '"':
				inQuote = false
			}
			continue
		}
		switch r {
		case '"':
			if depth > 0 {
				inQuote = true
			}
		case '[':
			depth++
		case ']':
			depth--
			if depth == 0 {
				if i+1 == len(s) {
					return s[:i+1], "", nil
				}
				if s[i+1] == ' ' {
					return s[:i+1], s[i+2:], nil
				}
				if s[i+1] == '[' {
					continue
				}
				return "", "", fmt.Errorf("rfc5424: invalid structured data separator")
			}
		}
	}
	return "", "", fmt.Errorf("rfc5424: unterminated structured data")
}

func parseStructuredData(e *event.Event, sd string) {
	if sd == "" || sd == "-" {
		return
	}
	for _, elem := range splitSDElements(sd) {
		if len(elem) < 2 || elem[0] != '[' || elem[len(elem)-1] != ']' {
			continue
		}
		inner := elem[1 : len(elem)-1]
		id, params, _ := strings.Cut(inner, " ")
		id = sanitizeSDKey(id)
		for len(params) > 0 {
			params = strings.TrimLeft(params, " ")
			if params == "" {
				break
			}
			key, rest, ok := cutUntil(params, '=')
			if !ok || len(rest) < 2 || rest[0] != '"' {
				break
			}
			val, rem, ok := readQuoted(rest)
			if !ok {
				break
			}
			e.SetField("sd_"+id+"_"+sanitizeSDKey(key), event.StringValue(val))
			params = rem
		}
	}
}

func splitSDElements(sd string) []string {
	var elems []string
	start := -1
	depth := 0
	inQuote := false
	escaped := false
	for i, r := range sd {
		if inQuote {
			if escaped {
				escaped = false
				continue
			}
			switch r {
			case '\\':
				escaped = true
			case '"':
				inQuote = false
			}
			continue
		}
		switch r {
		case '"':
			if depth > 0 {
				inQuote = true
			}
		case '[':
			if depth == 0 {
				start = i
			}
			depth++
		case ']':
			depth--
			if depth == 0 && start >= 0 {
				elems = append(elems, sd[start:i+1])
				start = -1
			}
		}
	}
	return elems
}

func readQuoted(s string) (string, string, bool) {
	var b strings.Builder
	for i := 1; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			return "", "", false
		}
		if r == '"' {
			return b.String(), s[i+size:], true
		}
		if r == '\\' {
			i += size
			if i >= len(s) {
				return "", "", false
			}
			r, size = utf8.DecodeRuneInString(s[i:])
			if r == utf8.RuneError && size == 1 {
				return "", "", false
			}
			if r != '"' && r != '\\' && r != ']' {
				b.WriteByte('\\')
			}
		}
		b.WriteRune(r)
		i += size
	}
	return "", "", false
}

func splitN(s string, sep byte, n int) []string {
	var out []string
	for len(out) < n-1 {
		i := strings.IndexByte(s, sep)
		if i < 0 {
			return out
		}
		out = append(out, s[:i])
		s = s[i+1:]
	}
	out = append(out, s)
	return out
}

func cutToken(s string) (string, string, bool) {
	s = strings.TrimLeft(s, " ")
	if s == "" {
		return "", "", false
	}
	i := strings.IndexByte(s, ' ')
	if i < 0 {
		return s, "", true
	}
	return s[:i], strings.TrimLeft(s[i+1:], " "), true
}

func cutUntil(s string, delim byte) (string, string, bool) {
	i := strings.IndexByte(s, delim)
	if i < 0 {
		return "", "", false
	}
	return s[:i], s[i+1:], true
}

func nilValue(v, fallback string) string {
	if v == "" || v == "-" {
		return fallback
	}
	return v
}

func setIfNotNil(e *event.Event, key, value string) {
	if value == "" || value == "-" {
		return
	}
	e.SetField(key, event.StringValue(value))
}

func sanitizeSDKey(s string) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}
