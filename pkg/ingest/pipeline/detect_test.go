package pipeline

import "testing"

func TestExtractFormatName(t *testing.T) {
	cases := map[DetectedFormat]string{
		FormatCombined: "combined",
		FormatSyslog:   "syslog",
		FormatJSON:     "",
		FormatCSV:      "",
		FormatTSV:      "",
	}
	for format, want := range cases {
		if got := ExtractFormatName(format); got != want {
			t.Errorf("ExtractFormatName(%s) = %q, want %q", format, got, want)
		}
	}
}

func TestDetectSyslogWithoutPriority(t *testing.T) {
	format, ratio := DetectFormatWithRatio([]string{
		"Feb  5 17:32:18 host app: user=alice action=login request=12345678",
		"Dec 10 06:55:46 LabSZ sshd[24200]: logname= user=webmaster status=401",
	})
	if format != FormatSyslog || ratio != 1 {
		t.Errorf("detected %s (%g), want syslog (1)", format, ratio)
	}
}
