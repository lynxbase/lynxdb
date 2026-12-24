package tokenfilter

import (
	"math/rand"
	"strings"
	"testing"
)

func benchLogValues(n int) ([]uint32, []byte) {
	r := rand.New(rand.NewSource(17))
	vocab := []string{
		"request", "completed", "service", "checkout", "payment", "failed", "to",
		"connect", "upstream", "timeout", "retry", "worker", "status", "200", "503",
		"latency", "trace", "span", "order", "database", "pool", "exhausted",
		"warning", "errors", "handler", "grpc", "client", "server",
	}
	var data []byte
	offsets := make([]uint32, 0, n+1)
	offsets = append(offsets, 0)
	for i := range n {
		for k := range 12 {
			if k > 0 {
				data = append(data, ' ')
			}
			switch {
			case k == 0 && i%256 == 0:
				data = append(data, "error"...)
			case k == 3 && i%16 == 0:
				data = append(data, "Error"...)
			case k == 5 && i%64 == 0:
				data = append(data, "WARN"...)
			case k == 7 && i%10 == 0:
				data = append(data, "12345"...)
			default:
				data = append(data, vocab[r.Intn(len(vocab))]...)
			}
		}
		offsets = append(offsets, uint32(len(data)))
	}

	return offsets, data
}

func BenchmarkRegexpDFA(b *testing.B) {
	offsets, data := benchLogValues(4096)
	line := []byte(strings.Repeat("2026-04-01T12:00:00Z INFO checkout request completed in 123ms for user_42 upstream ok ", 3))

	cases := []struct {
		name string
		expr string
	}{
		{"icase_wb_alt", `(?i)\b(error|warn|fatal)\b`},
		{"exact_wb_alt", `\b(ERROR|WARN|FATAL)\b`},
		{"wb_digits", `\b[0-9]{4,6}\b`},
		{"multiline_bol", `(?m)^error`},
		{"wb_single", `\berror\b`},
		{"delim_anchored", `(?i)(?:^|[^a-z0-9])failed[^a-z0-9]+to`},
		{"digits5", `\d{5}`},
		{"icase_alt_suffix", `(?i)(error|warn)ing\d`},
	}

	for _, tc := range cases {
		p, err := Regexp(tc.expr)
		if err != nil {
			b.Fatalf("%s: %v", tc.expr, err)
		}
		b.Run("batch/"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			var dst []uint32
			for b.Loop() {
				dst = p.AppendMatches(dst[:0], offsets, data)
			}
			_ = dst
		})
		b.Run("row/"+tc.name, func(b *testing.B) {
			m := p.Matcher()
			defer m.Close()
			b.SetBytes(int64(len(line)))
			b.ReportAllocs()
			var hits int
			for b.Loop() {
				if m.Match(line) {
					hits++
				}
			}
			_ = hits
		})
	}
}

var benchStatesSink any

func BenchmarkAutomatonNewStates(b *testing.B) {
	cases := []struct {
		name string
		expr string
	}{
		{"icase_ascii", `(?i)crypto\w*`},
		{"unicode_classes", `(\p{L}|\p{N})+\p{Greek}{3}\p{Han}`},
		{"wb_alt", `(?i)\b(error|warn|fatal)\b`},
	}
	for _, tc := range cases {
		p, err := Regexp(tc.expr)
		if err != nil {
			b.Fatalf("%s: %v", tc.expr, err)
		}
		if p.auto == nil {
			continue
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchStatesSink = p.auto.caches.New()
			}
		})
	}
}
