package tokenfilter

import (
	"bytes"
	"testing"
)

func BenchmarkPatternIndexFold(b *testing.B) {
	offsets, logData := benchValues(16384)

	// Colon-heavy JSON/timestamp log buffer to exercise adaptive IndexByte cutover.
	colonRow := []byte(`{"ts":"2026-12-24T10:15:30Z","svc":"checkout","lvl":"INFO","msg":"ok:1:2:3:4"}` + "\n")
	colonData := bytes.Repeat(colonRow, len(logData)/len(colonRow))

	// Absent-needle full-buffer scans via Pattern.index.
	scanCases := []struct {
		name   string
		needle string
		data   []byte
	}{
		{"error_timeout", "error_timeout", logData},
		{"connection_absent", "connectionz", logData},
		{"expected_absent", "expectedz", logData},
		{"deadline", "deadline", logData},
		{"service_absent", "servicez", logData},
		{"error_absent", "errorx", logData},
		{"charg_absent", "chargx", logData},
		{"tion_absent", "tionx", logData},
		{"nnec_absent", "nnecx", logData},
		{"status_eq_503", "status=503", logData},
		{"post_slash", "POST /", logData},
		{"dense_colon", "dense:colon", colonData},
		{"len1_letter", "z", logData},
		{"len1_symbol", "@", logData},
		{"len2", "qz", logData},
	}

	for _, tc := range scanCases {
		p := Substring(tc.needle).IgnoreCase()
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(tc.data)))
			var sink int
			for b.Loop() {
				sink += p.index(tc.data, 0)
			}
			_ = sink
		})
	}

	// Present-needle full-column scans via AppendMatches (real matching log words).
	for _, needle := range []string{"expected", "connection", "service", "charg", "tion", "nnec"} {
		p := Substring(needle).IgnoreCase()
		b.Run("column/"+needle, func(b *testing.B) {
			b.SetBytes(int64(len(logData)))
			var dst []uint32
			for b.Loop() {
				dst = p.AppendMatches(dst[:0], offsets, logData)
			}
		})
	}

	// Short-text latency check (64-byte values) to guard against SIMD setup regressions.
	shortText := []byte("2026-12-24 INFO checkout request processed in 12ms status ok")
	for _, needle := range []string{"expected", "error", "status=503", "z"} {
		p := Substring(needle).IgnoreCase()
		b.Run("short64/"+needle, func(b *testing.B) {
			b.SetBytes(int64(len(shortText)))
			var sink int
			for b.Loop() {
				sink += p.index(shortText, 0)
			}
			_ = sink
		})
	}
}

func BenchmarkTeddySubstrings(b *testing.B) {
	offsets, logData := benchValues(16384)
	pool := make([]string, 64)
	for i := range pool {
		pool[i] = string([]byte{
			byte('k' + i%15),
			byte('q' + (i/15)%10),
			byte("_-:="[i%4]),
			byte('0' + i%10),
			byte('a' + (i*7)%26),
		})
	}
	for _, k := range []int{2, 4, 8, 32, 64} {
		needles := pool[:k]
		label := string([]byte{byte('0' + k/10), byte('0' + k%10)})
		b.Run("teddy/k="+label, func(b *testing.B) {
			ws := NewSubstrings(needles)
			b.SetBytes(int64(len(logData)))
			var dst []uint32
			for b.Loop() {
				dst = ws.AppendHolders(dst[:0], offsets, logData)
			}
		})
		b.Run("per_pattern/k="+label, func(b *testing.B) {
			pats := make([]Pattern, k)
			for j, s := range needles {
				pats[j] = Substring(s).IgnoreCase()
			}
			b.SetBytes(int64(len(logData)))
			var dst []uint32
			for b.Loop() {
				for _, p := range pats {
					dst = p.AppendMatches(dst[:0], offsets, logData)
				}
			}
		})
	}
}
