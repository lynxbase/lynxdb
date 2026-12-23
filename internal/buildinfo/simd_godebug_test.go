//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package buildinfo

import "testing"

func TestParseGodebugSIMDMaxBits(t *testing.T) {
	tests := []struct {
		in       string
		wantBits int
		wantOK   bool
	}{
		{"", 0, false},
		{"gctrace=1", 0, false},
		{"simd=0", 0, true},
		{"simd=128", 128, true},
		{"simd=+256", 256, true},
		{"gctrace=1,simd=512,asyncpreemptoff=1", 512, true},
		{"simd=512,simd=256", 256, true},
		{"simd=bad", 0, false},
	}
	for _, tc := range tests {
		got, ok := parseGodebugSIMDMaxBits(tc.in)
		if got != tc.wantBits || ok != tc.wantOK {
			t.Errorf("parseGodebugSIMDMaxBits(%q) = (%d, %v), want (%d, %v)", tc.in, got, ok, tc.wantBits, tc.wantOK)
		}
	}
}
