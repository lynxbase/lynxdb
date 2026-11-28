//go:build goexperiment.simd && amd64

package wordexp

import (
	"strings"
	"testing"
)

func TestTeddySIMD(t *testing.T) {
	td := newTeddy(strings.Fields("error failed to connection 200"))
	ts, ok := newTeddySIMD(td)
	if !ok {
		t.Skip("no AVX")
	}
	for _, text := range []string{
		"", "error", "an ERROR occurred: failed to connect", "Connection refused (connection) to 200 OK",
		"errors failedx toto connections 2000", strings.Repeat("x", 40) + " error " + strings.Repeat("y", 40),
	} {
		if got, want := ts.scan([]byte(text)), td.scan([]byte(text)); got != want {
			t.Errorf("%q: %b, want %b", text, got, want)
		}
	}
}

func BenchmarkTeddySIMD(b *testing.B) {
	s := testStore(b)
	vals := sampleValues(s)
	td := newTeddy(strings.Fields(or8))
	ts, ok := newTeddySIMD(td)
	if !ok {
		b.Skip("no AVX")
	}
	size := 0
	for _, v := range vals {
		size += len(v)
	}
	b.SetBytes(int64(size))
	for b.Loop() {
		for _, v := range vals {
			ts.scan(v)
		}
	}
}
