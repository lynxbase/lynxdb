package part

import (
	"math"
	"testing"
)

func TestBM25NormIntervals(t *testing.T) {
	for i := range 256 {
		n := uint8(i)
		lo := DecodeNorm(n)
		hi := uint32(math.MaxInt32)
		if i < 255 {
			hi = DecodeNorm(n+1) - 1
		}
		if hi < lo || EncodeNorm(lo) != n || EncodeNorm(hi) != n || i <= 40 && lo != uint32(i) || uint64(hi-lo)*8 > uint64(hi) {
			t.Fatalf("norm %d interval [%d,%d]", n, lo, hi)
		}
	}
	if EncodeNorm(math.MaxUint32) != 255 {
		t.Fatal("unbounded length wrapped")
	}
}
