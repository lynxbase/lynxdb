package vec

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
)

func scalarLowerASCII(dst, src []byte) bool {
	for i, c := range src {
		if c >= 0x80 {
			return false
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst[i] = c
	}

	return true
}

func scalarUpperASCII(dst, src []byte) bool {
	for i, c := range src {
		if c >= 0x80 {
			return false
		}
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		dst[i] = c
	}

	return true
}

func TestASCIIAllBytesAndLengths(t *testing.T) {
	t.Parallel()
	// Exhaustive check of every ASCII byte 0x00..0x7F repeated across offsets and lengths.
	var alphabet [128]byte
	for i := range alphabet {
		alphabet[i] = byte(i)
	}
	lengths := []int{0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 257, 513}
	for _, off := range []int{0, 1, 7, 15} {
		for _, n := range lengths {
			src := make([]byte, n+off)[off:]
			for i := range src {
				src[i] = alphabet[i&127]
			}
			if !IsASCII(src) {
				t.Fatalf("off=%d n=%d IsASCII = false, want true", off, n)
			}

			gotLow := make([]byte, n+off)[off:]
			wantLow := make([]byte, n)
			scalarLowerASCII(wantLow, src)
			if !LowerASCIIBytes(gotLow, src) || !bytes.Equal(gotLow, wantLow) {
				t.Fatalf("off=%d n=%d LowerASCIIBytes mismatch", off, n)
			}

			gotUp := make([]byte, n+off)[off:]
			wantUp := make([]byte, n)
			scalarUpperASCII(wantUp, src)
			if !UpperASCIIBytes(gotUp, src) || !bytes.Equal(gotUp, wantUp) {
				t.Fatalf("off=%d n=%d UpperASCIIBytes mismatch", off, n)
			}

			// In-place aliasing.
			inPlace := append([]byte(nil), src...)
			if !LowerASCIIBytes(inPlace, inPlace) || !bytes.Equal(inPlace, wantLow) {
				t.Fatalf("off=%d n=%d in-place LowerASCIIBytes mismatch", off, n)
			}
			copy(inPlace, src)
			if !UpperASCIIBytes(inPlace, inPlace) || !bytes.Equal(inPlace, wantUp) {
				t.Fatalf("off=%d n=%d in-place UpperASCIIBytes mismatch", off, n)
			}
		}
	}
}

func TestASCIINonASCIIAtEveryPosition(t *testing.T) {
	t.Parallel()
	lengths := []int{1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 128, 130, 260}
	for _, n := range lengths {
		src := bytes.Repeat([]byte("AbCdEf0123!@#"), (n/13)+1)[:n]
		dst := make([]byte, n)
		for pos := 0; pos < n; pos++ {
			for _, bad := range []byte{0x80, 0xC3, 0xFF} {
				orig := src[pos]
				src[pos] = bad
				if IsASCII(src) {
					t.Fatalf("n=%d pos=%d byte=%#x: IsASCII=true, want false", n, pos, bad)
				}
				if LowerASCIIBytes(dst, src) {
					t.Fatalf("n=%d pos=%d byte=%#x: LowerASCIIBytes=true, want false", n, pos, bad)
				}
				if UpperASCIIBytes(dst, src) {
					t.Fatalf("n=%d pos=%d byte=%#x: UpperASCIIBytes=true, want false", n, pos, bad)
				}
				src[pos] = orig
			}
		}
	}
}

func TestCombineCodes8Parity(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(707))
	strides := []uint8{0, 1, 2, 3, 4, 5, 7, 15, 16, 17, 32, 64, 127}
	lengths := []int{0, 1, 3, 4, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 513}
	for _, stride := range strides {
		maxC0 := 255
		maxC1 := 255
		if stride > 0 {
			maxC0 = 255 / int(stride)
			maxC1 = int(stride) - 1
		}
		for _, off := range []int{0, 1, 13} {
			for _, n := range lengths {
				c0 := make([]uint8, n+off)[off:]
				c1 := make([]uint8, n+off)[off:]
				for i := 0; i < n; i++ {
					if maxC0 > 0 {
						c0[i] = uint8(r.Intn(maxC0 + 1))
					}
					if maxC1 > 0 {
						c1[i] = uint8(r.Intn(maxC1 + 1))
					}
				}
				dst := make([]uint8, n+off)[off:]
				CombineCodes8(dst, c0, c1, stride)
				for i := 0; i < n; i++ {
					want := c0[i]*stride + c1[i]
					if dst[i] != want {
						t.Fatalf("stride=%d off=%d n=%d [%d]=%d want %d (c0=%d c1=%d)",
							stride, off, n, i, dst[i], want, c0[i], c1[i])
					}
				}
				// In-place aliasing with codes0.
				inPlace := append([]uint8(nil), c0...)
				CombineCodes8(inPlace, inPlace, c1, stride)
				if !bytes.Equal(inPlace, dst) {
					t.Fatalf("stride=%d off=%d n=%d in-place mismatch", stride, off, n)
				}
			}
		}
	}
}

func BenchmarkLowerASCII(b *testing.B) {
	for _, size := range []int{64, 4096, 65536} {
		src := make([]byte, size)
		r := rand.New(rand.NewSource(42))
		for i := range src {
			src[i] = byte(32 + r.Intn(95))
		}
		dst := make([]byte, size)
		b.Run(fmt.Sprintf("simd/size=%d", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if !LowerASCIIBytes(dst, src) {
					b.Fatal("unexpected non-ASCII")
				}
			}
		})
		b.Run(fmt.Sprintf("scalar/size=%d", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if !scalarLowerASCII(dst, src) {
					b.Fatal("unexpected non-ASCII")
				}
			}
		})
	}
}

func BenchmarkUpperASCII(b *testing.B) {
	for _, size := range []int{64, 4096, 65536} {
		src := make([]byte, size)
		r := rand.New(rand.NewSource(43))
		for i := range src {
			src[i] = byte(32 + r.Intn(95))
		}
		dst := make([]byte, size)
		b.Run(fmt.Sprintf("simd/size=%d", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if !UpperASCIIBytes(dst, src) {
					b.Fatal("unexpected non-ASCII")
				}
			}
		})
		b.Run(fmt.Sprintf("scalar/size=%d", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if !scalarUpperASCII(dst, src) {
					b.Fatal("unexpected non-ASCII")
				}
			}
		})
	}
}

func BenchmarkIsASCII(b *testing.B) {
	for _, size := range []int{64, 4096, 65536} {
		src := make([]byte, size)
		r := rand.New(rand.NewSource(44))
		for i := range src {
			src[i] = byte(32 + r.Intn(95))
		}
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if !IsASCII(src) {
					b.Fatal("unexpected non-ASCII")
				}
			}
		})
	}
}

func BenchmarkCombineCodes8(b *testing.B) {
	const n = 16384
	for _, stride := range []uint8{2, 5, 16} {
		c0 := make([]uint8, n)
		c1 := make([]uint8, n)
		r := rand.New(rand.NewSource(int64(stride)))
		maxC0 := 255 / int(stride)
		for i := range c0 {
			c0[i] = uint8(r.Intn(maxC0))
			c1[i] = uint8(r.Intn(int(stride)))
		}
		dst := make([]uint8, n)
		b.Run(fmt.Sprintf("stride=%d", stride), func(b *testing.B) {
			b.SetBytes(n)
			b.ReportAllocs()
			for b.Loop() {
				CombineCodes8(dst, c0, c1, stride)
			}
		})
	}
}
