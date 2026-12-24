package part

import (
	"fmt"
	"math/rand"
	"testing"
)

func BenchmarkUnpack(b *testing.B) {
	const n = 16384
	for _, width := range []uint{4, 8, 10, 16, 32} {
		for _, delta := range []bool{false, true} {
			mode := "plain"
			if delta {
				mode = "delta"
			}
			b.Run(fmt.Sprintf("width=%d/%s", width, mode), func(b *testing.B) {
				r := rand.New(rand.NewSource(int64(width*10 + 1)))
				vals := make([]int64, n)
				maxVal := int64((uint64(1) << width) - 1)
				if delta {
					cur := int64(1_700_000_000_000_000)
					for i := range vals {
						// Ensure frame span hits exact target bit width.
						var d int64
						switch i % frameLen {
						case 0:
							d = 0
						case 1:
							d = maxVal
						default:
							d = r.Int63n(maxVal + 1)
						}
						cur += d
						vals[i] = cur
					}
				} else {
					for i := range vals {
						switch i % frameLen {
						case 0:
							vals[i] = 1000
						case 1:
							vals[i] = 1000 + maxVal
						default:
							vals[i] = 1000 + r.Int63n(maxVal+1)
						}
					}
				}
				var enc []byte
				if delta {
					enc = append(enc, intDeltaFrames)
					enc = appendFrames(enc, vals, true)
				} else {
					enc = append(enc, intFrames)
					enc = appendFrames(enc, vals, false)
				}
				dst := make([]int64, n)
				var d decodeScratch
				b.SetBytes(int64(n * 8))
				b.ReportAllocs()
				for b.Loop() {
					if _, _, err := readInts(dst, enc, n, &d); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkReadPlanes(b *testing.B) {
	const n = 16384
	r := rand.New(rand.NewSource(55))
	vals := make([]int64, n)
	for i := range vals {
		v := int64(1_700_000_000_000) + r.Int63n(1<<16) - (1 << 15)
		if r.Intn(64) == 0 {
			v += r.Int63n(1<<32) - (1 << 31)
		}
		vals[i] = v
	}
	var e encodeScratch
	var d decodeScratch
	enc := appendPlanes(nil, vals, &e)
	dst := make([]int64, n)
	for _, factor := range []uint64{1, 1000} {
		b.Run(fmt.Sprintf("factor=%d", factor), func(b *testing.B) {
			b.SetBytes(int64(n * 8))
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := readPlanes(dst, enc[1:], &d, 0, factor); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
