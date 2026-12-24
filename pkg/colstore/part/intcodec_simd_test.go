package part

import (
	"encoding/binary"
	"math"
	"math/rand"
	"testing"
)

func TestIntCodecSIMDWidthsFactorsAndShortTails(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(77))
	factors := []uint64{1, 2, 7, 1000, 1_000_000_000, (1 << 40) + 7}
	negBase := int64(-123456789)
	bases := []uint64{0, 42, uint64(math.MaxInt64) - 10, uint64(negBase)}
	lengths := []int{0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 259}

	for _, width := range []uint{0, 1, 3, 4, 5, 7, 8, 9, 10, 12, 15, 16, 20, 31, 32, 33, 48, 57, 58, 63, 64} {
		mask := uint64(0)
		if width > 0 {
			mask = ^uint64(0) >> (64 - width)
		}
		for _, n := range lengths {
			raw := make([]uint64, n)
			for i := range raw {
				if width > 0 {
					raw[i] = r.Uint64() & mask
				}
			}
			// Pack bits identically to appendFrames.
			need := (n*int(width) + 7) / 8
			packed := make([]byte, need+8)
			w, acc, filled := 0, uint64(0), uint(0)
			for _, off := range raw {
				if width == 0 {
					continue
				}
				acc |= off << filled
				binary.LittleEndian.PutUint64(packed[w:], acc)
				carry := off >> (64 - filled)
				filled += width
				full := -uint64(filled >> 6)
				w += int(full & 8)
				acc = acc&^full | carry&full
				filled &= 63
			}
			if width > 0 {
				binary.LittleEndian.PutUint64(packed[w:], acc)
			}
			packed = packed[:need]

			for _, factor := range factors {
				base := bases[(int(width)+n)%len(bases)]
				dst := make([]int64, n)
				unpack(dst, packed, width, base, factor)
				for i, u := range raw {
					want := int64(base + factor*u)
					if dst[i] != want {
						t.Fatalf("unpack width=%d n=%d factor=%d base=%d [%d]=%d want %d", width, n, factor, base, i, dst[i], want)
					}
				}
			}
		}
	}
}

func TestIntDeltaFramesNegativeAndScaledParity(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(88))
	for _, n := range []int{1, 2, 3, 4, 7, 8, 15, 16, 17, 127, 128, 129, 256, 300, 1025} {
		// Signed oscillating deltas (both positive and negative).
		vals := make([]int64, n)
		cur := int64(-50000)
		for i := range vals {
			cur += r.Int63n(2001) - 1000
			vals[i] = cur
		}
		roundTripInts(t, "signed-delta", vals)

		// Scaled signed deltas with factor > 1 (1000 and > 2^32).
		for _, factor := range []int64{1000, (1 << 33) + 3} {
			scaled := make([]int64, n)
			cur = 1_700_000_000_000
			for i := range scaled {
				cur += (r.Int63n(201) - 100) * factor
				scaled[i] = cur
			}
			roundTripInts(t, "scaled-delta", scaled)
		}
	}
}

func TestReadPlanesAllPlaneFormsAndFactors(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(99))
	lengths := []int{1, 2, 7, 8, 15, 16, 17, 31, 32, 33, 127, 128, 129, 1025, 4096}
	var e encodeScratch
	var d decodeScratch

	for _, n := range lengths {
		// Shape 1: mostly small jitter around a center with rare large outliers
		// (exercises low=1..2, planeHuff, planeSame, and planeRaw).
		vals := make([]int64, n)
		for i := range vals {
			v := int64(1_700_000_000) + r.Int63n(512) - 256
			if r.Intn(40) == 0 {
				v += (r.Int63n(1<<30) - (1 << 29))
			}
			vals[i] = v
		}
		enc := appendPlanes(nil, vals, &e)
		got := make([]int64, n)
		out, rest, err := readPlanes(got, enc[1:], &d, 0, 1)
		if err != nil || len(rest) != 0 {
			t.Fatalf("n=%d readPlanes err=%v rest=%d", n, err, len(rest))
		}
		for i := range vals {
			if out[i] != vals[i] {
				t.Fatalf("n=%d shape1 [%d]=%d want %d", n, i, out[i], vals[i])
			}
		}

		// Shape 2: factor > 1 and non-zero base on the same plane encoding.
		for _, factor := range []uint64{1000, (1 << 40) + 5} {
			base := uint64(123456789)
			out, rest, err = readPlanes(got, enc[1:], &d, base, factor)
			if err != nil || len(rest) != 0 {
				t.Fatalf("n=%d factor=%d readPlanes err=%v rest=%d", n, factor, err, len(rest))
			}
			for i := range vals {
				want := int64(base + factor*uint64(vals[i]))
				if out[i] != want {
					t.Fatalf("n=%d factor=%d [%d]=%d want %d", n, factor, i, out[i], want)
				}
			}
		}

		// Shape 3: explicit synthetic plane sections covering every low in 0..4
		// and every plane form (planeRaw, planeSame, planeHuff).
		for _, low := range []int{0, 1, 2, 3, 4} {
			planes := low + 2
			center := int64(-777)
			dists := make([]uint64, n)
			for i := range dists {
				dists[i] = uint64(r.Uint32()) | (uint64(0xAB) << uint(8*(low+1)))
				if low == 0 {
					dists[i] = uint64(byte(r.Intn(256))) | (uint64(0x55) << 8)
				} else {
					mask := (^uint64(0) >> (64 - 8*low))
					dists[i] = (uint64(r.Uint64()) & mask) |
						(uint64(byte(r.Intn(256))) << uint(8*low)) |
						(uint64(0x5A) << uint(8*(low+1)))
				}
			}
			var sec []byte
			sec = binary.AppendUvarint(sec, zigzag(center))
			sec = append(sec, byte(low), byte(planes))
			if low > 0 {
				at := len(sec)
				sec = append(sec, make([]byte, n*low+8)...)
				for i, dist := range dists {
					binary.LittleEndian.PutUint64(sec[at+i*low:], dist)
				}
				sec = sec[:at+n*low]
			}
			// Plane k=low as planeRaw.
			sec = append(sec, planeRaw)
			for _, dist := range dists {
				sec = append(sec, byte(dist>>uint(8*low)))
			}
			// Plane k=low+1 as planeSame.
			sec = append(sec, planeSame, byte(dists[0]>>uint(8*(low+1))))

			out, rest, err = readPlanes(got, sec, &d, 0, 1)
			if err != nil || len(rest) != 0 {
				t.Fatalf("n=%d low=%d synthetic readPlanes err=%v rest=%d", n, low, err, len(rest))
			}
			for i, dist := range dists {
				want := center + unzigzag(dist)
				if out[i] != want {
					t.Fatalf("n=%d low=%d synthetic [%d]=%d want %d", n, low, i, out[i], want)
				}
			}
		}
	}
}

func TestReadIntsZeroAllocs(t *testing.T) {
	r := rand.New(rand.NewSource(111))
	var e encodeScratch
	var d decodeScratch

	// Delta frames (timestamps), plain frames, and byte planes must all decode
	// into caller-owned dst with 0 heap allocations.
	ts := make([]int64, 4096)
	cur := int64(1_700_000_000_000)
	for i := range ts {
		cur += 200 + r.Int63n(600)
		ts[i] = cur
	}
	plain := make([]int64, 4096)
	for i := range plain {
		plain[i] = 1000 + r.Int63n(1<<16)
	}
	cases := []struct {
		name string
		enc  []byte
		n    int
	}{
		{"delta", append(append([]byte(nil), intDeltaFrames), appendFrames(nil, ts, true)...), len(ts)},
		{"plain16", append(append([]byte(nil), intFrames), appendFrames(nil, plain, false)...), len(plain)},
		{"planes", appendPlanes(nil, plain, &e), len(plain)},
	}
	dst := make([]int64, 4096)
	for _, tc := range cases {
		if _, _, err := readInts(dst, tc.enc, tc.n, &d); err != nil {
			t.Fatalf("%s warmup: %v", tc.name, err)
		}
		allocs := testing.AllocsPerRun(20, func() {
			if _, _, err := readInts(dst, tc.enc, tc.n, &d); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s allocated %.1f allocs/run, want 0", tc.name, allocs)
		}
	}
}
