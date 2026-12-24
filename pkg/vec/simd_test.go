package vec

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestMaskEq32AndRangeEdgeCases(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(101))
	lengths := []int{0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 129, 1025}
	for _, off := range []int{0, 1, 7, 15} {
		for _, n := range lengths {
			src16 := make([]uint16, n+off)[off:]
			src32 := make([]uint32, n+off)[off:]
			ints := make([]int64, n+off)[off:]
			for i := 0; i < n; i++ {
				src16[i] = uint16(r.Intn(7))
				src32[i] = uint32(r.Intn(7))
				ints[i] = r.Int63n(400) - 200
			}
			if n >= 4 {
				ints[0] = math.MinInt64
				ints[1] = math.MaxInt64
				ints[n-1] = -50
			}

			dst16 := make([]uint8, n+off)[off:]
			MaskEq16(dst16, src16, 5)
			for i, v := range src16 {
				want := uint8(0)
				if v == 5 {
					want = 0xFF
				}
				if dst16[i] != want {
					t.Fatalf("off=%d n=%d MaskEq16[%d]=%#x want %#x", off, n, i, dst16[i], want)
				}
			}

			dst32 := make([]uint8, n+off)[off:]
			MaskEq32(dst32, src32, 4)
			for i, v := range src32 {
				want := uint8(0)
				if v == 4 {
					want = 0xFF
				}
				if dst32[i] != want {
					t.Fatalf("off=%d n=%d MaskEq32[%d]=%#x want %#x", off, n, i, dst32[i], want)
				}
			}

			ranges := [][2]int64{
				{-100, 100},
				{0, 0},
				{math.MinInt64, math.MaxInt64},
				{math.MinInt64, math.MinInt64 + 10},
				{math.MaxInt64 - 10, math.MaxInt64},
				{50, -50}, // inverted range wraps unsigned span
			}
			dstR := make([]uint8, n+off)[off:]
			for _, rg := range ranges {
				lo, hi := rg[0], rg[1]
				span := uint64(hi) - uint64(lo)
				MaskRangeInt64(dstR, ints, lo, hi)
				for i, v := range ints {
					want := uint8(0)
					if uint64(v)-uint64(lo) <= span {
						want = 0xFF
					}
					if dstR[i] != want {
						t.Fatalf("off=%d n=%d range=[%d,%d] [%d]=%#x want %#x", off, n, lo, hi, i, dstR[i], want)
					}
				}
			}
		}
	}
}

func TestMaskOrNotAndIndexesParity(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(202))
	lengths := []int{0, 1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 4097}
	for _, off := range []int{0, 1, 13} {
		for _, n := range lengths {
			a := make([]uint8, n+off)[off:]
			b := make([]uint8, n+off)[off:]
			for i := 0; i < n; i++ {
				if r.Intn(10) == 0 {
					a[i] = 0xFF
				}
				if r.Intn(7) == 0 {
					b[i] = 0xFF
				}
			}
			orDst := make([]uint8, n+off)[off:]
			notDst := make([]uint8, n+off)[off:]
			MaskOr(orDst, a, b)
			MaskNot(notDst, a)
			var wantIdx []uint32
			for i := 0; i < n; i++ {
				if orDst[i] != (a[i] | b[i]) {
					t.Fatalf("off=%d n=%d MaskOr[%d]=%#x want %#x", off, n, i, orDst[i], a[i]|b[i])
				}
				if notDst[i] != ^a[i] {
					t.Fatalf("off=%d n=%d MaskNot[%d]=%#x want %#x", off, n, i, notDst[i], ^a[i])
				}
				if orDst[i] != 0 {
					wantIdx = append(wantIdx, uint32(i))
				}
			}
			if got := MaskIndexes(nil, orDst); !slices.Equal(got, wantIdx) {
				t.Fatalf("off=%d n=%d MaskIndexes got %d elems, want %d", off, n, len(got), len(wantIdx))
			}
			// Verify all-zero and all-selected masks at every length and offset.
			allZero := make([]uint8, n)
			if got := MaskIndexes(nil, allZero); len(got) != 0 {
				t.Fatalf("off=%d n=%d all-zero MaskIndexes returned %d elems", off, n, len(got))
			}
			allSet := bytes.Repeat([]byte{0xFF}, n)
			if got := MaskIndexes(nil, allSet); len(got) != n {
				t.Fatalf("off=%d n=%d all-set MaskIndexes returned %d elems, want %d", off, n, len(got), n)
			}
		}
	}
}

func TestMaskLookup8AllTableSizes(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(303))
	tableSizes := []int{1, 2, 7, 15, 16, 17, 31, 32, 33, 47, 48, 49, 63, 64, 65, 128, 255, 256, 300}
	lengths := []int{0, 1, 3, 15, 16, 17, 31, 32, 33, 63, 64, 65, 131, 1025}
	for _, ts := range tableSizes {
		table := make([]uint8, ts)
		for i := range table {
			if r.Intn(3) == 0 {
				table[i] = 0xFF
			}
		}
		for _, n := range lengths {
			codes := make([]uint8, n)
			for i := range codes {
				codes[i] = uint8(r.Intn(min(ts, 256)))
			}
			dst := make([]uint8, n)
			MaskLookup8(dst, codes, table)
			for i, c := range codes {
				if dst[i] != table[c] {
					t.Fatalf("table=%d n=%d MaskLookup8[%d] (code=%d) = %#x, want %#x", ts, n, i, c, dst[i], table[c])
				}
			}
		}
	}
}

func TestMaskRangeUintAndLookup32(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(304))
	lengths := []int{0, 1, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 48, 63, 64, 65, 131, 1025}
	for _, off := range []int{0, 1, 7} {
		for _, n := range lengths {
			u8 := make([]uint8, n+off)[off:]
			u16 := make([]uint16, n+off)[off:]
			u32 := make([]uint32, n+off)[off:]
			for i := range n {
				u8[i] = uint8(r.Intn(256))
				u16[i] = uint16(r.Intn(65536))
				u32[i] = uint32(r.Intn(100000))
			}
			if n >= 3 {
				u8[0], u8[1], u8[2] = 0, 128, 255
				u16[0], u16[1], u16[2] = 0, 32768, 65535
				u32[0], u32[1], u32[2] = 0, 50000, math.MaxUint32
			}
			dst := make([]uint8, n+off)[off:]

			MaskNe8(dst, u8, 128)
			for i, v := range u8 {
				want := uint8(0xFF)
				if v == 128 {
					want = 0
				}
				if dst[i] != want {
					t.Fatalf("off=%d n=%d MaskNe8[%d] v=%d got %#x want %#x", off, n, i, v, dst[i], want)
				}
			}
			MaskNe16(dst, u16, 32768)
			for i, v := range u16 {
				want := uint8(0xFF)
				if v == 32768 {
					want = 0
				}
				if dst[i] != want {
					t.Fatalf("off=%d n=%d MaskNe16[%d] v=%d got %#x want %#x", off, n, i, v, dst[i], want)
				}
			}
			MaskNe32(dst, u32, 50000)
			for i, v := range u32 {
				want := uint8(0xFF)
				if v == 50000 {
					want = 0
				}
				if dst[i] != want {
					t.Fatalf("off=%d n=%d MaskNe32[%d] v=%d got %#x want %#x", off, n, i, v, dst[i], want)
				}
			}

			for _, rg := range [][2]uint8{{0, 0}, {0, 100}, {50, 200}, {200, 255}, {0, 255}} {
				MaskRangeUint8(dst, u8, rg[0], rg[1])
				for i, v := range u8 {
					var want uint8
					if v >= rg[0] && v <= rg[1] {
						want = 0xFF
					}
					if dst[i] != want {
						t.Fatalf("off=%d n=%d MaskRangeUint8([%d,%d])[%d] v=%d got %#x want %#x", off, n, rg[0], rg[1], i, v, dst[i], want)
					}
				}
			}

			for _, rg := range [][2]uint16{{0, 0}, {0, 1000}, {500, 40000}, {32768, 65535}, {0, 65535}} {
				MaskRangeUint16(dst, u16, rg[0], rg[1])
				for i, v := range u16 {
					var want uint8
					if v >= rg[0] && v <= rg[1] {
						want = 0xFF
					}
					if dst[i] != want {
						t.Fatalf("off=%d n=%d MaskRangeUint16([%d,%d])[%d] v=%d got %#x want %#x", off, n, rg[0], rg[1], i, v, dst[i], want)
					}
				}
			}

			for _, rg := range [][2]uint32{{0, 0}, {0, 1000}, {1000, 50000}, {50000, math.MaxUint32}, {0, math.MaxUint32}} {
				MaskRangeUint32(dst, u32, rg[0], rg[1])
				for i, v := range u32 {
					var want uint8
					if v >= rg[0] && v <= rg[1] {
						want = 0xFF
					}
					if dst[i] != want {
						t.Fatalf("off=%d n=%d MaskRangeUint32([%d,%d])[%d] v=%d got %#x want %#x", off, n, rg[0], rg[1], i, v, dst[i], want)
					}
				}
			}
		}
	}

	tableSizes := []int{1, 2, 7, 15, 16, 17, 31, 32, 33, 47, 48, 49, 63, 64, 65, 128, 255, 256, 4096, 65537}
	for _, ts := range tableSizes {
		table := make([]uint8, ts)
		for i := range table {
			if r.Intn(3) == 0 {
				table[i] = 0xFF
			}
		}
		for _, n := range lengths {
			codes := make([]uint32, n)
			for i := range codes {
				codes[i] = uint32(r.Intn(ts))
			}
			dst := make([]uint8, n)
			MaskLookup32(dst, codes, table)
			for i, c := range codes {
				if dst[i] != table[c] {
					t.Fatalf("table=%d n=%d MaskLookup32[%d] (code=%d) = %#x, want %#x", ts, n, i, c, dst[i], table[c])
				}
			}
		}
	}
}

func TestFloatReductionsParityAndNaN(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(404))
	negZero := math.Copysign(0, -1)
	for _, n := range []int{1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 65, 1025} {
		vals := make([]float64, n)
		var wantSum float64
		for i := range vals {
			vals[i] = float64(r.Intn(1000) - 500)
			wantSum += vals[i]
		}
		if got := SumFloat64(vals); got != wantSum {
			t.Fatalf("n=%d SumFloat64 = %v, want %v", n, got, wantSum)
		}
		wantLo, wantHi := vals[0], vals[0]
		for _, v := range vals[1:] {
			wantLo = min(wantLo, v)
			wantHi = max(wantHi, v)
		}
		gotLo, gotHi := MinMaxFloat64(vals)
		if gotLo != wantLo || gotHi != wantHi {
			t.Fatalf("n=%d MinMaxFloat64 = (%v,%v), want (%v,%v)", n, gotLo, gotHi, wantLo, wantHi)
		}

		// NaN at first, middle, or last position must propagate to both lo and hi.
		for _, pos := range []int{0, n / 2, n - 1} {
			withNaN := slices.Clone(vals)
			withNaN[pos] = math.NaN()
			lo, hi := MinMaxFloat64(withNaN)
			if !math.IsNaN(lo) || !math.IsNaN(hi) {
				t.Fatalf("n=%d pos=%d NaN not propagated: (%v, %v)", n, pos, lo, hi)
			}
		}

		// Signed zero: min(-0.0, +0.0) == -0.0 and max(-0.0, +0.0) == +0.0.
		if n >= 2 {
			zeros := make([]float64, n)
			zeros[n/2] = negZero
			lo, hi := MinMaxFloat64(zeros)
			if lo != 0 || !math.Signbit(lo) {
				t.Fatalf("n=%d MinMaxFloat64 signed zero lo = %v (signbit=%v), want -0.0", n, lo, math.Signbit(lo))
			}
			if hi != 0 || math.Signbit(hi) {
				t.Fatalf("n=%d MinMaxFloat64 signed zero hi = %v (signbit=%v), want +0.0", n, hi, math.Signbit(hi))
			}
		}
	}
	if SumFloat64(nil) != 0 {
		t.Fatal("SumFloat64(nil) != 0")
	}
}

func TestByteTableMirrorWrapAroundAndLoadFactor(t *testing.T) {
	t.Parallel()
	a := mem.NewArena()
	defer a.Free()
	tbl := NewByteTable(a)
	defer tbl.Release()

	// Craft keys whose hashes all start in the last 16 slots [240..255] of the
	// initial 256-slot table and share the same H2 byte, forcing wrap-around
	// probes across the 16-byte mirror tail and multiple triangular group hops.
	const sameH2 uint64 = 0x5A << 57
	keys := make([][]byte, 192) // exact 75% of 256 slots (4*192 == 3*256)
	hashes := make([]uint64, len(keys))
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("wrap-key-%04d", i))
		// Place all starting probes in [241..255] with identical H2 tag.
		hashes[i] = sameH2 | uint64(241+(i%15))
		if id := tbl.IDHashed(keys[i], hashes[i]); id != i {
			t.Fatalf("insert %d: got id %d, want %d", i, id, i)
		}
	}
	if len(tbl.entries) != tableMinSlots {
		t.Fatalf("190 keys grew 256-slot table to %d entries (expected <= 75%% load)", len(tbl.entries))
	}
	// Verify every key via both IDHashed and batch IDs.
	for i, k := range keys {
		if id := tbl.IDHashed(k, hashes[i]); id != i {
			t.Fatalf("lookup %d: got id %d, want %d", i, id, i)
		}
	}
	data, offsets := batchKeys(keys)
	gotIDs := make([]uint32, len(keys))
	tbl.IDs(gotIDs, hashes, &Keys{Data: data, Offsets: offsets}, nil, 0)
	for i, id := range gotIDs {
		if int(id) != i {
			t.Fatalf("batch lookup %d: got id %d, want %d", i, id, i)
		}
	}
	// Trigger growth past 75% (193rd key) and re-verify every key.
	extra := []byte("wrap-trigger-grow")
	extraH := sameH2 | 255
	if id := tbl.IDHashed(extra, extraH); id != len(keys) {
		t.Fatalf("grow insert: got id %d, want %d", id, len(keys))
	}
	if len(tbl.entries) <= tableMinSlots {
		t.Fatalf("expected table to grow past %d entries at >75%% load", tableMinSlots)
	}
	for i, k := range keys {
		if id := tbl.IDHashed(k, hashes[i]); id != i || !bytes.Equal(tbl.Key(i), k) {
			t.Fatalf("post-grow lookup %d failed", i)
		}
	}
	if id := tbl.IDHashed(extra, extraH); id != len(keys) {
		t.Fatalf("post-grow extra lookup failed: %d", id)
	}

	// Verify 75% load factor memory savings at 10K keys: fits in 16384 slots
	// (147 KiB vs 524 KiB at 50% load).
	tbl.Clear()
	for i := 0; i < 10_000; i++ {
		k := []byte(fmt.Sprintf("k-%06d", i))
		if id := tbl.ID(k); id != i {
			t.Fatalf("10k insert %d: got %d", i, id)
		}
	}
	if len(tbl.entries) != 16384 {
		t.Fatalf("10K keys used %d slots, want 16384 at 75%% load", len(tbl.entries))
	}
	if got, wantMax := tbl.Retained(), 16384*9+16+1<<16; got > wantMax {
		t.Fatalf("10K keys Retained() = %d, want <= %d", got, wantMax)
	}
}
