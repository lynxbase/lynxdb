package vec

import (
	"math"
	"math/big"
	"math/rand/v2"
	"testing"
)

func bigFromInt128(x Int128) *big.Int {
	hi := new(big.Int).SetInt64(x.Hi)
	hi.Lsh(hi, 64)
	lo := new(big.Int).SetUint64(x.Lo)

	return hi.Add(hi, lo)
}

func int128FromBig(b *big.Int) Int128 {
	two64 := new(big.Int).Lsh(big.NewInt(1), 64)
	mask := new(big.Int).Sub(two64, big.NewInt(1))
	lo := new(big.Int).And(b, mask).Uint64()
	hi := new(big.Int).Rsh(b, 64).Int64()

	return Int128{Lo: lo, Hi: hi}
}

func TestInt128Boundaries(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		x       Int128
		wantInt int64
		wantOK  bool
	}{
		{"zero", Int128{0, 0}, 0, true},
		{"one", Int128{1, 0}, 1, true},
		{"minus_one", Int128{^uint64(0), -1}, -1, true},
		{"max_int64", Int128{math.MaxInt64, 0}, math.MaxInt64, true},
		{"max_int64_plus_1", Int128{1 << 63, 0}, 0, false},
		{"min_int64", Int128{1 << 63, -1}, math.MinInt64, true},
		{"min_int64_minus_1", Int128{math.MaxInt64, -1}, 0, false},
		{"two_pow_64", Int128{0, 1}, 0, false},
		{"neg_two_pow_64", Int128{0, -1}, 0, false},
		{"max_int128", Int128{^uint64(0), math.MaxInt64}, 0, false},
		{"min_int128", Int128{0, math.MinInt64}, 0, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gotInt, gotOK := tc.x.Int64()
			if gotOK != tc.wantOK || gotInt != tc.wantInt {
				t.Fatalf("Int64() = (%d, %v), want (%d, %v)", gotInt, gotOK, tc.wantInt, tc.wantOK)
			}
			wantF, _ := bigFromInt128(tc.x).Float64()
			gotF := tc.x.Float64()
			if math.Float64bits(gotF) != math.Float64bits(wantF) {
				t.Fatalf("Float64() = %g (0x%x), want %g (0x%x)", gotF, math.Float64bits(gotF), wantF, math.Float64bits(wantF))
			}
		})
	}
}

func TestInt128Float64Rounding(t *testing.T) {
	t.Parallel()

	// Exact round-to-nearest-even ties and near-ties across bit widths 65..128.
	check := func(x Int128) {
		t.Helper()
		wantF, _ := bigFromInt128(x).Float64()
		gotF := x.Float64()
		if math.Float64bits(gotF) != math.Float64bits(wantF) {
			t.Fatalf("x=%+v (%s): Float64() = %g (0x%x), want %g (0x%x)",
				x, bigFromInt128(x).String(), gotF, math.Float64bits(gotF), wantF, math.Float64bits(wantF))
		}
	}

	one := big.NewInt(1)
	for shift := uint(64); shift <= 126; shift++ {
		base := new(big.Int).Lsh(one, shift)
		// 1 ULP at 2^shift is 2^(shift-52); half-ULP is 2^(shift-53).
		ulp := new(big.Int).Lsh(one, shift-52)
		half := new(big.Int).Lsh(one, shift-53)
		for _, sign := range []int64{1, -1} {
			for _, ulpMult := range []int64{0, 1, 2, 3} {
				anchor := new(big.Int).Mul(ulp, big.NewInt(ulpMult))
				anchor.Add(anchor, base)
				for _, delta := range []*big.Int{
					big.NewInt(-1),
					big.NewInt(0),
					big.NewInt(1),
					new(big.Int).Sub(half, one),
					half,
					new(big.Int).Add(half, one),
				} {
					v := new(big.Int).Add(anchor, delta)
					if sign < 0 {
						v.Neg(v)
					}
					check(int128FromBig(v))
				}
			}
		}
	}

	// Random 128-bit values across the full signed range.
	rng := rand.New(rand.NewPCG(42, 99))
	for range 10000 {
		check(Int128{Lo: rng.Uint64(), Hi: int64(rng.Uint64())})
	}
}

func TestInt128AddAndSum(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(7, 13))
	for _, n := range []int{0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 17, 100, 1025} {
		src := make([]int64, n)
		want := new(big.Int)
		var seq Int128
		for i := range src {
			switch i % 6 {
			case 0:
				src[i] = math.MaxInt64
			case 1:
				src[i] = math.MinInt64
			case 2:
				src[i] = 5_000_000_000_000_000_000
			case 3:
				src[i] = -5_000_000_000_000_000_000
			default:
				src[i] = int64(rng.Uint64())
			}
			want.Add(want, big.NewInt(src[i]))
			seq.AddInt64(src[i])
		}
		got := SumInt128(src)
		if got != seq {
			t.Fatalf("n=%d: SumInt128=%+v != AddInt64=%+v", n, got, seq)
		}
		if bigFromInt128(got).Cmp(want) != 0 {
			t.Fatalf("n=%d: SumInt128=%s, want %s", n, bigFromInt128(got), want)
		}
		// Split merge test.
		mid := n / 2
		a := SumInt128(src[:mid])
		b := SumInt128(src[mid:])
		a.Add(b)
		if a != got {
			t.Fatalf("n=%d: split merge=%+v != whole=%+v", n, a, got)
		}
	}

	// Cancellation back into int64 range after overflowing in both directions.
	cancelled := SumInt128([]int64{math.MaxInt64, math.MaxInt64, math.MinInt64, math.MinInt64, 42})
	if v, ok := cancelled.Int64(); !ok || v != 40 {
		t.Fatalf("cancelled.Int64() = (%d, %v), want (40, true)", v, ok)
	}
}

func BenchmarkSumInt128(b *testing.B) {
	src := make([]int64, 4096)
	for i := range src {
		src[i] = 5_000_000_000_000_000_000 + int64(i)
	}
	b.SetBytes(int64(len(src) * 8))
	b.ResetTimer()
	var sink Int128
	for range b.N {
		sink = SumInt128(src)
	}
	if sink.Lo == 0 && sink.Hi == 0 {
		b.Fatal("unexpected zero")
	}
}
