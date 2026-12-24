package vec

import (
	"math"
	"math/rand"
	"testing"
)

func TestBitmap(t *testing.T) {
	const n = 200
	b := make(Bitmap, BitmapWords(n))
	want := []uint32{0, 63, 64, 65, 127, 199}
	for _, i := range want {
		b.Set(int(i))
	}
	if b.Count() != len(want) {
		t.Fatalf("Count = %d", b.Count())
	}
	got := b.AppendSet(nil)
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("AppendSet = %v, want %v", got, want)
		}
	}
	if b.Rank(65) != 3 || b.Rank(0) != 0 || b.Rank(200) != 6 {
		t.Fatalf("Rank wrong: %d %d %d", b.Rank(65), b.Rank(0), b.Rank(200))
	}

	all := make(Bitmap, BitmapWords(n))
	all.SetAll(n)
	if all.Count() != n {
		t.Fatalf("SetAll count = %d", all.Count())
	}
}

func TestMaskKernelsMatchReference(t *testing.T) {
	r := rand.New(rand.NewSource(42))
	for _, n := range []int{0, 1, 7, 8, 15, 16, 17, 31, 63, 64, 65, 255, 1000, 4097, 40000} {
		src := make([]uint8, n)
		src16 := make([]uint16, n)
		ints := make([]int64, n)
		for i := range src {
			src[i] = uint8(r.Intn(5))
			src16[i] = uint16(r.Intn(700))
			ints[i] = r.Int63n(2000) - 1000
		}

		eq := make([]uint8, n)
		MaskEq8(eq, src, 3)
		eq16 := make([]uint8, n)
		MaskEq16(eq16, src16, 77)
		rng := make([]uint8, n)
		MaskRangeInt64(rng, ints, -100, 250)
		and := make([]uint8, n)
		MaskAnd(and, eq, rng)
		or := make([]uint8, n)
		MaskOr(or, eq, rng)

		wantCount := 0
		var wantIdx []uint32
		for i := 0; i < n; i++ {
			e := src[i] == 3
			g := ints[i] >= -100 && ints[i] <= 250
			check := func(name string, got uint8, want bool) {
				t.Helper()
				if (got == 0xFF) != want || (got != 0 && got != 0xFF) {
					t.Fatalf("n=%d %s[%d] = %#x, want %v", n, name, i, got, want)
				}
			}
			check("eq", eq[i], e)
			check("eq16", eq16[i], src16[i] == 77)
			check("range", rng[i], g)
			check("and", and[i], e && g)
			check("or", or[i], e || g)
			if e && g {
				wantCount++
				wantIdx = append(wantIdx, uint32(i))
			}
		}
		if got := MaskCount(and); got != wantCount {
			t.Fatalf("n=%d MaskCount = %d, want %d", n, got, wantCount)
		}
		idx := MaskIndexes(nil, and)
		if len(idx) != len(wantIdx) {
			t.Fatalf("n=%d MaskIndexes len = %d, want %d", n, len(idx), len(wantIdx))
		}
		for i := range idx {
			if idx[i] != wantIdx[i] {
				t.Fatalf("n=%d MaskIndexes[%d] = %d, want %d", n, i, idx[i], wantIdx[i])
			}
		}
	}
}

func TestAggregateKernels(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	ints := make([]int64, 1003)
	codes := make([]uint8, 1003)
	var sum int64
	var want [256]uint32
	lo, hi := int64(1<<62), int64(-1<<62)
	for i := range ints {
		ints[i] = r.Int63n(1_000_000) - 500_000
		codes[i] = uint8(r.Intn(256))
		sum += ints[i]
		want[codes[i]]++
		lo, hi = min(lo, ints[i]), max(hi, ints[i])
	}
	if got := SumInt64(ints); got != sum {
		t.Fatalf("SumInt64 = %d, want %d", got, sum)
	}
	if gl := MinInt64(ints); gl != lo {
		t.Fatalf("MinInt64 = %d want %d", gl, lo)
	}
	if gh := MaxInt64(ints); gh != hi {
		t.Fatalf("MaxInt64 = %d want %d", gh, hi)
	}
	if gl, gh := MinMaxInt64(ints); gl != lo || gh != hi {
		t.Fatalf("MinMaxInt64 = %d,%d want %d,%d", gl, gh, lo, hi)
	}
	for _, n := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17} {
		sub := make([]int64, n)
		for i := range sub {
			sub[i] = r.Int63n(1000) - 500
		}
		for pos := 0; pos < n; pos++ {
			sub[pos] = math.MinInt64
			if got := MinInt64(sub); got != math.MinInt64 {
				t.Fatalf("n=%d pos=%d MinInt64 = %d, want MinInt64", n, pos, got)
			}
			if gl, _ := MinMaxInt64(sub); gl != math.MinInt64 {
				t.Fatalf("n=%d pos=%d MinMaxInt64 lo = %d, want MinInt64", n, pos, gl)
			}
			sub[pos] = math.MaxInt64
			if got := MaxInt64(sub); got != math.MaxInt64 {
				t.Fatalf("n=%d pos=%d MaxInt64 = %d, want MaxInt64", n, pos, got)
			}
			if _, gh := MinMaxInt64(sub); gh != math.MaxInt64 {
				t.Fatalf("n=%d pos=%d MinMaxInt64 hi = %d, want MaxInt64", n, pos, gh)
			}
			sub[pos] = 0
		}
	}
	var got [256]uint32
	Histogram8(&got, codes)
	if got != want {
		t.Fatal("Histogram8 mismatch")
	}
}

func TestColumnAccessors(t *testing.T) {
	dict := Column{
		Kind: KindString, Layout: Dict, Rows: 3,
		Offsets: []uint32{0, 1, 3}, Data: []byte("abb"), Codes8: []uint8{1, 0, 1},
	}
	if string(dict.Bytes(0)) != "bb" || string(dict.Bytes(1)) != "a" || dict.DictLen() != 2 {
		t.Fatal("dict accessors wrong")
	}
	flat := Column{Kind: KindString, Rows: 2, Offsets: []uint32{0, 2, 5}, Data: []byte("hiyou")}
	if string(flat.Bytes(1)) != "you" {
		t.Fatal("flat accessor wrong")
	}
	valid := make(Bitmap, 1)
	valid.Set(1)
	c := Column{Kind: KindInt, Layout: Const, Rows: 2, Ints: []int64{9}, Valid: valid}
	if c.Int(1) != 9 || c.IsValid(0) || !c.IsValid(1) {
		t.Fatal("const accessor wrong")
	}
}

var (
	benchCodes = func() []uint8 {
		b := make([]uint8, 1<<16)
		r := rand.New(rand.NewSource(1))
		for i := range b {
			b[i] = uint8(r.Intn(8))
		}

		return b
	}()
	benchInts = func() []int64 {
		b := make([]int64, 1<<14)
		r := rand.New(rand.NewSource(2))
		for i := range b {
			b[i] = r.Int63n(1_000_000) - 500_000
		}

		return b
	}()
	benchMask  = make([]uint8, 1<<16)
	benchSink  int
	benchSinkI int64
)

func BenchmarkMinInt64(b *testing.B) {
	b.SetBytes(int64(len(benchInts) * 8))
	for i := 0; i < b.N; i++ {
		benchSinkI = MinInt64(benchInts)
	}
}

func BenchmarkMaxInt64(b *testing.B) {
	b.SetBytes(int64(len(benchInts) * 8))
	for i := 0; i < b.N; i++ {
		benchSinkI = MaxInt64(benchInts)
	}
}

func BenchmarkMinMaxInt64(b *testing.B) {
	b.SetBytes(int64(len(benchInts) * 8))
	for i := 0; i < b.N; i++ {
		lo, hi := MinMaxInt64(benchInts)
		benchSinkI = lo ^ hi
	}
}

func BenchmarkMaskEq8(b *testing.B) {
	b.SetBytes(int64(len(benchCodes)))
	for i := 0; i < b.N; i++ {
		MaskEq8(benchMask, benchCodes, 3)
	}
}

func BenchmarkMaskAnd(b *testing.B) {
	a := make([]uint8, len(benchMask))
	rhs := make([]uint8, len(benchMask))
	MaskEq8(a, benchCodes, 3)
	MaskEq8(rhs, benchCodes, 5)
	b.SetBytes(int64(len(benchMask)))
	for i := 0; i < b.N; i++ {
		MaskAnd(benchMask, a, rhs)
	}
}

func BenchmarkMaskCount(b *testing.B) {
	MaskEq8(benchMask, benchCodes, 3)
	b.SetBytes(int64(len(benchMask)))
	for i := 0; i < b.N; i++ {
		benchSink = MaskCount(benchMask)
	}
}

func TestMaskKernelsParityAndAlignment(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(99))
	// Cover lengths up to 128 KiB, including 127*4*width accumulator boundaries
	// for 128-bit (8128), 256-bit (16256), and 512-bit (32512) vectors.
	lengths := []int{
		0, 1, 2, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65,
		127, 128, 129, 255, 256, 257, 511, 512, 513,
		8127, 8128, 8129, 16255, 16256, 16257, 32511, 32512, 32513, 131072,
	}
	maxLen := 131072 + 64
	rawSrc := make([]uint8, maxLen)
	rawOther := make([]uint8, maxLen)
	for i := range rawSrc {
		rawSrc[i] = uint8(r.Intn(4))
		if r.Intn(3) == 0 {
			rawOther[i] = 0xFF
		}
	}
	rawDst := make([]uint8, maxLen)
	rawAnd := make([]uint8, maxLen)

	for _, off := range []int{0, 1, 7, 15, 31, 63} {
		for _, n := range lengths {
			if off > 0 && n > 32768 {
				continue
			}
			src := rawSrc[off : off+n]
			other := rawOther[off : off+n]
			dst := rawDst[off : off+n]
			andDst := rawAnd[off : off+n]

			MaskEq8(dst, src, 2)
			MaskAnd(andDst, dst, other)

			wantEqCount := 0
			wantAndCount := 0
			for i := 0; i < n; i++ {
				wantEq := uint8(0)
				if src[i] == 2 {
					wantEq = 0xFF
					wantEqCount++
				}
				if dst[i] != wantEq {
					t.Fatalf("off=%d n=%d MaskEq8[%d]=%#x want %#x", off, n, i, dst[i], wantEq)
				}
				wantAnd := wantEq & other[i]
				if wantAnd != 0 {
					wantAndCount++
				}
				if andDst[i] != wantAnd {
					t.Fatalf("off=%d n=%d MaskAnd[%d]=%#x want %#x", off, n, i, andDst[i], wantAnd)
				}
			}
			if got := MaskCount(dst); got != wantEqCount {
				t.Fatalf("off=%d n=%d MaskCount(eq)=%d want %d", off, n, got, wantEqCount)
			}
			if got := MaskCount(andDst); got != wantAndCount {
				t.Fatalf("off=%d n=%d MaskCount(and)=%d want %d", off, n, got, wantAndCount)
			}
		}
	}
}

func FuzzMaskKernels(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 2, 0}, uint8(2), uint8(0))
	f.Add(make([]byte, 131), uint8(0), uint8(3))
	f.Add(make([]byte, 4097), uint8(7), uint8(15))
	f.Fuzz(func(t *testing.T, raw []byte, needle, shift uint8) {
		off := int(shift) & 31
		if off > len(raw) {
			off = 0
		}
		src := raw[off:]
		n := len(src)
		eq := make([]uint8, n+off)[off:]
		other := make([]uint8, n+off)[off:]
		and := make([]uint8, n+off)[off:]
		for i, b := range src {
			if b&1 == 0 {
				other[i] = 0xFF
			}
		}
		MaskEq8(eq, src, needle)
		MaskAnd(and, eq, other)

		wantEq, wantAnd := 0, 0
		for i := 0; i < n; i++ {
			we := uint8(0)
			if src[i] == needle {
				we = 0xFF
				wantEq++
			}
			if eq[i] != we {
				t.Fatalf("MaskEq8[%d]=%#x want %#x", i, eq[i], we)
			}
			wa := we & other[i]
			if wa != 0 {
				wantAnd++
			}
			if and[i] != wa {
				t.Fatalf("MaskAnd[%d]=%#x want %#x", i, and[i], wa)
			}
		}
		if got := MaskCount(eq); got != wantEq {
			t.Fatalf("MaskCount(eq)=%d want %d", got, wantEq)
		}
		if got := MaskCount(and); got != wantAnd {
			t.Fatalf("MaskCount(and)=%d want %d", got, wantAnd)
		}
	})
}

func BenchmarkHistogram8(b *testing.B) {
	b.SetBytes(int64(len(benchCodes)))
	var counts [256]uint32
	for i := 0; i < b.N; i++ {
		Histogram8(&counts, benchCodes)
	}
}

func TestMaskEqBytesAcrossLayouts(t *testing.T) {
	values := []string{"post", "", "like", "post", "repost", "like", "post"}
	absent := 1
	valid := make(Bitmap, 1)
	for i := range values {
		if i != absent {
			valid.Set(i)
		}
	}

	flat := Column{Kind: KindString, Rows: len(values), Valid: valid, Offsets: []uint32{0}}
	for _, v := range values {
		flat.Data = append(flat.Data, v...)
		flat.Offsets = append(flat.Offsets, uint32(len(flat.Data)))
	}
	dict := Column{
		Kind: KindString, Layout: Dict, Rows: len(values), Valid: valid,
		Data: []byte("likepostrepost"), Offsets: []uint32{0, 4, 8, 14},
		Codes8: []uint8{1, 0, 0, 1, 2, 0, 1},
	}
	wide := dict
	wide.Codes8, wide.Codes16 = nil, []uint16{1, 0, 0, 1, 2, 0, 1}
	constant := Column{Kind: KindString, Layout: Const, Rows: len(values), Valid: valid, Data: []byte("post"), Offsets: []uint32{0, 4}}

	for _, want := range []string{"post", "like", "repost", "", "missing", "zzz"} {
		mask := make([]uint8, len(values))
		for name, c := range map[string]*Column{"flat": &flat, "dict": &dict, "wide dict": &wide} {
			MaskEqBytes(mask, c, []byte(want))
			for i, v := range values {
				if sel := mask[i] == 0xFF; sel != (v == want && i != absent) {
					t.Fatalf("%s: row %d selected=%v for %q", name, i, sel, want)
				}
			}
		}
		MaskEqBytes(mask, &constant, []byte(want))
		for i := range values {
			if sel := mask[i] == 0xFF; sel != (want == "post" && i != absent) {
				t.Fatalf("const: row %d selected=%v for %q", i, sel, want)
			}
		}
	}
	if code, ok := dict.DictFind([]byte("post")); !ok || code != 1 {
		t.Fatalf("DictFind(post) = %d, %v", code, ok)
	}
	if _, ok := dict.DictFind([]byte("pos")); ok {
		t.Fatal("DictFind matched a prefix")
	}
}

func TestColumnRetainedCountsItsBuffers(t *testing.T) {
	var c Column
	if c.Retained() != 0 {
		t.Fatalf("empty column retains %d bytes", c.Retained())
	}
	c.Ints = make([]int64, 3, 10)
	c.Offsets = make([]uint32, 5)
	c.Data = make([]byte, 0, 7)
	c.Codes16 = make([]uint16, 4)
	c.UseValid(100)
	if want := 80 + 20 + 7 + 8 + 16; c.Retained() != want {
		t.Fatalf("Retained = %d, want %d", c.Retained(), want)
	}
}
