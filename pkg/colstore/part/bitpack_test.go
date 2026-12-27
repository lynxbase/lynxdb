package part

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestPackedCodesRoundTrip(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(21))
	for width := uint(1); width <= 16; width++ {
		for _, size := range []int{1 << width, 1<<width - 1, 1<<(width-1) + 1} {
			for _, n := range []int{0, 1, 7, 8, 9, 63, 64, 65, 1000, 1003} {
				codes := make([]uint32, n)
				rank := make([]uint32, size)
				for i := range rank {
					rank[i] = uint32(i)
				}
				for i := range codes {
					codes[i] = uint32(r.Intn(size))
				}
				if n > 2 {
					codes[n-1], codes[n-2] = uint32(size-1), 0
				}
				packed := appendPacked(nil, codes, rank, width)
				if len(packed) != packedSize(n, width) {
					t.Fatalf("width %d: %d codes took %d bytes, want %d", width, n, len(packed), packedSize(n, width))
				}
				got, ok := unpackAny(packed, n, width, size)
				if !ok {
					t.Fatalf("width %d size %d n %d: valid codes rejected", width, size, n)
				}
				for i := range codes {
					if got[i] != codes[i] {
						t.Fatalf("width %d size %d n %d: code %d = %d, want %d", width, size, n, i, got[i], codes[i])
					}
				}
				if size == 1<<width || n == 0 {
					continue
				}
				// A code equal to the dictionary size must be noticed
				// wherever it sits.
				for _, at := range []int{0, n / 2, n - 1} {
					bad := append([]uint32(nil), codes...)
					bad[at] = uint32(size)
					wide := append(rank, uint32(size))
					if _, ok := unpackAny(appendPacked(nil, bad, wide, width), n, width, size); ok {
						t.Fatalf("width %d size %d n %d: code %d out of range at %d went unnoticed", width, size, n, size, at)
					}
				}
			}
		}
	}
}

func TestCountPackedCodesAgrees(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(29))
	for width := uint(1); width <= 16; width++ {
		for _, size := range []int{1 << width, 1<<width - 1, 1<<(width-1) + 1} {
			table := make([]uint8, size)
			for i := range table {
				if r.Intn(3) == 0 {
					table[i] = 1
				}
			}
			rank := make([]uint32, size)
			for i := range rank {
				rank[i] = uint32(i)
			}
			for _, n := range []int{0, 1, 3, 4, 7, 8, 9, 15, 16, 17, 63, 64, 65, 1003} {
				codes := make([]uint32, n)
				want := 0
				for i := range codes {
					v := uint32(r.Intn(size))
					codes[i] = v
					want += int(table[v])
				}
				packed := appendPacked(nil, codes, rank, width)
				var got int
				var ok bool
				if width <= 8 {
					got, ok = countPacked8(packed, n, width, table)
				} else {
					got, ok = countPacked16(packed, n, width, table)
				}
				if !ok || got != want {
					t.Fatalf("width %d size %d n %d: got (%d, %v), want (%d, true)", width, size, n, got, ok, want)
				}
				if size == 1<<width || n == 0 {
					continue
				}
				for _, at := range []int{0, n / 2, n - 1} {
					bad := append([]uint32(nil), codes...)
					bad[at] = uint32(size)
					wide := append(rank, uint32(size))
					badPacked := appendPacked(nil, bad, wide, width)
					if width <= 8 {
						_, ok = countPacked8(badPacked, n, width, table)
					} else {
						_, ok = countPacked16(badPacked, n, width, table)
					}
					if ok {
						t.Fatalf("width %d size %d n %d: out-of-range code at %d accepted", width, size, n, at)
					}
				}
			}
		}
	}
}

func unpackAny(packed []byte, n int, width uint, size int) ([]uint32, bool) {
	out := make([]uint32, n)
	if width <= 8 {
		dst := make([]uint8, n)
		ok := unpack8(dst, packed, width, size)
		for i, v := range dst {
			out[i] = uint32(v)
		}

		return out, ok
	}
	dst := make([]uint16, n)
	ok := unpack16(dst, packed, width, size)
	for i, v := range dst {
		out[i] = uint32(v)
	}

	return out, ok
}

func TestReadCodesExpandsRuns(t *testing.T) {
	t.Parallel()
	runs := []byte{2, 3, 0, 1, 5, 4}
	dst := make([]uint8, 8)
	if !readCodes(dst, runs, codesRuns, 3, 6, unpack8) {
		t.Fatal("valid runs rejected")
	}
	if want := []uint8{2, 2, 2, 0, 5, 5, 5, 5}; string(dst) != string(want) {
		t.Fatalf("runs expanded to %v, want %v", dst, want)
	}
	for name, bad := range map[string][]byte{
		"short":         {2, 3, 0, 1, 5, 3},
		"long":          {2, 3, 0, 1, 5, 5},
		"empty run":     {2, 3, 0, 0, 5, 5},
		"code too high": {2, 3, 6, 1, 5, 4},
		"cut":           {2, 3, 0, 1, 5},
	} {
		if readCodes(make([]uint8, 8), bad, codesRuns, 3, 6, unpack8) {
			t.Errorf("%s: damaged runs accepted", name)
		}
	}
}

func TestSpreadPlacesValuesAtSetBits(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(4))
	for _, rows := range []int{1, 63, 64, 65, 200, 4096, 5000} {
		for _, density := range []float64{0, 0.01, 0.5, 0.99, 1} {
			valid := make(vec.Bitmap, vec.BitmapWords(rows))
			var src []int64
			want := make([]int64, rows)
			for i := 0; i < rows; i++ {
				if r.Float64() < density {
					valid.Set(i)
					src = append(src, int64(i)+1)
					want[i] = int64(i) + 1
				}
			}
			dst := make([]int64, rows)
			spread(dst, src, valid)
			for i := range want {
				if dst[i] != want[i] {
					t.Fatalf("rows %d density %g: dst[%d] = %d, want %d", rows, density, i, dst[i], want[i])
				}
			}
		}
	}
}

func TestCodesAndPresenceLayoutsRoundTrip(t *testing.T) {
	t.Parallel()
	var docs []string
	r := rand.New(rand.NewSource(8))
	for i := 0; i < 6000; i++ {
		// level changes rarely, so its codes form long runs; shard does not.
		doc := fmt.Sprintf(`{"level":"%s","shard":"s%d"`, []string{"debug", "info", "warn"}[i/2500], r.Intn(700))
		if i%1000 != 3 {
			doc += fmt.Sprintf(`,"mostly":"m%d"`, i%5)
		}
		if i%1000 == 3 {
			doc += `,"rarely":"r"`
		}
		if i%2 == 0 {
			doc += fmt.Sprintf(`,"half":%d`, i)
		}
		docs = append(docs, doc+"}")
	}
	p := buildPart(t, docs, 6000, Options{})
	got, _ := readAll(t, p)
	for i := range docs {
		if !sameJSON(t, got[i], docs[i]) {
			t.Fatalf("row %d\n got  %s\n want %s", i, got[i], docs[i])
		}
	}

	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	chunk := func(path string, kind vec.Kind) []byte {
		t.Helper()
		id, _ := p.PathID(path)
		ref, ok := b.Column(id, kind)
		if !ok {
			t.Fatalf("no %s column %s", kind, path)
		}

		return b.data[ref.off : ref.off+ref.length]
	}
	for path, want := range map[string]byte{"mostly": presenceHoles, "rarely": presenceList} {
		if mode := chunk(path, vec.KindString)[0]; mode != want {
			t.Errorf("%s: presence mode %d, want %d", path, mode, want)
		}
	}
	if mode := chunk("half", vec.KindInt)[0]; mode != presenceBitmap {
		t.Errorf("half: presence mode %d, want %d", mode, presenceBitmap)
	}
	if n := len(chunk("level", vec.KindString)); n > 64 {
		t.Errorf("level: three runs of codes took %d bytes", n)
	}
	if n, packed := len(chunk("shard", vec.KindString)), packedSize(6000, 10); n < packed {
		t.Errorf("shard: %d bytes cannot hold %d bytes of packed codes", n, packed)
	}
}

func TestFindPackedCodesAgrees(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(37))
	for width := uint(1); width <= 16; width++ {
		for _, size := range []int{1 << width, 1<<width - 1, 1<<(width-1) + 1} {
			if size < 2 {
				continue
			}
			rank := make([]uint32, size)
			for i := range rank {
				rank[i] = uint32(i)
			}
			for _, n := range []int{0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 63, 64, 65, 1003} {
				codes := make([]uint32, n)
				for i := range codes {
					codes[i] = uint32(r.Intn(size))
				}
				if n > 2 {
					codes[0], codes[n/2], codes[n-1] = 0, uint32(size-1), uint32(size/2)
				}
				packed := appendPacked(nil, codes, rank, width)
				section := append([]byte{codesPacked}, packed...)
				var b Block
				for _, target := range []uint32{0, uint32(size / 2), uint32(size - 1)} {
					var want []uint32
					for i, c := range codes {
						if c == target {
							want = append(want, uint32(i))
						}
					}
					got, ok := b.findCode([]uint32{999}, section, target, size, n)
					if !ok || len(got) == 0 || got[0] != 999 || !slices.Equal(got[1:], want) {
						t.Fatalf("width %d size %d n %d target %d: got (%v, %v), want (%v, true)",
							width, size, n, target, got, ok, want)
					}
				}
				if size == 1<<width || n == 0 {
					continue
				}
				for _, at := range []int{0, n / 2, n - 1} {
					bad := append([]uint32(nil), codes...)
					bad[at] = uint32(size)
					wide := append(rank, uint32(size))
					badSec := append([]byte{codesPacked}, appendPacked(nil, bad, wide, width)...)
					got, ok := b.findCode([]uint32{777}, badSec, 0, size, n)
					if ok || !slices.Equal(got, []uint32{777}) {
						t.Fatalf("width %d size %d n %d: out-of-range code at %d accepted (%v, %v)",
							width, size, n, at, got, ok)
					}
				}
			}
		}
	}
}

func TestReadAndFindCodesMultiByteVarints(t *testing.T) {
	t.Parallel()
	const size = 20000
	var runs []byte
	var want []uint16
	addRun := func(code uint16, length int) {
		runs = binary.AppendUvarint(runs, uint64(code))
		runs = binary.AppendUvarint(runs, uint64(length))
		for range length {
			want = append(want, code)
		}
	}
	addRun(5, 1)         // 1-byte code, run=1
	addRun(300, 1)       // 2-byte code, run=1
	addRun(18000, 2)     // 3-byte code, 1-byte run
	addRun(42, 200)      // 1-byte code, 2-byte run
	addRun(19999, 16500) // 3-byte code, 3-byte run

	dst := make([]uint16, len(want))
	if !readCodes(dst, runs, codesRuns, 15, size, unpack16) {
		t.Fatal("readCodes rejected valid multi-byte varint runs")
	}
	if !slices.Equal(dst, want) {
		t.Fatal("readCodes output differs from expected")
	}

	section := append([]byte{codesRuns}, runs...)
	var b Block
	for _, target := range []uint32{5, 300, 42, 18000, 19999, 12345} {
		var wantIdx []uint32
		for i, c := range want {
			if uint32(c) == target {
				wantIdx = append(wantIdx, uint32(i))
			}
		}
		got, ok := b.findCode(nil, section, target, size, len(want))
		if !ok || !slices.Equal(got, wantIdx) {
			t.Fatalf("findCode(runs, %d): got (%d hits, %v), want (%d hits, true)",
				target, len(got), ok, len(wantIdx))
		}
	}
}

func BenchmarkFindCodePackedAndRuns(b *testing.B) {
	r := rand.New(rand.NewSource(41))
	const count = 16384
	for _, width := range []uint{8, 12, 15, 16} {
		size := (1 << width) - 5
		rank := make([]uint32, size)
		for i := range rank {
			rank[i] = uint32(i)
		}
		codes := make([]uint32, count)
		for i := range codes {
			codes[i] = uint32(r.Intn(size))
		}
		packed := appendPacked(nil, codes, rank, width)
		section := append([]byte{codesPacked}, packed...)
		target := uint32(size / 3)
		var blk Block
		var dst []uint32
		b.Run(fmt.Sprintf("Packed_w%d", width), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				var ok bool
				dst, ok = blk.findCode(dst[:0], section, target, size, count)
				if !ok {
					b.Fatal("findCode failed")
				}
			}
		})
	}
	// Runs encoding benchmark (mixed 1-byte and 2-byte codes, short runs).
	const runSize = 4096
	var runs []byte
	runs = append(runs, codesRuns)
	for at := 0; at < count; {
		run := min(1+r.Intn(4), count-at)
		runs = binary.AppendUvarint(runs, uint64(r.Intn(runSize)))
		runs = binary.AppendUvarint(runs, uint64(run))
		at += run
	}
	var blk Block
	var dst []uint32
	b.Run("Runs_12b", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var ok bool
			dst, ok = blk.findCode(dst[:0], runs, 1234, runSize, count)
			if !ok {
				b.Fatal("findCode runs failed")
			}
		}
	})
}

func BenchmarkUnpack16(b *testing.B) {
	r := rand.New(rand.NewSource(43))
	const count = 16384
	for _, width := range []uint{12, 15, 16} {
		size := (1 << width) - 5
		rank := make([]uint32, size)
		for i := range rank {
			rank[i] = uint32(i)
		}
		codes := make([]uint32, count)
		for i := range codes {
			codes[i] = uint32(r.Intn(size))
		}
		packed := appendPacked(nil, codes, rank, width)
		dst := make([]uint16, count)
		b.Run(fmt.Sprintf("w%d", width), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if !unpack16(dst, packed, width, size) {
					b.Fatal("unpack16 failed")
				}
			}
		})
	}
}
