//go:build goexperiment.simd && amd64

package wordexp

import (
	"math/bits"
	"simd/archsimd"
)

// teddySIMD is the matcher of teddy with the shuffles Teddy is made of: for
// each of the first three bytes of the words, a table of 16 bytes for the
// low nibble and one for the high nibble of a text byte give the words, one
// bit each, whose byte at that place may have the nibble. Sixteen positions
// are tried at once; the nibble tables admit some positions the byte
// tables of teddy would not, and verify sorts them out. It needs AVX for
// VPSHUFB and serves up to eight words.
type teddySIMD struct {
	td     *teddy
	lo, hi [3][16]uint8
}

func newTeddySIMD(td *teddy) (*teddySIMD, bool) {
	if len(td.words) > 8 || !archsimd.X86.AVX() {
		return nil, false
	}
	ts := &teddySIMD{td: td}
	for k := 0; k < 3; k++ {
		for j, w := range td.words {
			bit := uint8(1) << j
			if k >= len(w) {
				for n := 0; n < 16; n++ {
					ts.lo[k][n] |= bit
					ts.hi[k][n] |= bit
				}

				continue
			}
			cs := []byte{w[k]}
			if c := w[k]; c >= 'a' && c <= 'z' {
				cs = append(cs, c-'a'+'A')
			}
			for _, c := range cs {
				ts.lo[k][c&15] |= bit
				ts.hi[k][c>>4] |= bit
			}
		}
	}

	return ts, true
}

// scan returns the words that occur in text as whole tokens.
func (ts *teddySIMD) scan(text []byte) uint64 {
	td := ts.td
	var found uint64
	low := archsimd.BroadcastUint8x16(0x0F)
	zero := archsimd.BroadcastUint8x16(0)
	var tl, th [3]archsimd.Uint8x16
	for k := 0; k < 3; k++ {
		tl[k] = archsimd.LoadUint8x16Array(&ts.lo[k])
		th[k] = archsimd.LoadUint8x16Array(&ts.hi[k])
	}
	var lanes [16]uint8
	i := 0
	for ; i+16+2 <= len(text); i += 16 {
		var m archsimd.Uint8x16
		for k := 0; k < 3; k++ {
			x := archsimd.LoadUint8x16(text[i+k:])
			l := x.And(low)
			h := x.AsUint16x8().ShiftAllRight(4).AsUint8x16().And(low)
			b := tl[k].PermuteOrZero(l.AsInt8x16()).And(th[k].PermuteOrZero(h.AsInt8x16()))
			if k == 0 {
				m = b
			} else {
				m = m.And(b)
			}
		}
		hits := m.NotEqual(zero).ToBits()
		if hits == 0 {
			continue
		}
		m.StoreArray(&lanes)
		for ; hits != 0; hits &= hits - 1 {
			p := bits.TrailingZeros16(hits)
			if cand := uint64(lanes[p]) &^ found; cand != 0 {
				if found |= td.verify(text, i+p, cand); found == td.all {
					return found
				}
			}
		}
	}
	for ; i < len(text); i++ {
		if m := td.at(text, i) &^ found; m != 0 {
			found |= td.verify(text, i, m)
		}
	}

	return found
}
