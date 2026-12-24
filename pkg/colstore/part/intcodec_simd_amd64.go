//go:build goexperiment.simd && amd64 && go1.27

package part

import (
	"simd"
	"simd/archsimd"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

var (
	partHasAVX2   = vec.SIMD && archsimd.X86.AVX2() && simd.VectorBitSize() >= 256
	partHasAVX512 = vec.SIMD && archsimd.X86.AVX512() && simd.VectorBitSize() >= 512

	// Plain index arrays (not SIMD vars) avoid SSE stack-zeroing before ZMM loads.
	deltaIdx2 = [8]uint64{0, 0, 1, 1, 0, 0, 5, 5}
	deltaIdx4 = [8]uint64{0, 0, 0, 0, 3, 3, 3, 3}
	deltaIdx7 = [8]uint64{7, 7, 7, 7, 7, 7, 7, 7}
)

func clearAVXUpperBits() {
	archsimd.ClearAVXUpperBits()
}

func asUint16s(b []byte, n int) []uint16 {
	return unsafe.Slice((*uint16)(unsafe.Pointer(unsafe.SliceData(b))), n)
}

func asUint32s(b []byte, n int) []uint32 {
	return unsafe.Slice((*uint32)(unsafe.Pointer(unsafe.SliceData(b))), n)
}

func unpackWidth4SIMD(dst []int64, src []byte, base, factor uint64) int {
	n := len(dst)
	if n < 16 {
		return 0
	}
	o := asUint64s(dst)
	mask0F := archsimd.BroadcastUint16x8(0x000F)
	maskF0 := archsimd.BroadcastUint16x8(0x0F00)
	if partHasAVX512 && n >= 32 {
		baseVec := archsimd.BroadcastUint64x8(base)
		factorVec := archsimd.BroadcastUint64x8(factor)
		i, s := 0, src
		for ; i+32 <= n; i += 32 {
			b := archsimd.LoadUint8x16(s)
			uLo := b.ExtendLo8ToUint16()
			p0 := uLo.And(mask0F).Or(uLo.ShiftAllLeft(4).And(maskF0)).ReshapeToUint8s()
			uHi := b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint16()
			p1 := uHi.And(mask0F).Or(uHi.ShiftAllLeft(4).And(maskF0)).ReshapeToUint8s()
			v0 := p0.ExtendLo8ToUint64()
			v1 := p0.ConcatShiftBytesRight(p0, 8).ExtendLo8ToUint64()
			v2 := p1.ExtendLo8ToUint64()
			v3 := p1.ConcatShiftBytesRight(p1, 8).ExtendLo8ToUint64()
			if factor == 1 {
				v0.Add(baseVec).Store(o[i:])
				v1.Add(baseVec).Store(o[i+8:])
				v2.Add(baseVec).Store(o[i+16:])
				v3.Add(baseVec).Store(o[i+24:])
			} else {
				v0.Mul(factorVec).Add(baseVec).Store(o[i:])
				v1.Mul(factorVec).Add(baseVec).Store(o[i+8:])
				v2.Mul(factorVec).Add(baseVec).Store(o[i+16:])
				v3.Mul(factorVec).Add(baseVec).Store(o[i+24:])
			}
			s = s[16:]
		}

		return i
	}
	if partHasAVX2 {
		baseVec := archsimd.BroadcastUint64x4(base)
		if factor == 1 {
			i, s := 0, src
			for ; i+32 <= n; i += 32 {
				b := archsimd.LoadUint8x16(s)
				uLo := b.ExtendLo8ToUint16()
				p0 := uLo.And(mask0F).Or(uLo.ShiftAllLeft(4).And(maskF0)).ReshapeToUint8s()
				uHi := b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint16()
				p1 := uHi.And(mask0F).Or(uHi.ShiftAllLeft(4).And(maskF0)).ReshapeToUint8s()
				p0.ExtendLo4ToUint64().Add(baseVec).Store(o[i:])
				p0.ConcatShiftBytesRight(p0, 4).ExtendLo4ToUint64().Add(baseVec).Store(o[i+4:])
				p0.ConcatShiftBytesRight(p0, 8).ExtendLo4ToUint64().Add(baseVec).Store(o[i+8:])
				p0.ConcatShiftBytesRight(p0, 12).ExtendLo4ToUint64().Add(baseVec).Store(o[i+12:])
				p1.ExtendLo4ToUint64().Add(baseVec).Store(o[i+16:])
				p1.ConcatShiftBytesRight(p1, 4).ExtendLo4ToUint64().Add(baseVec).Store(o[i+20:])
				p1.ConcatShiftBytesRight(p1, 8).ExtendLo4ToUint64().Add(baseVec).Store(o[i+24:])
				p1.ConcatShiftBytesRight(p1, 12).ExtendLo4ToUint64().Add(baseVec).Store(o[i+28:])
				s = s[16:]
			}

			return i
		}
		if factor < 1<<32 {
			f32 := archsimd.BroadcastUint32x8(uint32(factor))
			i, s := 0, src
			for ; i+32 <= n; i += 32 {
				b := archsimd.LoadUint8x16(s)
				uLo := b.ExtendLo8ToUint16()
				p0 := uLo.And(mask0F).Or(uLo.ShiftAllLeft(4).And(maskF0)).ReshapeToUint8s()
				uHi := b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint16()
				p1 := uHi.And(mask0F).Or(uHi.ShiftAllLeft(4).And(maskF0)).ReshapeToUint8s()
				p0.ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i:])
				p0.ConcatShiftBytesRight(p0, 4).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+4:])
				p0.ConcatShiftBytesRight(p0, 8).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+8:])
				p0.ConcatShiftBytesRight(p0, 12).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+12:])
				p1.ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+16:])
				p1.ConcatShiftBytesRight(p1, 4).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+20:])
				p1.ConcatShiftBytesRight(p1, 8).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+24:])
				p1.ConcatShiftBytesRight(p1, 12).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+28:])
				s = s[16:]
			}

			return i
		}
	}

	return 0
}

func unpackWidth8SIMD(dst []int64, src []byte, base, factor uint64) int {
	n := len(dst)
	if n < 16 {
		return 0
	}
	o := asUint64s(dst)
	if partHasAVX512 {
		baseVec := archsimd.BroadcastUint64x8(base)
		factorVec := archsimd.BroadcastUint64x8(factor)
		i := 0
		for ; i+16 <= n; i += 16 {
			b := archsimd.LoadUint8x16(src[i:])
			v0 := b.ExtendLo8ToUint64()
			v1 := b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint64()
			if factor == 1 {
				v0.Add(baseVec).Store(o[i:])
				v1.Add(baseVec).Store(o[i+8:])
			} else {
				v0.Mul(factorVec).Add(baseVec).Store(o[i:])
				v1.Mul(factorVec).Add(baseVec).Store(o[i+8:])
			}
		}

		return i
	}
	if partHasAVX2 {
		baseVec := archsimd.BroadcastUint64x4(base)
		if factor == 1 {
			i := 0
			for ; i+16 <= n; i += 16 {
				b := archsimd.LoadUint8x16(src[i:])
				b.ExtendLo4ToUint64().Add(baseVec).Store(o[i:])
				b.ConcatShiftBytesRight(b, 4).ExtendLo4ToUint64().Add(baseVec).Store(o[i+4:])
				b.ConcatShiftBytesRight(b, 8).ExtendLo4ToUint64().Add(baseVec).Store(o[i+8:])
				b.ConcatShiftBytesRight(b, 12).ExtendLo4ToUint64().Add(baseVec).Store(o[i+12:])
			}

			return i
		}
		if factor < 1<<32 {
			f32 := archsimd.BroadcastUint32x8(uint32(factor))
			i := 0
			for ; i+16 <= n; i += 16 {
				b := archsimd.LoadUint8x16(src[i:])
				b.ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i:])
				b.ConcatShiftBytesRight(b, 4).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+4:])
				b.ConcatShiftBytesRight(b, 8).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+8:])
				b.ConcatShiftBytesRight(b, 12).ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+12:])
			}

			return i
		}

		return 0
	}
	if factor == 1 {
		baseVec := archsimd.BroadcastUint64x2(base)
		i := 0
		for ; i+16 <= n; i += 16 {
			b := archsimd.LoadUint8x16(src[i:])
			b.ExtendLo2ToUint64().Add(baseVec).Store(o[i:])
			b.ConcatShiftBytesRight(b, 2).ExtendLo2ToUint64().Add(baseVec).Store(o[i+2:])
			b.ConcatShiftBytesRight(b, 4).ExtendLo2ToUint64().Add(baseVec).Store(o[i+4:])
			b.ConcatShiftBytesRight(b, 6).ExtendLo2ToUint64().Add(baseVec).Store(o[i+6:])
			b.ConcatShiftBytesRight(b, 8).ExtendLo2ToUint64().Add(baseVec).Store(o[i+8:])
			b.ConcatShiftBytesRight(b, 10).ExtendLo2ToUint64().Add(baseVec).Store(o[i+10:])
			b.ConcatShiftBytesRight(b, 12).ExtendLo2ToUint64().Add(baseVec).Store(o[i+12:])
			b.ConcatShiftBytesRight(b, 14).ExtendLo2ToUint64().Add(baseVec).Store(o[i+14:])
		}

		return i
	}

	return 0
}

func unpackWidth16SIMD(dst []int64, src []byte, base, factor uint64) int {
	n := len(dst)
	if n < 8 {
		return 0
	}
	in := asUint16s(src, n)
	o := asUint64s(dst)
	if partHasAVX512 {
		baseVec := archsimd.BroadcastUint64x8(base)
		factorVec := archsimd.BroadcastUint64x8(factor)
		i := 0
		for ; i+8 <= n; i += 8 {
			v := archsimd.LoadUint16x8(in[i:]).ExtendToUint64()
			if factor == 1 {
				v.Add(baseVec).Store(o[i:])
			} else {
				v.Mul(factorVec).Add(baseVec).Store(o[i:])
			}
		}

		return i
	}
	if partHasAVX2 {
		baseVec := archsimd.BroadcastUint64x4(base)
		if factor == 1 {
			i := 0
			for ; i+8 <= n; i += 8 {
				w := archsimd.LoadUint16x8(in[i:])
				w.ExtendLo4ToUint64().Add(baseVec).Store(o[i:])
				wb := w.ReshapeToUint8s()
				wb.ConcatShiftBytesRight(wb, 8).ReshapeToUint16s().ExtendLo4ToUint64().Add(baseVec).Store(o[i+4:])
			}

			return i
		}
		if factor < 1<<32 {
			f32 := archsimd.BroadcastUint32x8(uint32(factor))
			i := 0
			for ; i+8 <= n; i += 8 {
				w := archsimd.LoadUint16x8(in[i:])
				w.ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i:])
				wb := w.ReshapeToUint8s()
				wb.ConcatShiftBytesRight(wb, 8).ReshapeToUint16s().ExtendLo4ToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i+4:])
			}

			return i
		}

		return 0
	}
	if factor == 1 {
		baseVec := archsimd.BroadcastUint64x2(base)
		i := 0
		for ; i+8 <= n; i += 8 {
			w := archsimd.LoadUint16x8(in[i:])
			wb := w.ReshapeToUint8s()
			w.ExtendLo2ToUint64().Add(baseVec).Store(o[i:])
			wb.ConcatShiftBytesRight(wb, 4).ReshapeToUint16s().ExtendLo2ToUint64().Add(baseVec).Store(o[i+2:])
			wb.ConcatShiftBytesRight(wb, 8).ReshapeToUint16s().ExtendLo2ToUint64().Add(baseVec).Store(o[i+4:])
			wb.ConcatShiftBytesRight(wb, 12).ReshapeToUint16s().ExtendLo2ToUint64().Add(baseVec).Store(o[i+6:])
		}

		return i
	}

	return 0
}

func unpackWidth32SIMD(dst []int64, src []byte, base, factor uint64) int {
	n := len(dst)
	if n < 4 {
		return 0
	}
	in := asUint32s(src, n)
	o := asUint64s(dst)
	if partHasAVX512 && n >= 8 {
		baseVec := archsimd.BroadcastUint64x8(base)
		factorVec := archsimd.BroadcastUint64x8(factor)
		i := 0
		for ; i+8 <= n; i += 8 {
			v := archsimd.LoadUint32x8(in[i:]).ExtendToUint64()
			if factor == 1 {
				v.Add(baseVec).Store(o[i:])
			} else {
				v.Mul(factorVec).Add(baseVec).Store(o[i:])
			}
		}

		return i
	}
	if partHasAVX2 {
		baseVec := archsimd.BroadcastUint64x4(base)
		if factor == 1 {
			i := 0
			for ; i+4 <= n; i += 4 {
				archsimd.LoadUint32x4(in[i:]).ExtendToUint64().Add(baseVec).Store(o[i:])
			}

			return i
		}
		if factor < 1<<32 {
			f32 := archsimd.BroadcastUint32x8(uint32(factor))
			i := 0
			for ; i+4 <= n; i += 4 {
				archsimd.LoadUint32x4(in[i:]).ExtendToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).Store(o[i:])
			}

			return i
		}

		return 0
	}
	if factor == 1 {
		baseVec := archsimd.BroadcastUint64x2(base)
		i := 0
		for ; i+4 <= n; i += 4 {
			w := archsimd.LoadUint32x4(in[i:])
			wb := w.ReshapeToUint8s()
			w.ExtendLo2ToUint64().Add(baseVec).Store(o[i:])
			wb.ConcatShiftBytesRight(wb, 8).ReshapeToUint32s().ExtendLo2ToUint64().Add(baseVec).Store(o[i+2:])
		}

		return i
	}

	return 0
}

// unpackWidth1To25SIMD unpacks arbitrary bit widths 1..25 eight elements at a
// time (exact stride = width bytes) using VPSHUFB + AVX2 VPSRLVD + VPMOVZXDQ.
func unpackWidth1To25SIMD(dst []int64, src []byte, width uint, base, factor uint64) int {
	if !partHasAVX2 || (!partHasAVX512 && factor >= 1<<32) {
		return 0
	}
	n := len(dst)
	srcLen := len(src)
	w := int(width)
	maskVec := archsimd.BroadcastUint32x4(uint32((uint64(1) << width) - 1))
	oBase := unsafe.Pointer(unsafe.SliceData(dst))
	sBase := unsafe.Pointer(unsafe.SliceData(src))

	var shuf0Arr, shuf1Arr [16]int8
	var shift0Arr, shift1Arr [4]uint32
	mid := (4 * w) >> 3
	singleLoad := width <= 13
	for k := 0; k < 4; k++ {
		bit0 := k * w
		b0 := int8(bit0 >> 3)
		shuf0Arr[4*k] = b0
		shuf0Arr[4*k+1] = b0 + 1
		shuf0Arr[4*k+2] = b0 + 2
		shuf0Arr[4*k+3] = b0 + 3
		shift0Arr[k] = uint32(bit0 & 7)

		bit1 := (4 + k) * w
		var b1 int8
		if singleLoad {
			b1 = int8(bit1 >> 3)
		} else {
			b1 = int8((bit1 >> 3) - mid)
		}
		shuf1Arr[4*k] = b1
		shuf1Arr[4*k+1] = b1 + 1
		shuf1Arr[4*k+2] = b1 + 2
		shuf1Arr[4*k+3] = b1 + 3
		shift1Arr[k] = uint32(bit1 & 7)
	}
	shuf0 := archsimd.LoadInt8x16Array(&shuf0Arr)
	shuf1 := archsimd.LoadInt8x16Array(&shuf1Arr)
	shift0 := archsimd.LoadUint32x4Array(&shift0Arr)
	shift1 := archsimd.LoadUint32x4Array(&shift1Arr)

	baseVec := archsimd.BroadcastUint64x4(base)
	i, pos := 0, 0
	if factor == 1 {
		if singleLoad {
			for ; i+8 <= n && pos+16 <= srcLen; i, pos = i+8, pos+w {
				raw := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
				u0 := raw.PermuteOrZero(shuf0).ReshapeToUint32s().ShiftRight(shift0).And(maskVec)
				u1 := raw.PermuteOrZero(shuf1).ReshapeToUint32s().ShiftRight(shift1).And(maskVec)
				op := unsafe.Add(oBase, i*8)
				u0.ExtendToUint64().Add(baseVec).StoreArray((*[4]uint64)(op))
				u1.ExtendToUint64().Add(baseVec).StoreArray((*[4]uint64)(unsafe.Add(op, 32)))
			}

			return i
		}
		for ; i+8 <= n && pos+mid+16 <= srcLen; i, pos = i+8, pos+w {
			raw0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
			raw1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos+mid)))
			u0 := raw0.PermuteOrZero(shuf0).ReshapeToUint32s().ShiftRight(shift0).And(maskVec)
			u1 := raw1.PermuteOrZero(shuf1).ReshapeToUint32s().ShiftRight(shift1).And(maskVec)
			op := unsafe.Add(oBase, i*8)
			u0.ExtendToUint64().Add(baseVec).StoreArray((*[4]uint64)(op))
			u1.ExtendToUint64().Add(baseVec).StoreArray((*[4]uint64)(unsafe.Add(op, 32)))
		}

		return i
	}
	if partHasAVX512 {
		fVec := archsimd.BroadcastUint64x4(factor)
		if singleLoad {
			for ; i+8 <= n && pos+16 <= srcLen; i, pos = i+8, pos+w {
				raw := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
				u0 := raw.PermuteOrZero(shuf0).ReshapeToUint32s().ShiftRight(shift0).And(maskVec)
				u1 := raw.PermuteOrZero(shuf1).ReshapeToUint32s().ShiftRight(shift1).And(maskVec)
				op := unsafe.Add(oBase, i*8)
				u0.ExtendToUint64().Mul(fVec).Add(baseVec).StoreArray((*[4]uint64)(op))
				u1.ExtendToUint64().Mul(fVec).Add(baseVec).StoreArray((*[4]uint64)(unsafe.Add(op, 32)))
			}

			return i
		}
		for ; i+8 <= n && pos+mid+16 <= srcLen; i, pos = i+8, pos+w {
			raw0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
			raw1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos+mid)))
			u0 := raw0.PermuteOrZero(shuf0).ReshapeToUint32s().ShiftRight(shift0).And(maskVec)
			u1 := raw1.PermuteOrZero(shuf1).ReshapeToUint32s().ShiftRight(shift1).And(maskVec)
			op := unsafe.Add(oBase, i*8)
			u0.ExtendToUint64().Mul(fVec).Add(baseVec).StoreArray((*[4]uint64)(op))
			u1.ExtendToUint64().Mul(fVec).Add(baseVec).StoreArray((*[4]uint64)(unsafe.Add(op, 32)))
		}

		return i
	}
	f32 := archsimd.BroadcastUint32x8(uint32(factor))
	if singleLoad {
		for ; i+8 <= n && pos+16 <= srcLen; i, pos = i+8, pos+w {
			raw := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
			u0 := raw.PermuteOrZero(shuf0).ReshapeToUint32s().ShiftRight(shift0).And(maskVec)
			u1 := raw.PermuteOrZero(shuf1).ReshapeToUint32s().ShiftRight(shift1).And(maskVec)
			op := unsafe.Add(oBase, i*8)
			u0.ExtendToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).StoreArray((*[4]uint64)(op))
			u1.ExtendToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).StoreArray((*[4]uint64)(unsafe.Add(op, 32)))
		}

		return i
	}
	for ; i+8 <= n && pos+mid+16 <= srcLen; i, pos = i+8, pos+w {
		raw0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
		raw1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos+mid)))
		u0 := raw0.PermuteOrZero(shuf0).ReshapeToUint32s().ShiftRight(shift0).And(maskVec)
		u1 := raw1.PermuteOrZero(shuf1).ReshapeToUint32s().ShiftRight(shift1).And(maskVec)
		op := unsafe.Add(oBase, i*8)
		u0.ExtendToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).StoreArray((*[4]uint64)(op))
		u1.ExtendToUint64().ReshapeToUint32s().MulWidenEven(f32).Add(baseVec).StoreArray((*[4]uint64)(unsafe.Add(op, 32)))
	}

	return i
}

func deltaPrefixSIMD(frame []int64, prev int64, base, factor uint64) (int64, int) {
	n := len(frame)
	o := asUint64s(frame)
	if partHasAVX512 && n >= 8 {
		var zero8 archsimd.Uint8x64
		idx2 := archsimd.LoadUint64x8Array(&deltaIdx2)
		idx4 := archsimd.LoadUint64x8Array(&deltaIdx4)
		idx7 := archsimd.LoadUint64x8Array(&deltaIdx7)
		mask2 := archsimd.Mask64x8FromBits(0b11001100)
		mask4 := archsimd.Mask64x8FromBits(0b11110000)
		baseVec := archsimd.BroadcastUint64x8(base)
		factorVec := archsimd.BroadcastUint64x8(factor)
		carry := archsimd.BroadcastUint64x8(uint64(prev))
		if factor == 1 {
			carry = archsimd.BroadcastUint64x8(base + uint64(prev))
		}
		i := 0
		for ; i+8 <= n; i += 8 {
			v := archsimd.LoadUint64x8(o[i:])
			// Step 1: add lane i-1 within each 128-bit pair.
			v = v.Add(v.ReshapeToUint8s().ConcatShiftBytesRightGrouped(zero8, 8).ReshapeToUint64s())
			// Step 2: add lane 1 to lanes 2..3 and lane 5 to lanes 6..7.
			v = v.Add(v.Permute(idx2).Masked(mask2))
			// Step 3: add lane 3 to lanes 4..7.
			v = v.Add(v.Permute(idx4).Masked(mask4))
			p := v.Add(carry)
			carry = p.Permute(idx7)
			if factor == 1 {
				p.Store(o[i:])
			} else {
				p.Mul(factorVec).Add(baseVec).Store(o[i:])
			}
		}
		if i > 0 {
			if factor == 1 {
				prev = int64(o[i-1] - base)
			} else {
				prev = int64(carry.GetLo().GetLo().GetElem(0))
			}
		}

		return prev, i
	}
	if partHasAVX2 && n >= 4 {
		var zero8 archsimd.Uint8x32
		var zero64 archsimd.Uint64x4
		carry := archsimd.BroadcastUint64x4(uint64(prev))
		if factor == 1 {
			carry = archsimd.BroadcastUint64x4(base + uint64(prev))
		}
		i := 0
		for ; i+4 <= n; i += 4 {
			v := archsimd.LoadUint64x4(o[i:])
			// Step 1: [x0, x0+x1, x2, x2+x3]
			v = v.Add(v.ReshapeToUint8s().ConcatShiftBytesRightGrouped(zero8, 8).ReshapeToUint64s())
			// Step 2: add lane 1 to lanes 2..3.
			lo := v.GetLo()
			s2 := zero64.SetHi(lo.InterleaveHi(lo))
			p := v.Add(s2).Add(carry)
			hi := p.GetHi()
			b3 := hi.InterleaveHi(hi)
			carry = zero64.SetLo(b3).SetHi(b3)
			if factor == 1 {
				p.Store(o[i:])
			} else {
				var lanes [4]uint64
				p.StoreArray(&lanes)
				o[i] = base + factor*lanes[0]
				o[i+1] = base + factor*lanes[1]
				o[i+2] = base + factor*lanes[2]
				o[i+3] = base + factor*lanes[3]
			}
		}
		if i > 0 {
			if factor == 1 {
				prev = int64(o[i-1] - base)
			} else {
				prev = int64(carry.GetLo().GetElem(0))
			}
		}

		return prev, i
	}
	// AVX-128 fallback.
	var zero8 archsimd.Uint8x16
	carry := archsimd.BroadcastUint64x2(uint64(prev))
	if factor == 1 {
		carry = archsimd.BroadcastUint64x2(base + uint64(prev))
	}
	i := 0
	for ; i+2 <= n; i += 2 {
		v := archsimd.LoadUint64x2(o[i:])
		p := v.Add(v.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s()).Add(carry)
		carry = p.InterleaveHi(p)
		if factor == 1 {
			p.Store(o[i:])
		} else {
			o[i] = base + factor*p.GetElem(0)
			o[i+1] = base + factor*p.GetElem(1)
		}
	}
	if i > 0 {
		if factor == 1 {
			prev = int64(o[i-1] - base)
		} else {
			prev = int64(carry.GetElem(0))
		}
	}

	return prev, i
}

func orPlaneBytesSIMD(dst []int64, plane []byte, shift uint) int {
	n := len(dst)
	if n < 16 {
		return 0
	}
	o := asUint64s(dst)
	sh := uint64(shift)
	if partHasAVX512 {
		i := 0
		for ; i+16 <= n; i += 16 {
			b := archsimd.LoadUint8x16(plane[i:])
			v0 := b.ExtendLo8ToUint64().ShiftAllLeft(sh)
			v1 := b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint64().ShiftAllLeft(sh)
			archsimd.LoadUint64x8(o[i:]).Or(v0).Store(o[i:])
			archsimd.LoadUint64x8(o[i+8:]).Or(v1).Store(o[i+8:])
		}

		return i
	}
	if partHasAVX2 {
		i := 0
		for ; i+16 <= n; i += 16 {
			b := archsimd.LoadUint8x16(plane[i:])
			archsimd.LoadUint64x4(o[i:]).Or(b.ExtendLo4ToUint64().ShiftAllLeft(sh)).Store(o[i:])
			archsimd.LoadUint64x4(o[i+4:]).Or(b.ConcatShiftBytesRight(b, 4).ExtendLo4ToUint64().ShiftAllLeft(sh)).Store(o[i+4:])
			archsimd.LoadUint64x4(o[i+8:]).Or(b.ConcatShiftBytesRight(b, 8).ExtendLo4ToUint64().ShiftAllLeft(sh)).Store(o[i+8:])
			archsimd.LoadUint64x4(o[i+12:]).Or(b.ConcatShiftBytesRight(b, 12).ExtendLo4ToUint64().ShiftAllLeft(sh)).Store(o[i+12:])
		}

		return i
	}
	i := 0
	for ; i+16 <= n; i += 16 {
		b := archsimd.LoadUint8x16(plane[i:])
		archsimd.LoadUint64x2(o[i:]).Or(b.ExtendLo2ToUint64().ShiftAllLeft(sh)).Store(o[i:])
		archsimd.LoadUint64x2(o[i+2:]).Or(b.ConcatShiftBytesRight(b, 2).ExtendLo2ToUint64().ShiftAllLeft(sh)).Store(o[i+2:])
		archsimd.LoadUint64x2(o[i+4:]).Or(b.ConcatShiftBytesRight(b, 4).ExtendLo2ToUint64().ShiftAllLeft(sh)).Store(o[i+4:])
		archsimd.LoadUint64x2(o[i+6:]).Or(b.ConcatShiftBytesRight(b, 6).ExtendLo2ToUint64().ShiftAllLeft(sh)).Store(o[i+6:])
		archsimd.LoadUint64x2(o[i+8:]).Or(b.ConcatShiftBytesRight(b, 8).ExtendLo2ToUint64().ShiftAllLeft(sh)).Store(o[i+8:])
		archsimd.LoadUint64x2(o[i+10:]).Or(b.ConcatShiftBytesRight(b, 10).ExtendLo2ToUint64().ShiftAllLeft(sh)).Store(o[i+10:])
		archsimd.LoadUint64x2(o[i+12:]).Or(b.ConcatShiftBytesRight(b, 12).ExtendLo2ToUint64().ShiftAllLeft(sh)).Store(o[i+12:])
		archsimd.LoadUint64x2(o[i+14:]).Or(b.ConcatShiftBytesRight(b, 14).ExtendLo2ToUint64().ShiftAllLeft(sh)).Store(o[i+14:])
	}

	return i
}
