//go:build goexperiment.simd && arm64 && go1.27

package part

import (
	"simd/archsimd"
	"unsafe"
)

func clearAVXUpperBits() {}

func storeUint8x16BasePtr(o unsafe.Pointer, v archsimd.Uint8x16, baseVec archsimd.Uint64x2) {
	var z8 archsimd.Uint8x16
	var z16 archsimd.Uint16x8
	var z32 archsimd.Uint32x4
	u16Lo := v.InterleaveLo(z8).ReshapeToUint16s()
	u16Hi := v.InterleaveHi(z8).ReshapeToUint16s()
	u32a := u16Lo.InterleaveLo(z16).ReshapeToUint32s()
	u32b := u16Lo.InterleaveHi(z16).ReshapeToUint32s()
	u32c := u16Hi.InterleaveLo(z16).ReshapeToUint32s()
	u32d := u16Hi.InterleaveHi(z16).ReshapeToUint32s()
	u32a.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(o))
	u32a.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(o, 16)))
	u32b.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(o, 32)))
	u32b.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(o, 48)))
	u32c.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(o, 64)))
	u32c.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(o, 80)))
	u32d.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(o, 96)))
	u32d.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(o, 112)))
}

func storeUint32x4Scaled32Ptr(o unsafe.Pointer, v archsimd.Uint32x4, baseVec archsimd.Uint64x2, f32 archsimd.Uint32x4) {
	v.MulWidenLo(f32).Add(baseVec).StoreArray((*[2]uint64)(o))
	v.HiToLo().MulWidenLo(f32).Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(o, 16)))
}

func storeUint8x16Scaled32Ptr(o unsafe.Pointer, v archsimd.Uint8x16, baseVec archsimd.Uint64x2, f32 archsimd.Uint32x4) {
	var z8 archsimd.Uint8x16
	var z16 archsimd.Uint16x8
	u16Lo := v.InterleaveLo(z8).ReshapeToUint16s()
	u16Hi := v.InterleaveHi(z8).ReshapeToUint16s()
	storeUint32x4Scaled32Ptr(o, u16Lo.InterleaveLo(z16).ReshapeToUint32s(), baseVec, f32)
	storeUint32x4Scaled32Ptr(unsafe.Add(o, 32), u16Lo.InterleaveHi(z16).ReshapeToUint32s(), baseVec, f32)
	storeUint32x4Scaled32Ptr(unsafe.Add(o, 64), u16Hi.InterleaveLo(z16).ReshapeToUint32s(), baseVec, f32)
	storeUint32x4Scaled32Ptr(unsafe.Add(o, 96), u16Hi.InterleaveHi(z16).ReshapeToUint32s(), baseVec, f32)
}

func unpackWidth4SIMD(dst []int64, src []byte, base, factor uint64) int {
	n := len(dst)
	if n < 32 {
		return 0
	}
	oBase := unsafe.Pointer(unsafe.SliceData(dst))
	sBase := unsafe.Pointer(unsafe.SliceData(src))
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	baseVec := archsimd.BroadcastUint64x2(base)
	i, sp := 0, 0
	if factor == 1 {
		for ; i+32 <= n; i, sp = i+32, sp+16 {
			b := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, sp)))
			lo := b.And(mask0F)
			hi := b.ShiftAllRight(4)
			storeUint8x16BasePtr(unsafe.Add(oBase, i*8), lo.InterleaveLo(hi), baseVec)
			storeUint8x16BasePtr(unsafe.Add(oBase, (i+16)*8), lo.InterleaveHi(hi), baseVec)
		}

		return i
	}
	if factor < 1<<32 {
		f32 := archsimd.BroadcastUint32x4(uint32(factor))
		for ; i+32 <= n; i, sp = i+32, sp+16 {
			b := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, sp)))
			lo := b.And(mask0F)
			hi := b.ShiftAllRight(4)
			storeUint8x16Scaled32Ptr(unsafe.Add(oBase, i*8), lo.InterleaveLo(hi), baseVec, f32)
			storeUint8x16Scaled32Ptr(unsafe.Add(oBase, (i+16)*8), lo.InterleaveHi(hi), baseVec, f32)
		}

		return i
	}

	return 0
}

func unpackWidth8SIMD(dst []int64, src []byte, base, factor uint64) int {
	n := len(dst)
	if n < 16 {
		return 0
	}
	oBase := unsafe.Pointer(unsafe.SliceData(dst))
	sBase := unsafe.Pointer(unsafe.SliceData(src))
	baseVec := archsimd.BroadcastUint64x2(base)
	i := 0
	if factor == 1 {
		for ; i+16 <= n; i += 16 {
			v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, i)))
			storeUint8x16BasePtr(unsafe.Add(oBase, i*8), v, baseVec)
		}

		return i
	}
	if factor < 1<<32 {
		f32 := archsimd.BroadcastUint32x4(uint32(factor))
		for ; i+16 <= n; i += 16 {
			v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, i)))
			storeUint8x16Scaled32Ptr(unsafe.Add(oBase, i*8), v, baseVec, f32)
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
	oBase := unsafe.Pointer(unsafe.SliceData(dst))
	sBase := unsafe.Pointer(unsafe.SliceData(src))
	baseVec := archsimd.BroadcastUint64x2(base)
	var z16 archsimd.Uint16x8
	var z32 archsimd.Uint32x4
	i := 0
	if factor == 1 {
		for ; i+8 <= n; i += 8 {
			v := archsimd.LoadUint16x8Array((*[8]uint16)(unsafe.Add(sBase, i*2)))
			u32Lo := v.InterleaveLo(z16).ReshapeToUint32s()
			u32Hi := v.InterleaveHi(z16).ReshapeToUint32s()
			op := unsafe.Add(oBase, i*8)
			u32Lo.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(op))
			u32Lo.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 16)))
			u32Hi.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 32)))
			u32Hi.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 48)))
		}

		return i
	}
	if factor < 1<<32 {
		f32 := archsimd.BroadcastUint32x4(uint32(factor))
		for ; i+8 <= n; i += 8 {
			v := archsimd.LoadUint16x8Array((*[8]uint16)(unsafe.Add(sBase, i*2)))
			op := unsafe.Add(oBase, i*8)
			storeUint32x4Scaled32Ptr(op, v.InterleaveLo(z16).ReshapeToUint32s(), baseVec, f32)
			storeUint32x4Scaled32Ptr(unsafe.Add(op, 32), v.InterleaveHi(z16).ReshapeToUint32s(), baseVec, f32)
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
	oBase := unsafe.Pointer(unsafe.SliceData(dst))
	sBase := unsafe.Pointer(unsafe.SliceData(src))
	baseVec := archsimd.BroadcastUint64x2(base)
	var z32 archsimd.Uint32x4
	i := 0
	if factor == 1 {
		for ; i+4 <= n; i += 4 {
			v := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Add(sBase, i*4)))
			op := unsafe.Add(oBase, i*8)
			v.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(op))
			v.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 16)))
		}

		return i
	}
	if factor < 1<<32 {
		f32 := archsimd.BroadcastUint32x4(uint32(factor))
		for ; i+4 <= n; i += 4 {
			v := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Add(sBase, i*4)))
			storeUint32x4Scaled32Ptr(unsafe.Add(oBase, i*8), v, baseVec, f32)
		}

		return i
	}

	return 0
}

// unpackWidth1To25SIMD unpacks arbitrary bit widths 1..25 eight elements at a
// time (exact stride = width bytes) using NEON TBL + variable right shift VUSHL.
// For width <= 25, (bit&7)+width <= 32, so each element fits inside a 32-bit lane.
func unpackWidth1To25SIMD(dst []int64, src []byte, width uint, base, factor uint64) int {
	if factor >= 1<<32 {
		return 0
	}
	n := len(dst)
	srcLen := len(src)
	w := int(width)
	maskVec := archsimd.BroadcastUint32x4(uint32((uint64(1) << width) - 1))
	baseVec := archsimd.BroadcastUint64x2(base)
	var z32 archsimd.Uint32x4
	oBase := unsafe.Pointer(unsafe.SliceData(dst))
	sBase := unsafe.Pointer(unsafe.SliceData(src))

	var shuf0Arr, shuf1Arr [16]uint8
	var shift0Arr, shift1Arr [4]int32
	mid := (4 * w) >> 3
	singleLoad := width <= 13
	for k := 0; k < 4; k++ {
		bit0 := k * w
		b0 := uint8(bit0 >> 3)
		shuf0Arr[4*k] = b0
		shuf0Arr[4*k+1] = b0 + 1
		shuf0Arr[4*k+2] = b0 + 2
		shuf0Arr[4*k+3] = b0 + 3
		shift0Arr[k] = -int32(bit0 & 7)

		bit1 := (4 + k) * w
		var b1 uint8
		if singleLoad {
			b1 = uint8(bit1 >> 3)
		} else {
			b1 = uint8((bit1 >> 3) - mid)
		}
		shuf1Arr[4*k] = b1
		shuf1Arr[4*k+1] = b1 + 1
		shuf1Arr[4*k+2] = b1 + 2
		shuf1Arr[4*k+3] = b1 + 3
		shift1Arr[k] = -int32(bit1 & 7)
	}
	shuf0 := archsimd.LoadUint8x16Array(&shuf0Arr)
	shuf1 := archsimd.LoadUint8x16Array(&shuf1Arr)
	shift0 := archsimd.LoadInt32x4Array(&shift0Arr)
	shift1 := archsimd.LoadInt32x4Array(&shift1Arr)

	i, pos := 0, 0
	if factor == 1 {
		if singleLoad {
			for ; i+8 <= n && pos+16 <= srcLen; i, pos = i+8, pos+w {
				raw := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
				u0 := raw.LookupOrZero(shuf0).ReshapeToUint32s().Shift(shift0).And(maskVec)
				u1 := raw.LookupOrZero(shuf1).ReshapeToUint32s().Shift(shift1).And(maskVec)
				op := unsafe.Add(oBase, i*8)
				u0.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(op))
				u0.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 16)))
				u1.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 32)))
				u1.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 48)))
			}

			return i
		}
		for ; i+8 <= n && pos+mid+16 <= srcLen; i, pos = i+8, pos+w {
			raw0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
			raw1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos+mid)))
			u0 := raw0.LookupOrZero(shuf0).ReshapeToUint32s().Shift(shift0).And(maskVec)
			u1 := raw1.LookupOrZero(shuf1).ReshapeToUint32s().Shift(shift1).And(maskVec)
			op := unsafe.Add(oBase, i*8)
			u0.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(op))
			u0.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 16)))
			u1.InterleaveLo(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 32)))
			u1.InterleaveHi(z32).ReshapeToUint64s().Add(baseVec).StoreArray((*[2]uint64)(unsafe.Add(op, 48)))
		}

		return i
	}
	f32 := archsimd.BroadcastUint32x4(uint32(factor))
	if singleLoad {
		for ; i+8 <= n && pos+16 <= srcLen; i, pos = i+8, pos+w {
			raw := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
			u0 := raw.LookupOrZero(shuf0).ReshapeToUint32s().Shift(shift0).And(maskVec)
			u1 := raw.LookupOrZero(shuf1).ReshapeToUint32s().Shift(shift1).And(maskVec)
			op := unsafe.Add(oBase, i*8)
			storeUint32x4Scaled32Ptr(op, u0, baseVec, f32)
			storeUint32x4Scaled32Ptr(unsafe.Add(op, 32), u1, baseVec, f32)
		}

		return i
	}
	for ; i+8 <= n && pos+mid+16 <= srcLen; i, pos = i+8, pos+w {
		raw0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos)))
		raw1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, pos+mid)))
		u0 := raw0.LookupOrZero(shuf0).ReshapeToUint32s().Shift(shift0).And(maskVec)
		u1 := raw1.LookupOrZero(shuf1).ReshapeToUint32s().Shift(shift1).And(maskVec)
		op := unsafe.Add(oBase, i*8)
		storeUint32x4Scaled32Ptr(op, u0, baseVec, f32)
		storeUint32x4Scaled32Ptr(unsafe.Add(op, 32), u1, baseVec, f32)
	}

	return i
}

// deltaPrefixSIMD computes 8-element tree Hillis-Steele prefix sums so the
// loop-carried dependency on carry is a single vector ADD per 8 elements
// (0.25 cycles/element instead of 1.0 cycle/element scalar).
func deltaPrefixSIMD(frame []int64, prev int64, base, factor uint64) (int64, int) {
	n := len(frame)
	o := asUint64s(frame)
	oBase := unsafe.Pointer(unsafe.SliceData(o))
	var zero8 archsimd.Uint8x16
	i := 0
	if factor == 1 {
		carry := archsimd.BroadcastUint64x2(base + uint64(prev))
		for ; i+8 <= n; i += 8 {
			op := unsafe.Add(oBase, i*8)
			v0 := archsimd.LoadUint64x2Array((*[2]uint64)(op))
			v1 := archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 16)))
			v2 := archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 32)))
			v3 := archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 48)))
			// Phases 1-3 are completely independent of carry, letting OoO
			// execution overlap adjacent 8-element blocks.
			p0 := v0.Add(v0.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
			p1 := v1.Add(v1.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
			p2 := v2.Add(v2.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
			p3 := v3.Add(v3.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
			p1 = p1.Add(p0.InterleaveHi(p0))
			p3 = p3.Add(p2.InterleaveHi(p2))
			s03 := p1.InterleaveHi(p1)
			p2 = p2.Add(s03)
			p3 = p3.Add(s03)
			p0.Add(carry).StoreArray((*[2]uint64)(op))
			p1.Add(carry).StoreArray((*[2]uint64)(unsafe.Add(op, 16)))
			p2.Add(carry).StoreArray((*[2]uint64)(unsafe.Add(op, 32)))
			p3.Add(carry).StoreArray((*[2]uint64)(unsafe.Add(op, 48)))
			carry = carry.Add(p3.InterleaveHi(p3))
		}
		for ; i+2 <= n; i += 2 {
			op := unsafe.Add(oBase, i*8)
			v := archsimd.LoadUint64x2Array((*[2]uint64)(op))
			p := v.Add(v.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
			p.Add(carry).StoreArray((*[2]uint64)(op))
			carry = carry.Add(p.InterleaveHi(p))
		}
		if i > 0 {
			prev = int64(o[i-1] - base)
		}

		return prev, i
	}
	carry := archsimd.BroadcastUint64x2(uint64(prev))
	for ; i+8 <= n; i += 8 {
		op := unsafe.Add(oBase, i*8)
		v0 := archsimd.LoadUint64x2Array((*[2]uint64)(op))
		v1 := archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 16)))
		v2 := archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 32)))
		v3 := archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 48)))
		p0 := v0.Add(v0.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
		p1 := v1.Add(v1.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
		p2 := v2.Add(v2.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
		p3 := v3.Add(v3.ReshapeToUint8s().ConcatShiftBytesRight(zero8, 8).ReshapeToUint64s())
		p1 = p1.Add(p0.InterleaveHi(p0))
		p3 = p3.Add(p2.InterleaveHi(p2))
		s03 := p1.InterleaveHi(p1)
		p2 = p2.Add(s03)
		p3 = p3.Add(s03)
		r0 := p0.Add(carry)
		r1 := p1.Add(carry)
		r2 := p2.Add(carry)
		r3 := p3.Add(carry)
		carry = carry.Add(p3.InterleaveHi(p3))
		o[i] = base + factor*r0.GetElem(0)
		o[i+1] = base + factor*r0.GetElem(1)
		o[i+2] = base + factor*r1.GetElem(0)
		o[i+3] = base + factor*r1.GetElem(1)
		o[i+4] = base + factor*r2.GetElem(0)
		o[i+5] = base + factor*r2.GetElem(1)
		o[i+6] = base + factor*r3.GetElem(0)
		o[i+7] = base + factor*r3.GetElem(1)
	}
	if i > 0 {
		prev = int64(carry.GetElem(0))
	}

	return prev, i
}

func orPlaneBytesSIMD(dst []int64, plane []byte, shift uint) int {
	n := len(dst)
	if n < 16 {
		return 0
	}
	oBase := unsafe.Pointer(unsafe.SliceData(dst))
	pBase := unsafe.Pointer(unsafe.SliceData(plane))
	var z8 archsimd.Uint8x16
	var z16 archsimd.Uint16x8
	var z32 archsimd.Uint32x4
	sh := uint64(shift)
	i := 0
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pBase, i)))
		u16Lo := v.InterleaveLo(z8).ReshapeToUint16s()
		u16Hi := v.InterleaveHi(z8).ReshapeToUint16s()
		u32a := u16Lo.InterleaveLo(z16).ReshapeToUint32s()
		u32b := u16Lo.InterleaveHi(z16).ReshapeToUint32s()
		u32c := u16Hi.InterleaveLo(z16).ReshapeToUint32s()
		u32d := u16Hi.InterleaveHi(z16).ReshapeToUint32s()
		op := unsafe.Add(oBase, i*8)
		archsimd.LoadUint64x2Array((*[2]uint64)(op)).Or(u32a.InterleaveLo(z32).ReshapeToUint64s().ShiftAllLeft(sh)).StoreArray((*[2]uint64)(op))
		archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 16))).Or(u32a.InterleaveHi(z32).ReshapeToUint64s().ShiftAllLeft(sh)).StoreArray((*[2]uint64)(unsafe.Add(op, 16)))
		archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 32))).Or(u32b.InterleaveLo(z32).ReshapeToUint64s().ShiftAllLeft(sh)).StoreArray((*[2]uint64)(unsafe.Add(op, 32)))
		archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 48))).Or(u32b.InterleaveHi(z32).ReshapeToUint64s().ShiftAllLeft(sh)).StoreArray((*[2]uint64)(unsafe.Add(op, 48)))
		archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 64))).Or(u32c.InterleaveLo(z32).ReshapeToUint64s().ShiftAllLeft(sh)).StoreArray((*[2]uint64)(unsafe.Add(op, 64)))
		archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 80))).Or(u32c.InterleaveHi(z32).ReshapeToUint64s().ShiftAllLeft(sh)).StoreArray((*[2]uint64)(unsafe.Add(op, 80)))
		archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 96))).Or(u32d.InterleaveLo(z32).ReshapeToUint64s().ShiftAllLeft(sh)).StoreArray((*[2]uint64)(unsafe.Add(op, 96)))
		archsimd.LoadUint64x2Array((*[2]uint64)(unsafe.Add(op, 112))).Or(u32d.InterleaveHi(z32).ReshapeToUint64s().ShiftAllLeft(sh)).StoreArray((*[2]uint64)(unsafe.Add(op, 112)))
	}

	return i
}
