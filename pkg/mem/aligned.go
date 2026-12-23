package mem

import (
	"context"
	"fmt"
	"math/bits"
	"unsafe"
)

const (
	// AlignedPageSize is the 4 KiB page and Linux O_DIRECT DMA alignment boundary.
	AlignedPageSize = 1 << 12

	minAlignedShift   = 12 // 4 KiB
	maxAlignedShift   = 24 // 16 MiB
	alignedOctaves    = maxAlignedShift - minAlignedShift
	numAlignedClasses = 4*alignedOctaves + 1
	maxAlignedSize    = 1 << maxAlignedShift
)

// AlignedBuf wraps a 4 KiB-aligned byte slice and its underlying allocation so Put
// returns the original backing array to AlignedPool without extra heap allocations.
type AlignedBuf struct {
	Bytes []byte // Guaranteed uintptr(unsafe.Pointer(unsafe.SliceData(Bytes))) % 4096 == 0
	raw   []byte // Over-allocated backing slice (cap = classSize + 4096)
	acct  Account
	off   int
	class int
}

// AlignedPool pools 4 KiB-aligned buffers across quarter-octave size classes
// from 4 KiB to 16 MiB, holding internal fragmentation at or below 25%.
// The zero value is ready for concurrent use.
type AlignedPool struct {
	pools [numAlignedClasses]Pool[AlignedBuf]
}

// alignedClass returns the quarter-octave size class index for n bytes
// (0 <= n <= maxAlignedSize).
func alignedClass(n int) int {
	if n <= 1<<minAlignedShift {
		return 0
	}
	e := bits.Len(uint(n - 1))
	quarter := (n - 1<<(e-1) + 1<<(e-3) - 1) >> (e - 3)

	return 4*(e-1-minAlignedShift) + quarter
}

// alignedClassSize returns the usable aligned byte capacity for class.
func alignedClassSize(class int) int {
	octave, quarter := class/4, class%4

	return (4 + quarter) << (minAlignedShift + octave - 2)
}

// Get reserves rounded size from BudgetFrom(ctx) via Account.ReserveNow (if non-nil)
// before allocating or checking out a 4 KiB-aligned buffer of length n.
func (p *AlignedPool) Get(ctx context.Context, n int, op string) (*AlignedBuf, error) {
	if n < 0 {
		return nil, errInvalidAlignedSize(n)
	}

	var (
		class     int
		classSize int
	)
	if n <= maxAlignedSize {
		class = alignedClass(n)
		classSize = alignedClassSize(class)
	} else {
		class = -1
		classSize = (n + AlignedPageSize - 1) &^ (AlignedPageSize - 1)
		if classSize < n || classSize+AlignedPageSize < classSize {
			return nil, errAlignedSizeOverflow(n)
		}
	}

	var acct Account
	if b := BudgetFrom(ctx); b != nil {
		acct = NewAccount(b, op)
		if err := acct.ReserveNow(int64(classSize)); err != nil {
			return nil, err
		}
	}

	var buf *AlignedBuf
	if class >= 0 {
		buf = p.pools[class].Get()
	} else {
		buf = new(AlignedBuf)
	}

	wantRaw := classSize + AlignedPageSize
	if cap(buf.raw) < wantRaw {
		raw := make([]byte, wantRaw)
		off := (AlignedPageSize - int(uintptr(unsafe.Pointer(unsafe.SliceData(raw)))&(AlignedPageSize-1))) & (AlignedPageSize - 1)
		buf.raw = raw
		buf.off = off
	}
	buf.Bytes = buf.raw[buf.off : buf.off+n : buf.off+classSize]
	buf.acct = acct
	buf.class = class

	return buf, nil
}

// Put releases the budget charge (if any) and returns b to its size class pool.
// Calling Put on a nil or already-returned buffer is a safe no-op.
func (p *AlignedPool) Put(b *AlignedBuf) {
	if b == nil {
		return
	}
	b.acct.ReleaseAll()
	b.acct = Account{}
	b.Bytes = nil
	cls := b.class
	b.class = -1
	if cls >= 0 && cls < numAlignedClasses && cap(b.raw) == alignedClassSize(cls)+AlignedPageSize {
		p.pools[cls].Put(b)
	}
}

//go:noinline
func errInvalidAlignedSize(n int) error {
	return fmt.Errorf("mem: negative aligned buffer size %d", n)
}

//go:noinline
func errAlignedSizeOverflow(n int) error {
	return fmt.Errorf("mem: aligned buffer size %d overflows", n)
}
