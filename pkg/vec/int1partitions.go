package vec

import "github.com/lynxbase/lynxdb/pkg/mem"

const (
	minInt1Chunk = 1 << 8  // 256 int64s = 2 KiB
	maxInt1Chunk = 1 << 13 // 8192 int64s = 64 KiB
)

// Int1Partitions is an append-only log of fixed-width aligned [h, k, words...]
// int64 records partitioned by bits of h, avoiding varint encoding and unaligned
// byte copies for single-integer group-by keys.
type Int1Partitions struct {
	arena  *mem.Arena
	mask   uint64
	recLen int
	parts  []int1Partition
	chunks [][]int64
	next   []int32
	free   int32
	words  int
}

type int1Partition struct {
	cur   []int64
	curID int32
	first int32
	last  int32
	n     int
	held  int
}

// NewInt1Partitions returns a partitioned log for records of 2+stride int64s.
func NewInt1Partitions(a *mem.Arena, bits, stride int) *Int1Partitions {
	p := &Int1Partitions{
		arena:  a,
		mask:   1<<bits - 1,
		recLen: 2 + stride,
		parts:  make([]int1Partition, 1<<bits),
		free:   -1,
	}
	for i := range p.parts {
		p.parts[i].curID, p.parts[i].first, p.parts[i].last = -1, -1, -1
	}

	return p
}

// Partitions returns the number of partitions.
func (p *Int1Partitions) Partitions() int { return len(p.parts) }

// Len returns the number of records in partition i.
func (p *Int1Partitions) Len(i int) int { return p.parts[i].n }

// Size returns the approximate payload bytes held across all partitions.
func (p *Int1Partitions) Size() int { return 8 * p.words }

// RecLen returns the int64 stride of each record (2 + agg word count).
func (p *Int1Partitions) RecLen() int { return p.recLen }

// Add appends one record [h, k, words...] to the partition of h.
func (p *Int1Partitions) Add(h uint64, k int64, words []int64) {
	kp := &p.parts[h>>(64-tableFingerprint-tablePartition)&p.mask]
	recLen := p.recLen
	if cap(kp.cur)-len(kp.cur) < recLen {
		p.grow(kp, recLen)
	}
	n := len(kp.cur)
	dst := kp.cur[:n+recLen]
	dst[n] = int64(h)
	dst[n+1] = k
	copy(dst[n+2:], words)
	kp.cur = dst
	kp.n++
	p.words += recLen
}

// AddRowCount appends a 3-word [h, k, count] record for rowsOnly plans.
func (p *Int1Partitions) AddRowCount(h uint64, k, count int64) {
	kp := &p.parts[h>>(64-tableFingerprint-tablePartition)&p.mask]
	if cap(kp.cur)-len(kp.cur) < 3 {
		p.grow(kp, 3)
	}
	n := len(kp.cur)
	dst := kp.cur[:n+3]
	dst[n] = int64(h)
	dst[n+1] = k
	dst[n+2] = count
	kp.cur = dst
	kp.n++
	p.words += 3
}

func (p *Int1Partitions) grow(kp *int1Partition, need int) {
	size := max(min(max(kp.held/2, minInt1Chunk), maxInt1Chunk), need)
	if rem := size % p.recLen; rem != 0 && size-rem >= need {
		size -= rem
	}
	if len(kp.cur) != 0 {
		id := kp.curID
		if id < 0 {
			id = int32(len(p.chunks))
			p.chunks = append(p.chunks, nil)
			p.next = append(p.next, -1)
		}
		p.chunks[id], p.next[id] = kp.cur, -1
		if kp.last >= 0 {
			p.next[kp.last] = id
		} else {
			kp.first = id
		}
		kp.last = id
	}
	if id := p.free; id >= 0 && cap(p.chunks[id]) >= need {
		p.free = p.next[id]
		kp.cur, kp.curID = p.chunks[id][:0], id
	} else {
		kp.cur, kp.curID = mem.Raw[int64](p.arena, 0, size), -1
	}
	kp.held += cap(kp.cur)
}

// Chunks calls fn with every chunk of records in partition i.
func (p *Int1Partitions) Chunks(i int, fn func(chunk []int64)) {
	kp := &p.parts[i]
	for id := kp.first; id >= 0; id = p.next[id] {
		fn(p.chunks[id])
	}
	if len(kp.cur) != 0 {
		fn(kp.cur)
	}
}

// Drain calls fn as Chunks does and recycles partition i's chunks.
func (p *Int1Partitions) Drain(i int, fn func(chunk []int64)) {
	kp := &p.parts[i]
	if kp.n == 0 {
		return
	}
	p.Chunks(i, fn)
	for id := kp.first; id >= 0; {
		p.words -= len(p.chunks[id])
		following := p.next[id]
		p.next[id], p.free = p.free, id
		id = following
	}
	p.words -= len(kp.cur)
	kp.cur, kp.first, kp.last, kp.n = kp.cur[:0], -1, -1, 0
	kp.held = cap(kp.cur)
}
