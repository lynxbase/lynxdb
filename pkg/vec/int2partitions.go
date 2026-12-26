package vec

import "github.com/lynxbase/lynxdb/pkg/mem"

const (
	minInt2Chunk = 1 << 8  // 256 int64s = 2 KiB
	maxInt2Chunk = 1 << 13 // 8192 int64s = 64 KiB
)

// Int2Partitions is an append-only log of fixed-width aligned [h, k0, k1, words...]
// int64 records partitioned by bits of h, avoiding varint encoding and unaligned
// byte copies for two-integer group-by keys.
type Int2Partitions struct {
	arena  *mem.Arena
	mask   uint64
	recLen int
	parts  []int2Partition
	chunks [][]int64
	next   []int32
	free   int32
	words  int
}

type int2Partition struct {
	cur   []int64
	curID int32
	first int32
	last  int32
	n     int
	held  int // int64 capacity across chunks
}

// NewInt2Partitions returns a partitioned log for records of 3+stride int64s.
func NewInt2Partitions(a *mem.Arena, bits, stride int) *Int2Partitions {
	p := &Int2Partitions{
		arena:  a,
		mask:   1<<bits - 1,
		recLen: 3 + stride,
		parts:  make([]int2Partition, 1<<bits),
		free:   -1,
	}
	for i := range p.parts {
		p.parts[i].curID, p.parts[i].first, p.parts[i].last = -1, -1, -1
	}

	return p
}

// Partitions returns the number of partitions.
func (p *Int2Partitions) Partitions() int { return len(p.parts) }

// Len returns the number of records in partition i.
func (p *Int2Partitions) Len(i int) int { return p.parts[i].n }

// Size returns the approximate payload bytes held across all partitions.
func (p *Int2Partitions) Size() int { return 8 * p.words }

// RecLen returns the int64 stride of each record (3 + agg word count).
func (p *Int2Partitions) RecLen() int { return p.recLen }

// Add appends one record [h, k0, k1, words...] to the partition of h.
func (p *Int2Partitions) Add(h uint64, k0, k1 int64, words []int64) {
	kp := &p.parts[h>>(64-tableFingerprint-tablePartition)&p.mask]
	recLen := p.recLen
	if cap(kp.cur)-len(kp.cur) < recLen {
		p.grow(kp, recLen)
	}
	n := len(kp.cur)
	dst := kp.cur[:n+recLen]
	dst[n] = int64(h)
	dst[n+1] = k0
	dst[n+2] = k1
	copy(dst[n+3:], words)
	kp.cur = dst
	kp.n++
	p.words += recLen
}

// AddRowCount appends a 4-word [h, k0, k1, count] record for rowsOnly plans.
func (p *Int2Partitions) AddRowCount(h uint64, k0, k1, count int64) {
	kp := &p.parts[h>>(64-tableFingerprint-tablePartition)&p.mask]
	if cap(kp.cur)-len(kp.cur) < 4 {
		p.grow(kp, 4)
	}
	n := len(kp.cur)
	dst := kp.cur[:n+4]
	dst[n] = int64(h)
	dst[n+1] = k0
	dst[n+2] = k1
	dst[n+3] = count
	kp.cur = dst
	kp.n++
	p.words += 4
}

func (p *Int2Partitions) grow(kp *int2Partition, need int) {
	size := max(min(max(kp.held/2, minInt2Chunk), maxInt2Chunk), need)
	// Round down to a whole multiple of recLen (when above need) so chunks
	// stay <= 64 KiB and carve from pooled arena slabs without heap fallback.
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
func (p *Int2Partitions) Chunks(i int, fn func(chunk []int64)) {
	kp := &p.parts[i]
	for id := kp.first; id >= 0; id = p.next[id] {
		fn(p.chunks[id])
	}
	if len(kp.cur) != 0 {
		fn(kp.cur)
	}
}

// Drain calls fn as Chunks does and recycles partition i's chunks.
func (p *Int2Partitions) Drain(i int, fn func(chunk []int64)) {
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
