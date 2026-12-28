// Package shred parses JSON documents once, straight into typed column
// builders keyed by flattened path and value kind.
package shred

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const defaultEnds64Threshold = uint64(1 << 31)

// ends64Threshold is the byte-offset ceiling at which Column.Ends lazily
// promotes to Column.Ends64. Overridden only by internal tests.
var ends64Threshold = defaultEnds64Threshold

// Column accumulates the values of one path that share a kind: value i
// belongs to row i, or to row RowIDs[i] when Sparse is set, and string and
// variant payloads end at Ends[i] (Ends64[i] past 2 GiB). With TargetBytes
// set, Data is only the last chunk. Use Bytes or Batch.FlatColumns for these columns.
type Column struct {
	Path   string
	Kind   vec.Kind
	index  int32 // position in the owning batch's cols slice
	Count  int
	Sparse bool
	// Buffered appends advance this summary only over newly accepted values.
	fold   timestamp.Fold
	folded int32
	RowIDs []uint32

	Ints   []int64
	Floats []float64
	Bools  []uint8
	Ends   []uint32
	Ends64 []uint64 // nil until payload > 1<<31 (2 GiB)
	Data   []byte

	arena   *slabArena
	chunks  []chunk
	base    int
	hint    estimate
	lastRow int32
	fitted  bool // set while Reserve fits the batch's buffers
}

// place records that the next appended value belongs to row.
func (c *Column) place(row int) {
	if c.Sparse {
		c.RowIDs = append(c.RowIDs, uint32(row))
	} else if c.Count != row {
		c.makeSparse(1)
		c.RowIDs = append(c.RowIDs, uint32(row))
	}
	c.lastRow = int32(row)
	c.Count++
}

func (c *Column) makeSparse(n int) {
	c.Sparse = true
	c.RowIDs = slices.Grow(c.RowIDs[:0], c.Count+n)[:c.Count]
	for i := range c.Count {
		c.RowIDs[i] = uint32(i)
	}
}

func (c *Column) pop() {
	c.Count--
	n := c.Count
	switch c.Kind {
	case vec.KindInt:
		c.Ints = c.Ints[:n]
	case vec.KindFloat:
		c.Floats = c.Floats[:n]
	case vec.KindBool:
		c.Bools = c.Bools[:n]
	case vec.KindString, vec.KindVariant:
		if c.Ends64 == nil {
			c.Ends = c.Ends[:n]
		} else {
			c.Ends64 = c.Ends64[:n]
		}
		end := int(c.start(n))
		if end < c.base {
			i := len(c.chunks) - 1
			c.base, c.Data = c.chunks[i].base, c.chunks[i].data
			c.chunks[i] = chunk{}
			c.chunks = c.chunks[:i]
		}
		c.Data = c.Data[:end-c.base]
	}
	if c.Sparse {
		c.RowIDs = c.RowIDs[:n]
	}
	c.lastRow = -1
}

// appendEnd records the logical byte end offset for a newly appended value,
// promoting Ends to Ends64 once the offset exceeds ends64Threshold.
func (c *Column) appendEnd(n int) {
	if c.Ends64 == nil && uint64(n) <= ends64Threshold {
		c.Ends = append(c.Ends, uint32(n))

		return
	}
	c.appendEnd64(uint64(n))
}

//go:noinline
func (c *Column) appendEnd64(n uint64) {
	if c.Ends64 == nil {
		c.promoteEnds()
	}
	c.Ends64 = append(c.Ends64, n)
}

func (c *Column) setLastEnd(n int) {
	last := c.Count - 1
	if c.Ends64 == nil && uint64(n) <= ends64Threshold {
		c.Ends[last] = uint32(n)

		return
	}
	c.setEnd64(last, uint64(n))
}

//go:noinline
func (c *Column) setEnd64(i int, n uint64) {
	if c.Ends64 == nil {
		c.promoteEnds()
	}
	c.Ends64[i] = n
}

func (c *Column) promoteEnds() {
	e64 := make([]uint64, len(c.Ends), cap(c.Ends)+1)
	for i, v := range c.Ends {
		e64[i] = uint64(v)
	}
	c.Ends = nil
	c.Ends64 = e64
}

// HasPayloads reports whether the string or variant column carries inline
// payload offsets rather than AppendPlaces-only row markers.
func (c *Column) HasPayloads() bool { return len(c.Ends) > 0 || len(c.Ends64) > 0 }

// End returns the logical byte end offset for string or variant value i.
func (c *Column) End(i int) uint64 {
	if c.Ends64 == nil {
		return uint64(c.Ends[i])
	}

	return c.Ends64[i]
}

// DataEnd returns the total payload byte length of all values in c.
func (c *Column) DataEnd() uint64 {
	if c.Count == 0 || !c.HasPayloads() {
		return 0
	}

	return c.End(c.Count - 1)
}

func (c *Column) start(i int) uint64 {
	if i == 0 {
		return 0
	}
	if c.Ends64 == nil {
		return uint64(c.Ends[i-1])
	}

	return c.Ends64[i-1]
}

// Bytes returns the payload of string or variant value i.
func (c *Column) Bytes(i int) []byte {
	if c.base != 0 || c.Ends64 != nil {
		return c.chunkBytes(i)
	}
	var lo uint32
	if i > 0 {
		lo = c.Ends[i-1]
	}
	return c.Data[lo:c.Ends[i]]
}

func (c *Column) chunkBytes(i int) []byte {
	lo, hi := int(c.start(i)), int(c.End(i))
	p := c.chunkAt(lo)
	return p.data[lo-p.base : hi-p.base]
}

// ValueAt returns the index of the value that row holds, if it holds one.
func (c *Column) ValueAt(row int) (int, bool) {
	if !c.Sparse {
		return row, row < c.Count
	}
	i := lowerBound(c.RowIDs, uint32(row))

	return i, i < len(c.RowIDs) && c.RowIDs[i] == uint32(row)
}

// Row returns the row that value i belongs to.
func (c *Column) Row(i int) int {
	if c.Sparse {
		return int(c.RowIDs[i])
	}

	return i
}

func (c *Column) reset() {
	if c.hint.pending || c.arena != nil {
		n := 2*c.hint.values + slackRoom
		if cap(c.Ints) > n {
			c.Ints = nil
		}
		if cap(c.Floats) > n {
			c.Floats = nil
		}
		if cap(c.Bools) > n {
			c.Bools = nil
		}
		if cap(c.Ends) > n {
			c.Ends = nil
		}
		if cap(c.RowIDs) > n {
			c.RowIDs = nil
		}
	}
	c.Count = 0
	c.fold, c.folded = 0, 0
	c.Sparse = false
	c.RowIDs = c.RowIDs[:0]
	c.Ints = c.Ints[:0]
	c.Floats = c.Floats[:0]
	c.Bools = c.Bools[:0]
	c.Ends = c.Ends[:0]
	c.Ends64 = nil
	if c.arena != nil {
		if cap(c.chunks) > slackRoom {
			c.chunks = nil
		}
		clear(c.chunks)
		c.chunks, c.base, c.Data = c.chunks[:0], 0, nil
	} else {
		c.Data = c.Data[:0]
	}
	c.lastRow = -1
}

func (c *Column) retained() int {
	data := cap(c.Data)
	if c.arena != nil {
		data = cap(c.chunks) * 32
	}
	return cap(c.RowIDs)*4 + cap(c.Ints)*8 + cap(c.Floats)*8 + cap(c.Bools) + cap(c.Ends)*4 + cap(c.Ends64)*8 + data
}
