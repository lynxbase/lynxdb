package shred

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Col returns the column holding values of kind at path, creating it when
// the batch has none.
func (b *Batch) Col(path string, kind vec.Kind) *Column {
	f := b.field(path)
	c := f.byKind[kind]
	if c == nil {
		c = b.newColumn(f, kind)
	}
	if b.merging && c.index >= b.bound {
		if i, j := c.index, b.bound; i != j {
			other := b.cols[j]
			b.cols[i], b.cols[j] = other, c
			other.index, c.index = i, j
		}
		b.bound++
	}

	return c
}

// Lookup returns the column holding values of kind at path, or nil.
func (b *Batch) Lookup(path string, kind vec.Kind) *Column {
	if pc := b.paths[path]; pc != nil {
		return pc.byKind[kind]
	}

	return nil
}

// AppendRows completes the rows whose values were appended through columns,
// one per timestamp, and accounts size bytes of input to them.
func (b *Batch) AppendRows(times []int64, size int) {
	b.placeRest()
	b.Times = append(b.Times, times...)
	b.Rows += len(times)
	b.Bytes += size
}

// placeRun records that the next n appended values belong to rows row to
// row+n-1.
func (c *Column) placeRun(row, n int) {
	if c.hint.pending {
		c.prepare()
	}
	if !c.Sparse && c.Count != row {
		c.makeSparse(n)
	}
	if c.Sparse {
		for i := 0; i < n; i++ {
			c.RowIDs = append(c.RowIDs, uint32(row+i))
		}
	}
	c.Count += n
	c.lastRow = int32(row + n - 1)
}

// AppendNull records a null at row, which must be above every row the
// column already holds; the same holds for the other Append methods.
func (c *Column) AppendNull(row int) { c.placeRun(row, 1) }

// AppendPlaces records that rows row to row+n-1 hold a value each without
// taking the values, which the caller keeps beside the column.
func (c *Column) AppendPlaces(row, n int) { c.placeRun(row, n) }

// AppendBool appends a boolean at row.
func (c *Column) AppendBool(row int, v bool) {
	c.placeRun(row, 1)
	bit := uint8(0)
	if v {
		bit = 1
	}
	c.Bools = append(c.Bools, bit)
}

// AppendInt appends an integer at row.
func (c *Column) AppendInt(row int, v int64) {
	c.placeRun(row, 1)
	c.Ints = append(c.Ints, v)
}

// AppendInts appends integers for the consecutive rows starting at row.
func (c *Column) AppendInts(row int, vals []int64) {
	c.placeRun(row, len(vals))
	c.Ints = append(c.Ints, vals...)
}

// AppendFloat appends a float at row.
func (c *Column) AppendFloat(row int, v float64) {
	c.placeRun(row, 1)
	c.Floats = append(c.Floats, v)
}

// AppendFloats appends floats for the consecutive rows starting at row.
func (c *Column) AppendFloats(row int, vals []float64) {
	c.placeRun(row, len(vals))
	c.Floats = append(c.Floats, vals...)
}

// AppendBytes appends a string or variant payload at row.
func (c *Column) AppendBytes(row int, v []byte) {
	c.placeRun(row, 1)
	c.push(v)
}

// AppendByteRun appends payloads for the consecutive rows starting at row;
// payload i spans offsets[i] to offsets[i+1] of data.
func (c *Column) AppendByteRun(row int, data []byte, offsets []uint32) {
	n := len(offsets) - 1
	if n <= 0 {
		return
	}
	c.placeRun(row, n)
	c.appendRun(data, offsets[0], offsets[1:])
}

// appendRun copies complete values up to the next page boundary.
func (c *Column) appendRun(data []byte, start uint32, ends []uint32) {
	base := uint64(c.base + len(c.Data))
	if c.arena == nil {
		c.Data = append(c.Data, data[start:ends[len(ends)-1]]...)
	} else {
		c.copyRun(data, start, ends)
	}
	if c.Ends64 == nil && base+uint64(ends[len(ends)-1]-start) <= ends64Threshold {
		shift := uint32(base) - start
		at := len(c.Ends)
		c.Ends = slices.Grow(c.Ends, len(ends))[:at+len(ends)]
		dst := c.Ends[at:][:len(ends)]
		for i, e := range ends {
			dst[i] = e + shift
		}
		return
	}
	for _, e := range ends {
		c.appendEnd64(base + uint64(e-start))
	}
}

func (c *Column) copyRun(data []byte, start uint32, ends []uint32) {
	for len(ends) > 0 {
		n := len(ends)
		span := int(ends[n-1] - start)
		if int(ends[0]-start) > cap(c.Data)-len(c.Data) {
			c.roll(max(int(ends[0]-start), min(slabSize, span)))
		}
		if span > cap(c.Data)-len(c.Data) {
			n = lowerBound(ends, start+uint32(cap(c.Data)-len(c.Data))+1)
		}
		end := ends[n-1]
		c.Data = append(c.Data, data[start:end]...)
		ends, start = ends[n:], end
	}
}

// ReserveRun appends payloads of width bytes for the n consecutive rows
// starting at row and returns their bytes, end to end, for the caller to
// fill.
func (c *Column) ReserveRun(row, n, width int) []byte {
	c.placeRun(row, n)
	c.room(n * width)
	start := len(c.Data)
	c.Data = slices.Grow(c.Data, n*width)[:start+n*width]
	end := c.base + start
	if c.Ends64 == nil && uint64(end+n*width) <= ends64Threshold {
		at := len(c.Ends)
		c.Ends = slices.Grow(c.Ends, n)[:at+n]
		dst := c.Ends[at:]
		for i := range dst {
			end += width
			dst[i] = uint32(end)
		}
	} else {
		for range n {
			end += width
			c.appendEnd64(uint64(end))
		}
	}
	return c.Data[start:]
}

// CopyRows appends rows from to to-1 of b to dst.
func (b *Batch) CopyRows(dst *Batch, from, to int) {
	base := dst.Rows
	for _, c := range b.cols {
		if c.Count == 0 {
			continue
		}
		// first and end bound the values whose rows fall in the range.
		first, end := min(from, c.Count), min(to, c.Count)
		if c.Sparse {
			first = lowerBound(c.RowIDs, uint32(from))
			end = lowerBound(c.RowIDs, uint32(to))
		}
		if first == end {
			continue
		}
		out := dst.Col(c.Path, c.Kind)
		if c.Sparse {
			for _, row := range c.RowIDs[first:end] {
				out.placeRun(base+int(row)-from, 1)
			}
		} else {
			out.placeRun(base+first-from, end-first)
		}
		switch c.Kind {
		case vec.KindBool:
			out.Bools = append(out.Bools, c.Bools[first:end]...)
		case vec.KindInt:
			out.Ints = append(out.Ints, c.Ints[first:end]...)
		case vec.KindFloat:
			out.Floats = append(out.Floats, c.Floats[first:end]...)
		case vec.KindString, vec.KindVariant:
			if !c.HasPayloads() {
				continue
			}
			if out.arena != nil {
				if c.base == 0 && c.Ends64 == nil {
					out.appendRun(c.Data, uint32(c.start(first)), c.Ends[first:end])
				} else {
					for i := first; i < end; i++ {
						out.push(c.Bytes(i))
					}
				}
				continue
			}
			start := c.start(first)
			srcEnd := c.End(end - 1)
			base := uint64(len(out.Data))
			out.Data = c.appendRange(out.Data, int(start), int(srcEnd))
			if c.Ends64 == nil && out.Ends64 == nil && base+(srcEnd-start) <= ends64Threshold {
				shift := uint32(base - start)
				for _, e := range c.Ends[first:end] {
					out.Ends = append(out.Ends, e+shift)
				}
			} else {
				for i := first; i < end; i++ {
					out.appendEnd64(base + (c.End(i) - start))
				}
			}
		}
	}
	size := 0
	if b.Rows > 0 {
		size = int(int64(b.Bytes) * int64(to-from) / int64(b.Rows))
	}
	dst.AppendRows(b.Times[from:to], size)
}

type splitCol struct {
	c      *Column
	count  int
	split  int
	sparse bool
	rowIDs []uint32
	ints   []int64
	floats []float64
	bools  []uint8
	ends   []uint32
	ends64 []uint64
	data   []byte
}

// SplitHead flattens multi-page columns and presents the first n rows of b
// to fn as a view, then drops those rows in place so b holds the remaining rows
// [n, b.Rows) shifted down to [0, b.Rows-n).
func (b *Batch) SplitHead(n int, fn func(*Batch) error) error {
	if n <= 0 {
		return nil
	}
	if n >= b.Rows {
		if err := fn(b); err != nil {
			return err
		}
		b.Reset()

		return nil
	}
	origRows := b.Rows
	origTimes := b.Times
	origBytes := b.Bytes
	headBytes := int(int64(origBytes) * int64(n) / int64(origRows))

	var savedBuf [64]splitCol
	saved := savedBuf[:0]
	for _, c := range b.cols {
		if c.Count == 0 {
			continue
		}
		c.flatten()
		var k int
		if c.Sparse {
			k = lowerBound(c.RowIDs, uint32(n))
		} else {
			k = min(n, c.Count)
		}
		saved = append(saved, splitCol{
			c:      c,
			count:  c.Count,
			split:  k,
			sparse: c.Sparse,
			rowIDs: c.RowIDs,
			ints:   c.Ints,
			floats: c.Floats,
			bools:  c.Bools,
			ends:   c.Ends,
			ends64: c.Ends64,
			data:   c.Data,
		})
		c.Count = k
		if k == 0 {
			c.Sparse = false
			c.RowIDs = c.RowIDs[:0]
			c.Ints = c.Ints[:0]
			c.Floats = c.Floats[:0]
			c.Bools = c.Bools[:0]
			c.Ends = c.Ends[:0]
			if c.Ends64 != nil {
				c.Ends64 = c.Ends64[:0]
			}
			c.Data = c.Data[:0]
			c.lastRow = -1

			continue
		}
		if c.Sparse {
			if k == n {
				c.Sparse = false
				c.RowIDs = c.RowIDs[:0]
				c.lastRow = int32(n - 1)
			} else {
				c.RowIDs = c.RowIDs[:k]
				c.lastRow = int32(c.RowIDs[k-1])
			}
		} else {
			c.lastRow = int32(k - 1)
		}
		switch c.Kind {
		case vec.KindBool:
			c.Bools = c.Bools[:k]
		case vec.KindInt:
			c.Ints = c.Ints[:k]
		case vec.KindFloat:
			c.Floats = c.Floats[:k]
		case vec.KindString, vec.KindVariant:
			if len(c.Ends64) > 0 {
				c.Ends64 = c.Ends64[:k]
				c.Data = c.Data[:c.Ends64[k-1]]
			} else if len(c.Ends) > 0 {
				c.Ends = c.Ends[:k]
				c.Data = c.Data[:c.Ends[k-1]]
			}
		}
	}
	b.Rows = n
	b.Times = origTimes[:n]
	b.Bytes = headBytes

	if err := fn(b); err != nil {
		return err
	}

	rem := origRows - n
	copy(origTimes[:rem], origTimes[n:origRows])
	b.Times = origTimes[:rem]
	b.Rows = rem
	b.Bytes = origBytes - headBytes

	sub := uint32(n)
	for i := range saved {
		s := &saved[i]
		c := s.c
		k := s.split
		remVals := s.count - k
		if remVals == 0 {
			c.reset()

			continue
		}
		c.Count = remVals
		if !s.sparse {
			c.Sparse = false
			c.RowIDs = s.rowIDs[:0]
			c.lastRow = int32(remVals - 1)
		} else if remVals == rem {
			c.Sparse = false
			c.RowIDs = s.rowIDs[:0]
			c.lastRow = int32(rem - 1)
		} else {
			c.Sparse = true
			dst := s.rowIDs[:remVals]
			src := s.rowIDs[k:s.count]
			for j, row := range src {
				dst[j] = row - sub
			}
			c.RowIDs = dst
			c.lastRow = int32(dst[remVals-1])
		}
		switch c.Kind {
		case vec.KindBool:
			copy(s.bools[:remVals], s.bools[k:s.count])
			c.Bools = s.bools[:remVals]
		case vec.KindInt:
			copy(s.ints[:remVals], s.ints[k:s.count])
			c.Ints = s.ints[:remVals]
		case vec.KindFloat:
			copy(s.floats[:remVals], s.floats[k:s.count])
			c.Floats = s.floats[:remVals]
		case vec.KindString, vec.KindVariant:
			if len(s.ends64) > 0 {
				var startOff uint64
				if k > 0 {
					startOff = s.ends64[k-1]
				}
				endOff := s.ends64[s.count-1]
				dataLen := endOff - startOff
				copy(s.data[:dataLen], s.data[startOff:endOff])
				c.Data = s.data[:dataLen]
				dstEnds := s.ends64[:remVals]
				srcEnds := s.ends64[k:s.count]
				for j, e := range srcEnds {
					dstEnds[j] = e - startOff
				}
				c.Ends = nil
				c.Ends64 = dstEnds
			} else if len(s.ends) > 0 {
				var startOff uint32
				if k > 0 {
					startOff = s.ends[k-1]
				}
				endOff := s.ends[s.count-1]
				dataLen := endOff - startOff
				copy(s.data[:dataLen], s.data[startOff:endOff])
				c.Data = s.data[:dataLen]
				dstEnds := s.ends[:remVals]
				srcEnds := s.ends[k:s.count]
				for j, e := range srcEnds {
					dstEnds[j] = e - startOff
				}
				c.Ends = dstEnds
				c.Ends64 = nil
			} else {
				c.Data = s.data[:0]
				c.Ends = s.ends[:0]
				c.Ends64 = nil
			}
		}
	}

	return nil
}

// lowerBound returns the position of the first element not below v in an
// ascending slice.
func lowerBound(s []uint32, v uint32) int {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] < v {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return lo
}
