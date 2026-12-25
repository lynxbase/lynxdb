package vec

// Batch holds Rows columnar rows across aligned, named Column vectors.
// Callers may reuse a Batch across chunks by calling Reset between emissions.
type Batch struct {
	Rows  int
	Names []string
	Cols  []Column
}

// NewBatch allocates a Batch for the given column names and scalar kinds,
// pre-sizing per-column buffers for capRows rows when capRows > 0.
func NewBatch(names []string, kinds []Kind, capRows int) *Batch {
	n := len(names)
	copiedNames := make([]string, n)
	copy(copiedNames, names)
	cols := make([]Column, n)
	for i := range cols {
		var k Kind
		if i < len(kinds) {
			k = kinds[i]
		}
		cols[i].ResetFlat(k, capRows)
	}

	return &Batch{
		Names: copiedNames,
		Cols:  cols,
	}
}

// Reset clears b to zero rows while keeping its underlying column buffers for reuse.
func (b *Batch) Reset() {
	if b == nil {
		return
	}
	b.Rows = 0
	for i := range b.Cols {
		b.Cols[i].ResetFlat(b.Cols[i].Kind, 0)
	}
}

// ColIndex returns the index of the column named name, or -1 if absent.
func (b *Batch) ColIndex(name string) int {
	if b == nil {
		return -1
	}
	for i, n := range b.Names {
		if n == name {
			return i
		}
	}

	return -1
}

// Col returns a pointer to column idx, or nil when idx is out of range.
func (b *Batch) Col(idx int) *Column {
	if b == nil || idx < 0 || idx >= len(b.Cols) {
		return nil
	}

	return &b.Cols[idx]
}

// RetainedBytes returns the total backing capacity in bytes across all columns in b.
func (b *Batch) RetainedBytes() int64 {
	if b == nil {
		return 0
	}
	var total int64
	for i := range b.Cols {
		total += int64(b.Cols[i].Retained())
	}

	return total
}

// ResetFlat resets c to an empty Flat column of kind, retaining existing
// slice capacities and pre-allocating for capRows when capRows > 0.
func (c *Column) ResetFlat(kind Kind, capRows int) {
	c.Kind = kind
	c.Layout = Flat
	c.Rows = 0
	c.Valid = nil
	c.Ints = c.Ints[:0]
	c.Floats = c.Floats[:0]
	c.Bools = c.Bools[:0]
	c.Data = c.Data[:0]
	c.Codes8 = c.Codes8[:0]
	c.Codes16 = c.Codes16[:0]
	c.Offsets = c.Offsets[:0]

	switch kind {
	case KindInt:
		if capRows > cap(c.Ints) {
			c.Ints = make([]int64, 0, capRows)
		}
	case KindFloat:
		if capRows > cap(c.Floats) {
			c.Floats = make([]float64, 0, capRows)
		}
	case KindBool:
		words := BitmapWords(capRows)
		if words > cap(c.Bools) {
			c.Bools = make(Bitmap, 0, words)
		}
	case KindString, KindVariant:
		if capRows+1 > cap(c.Offsets) {
			c.Offsets = make([]uint32, 0, capRows+1)
		}
		c.Offsets = append(c.Offsets, 0)
		if capRows*16 > cap(c.Data) {
			c.Data = make([]byte, 0, capRows*16)
		}
	}
}

func (c *Column) ensureValidForAppend(valid bool) {
	row := c.Rows
	if c.Valid == nil {
		if valid {
			return
		}
		c.growValid(row + 1)
		for i := 0; i < row; i++ {
			c.Valid.Set(i)
		}

		return
	}
	words := BitmapWords(row + 1)
	if len(c.Valid) < words {
		c.growValid(row + 1)
	}
	if valid {
		c.Valid.Set(row)
	}
}

func (c *Column) growValid(rows int) {
	need := BitmapWords(rows)
	prevLen := len(c.Valid)
	if cap(c.validBuf) < need {
		nextCap := max(need, max(4, cap(c.validBuf)*2))
		next := make(Bitmap, need, nextCap)
		copy(next, c.Valid)
		c.validBuf = next
	} else {
		c.validBuf = c.validBuf[:need]
		clear(c.validBuf[prevLen:need])
	}
	c.Valid = c.validBuf
}

// AppendInt appends a non-null int64 value to a Flat KindInt column.
func (c *Column) AppendInt(v int64) {
	c.ensureValidForAppend(true)
	c.Ints = append(c.Ints, v)
	c.Rows++
}

// AppendFloat appends a non-null float64 value to a Flat KindFloat column.
func (c *Column) AppendFloat(v float64) {
	c.ensureValidForAppend(true)
	c.Floats = append(c.Floats, v)
	c.Rows++
}

// AppendBool appends a non-null boolean value to a Flat KindBool column.
func (c *Column) AppendBool(v bool) {
	c.ensureValidForAppend(true)
	row := c.Rows
	words := BitmapWords(row + 1)
	if len(c.Bools) < words {
		if cap(c.Bools) >= words {
			prev := len(c.Bools)
			c.Bools = c.Bools[:words]
			clear(c.Bools[prev:words])
		} else {
			next := make(Bitmap, words, max(words, max(4, cap(c.Bools)*2)))
			copy(next, c.Bools)
			c.Bools = next
		}
	}
	if v {
		c.Bools.Set(row)
	}
	c.Rows++
}

// AppendString appends a non-null string value to a Flat KindString column.
func (c *Column) AppendString(s string) {
	c.ensureValidForAppend(true)
	if len(c.Offsets) == 0 {
		c.Offsets = append(c.Offsets, 0)
	}
	c.Data = append(c.Data, s...)
	c.Offsets = append(c.Offsets, uint32(len(c.Data)))
	c.Rows++
}

// AppendBytes appends a non-null byte slice to a Flat KindString or KindVariant column.
func (c *Column) AppendBytes(p []byte) {
	c.ensureValidForAppend(true)
	if len(c.Offsets) == 0 {
		c.Offsets = append(c.Offsets, 0)
	}
	c.Data = append(c.Data, p...)
	c.Offsets = append(c.Offsets, uint32(len(c.Data)))
	c.Rows++
}

// AppendNull appends a null value to c, lazily allocating the validity bitmap
// only on the first null row.
func (c *Column) AppendNull() {
	c.ensureValidForAppend(false)
	switch c.Kind {
	case KindInt:
		c.Ints = append(c.Ints, 0)
	case KindFloat:
		c.Floats = append(c.Floats, 0)
	case KindBool:
		words := BitmapWords(c.Rows + 1)
		if len(c.Bools) < words {
			if cap(c.Bools) >= words {
				prev := len(c.Bools)
				c.Bools = c.Bools[:words]
				clear(c.Bools[prev:words])
			} else {
				next := make(Bitmap, words, max(words, max(4, cap(c.Bools)*2)))
				copy(next, c.Bools)
				c.Bools = next
			}
		}
	case KindString, KindVariant:
		if len(c.Offsets) == 0 {
			c.Offsets = append(c.Offsets, 0)
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))
	}
	c.Rows++
}
