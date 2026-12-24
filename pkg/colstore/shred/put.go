package shred

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// The Put methods append a value of a field to a row given by its number,
// from b.Rows on, for sources other than JSON text. Each field takes its
// values in the order of the rows, and a row that gets a second value of a
// field keeps them all in an array, as a JSON document does. NextRow
// separates the values of one row from those of the next where a source
// gives a row's values to several fields before it moves on; AppendRows
// then adds the rows.

// Path returns the flattened path name of f.
func (f *Field) Path() string { return f.path }

// FieldOf returns the field of path, or nil when the batch holds as many
// paths as its options allow and path is not one of them.
func (b *Batch) FieldOf(path []byte) *Field {
	if f := b.paths[string(path)]; f != nil {
		return f
	}
	if len(b.paths) >= b.opts.MaxColumns {
		return nil
	}

	return b.field(string(path))
}

// FieldOfString returns the field of path, or nil when the batch holds as many
// paths as its options allow and path is not one of them.
func (b *Batch) FieldOfString(path string) *Field {
	if f := b.paths[path]; f != nil {
		return f
	}
	if len(b.paths) >= b.opts.MaxColumns {
		return nil
	}

	return b.field(path)
}

// Holds reports whether row already holds a value of f in the current NextRow
// sequence.
func (b *Batch) Holds(f *Field, row int) bool { return b.holds(f, row) }

// NextRow starts the values of another row.
func (b *Batch) NextRow() { b.seq++ }

// PutNull appends a null.
func (b *Batch) PutNull(f *Field, row int) {
	if b.holds(f, row) {
		b.gatherNull(f, row)
		return
	}
	b.putAt(f, vec.KindNull, row)
}

//go:noinline
func (b *Batch) gatherNull(f *Field, row int) {
	vc := b.gather(f, row)
	vc.Data = variant.AppendNull(vc.Data)
	closeArray(vc)
}

// PutInt appends an integer.
func (b *Batch) PutInt(f *Field, row int, v int64) {
	if b.holds(f, row) {
		b.gatherInt(f, row, v)
		return
	}
	c := b.putAt(f, vec.KindInt, row)
	c.Ints = append(c.Ints, v)
}

//go:noinline
func (b *Batch) gatherInt(f *Field, row int, v int64) {
	vc := b.gather(f, row)
	vc.Data = variant.AppendInt(vc.Data, v)
	closeArray(vc)
}

// PutFloat appends a float.
func (b *Batch) PutFloat(f *Field, row int, v float64) {
	if b.holds(f, row) {
		b.gatherFloat(f, row, v)
		return
	}
	c := b.putAt(f, vec.KindFloat, row)
	c.Floats = append(c.Floats, v)
}

//go:noinline
func (b *Batch) gatherFloat(f *Field, row int, v float64) {
	vc := b.gather(f, row)
	vc.Data = variant.AppendFloat(vc.Data, v)
	closeArray(vc)
}

// PutBool appends a boolean.
func (b *Batch) PutBool(f *Field, row int, v bool) {
	if b.holds(f, row) {
		b.gatherBool(f, row, v)
		return
	}
	bit := uint8(0)
	if v {
		bit = 1
	}
	c := b.putAt(f, vec.KindBool, row)
	c.Bools = append(c.Bools, bit)
}

//go:noinline
func (b *Batch) gatherBool(f *Field, row int, v bool) {
	vc := b.gather(f, row)
	vc.Data = variant.AppendBool(vc.Data, v)
	closeArray(vc)
}

// PutString appends a string.
func (b *Batch) PutString(f *Field, row int, s []byte) {
	if b.holds(f, row) {
		b.gatherString(f, row, s)
		return
	}
	c := b.putAt(f, vec.KindString, row)
	c.Data = append(c.Data, s...)
	c.Ends = append(c.Ends, uint32(len(c.Data)))
}

//go:noinline
func (b *Batch) gatherString(f *Field, row int, s []byte) {
	vc := b.gather(f, row)
	vc.Data = variant.AppendString(vc.Data, s)
	closeArray(vc)
}

// PutStr appends a string without converting it to a byte slice.
func (b *Batch) PutStr(f *Field, row int, s string) {
	if b.holds(f, row) {
		b.gatherStr(f, row, s)
		return
	}
	c := b.putAt(f, vec.KindString, row)
	c.Data = append(c.Data, s...)
	c.Ends = append(c.Ends, uint32(len(c.Data)))
}

//go:noinline
func (b *Batch) gatherStr(f *Field, row int, s string) {
	vc := b.gather(f, row)
	vc.Data = variant.AppendStr(vc.Data, s)
	closeArray(vc)
}

// PutVariant appends a value in the encoding of package variant.
func (b *Batch) PutVariant(f *Field, row int, v []byte) {
	if b.holds(f, row) {
		b.gatherVariant(f, row, v)
		return
	}
	c := b.putAt(f, vec.KindVariant, row)
	c.Data = append(c.Data, v...)
	c.Ends = append(c.Ends, uint32(len(c.Data)))
}

//go:noinline
func (b *Batch) gatherVariant(f *Field, row int, v []byte) {
	vc := b.gather(f, row)
	vc.Data = append(vc.Data, v...)
	closeArray(vc)
}

// PutRest keeps a member that has no field of its own, for want of room, in
// the RestPath object of its row: path and a value in the encoding of
// package variant.
func (b *Batch) PutRest(row int, path, v []byte) {
	b.restLater = variant.AppendKey(b.restLater, path)
	b.restLater = append(b.restLater, v...)
	b.restEntries = append(b.restEntries, restEntry{row: int32(row), end: uint32(len(b.restLater))})
}

// PutRestStr is PutRest for a string path without converting it to a byte slice.
func (b *Batch) PutRestStr(row int, path string, v []byte) {
	b.restLater = variant.AppendKeyStr(b.restLater, path)
	b.restLater = append(b.restLater, v...)
	b.restEntries = append(b.restEntries, restEntry{row: int32(row), end: uint32(len(b.restLater))})
}

// RollbackRow removes values placed on an uncommitted row via the Put methods.
func (b *Batch) RollbackRow(row int) {
	target := int32(row)
	for _, c := range b.cols {
		if c.lastRow == target {
			c.pop()
		}
	}
	n := len(b.restEntries)
	for n > 0 && b.restEntries[n-1].row == target {
		n--
	}
	if n != len(b.restEntries) {
		b.restEntries = b.restEntries[:n]
		if n == 0 {
			b.restLater = b.restLater[:0]
		} else {
			b.restLater = b.restLater[:b.restEntries[n-1].end]
		}
	}
}

type restEntry struct {
	row int32
	end uint32
}

// Gathered lists the paths for which a row since the last Reset kept
// several values in an array.
func (b *Batch) Gathered() []string { return b.gatheredPaths }

// placeRest writes the members that PutRest kept as one object per row.
func (b *Batch) placeRest() {
	if len(b.restEntries) == 0 {
		return
	}
	type member struct {
		row        int32
		start, end uint32
	}
	members := make([]member, len(b.restEntries))
	start := uint32(0)
	for i, e := range b.restEntries {
		members[i] = member{e.row, start, e.end}
		start = e.end
	}
	slices.SortStableFunc(members, func(x, y member) int { return int(x.row) - int(y.row) })
	f := b.field(RestPath)
	for i := 0; i < len(members); {
		row := members[i].row
		c := b.putAt(f, vec.KindVariant, int(row))
		var mark int
		c.Data, mark = variant.BeginObject(c.Data)
		for ; i < len(members) && members[i].row == row; i++ {
			c.Data = append(c.Data, b.restLater[members[i].start:members[i].end]...)
		}
		c.Data = variant.End(c.Data, mark)
		c.Ends = append(c.Ends, uint32(len(c.Data)))
	}
	b.restLater, b.restEntries = b.restLater[:0], b.restEntries[:0]
}
