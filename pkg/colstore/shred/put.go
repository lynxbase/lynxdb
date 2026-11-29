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

// NextRow starts the values of another row.
func (b *Batch) NextRow() { b.seq++ }

// PutInt appends an integer.
func (b *Batch) PutInt(f *Field, row int, v int64) {
	if b.holds(f, row) {
		vc := b.gather(f, row)
		vc.Data = variant.AppendInt(vc.Data, v)
		closeArray(vc)

		return
	}
	c := b.putAt(f, vec.KindInt, row)
	c.Ints = append(c.Ints, v)
}

// PutFloat appends a float.
func (b *Batch) PutFloat(f *Field, row int, v float64) {
	if b.holds(f, row) {
		vc := b.gather(f, row)
		vc.Data = variant.AppendFloat(vc.Data, v)
		closeArray(vc)

		return
	}
	c := b.putAt(f, vec.KindFloat, row)
	c.Floats = append(c.Floats, v)
}

// PutBool appends a boolean.
func (b *Batch) PutBool(f *Field, row int, v bool) {
	if b.holds(f, row) {
		vc := b.gather(f, row)
		vc.Data = variant.AppendBool(vc.Data, v)
		closeArray(vc)

		return
	}
	bit := uint8(0)
	if v {
		bit = 1
	}
	c := b.putAt(f, vec.KindBool, row)
	c.Bools = append(c.Bools, bit)
}

// PutString appends a string.
func (b *Batch) PutString(f *Field, row int, s []byte) {
	if b.holds(f, row) {
		vc := b.gather(f, row)
		vc.Data = variant.AppendString(vc.Data, s)
		closeArray(vc)

		return
	}
	c := b.putAt(f, vec.KindString, row)
	c.Data = append(c.Data, s...)
	c.Ends = append(c.Ends, uint32(len(c.Data)))
}

// PutVariant appends a value in the encoding of package variant.
func (b *Batch) PutVariant(f *Field, row int, v []byte) {
	if b.holds(f, row) {
		vc := b.gather(f, row)
		vc.Data = append(vc.Data, v...)
		closeArray(vc)

		return
	}
	c := b.putAt(f, vec.KindVariant, row)
	c.Data = append(c.Data, v...)
	c.Ends = append(c.Ends, uint32(len(c.Data)))
}

// PutRest keeps a member that has no field of its own, for want of room, in
// the RestPath object of its row: path and a value in the encoding of
// package variant.
func (b *Batch) PutRest(row int, path, v []byte) {
	b.restLater = variant.AppendKey(b.restLater, path)
	b.restLater = append(b.restLater, v...)
	b.restEntries = append(b.restEntries, restEntry{row: int32(row), end: uint32(len(b.restLater))})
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
