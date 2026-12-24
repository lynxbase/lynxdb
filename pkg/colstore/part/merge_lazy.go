package part

import (
	"encoding/binary"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// lazyColumn gives the values of a column of a merge cursor's block as the
// merge writes them, read from the chunk where the part lies instead of
// decoded whole into a buffer of the block's size.
type lazyColumn struct {
	packed  packedReader
	scratch packScratch
}

// put appends values at to at+n-1 of the column to oc, at rows from row on.
func (l *lazyColumn) put(oc *shred.Column, at, row, n int) {
	l.packed.put(oc.ReserveRun(row, n, l.packed.stride), at, at+n)
}

// openLazy readies column j of the cursor's block to be read lazily and
// reports whether its chunk is one that is; its column then holds only the
// presence of its values.
func (c *mergeCursor) openLazy(j int) (bool, error) {
	ref := &c.refs[j]
	if ref.Kind != vec.KindString || ref.enc != encFlat || ref.bad || ref.Blob() {
		return false, nil
	}
	chunk := c.blk.data[ref.off : ref.off+ref.length]
	body, _, rawLen, stride, ok := packedBody(chunk, ref.hasInlinePresence())
	if !ok || bodyHasPackedExceptions(body) {
		return false, nil
	}
	if !c.blk.checked(ref, chunk) {
		return false, ErrCorrupt
	}
	col := c.cols[j]
	col.release()
	if err := c.blk.DecodePresence(ref, &col.Column); err != nil {
		return false, err
	}
	if c.lazyUsed == len(c.lazyBufs) {
		c.lazyBufs = append(c.lazyBufs, new(lazyColumn))
	}
	l := c.lazyBufs[c.lazyUsed]
	c.lazyUsed++
	if err := l.packed.open(body, rawLen, &l.scratch); err != nil {
		return false, err
	}
	if l.packed.count != ref.Count || l.packed.stride != stride {
		return false, ErrCorrupt
	}
	c.lazy[j] = l

	return true, nil
}

// packedBody returns the packed section of a flat chunk of strings of one
// length, its size once unpacked and that length, and false for a chunk of
// any other strings.
func packedBody(chunk []byte, sparse bool) (body, rest []byte, rawLen, stride int, ok bool) {
	if sparse {
		if len(chunk) == 0 {
			return nil, nil, 0, 0, false
		}
		if chunk, _, ok = skipBlob(chunk[1:]); !ok {
			return nil, nil, 0, 0, false
		}
	}
	// The lengths of the values, one for them all.
	if len(chunk) == 0 || chunk[0] != intConst {
		return nil, nil, 0, 0, false
	}
	length, n := binary.Uvarint(chunk[1:])
	if n <= 0 {
		return nil, nil, 0, 0, false
	}
	body, rest, rawLen, ok = packedSection(chunk, 1)

	return body, rest, rawLen, int(unzigzag(length)), ok
}

// packedSection returns the packed section that follows the lengths of
// count strings at the start of src, its size once unpacked and what
// follows it, and false when the strings are stored otherwise.
func packedSection(src []byte, count int) (body, rest []byte, rawLen int, ok bool) {
	if src, ok = skipInts(src, count); !ok {
		return nil, nil, 0, false
	}
	head, n := binary.Uvarint(src)
	if n <= 0 || head&3 != blobPacked {
		return nil, nil, 0, false
	}
	size := head >> 2
	raw, m := binary.Uvarint(src[n:])
	if m <= 0 || size > uint64(len(src)-n-m) || raw > maxSectionSize {
		return nil, nil, 0, false
	}
	end := n + m + int(size)

	return src[n+m : end], src[end:], int(raw), true
}
