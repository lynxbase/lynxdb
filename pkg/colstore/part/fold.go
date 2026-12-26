package part

import (
	"cmp"
	"encoding/binary"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// appendFoldedStamp writes the ordinary timed representation of canonical
// timestamps with no runs, exceptions or low bits and constant zero deltas.
// The whole column was verified, so neither a sample nor a flat trial is needed.
func appendFoldedStamp(dst []byte, power byte, size uint64, count int) []byte {
	// At the maximum total length all fractions have the same width.
	width := stampDate + 1
	if power < 9 {
		width += 1 + 9 - int(power)
	}
	if size == uint64(count)*uint64(width) {
		return append(dst, formStamp, 9-power, 1, 'Z', power, 0, refTime, 0, 0, intConst, 0)
	}
	dst = append(dst, formStamp, stampCanonical+9-power, 1, 'Z', power, 0)
	dst = binary.AppendUvarint(dst, size)
	dst = binary.AppendUvarint(dst, size)
	return append(dst, refTime, 0, 0, intConst, 0)
}

// SEC_TIME_FOLDS lists only successful paths, in ID order, as a uvarint
// path ID and a byte of units. SEC_COLUMN_KINDS distinguishes missing or
// all-null paths from those with values that did not fold.
func (w *Writer) appendTimeFolds(dst []byte) []byte {
	for id := range w.sums {
		f := w.sums[id].fold
		if f.Valid() && id != 0 && w.colKinds[id]&^(1<<vec.KindNull) == 1<<vec.KindString {
			dst = binary.AppendUvarint(dst, uint64(id))
			dst = append(dst, byte(f))
		}
	}
	return dst
}

func (p *Part) readTimeFolds(src []byte) bool {
	var prev uint64
	for len(src) > 0 {
		id, n := binary.Uvarint(src)
		if n <= 0 || n >= len(src) || id <= prev || id >= uint64(len(p.footerKinds)) || p.footerKinds[id]&^(1<<vec.KindNull) != 1<<vec.KindString {
			return false
		}
		f := timestamp.Fold(src[n])
		if !f.Valid() {
			return false
		}
		p.folds = append(p.folds, timeFold{uint32(id), f})
		src = src[n+1:]
		prev = id
	}
	return prev != 0
}

type timeFold struct {
	id    uint32
	units timestamp.Fold
}

// TimeFold returns the truncation units for path id without opening any
// block. Legacy parts cannot vouch for a path they contain.
func (p *Part) TimeFold(id uint32) timestamp.Fold {
	if uint64(id) >= uint64(len(p.footerKinds)) {
		return timestamp.NotFolded
	}
	if p.footerKinds[id]&^(1<<vec.KindNull) == 0 {
		return 0
	}
	if i, ok := slices.BinarySearchFunc(p.folds, id, func(f timeFold, id uint32) int { return cmp.Compare(f.id, id) }); ok {
		return p.folds[i].units
	}
	return timestamp.NotFolded
}

// RangeTimeFolds visits only paths proven to follow the row times.
func (p *Part) RangeTimeFolds(visit func(string, timestamp.Fold)) {
	for _, f := range p.folds {
		visit(p.paths[f.id], f.units)
	}
}

// Distinct hash buckets lower-bound the number of distinct stamps. Avoid
// building (then discarding) a counts map for high-cardinality timestamps.
// Collisions can only send us through the ordinary counting path.
func tooManyStamps(c *shred.Column) bool {
	if c.Count <= maxCounted {
		return false
	}
	var seen [16]uint64
	n := 0
	for i := range min(c.Count, 2*maxCounted) {
		h := vec.Hash(c.Bytes(i))
		word := &seen[h>>6&15]
		bit := uint64(1) << (h & 63)
		if *word&bit == 0 {
			*word |= bit
			n++
			if n > maxCounted {
				return true
			}
		}
	}
	return false
}
