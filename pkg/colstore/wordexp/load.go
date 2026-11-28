// Package wordexp measures ways to search the words of a text column faster
// than one substring pass per word, on the blocks of real parts.
package wordexp

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// BodyPath is the text column searched.
const BodyPath = "Body"

// Block is one block of a part with its Body column decoded once.
type Block struct {
	Part *part.Part
	// Index is the number of the block in its part, Seq in the store.
	Index  int
	Seq    int
	Rows   int
	PathID uint32
	Layout part.ColumnLayout
	// FilterBytes is the size of the block's Body token filter.
	FilterBytes int
	// Offsets and Data hold the decoded Body values of the block, one per
	// row, or for a dictionary block its entries, which Codes number.
	Offsets []uint32
	Data    []byte
	Codes   []uint16
}

// Dict reports a block whose Body is stored as a dictionary.
func (b *Block) Dict() bool { return b.Codes != nil }

// Store is the blocks of the parts of one index directory, in part order.
type Store struct {
	Parts     []*part.Part
	Names     []string
	Blocks    []*Block
	Rows      int
	PartBytes int64
	// FilterBytes is the bytes of every token filter of every part.
	FilterBytes int64
}

// Load opens every part file of dir and decodes the Body column of each
// block.
func Load(dir string) (*Store, error) {
	names, err := filepath.Glob(filepath.Join(dir, "*.part"))
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	s := &Store{}
	var b part.Block
	var col vec.Column
	for _, name := range names {
		data, err := os.ReadFile(name)
		if err != nil {
			return nil, err
		}
		p, err := part.Open(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		s.Parts = append(s.Parts, p)
		s.Names = append(s.Names, filepath.Base(name))
		s.PartBytes += int64(len(data))
		s.FilterBytes += p.FilterBytes()
		id, ok := p.PathID(BodyPath)
		if !ok {
			return nil, fmt.Errorf("%s: no %s", name, BodyPath)
		}
		for i := 0; i < p.NumBlocks(); i++ {
			if err := p.OpenBlock(i, &b); err != nil {
				return nil, err
			}
			ref, ok := b.Column(id, vec.KindString)
			if !ok || ref.Count != b.Rows {
				return nil, fmt.Errorf("%s block %d: Body is not a full string column", name, i)
			}
			if err := b.Decode(ref, &col); err != nil {
				return nil, err
			}
			blk := &Block{
				Part: p, Index: i, Seq: len(s.Blocks), Rows: b.Rows, PathID: id,
				Layout:      b.Layout(ref),
				FilterBytes: p.ColumnFilterBytes(i, id, vec.KindString),
			}
			switch col.Layout {
			case vec.Flat:
				blk.Offsets = append([]uint32(nil), col.Offsets[:col.Rows+1]...)
				blk.Data = append([]byte(nil), col.Data[:col.Offsets[col.Rows]]...)
			case vec.Dict:
				n := col.DictLen()
				blk.Offsets = append([]uint32(nil), col.Offsets[:n+1]...)
				blk.Data = append([]byte(nil), col.Data[:col.Offsets[n]]...)
				blk.Codes = make([]uint16, b.Rows)
				for r := range blk.Codes {
					blk.Codes[r] = uint16(col.Code(r))
				}
			default:
				return nil, fmt.Errorf("%s block %d: Body layout %v", name, i, col.Layout)
			}
			s.Blocks = append(s.Blocks, blk)
			s.Rows += b.Rows
		}
	}

	return s, nil
}

// Value returns the Body of row r of the block.
func (b *Block) Value(r int) []byte {
	if b.Codes != nil {
		c := b.Codes[r]

		return b.Data[b.Offsets[c]:b.Offsets[c+1]]
	}

	return b.Data[b.Offsets[r]:b.Offsets[r+1]]
}

// Values returns the number of values that Offsets delimit: the rows of a
// flat block, the entries of a dictionary block.
func (b *Block) Values() int { return len(b.Offsets) - 1 }
