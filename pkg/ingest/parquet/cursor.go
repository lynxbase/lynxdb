package parquet

import (
	"errors"
	"fmt"
	"io"

	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/encoding"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/internal/panicerr"
)

// errCorrupt reports levels or values that do not agree with the schema.
var errCorrupt = errors.New("the levels of a column do not agree with its values")

// cursor reads the entries of one column chunk, page by page: an entry is a
// definition and a repetition level and, when the definition level is the
// leaf's, a value.
type cursor struct {
	leaf  *node
	conv  *conversion
	times bool // the values are converted to times of rows
	pages parquet.Pages
	page  parquet.Page
	// defs and reps are the levels of the page, nil for a leaf that does
	// not have them, n the entries of the page and pos the next of them.
	defs, reps []byte
	n, pos     int
	// full is set when every entry of the page holds a value.
	full bool
	// vals holds the values of the page, or of its dictionary when idx
	// holds the page's indexes into it; vpos is the next value of the page.
	vals *values
	idx  []int32
	vpos int

	own      values
	dict     parquet.Dictionary
	dictVals values
	raw      raw
	done     bool
}

func newCursor(leaf *node, pages parquet.Pages, times bool) *cursor {
	return &cursor{leaf: leaf, conv: &leaf.conv, pages: pages, times: times}
}

func (c *cursor) close(panics *panicerr.Group, stop func(error)) {
	// Release and Close are independent. Both must run even when one
	// panics, and the worker still has other columns to close.
	defer panics.Recover(stop)
	if c.pages != nil {
		defer c.pages.Close()
	}
	defer panics.Recover(stop)
	c.releasePage()
}

func (c *cursor) releasePage() {
	if c.page != nil {
		page := c.page
		c.page = nil
		parquet.Release(page)
	}
}

// load reads the next page that has entries; at the end of the chunk it
// sets done and returns nil.
func (c *cursor) load() error {
	for {
		c.releasePage()
		p, err := c.pages.ReadPage()
		if err == io.EOF {
			c.done, c.n, c.pos = true, 0, 0

			return nil
		}
		if err != nil {
			return err
		}
		c.page = p
		n := int(p.NumValues())
		if n == 0 {
			continue
		}
		c.defs, c.reps = nil, nil
		if c.leaf.defined > 0 {
			if c.defs = p.DefinitionLevels(); len(c.defs) != n {
				return fmt.Errorf("column %s: %w", c.leaf.path, errCorrupt)
			}
		}
		if c.leaf.rep > 0 {
			if c.reps = p.RepetitionLevels(); len(c.reps) != n {
				return fmt.Errorf("column %s: %w", c.leaf.path, errCorrupt)
			}
		}
		c.n, c.pos, c.vpos = n, 0, 0
		present := n
		if c.defs != nil {
			present = 0
			for _, d := range c.defs {
				if int(d) == c.leaf.defined {
					present++
				}
			}
		}
		c.full = present == n
		if err := c.setValues(p, present); err != nil {
			return fmt.Errorf("column %s: %w", c.leaf.path, err)
		}

		return nil
	}
}

// setValues converts the present values of page p, or those of its
// dictionary once per dictionary.
func (c *cursor) setValues(p parquet.Page, present int) error {
	data := p.Data()
	if dict := p.Dictionary(); dict != nil {
		c.idx = data.Int32()
		if len(c.idx) < present {
			return errCorrupt
		}
		if dict != c.dict {
			c.dict = dict
			dv := dict.Page().Data()
			if err := c.convert(&c.dictVals, &dv, dict.Len()); err != nil {
				return err
			}
			// The values may share the dictionary's memory, which the
			// chunk keeps while its pages are read.
		}
		for _, i := range c.idx[:present] {
			if i < 0 || int(i) >= c.dictVals.n {
				return errCorrupt
			}
		}
		c.vals = &c.dictVals

		return nil
	}
	c.idx = nil
	if err := c.convert(&c.own, &data, present); err != nil {
		return err
	}
	c.vals = &c.own

	return nil
}

// convert converts the first n values of data, refusing a page that holds
// fewer.
func (c *cursor) convert(v *values, data *encoding.Values, n int) error {
	r := &c.raw
	*r = raw{}
	if n == 0 {
		v.n = 0

		return nil
	}
	// The kinds of encoding follow the physical types, from one.
	if data.Kind() != encoding.Kind(c.conv.physical)+1 {
		return errCorrupt
	}
	switch c.conv.physical {
	case format.Boolean:
		r.bits = data.Boolean()
	case format.Int32:
		r.i32 = data.Int32()
	case format.Int64:
		r.i64 = data.Int64()
	case format.Int96:
		r.i96 = data.Int96()
	case format.Float:
		r.f32 = data.Float()
	case format.Double:
		r.f64 = data.Double()
	case format.ByteArray:
		r.data, r.offs = data.ByteArray()
	case format.FixedLenByteArray:
		r.data, r.fixed = data.FixedLenByteArray()
	}
	if r.len(c.conv.physical) < n {
		return errCorrupt
	}
	if c.times {
		return c.conv.convertTimes(v, r, n)
	}

	return c.conv.convert(v, r, n)
}

// value returns the index in c.vals of value i of the page.
func (c *cursor) value(i int) int {
	if c.idx != nil {
		return int(c.idx[i])
	}

	return i
}

// peek returns the repetition and definition levels of the next entry;
// ok is false at the end of the chunk.
func (c *cursor) peek() (rep, def int, ok bool, err error) {
	if c.pos == c.n {
		if c.done {
			return 0, 0, false, nil
		}
		if err := c.load(); err != nil || c.done {
			return 0, 0, false, err
		}
	}
	if c.reps != nil {
		rep = int(c.reps[c.pos])
	}
	if c.defs != nil {
		def = int(c.defs[c.pos])
	} else {
		def = c.leaf.defined
	}

	return rep, def, true, nil
}

// next takes the next entry and returns its definition level and the index
// in c.vals of its value, or -1 when it has none.
func (c *cursor) next() (def, vi int, err error) {
	_, def, ok, err := c.peek()
	if err != nil {
		return 0, -1, err
	}
	if !ok {
		return 0, -1, fmt.Errorf("column %s ends before the rows of its row group: %w", c.leaf.path, errCorrupt)
	}
	c.pos++
	if def != c.leaf.defined {
		if def > c.leaf.defined {
			return 0, -1, fmt.Errorf("column %s: %w", c.leaf.path, errCorrupt)
		}

		return def, -1, nil
	}
	vi = c.value(c.vpos)
	c.vpos++

	return def, vi, nil
}

// skipRow takes the entries of the rest of the current row.
func (c *cursor) skipRow() error {
	if _, _, err := c.next(); err != nil {
		return err
	}
	for c.leaf.rep > 0 {
		rep, _, ok, err := c.peek()
		if err != nil || !ok || rep == 0 {
			return err
		}
		if _, _, err := c.next(); err != nil {
			return err
		}
	}

	return nil
}
