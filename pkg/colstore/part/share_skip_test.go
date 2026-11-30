package part

import (
	"bytes"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// sharePart writes docs with w as one part that it is told every row of
// first, in blocks of blockRows rows, and opens it.
func sharePart(t *testing.T, w *Writer, opts Options, docs []string, blockRows int) *Part {
	t.Helper()
	var buf bytes.Buffer
	w.Reset(&buf, opts)
	batch := shred.NewBatch(shred.Options{})
	for i, d := range docs {
		if err := batch.AddJSON([]byte(d), int64(1000+i)); err != nil {
			t.Fatalf("doc %d: %v", i, err)
		}
	}
	w.Share([]shred.Run{{Batch: batch, From: 0, To: batch.Rows}})
	block := shred.NewBatch(shred.Options{})
	for from := 0; from < batch.Rows; from += blockRows {
		block.Reset()
		batch.CopyRows(block, from, min(from+blockRows, batch.Rows))
		if err := w.WriteBatch(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	return p
}

// sharesPath reports whether p has a dictionary for the strings at path.
func sharesPath(p *Part, path string) bool {
	id, ok := p.PathID(path)
	if !ok {
		return false
	}
	_, ok = p.Dictionary(id)

	return ok
}

// A writer that found a column not worth sharing in a part of some of its
// values leaves it alone in parts of fewer than twice as many, and tries it
// again in a part of more.
func TestAWriterTriesAColumnAgainInAPartOfTwiceItsValues(t *testing.T) {
	opts := Options{Dictionary: true}
	// One block holds the 8,000 values: its own dictionary is as small.
	w := NewWriter(new(bytes.Buffer), opts)
	if p := sharePart(t, w, opts, accountDocs(8000, 2000, 0, 0), 16384); sharesPath(p, "did") {
		t.Fatal("a part of one block shares its accounts")
	}
	// Across blocks of 4,096 rows the 12,000 values are worth a dictionary,
	// which a writer that skipped them at 8,000 does not try.
	mid := accountDocs(12000, 2000, 0, 0)
	if p := sharePart(t, NewWriter(new(bytes.Buffer), opts), opts, mid, 4096); !sharesPath(p, "did") {
		t.Fatal("a new writer does not share 12,000 values in blocks of 4,096")
	}
	if p := sharePart(t, w, opts, mid, 4096); sharesPath(p, "did") {
		t.Fatal("the writer shared the accounts it skipped in a part of fewer than twice their values")
	}
	if p := sharePart(t, w, opts, accountDocs(42000, 2000, 0, 0), 16384); !sharesPath(p, "did") {
		t.Fatal("the writer did not try the accounts again in a part of more than twice their values")
	}
}
