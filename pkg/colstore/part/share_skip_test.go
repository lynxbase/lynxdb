package part

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// sharePart writes docs with w as one part that it is told every row of
// first, in blocks of blockRows rows, and opens it.
func sharePart(t *testing.T, w *Writer, opts Options, docs []string, blockRows int) *Part {
	t.Helper()
	p, err := writeShared(w, opts, docs, blockRows)
	if err != nil {
		t.Fatal(err)
	}

	return p
}

// writeShared is sharePart reporting its error.
func writeShared(w *Writer, opts Options, docs []string, blockRows int) (*Part, error) {
	var buf bytes.Buffer
	w.Reset(&buf, opts)
	batch := shred.NewBatch(shred.Options{})
	for i, d := range docs {
		if err := batch.AddJSON([]byte(d), int64(1000+i)); err != nil {
			return nil, fmt.Errorf("doc %d: %w", i, err)
		}
	}
	w.Share([]shred.Run{{Batch: batch, From: 0, To: batch.Rows}})
	block := shred.NewBatch(shred.Options{})
	for from := 0; from < batch.Rows; from += blockRows {
		block.Reset()
		batch.CopyRows(block, from, min(from+blockRows, batch.Rows))
		if err := w.WriteBatch(block); err != nil {
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}

	return Open(buf.Bytes())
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
	t.Parallel()
	opts := Options{Dictionary: true, Skips: new(ShareSkips)}
	// One block holds the 8,000 values: its own dictionary is as small.
	w := NewWriter(new(bytes.Buffer), opts)
	if p := sharePart(t, w, opts, accountDocs(8000, 2000, 0, 0), 16384); sharesPath(p, "did") {
		t.Fatal("a part of one block shares its accounts")
	}
	// Across blocks of 4,096 rows the 12,000 values are worth a dictionary,
	// which a writer that skipped them at 8,000 does not try.
	mid := accountDocs(12000, 2000, 0, 0)
	fresh := Options{Dictionary: true, Skips: new(ShareSkips)}
	if p := sharePart(t, NewWriter(new(bytes.Buffer), fresh), fresh, mid, 4096); !sharesPath(p, "did") {
		t.Fatal("a new writer does not share 12,000 values in blocks of 4,096")
	}
	if p := sharePart(t, w, opts, mid, 4096); sharesPath(p, "did") {
		t.Fatal("the writer shared the accounts it skipped in a part of fewer than twice their values")
	}
	if p := sharePart(t, w, opts, accountDocs(42000, 2000, 0, 0), 16384); !sharesPath(p, "did") {
		t.Fatal("the writer did not try the accounts again in a part of more than twice their values")
	}
}

// What one store's writers found not worth sharing steers the parts of no
// other store, even through the same writer, and no part of a writer that
// keeps no memory from part to part.
func TestTheColumnsSkippedInOneStoreAreTriedInAnother(t *testing.T) {
	t.Parallel()
	one, other := Options{Dictionary: true, Skips: new(ShareSkips)}, Options{Dictionary: true, Skips: new(ShareSkips)}
	w := NewWriter(new(bytes.Buffer), one)
	if p := sharePart(t, w, one, accountDocs(8000, 2000, 0, 0), 16384); sharesPath(p, "did") {
		t.Fatal("a part of one block shares its accounts")
	}
	mid := accountDocs(12000, 2000, 0, 0)
	if p := sharePart(t, w, other, mid, 4096); !sharesPath(p, "did") {
		t.Fatal("another store's part left alone the accounts that the first store skipped")
	}
	if p := sharePart(t, w, Options{Dictionary: true}, mid, 4096); !sharesPath(p, "did") {
		t.Fatal("a writer without skips left alone the accounts that a store skipped")
	}
	if p := sharePart(t, w, one, mid, 4096); sharesPath(p, "did") {
		t.Fatal("the first store's part shared the accounts it skipped")
	}
}

// The writers of a store write its parts at once, each recording and asking
// what the store skips under its lock.
func TestTheWritersOfAStoreShareItsSkipsAtOnce(t *testing.T) {
	t.Parallel()
	opts := Options{Dictionary: true, Skips: new(ShareSkips)}
	docs := accountDocs(8000, 2000, 0, 0)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := NewWriter(new(bytes.Buffer), opts)
			for range 3 {
				p, err := writeShared(w, opts, docs, 16384)
				if err != nil {
					t.Error(err)

					return
				}
				if sharesPath(p, "did") {
					t.Error("a part of one block shares its accounts")
				}
			}
		}()
	}
	wg.Wait()
	if sk := opts.Skips.m["did"]; sk.values != 8000 || sk.left == 0 {
		t.Fatalf("the store skips the accounts as %+v", sk)
	}
}
