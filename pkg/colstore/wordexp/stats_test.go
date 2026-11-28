package wordexp

import (
	"os"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

var (
	storeOnce sync.Once
	store     *Store
	storeErr  error
)

// testStore loads the parts of $WORDEXP_DIR once per test binary.
func testStore(tb testing.TB) *Store {
	dir := os.Getenv("WORDEXP_DIR")
	if dir == "" {
		tb.Skip("WORDEXP_DIR names no directory of parts")
	}
	storeOnce.Do(func() { store, storeErr = Load(dir) })
	if storeErr != nil {
		tb.Fatal(storeErr)
	}

	return store
}

func TestStoreStats(t *testing.T) {
	s := testStore(t)
	t.Logf("parts %d blocks %d rows %d part bytes %d filter bytes %d", len(s.Parts), len(s.Blocks), s.Rows, s.PartBytes, s.FilterBytes)
	var body, lengths, values, suffix, raw, filters, blockFilters, wordRows int
	sizes := map[int]int{}
	dicts, dictEntries := 0, 0
	for _, b := range s.Blocks {
		l := b.Layout
		body += l.Size
		lengths += l.Lengths
		values += l.Values
		suffix += l.Suffix
		raw += l.Raw
		filters += b.FilterBytes
		blockFilters += b.Part.BlockFilterBytes(b.Index)
		if l.WordRows() {
			wordRows++
		}
		sizes[b.Rows]++
		if b.Dict() {
			dicts++
			dictEntries += b.Values()
		}
	}
	t.Logf("Body chunk %d (lengths %d values %d suffix %d, %d blocks with word rows) raw %d", body, lengths, values, suffix, wordRows, raw)
	t.Logf("Body filters %d of all filters by block %d", filters, blockFilters)
	t.Logf("rows per block: %v; dictionary blocks %d with %d entries", sizes, dicts, dictEntries)
	byPath := map[uint32]int{}
	for _, b := range s.Blocks {
		b.Part.FilterEntries(b.Index, func(id uint32, kind vec.Kind, n int) { byPath[id] += n })
	}
	for id, n := range byPath {
		name := "any"
		if int(id) < len(s.Parts[0].Paths()) {
			name = s.Parts[0].Paths()[id]
		}
		t.Logf("filter path %d (%s in part 0): %d", id, name, n)
	}
}
