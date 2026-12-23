package part

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

var sharedKey = []string{"k"}

// keyedDocs returns n events with a key of keys values, an account drawn
// from users and, in one event of three, a second account; seed tells the
// events of one call from those of another.
func keyedDocs(seed int64, n, keys, users int) []string {
	r := rand.New(rand.NewSource(seed))
	docs := make([]string, n)
	for i := range docs {
		var sb strings.Builder
		fmt.Fprintf(&sb, `{"k":"key%04d","did":"%s","seq":"%d-%d"`, r.Intn(keys), account(r.Intn(users)), seed, i)
		if r.Intn(3) == 0 {
			fmt.Fprintf(&sb, `,"other":"%s"`, account(r.Intn(users)))
		}
		sb.WriteString("}")
		docs[i] = sb.String()
	}

	return docs
}

// mergeKeyRange merges the rows of srcs between lo and hi into a part.
func mergeKeyRange(t testing.TB, srcs []*Part, opts Options, blockRows int, lo, hi []byte) *Part {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	if err := MergeRange(w, srcs, blockRows, lo, hi); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}

	return p
}

// holdRows fails unless the parts hold the rows of docs, in any order.
func holdRows(t *testing.T, parts []*Part, docs ...[]string) {
	t.Helper()
	var got, want []string
	for _, p := range parts {
		rows, _ := readAll(t, p)
		got = append(got, rows...)
	}
	for _, d := range docs {
		want = append(want, d...)
	}
	if len(got) != len(want) {
		t.Fatalf("the parts hold %d rows, want %d", len(got), len(want))
	}
	// A row is rendered with its members in the order of the paths, which
	// is not that of the document.
	norm := func(rows []string) []string {
		out := make([]string, len(rows))
		for i, row := range rows {
			members := strings.Split(strings.Trim(row, "{}"), ",")
			slices.Sort(members)
			out[i] = strings.Join(members, ",")
		}
		slices.Sort(out)

		return out
	}
	g, w := norm(got), norm(want)
	for i := range g {
		if g[i] != w[i] {
			t.Fatalf("row %d of the sorted rows is %s, want %s", i, g[i], w[i])
		}
	}
}

// checkDictionary fails unless every code of the blocks of p at path has a
// string and the dictionary holds no string that no block uses.
func checkDictionary(t *testing.T, p *Part, path string) *Dictionary {
	t.Helper()
	id, _ := p.PathID(path)
	d, ok := p.Dictionary(id)
	if !ok {
		t.Fatalf("no dictionary of %s", path)
	}
	used := map[uint32]bool{}
	var b Block
	var col vec.Column
	var codes []uint32
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		ref, ok := b.Column(id, vec.KindString)
		if !ok || !ref.Shared() {
			continue
		}
		var err error
		if codes, err = b.DecodeShared(ref, &col, codes); err != nil {
			t.Fatal(err)
		}
		for _, c := range codes {
			used[c] = true
		}
	}
	if len(used) != d.Entries() {
		t.Fatalf("the blocks use %d codes of %s and its dictionary stores %d strings", len(used), path, d.Entries())
	}
	var prev, cur []byte
	first := true
	for code := 0; code < d.Len(); code++ {
		var err error
		cur, err = d.Value(cur[:0], uint32(code))
		if !used[uint32(code)] {
			if err == nil {
				t.Fatalf("code %d of %s, which no block uses, has a string", code, path)
			}

			continue
		}
		if err != nil {
			t.Fatalf("code %d of %s: %v", code, path, err)
		}
		if !first && bytes.Compare(prev, cur) >= 0 {
			t.Fatalf("string %q of code %d does not follow %q", cur, code, prev)
		}
		if got, ok, err := d.Find(cur); err != nil || !ok || got != uint32(code) {
			t.Fatalf("Find(%q) = %d, %v, %v, want %d", cur, got, ok, err, code)
		}
		prev, first = append(prev[:0], cur...), false
	}

	return d
}

func TestMergeMergesTheDictionariesOfItsParts(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	var srcs []*Part
	var docs [][]string
	for i := range 4 {
		d := keyedDocs(int64(i+1), 12000, 400, 1200)
		docs = append(docs, d)
		p := plannedPart(t, d, 2048, opts)
		if shared, own := sharedBlocks(t, p, "did"); shared == 0 || own != 0 {
			t.Fatalf("part %d stores did as codes in %d blocks and otherwise in %d", i, shared, own)
		}
		srcs = append(srcs, p)
	}
	merged := mergeKeyRange(t, srcs, opts, 4096, nil, nil)
	holdRows(t, []*Part{merged}, docs...)
	for _, path := range []string{"did", "other"} {
		if shared, own := sharedBlocks(t, merged, path); shared == 0 || own != 0 {
			t.Fatalf("the merged part stores %s as codes in %d blocks and otherwise in %d", path, shared, own)
		}
		if d := checkDictionary(t, merged, path); d.Len() != d.Entries() {
			t.Fatalf("a merge of whole parts left %d codes of %s without a string", d.Len()-d.Entries(), path)
		}
	}
	// A merge of the merged part with one more reads a dictionary that a
	// merge wrote.
	more := keyedDocs(9, 12000, 400, 1200)
	again := mergeKeyRange(t, []*Part{merged, plannedPart(t, more, 2048, opts)}, opts, 4096, nil, nil)
	holdRows(t, []*Part{again}, append(docs, more)...)
	checkDictionary(t, again, "did")
}

func TestMergeSharesAColumnThatItsPartsDoNot(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	var srcs []*Part
	var docs [][]string
	for i := range 6 {
		// Too few rows a part for its accounts to repeat, and enough in all.
		d := keyedDocs(int64(i+1), 5000, 300, 20000)
		docs = append(docs, d)
		p := plannedPart(t, d, 2048, opts)
		if shared, _ := sharedBlocks(t, p, "did"); shared != 0 {
			t.Fatalf("part %d shares a column whose values hardly repeat", i)
		}
		srcs = append(srcs, p)
	}
	merged := mergeKeyRange(t, srcs, opts, 4096, nil, nil)
	holdRows(t, []*Part{merged}, docs...)
	if shared, own := sharedBlocks(t, merged, "did"); shared == 0 || own != 0 {
		t.Fatalf("the merged part stores did as codes in %d blocks and otherwise in %d", shared, own)
	}
	checkDictionary(t, merged, "did")
	if shared, _ := sharedBlocks(t, merged, "seq"); shared != 0 {
		t.Fatal("the merged part shares a column without repeats")
	}
}

func TestMergeOfPartsWithAndWithoutADictionary(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	a, b := keyedDocs(1, 12000, 400, 1200), keyedDocs(2, 12000, 400, 1200)
	// A part of few rows has no dictionary, and one written without Share
	// has none either.
	c := keyedDocs(3, 900, 400, 1200)
	srcs := []*Part{plannedPart(t, a, 2048, opts), plannedPart(t, b, 2048, opts), plannedPart(t, c, 2048, opts)}
	if shared, _ := sharedBlocks(t, srcs[2], "did"); shared != 0 {
		t.Fatal("the small part has a dictionary")
	}
	merged := mergeKeyRange(t, srcs, opts, 4096, nil, nil)
	holdRows(t, []*Part{merged}, a, b, c)
	if shared, own := sharedBlocks(t, merged, "did"); shared == 0 || own != 0 {
		t.Fatalf("the merged part stores did as codes in %d blocks and otherwise in %d", shared, own)
	}
	checkDictionary(t, merged, "did")
}

func TestRangeMergesLeaveCodesWithoutAString(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	var srcs []*Part
	var docs [][]string
	for i := range 3 {
		d := keyedDocs(int64(i+1), 12000, 400, 1200)
		docs = append(docs, d)
		srcs = append(srcs, plannedPart(t, d, 2048, opts))
	}
	cuts := [][]byte{nil, AppendKeyString(nil, []byte("key0100")), AppendKeyString(nil, []byte("key0250")), nil}
	var parts []*Part
	holes := 0
	for i := 0; i+1 < len(cuts); i++ {
		p := mergeKeyRange(t, srcs, opts, 4096, cuts[i], cuts[i+1])
		if shared, own := sharedBlocks(t, p, "did"); shared == 0 || own != 0 {
			t.Fatalf("range %d stores did as codes in %d blocks and otherwise in %d", i, shared, own)
		}
		d := checkDictionary(t, p, "did")
		holes += d.Len() - d.Entries()
		parts = append(parts, p)
	}
	holdRows(t, parts, docs...)
	if holes == 0 {
		t.Fatal("no range left a code without a string, so the test does not read such dictionaries")
	}
	// A merge of the ranges reads dictionaries whose codes lack strings.
	whole := mergeKeyRange(t, parts, opts, 4096, nil, nil)
	holdRows(t, []*Part{whole}, docs...)
	if d := checkDictionary(t, whole, "did"); d.Len() != d.Entries() {
		t.Fatalf("the merge of whole parts left %d codes without a string", d.Len()-d.Entries())
	}
}

func TestMergeCopiesBlocksOfSharedColumns(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	// Parts whose keys follow one another: their blocks are copied. A
	// block is not when the merge shares a column that the block does not,
	// so the second account, which a part holds too seldom to share it, is
	// left out.
	var srcs []*Part
	var docs [][]string
	for i := range 3 {
		d := keyedDocs(int64(i+1), 12000, 400, 1200)
		for j := range d {
			d[j] = strings.Replace(d[j], `"k":"key`, fmt.Sprintf(`"k":"part%d-key`, i), 1)
			if at := strings.Index(d[j], `,"other"`); at >= 0 {
				d[j] = d[j][:at] + "}"
			}
		}
		docs = append(docs, d)
		srcs = append(srcs, plannedPart(t, d, 2048, opts))
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	if err := Merge(w, srcs, 2048); err != nil {
		t.Fatal(err)
	}
	copied := w.copied
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if copied == 0 {
		t.Fatal("no block was copied, so the test does not cover copies")
	}
	merged, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	holdRows(t, []*Part{merged}, docs...)
	if shared, own := sharedBlocks(t, merged, "did"); shared == 0 || own != 0 {
		t.Fatalf("the merged part stores did as codes in %d blocks and otherwise in %d", shared, own)
	}
	checkDictionary(t, merged, "did")
}

func TestMergeIntoAWriterThatDoesNotPack(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	a, b := keyedDocs(1, 12000, 400, 1200), keyedDocs(2, 12000, 400, 1200)
	srcs := []*Part{plannedPart(t, a, 2048, opts), plannedPart(t, b, 2048, opts)}
	plain := opts
	plain.NoPacking = true
	merged := mergeKeyRange(t, srcs, plain, 4096, nil, nil)
	holdRows(t, []*Part{merged}, a, b)
	if shared, _ := sharedBlocks(t, merged, "did"); shared != 0 {
		t.Fatal("a writer that does not pack shares a column")
	}
}

func TestMergeIntoAWriterWithoutDictionary(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	plain := opts
	plain.Dictionary = false
	// Parts with dictionaries, and parts without one of rows whose accounts
	// repeat enough for a merge to share them.
	for name, write := range map[string]func(docs []string) *Part{
		"parts with dictionaries": func(docs []string) *Part { return plannedPart(t, docs, 2048, opts) },
		"parts without":           func(docs []string) *Part { return batchPart(t, docs, 2048, plain, true) },
	} {
		t.Run(name, func(t *testing.T) {
			var srcs []*Part
			var docs [][]string
			for i := range 4 {
				d := keyedDocs(int64(i+1), 12000, 400, 1200)
				docs = append(docs, d)
				srcs = append(srcs, write(d))
			}
			merged := mergeKeyRange(t, srcs, plain, 4096, nil, nil)
			holdRows(t, []*Part{merged}, docs...)
			if merged.Shares() {
				t.Fatal("a writer whose options ask for no dictionary merged one")
			}
			for _, path := range []string{"did", "other"} {
				if shared, _ := sharedBlocks(t, merged, path); shared != 0 {
					t.Fatalf("%d blocks of the merged part store %s as codes", shared, path)
				}
			}
		})
	}
}

func TestPlanOutlivesItsMerge(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	var srcs, others []*Part
	for i := range 3 {
		srcs = append(srcs, plannedPart(t, keyedDocs(int64(i+1), 12000, 400, 1200), 2048, opts))
		others = append(others, plannedPart(t, keyedDocs(int64(i+11), 12000, 400, 900), 2048, opts))
	}
	lo, hi := AppendKeyString(nil, []byte("key0100")), AppendKeyString(nil, []byte("key0250"))
	want := mergeKeyRange(t, srcs, opts, 4096, lo, hi)
	// The writer is closed after other merges took the buffers of its
	// merge, which it must not read then.
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	if err := MergeRange(w, srcs, 4096, lo, hi); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		mergeKeyRange(t, others, opts, 4096, AppendKeyString(nil, []byte("key0050")), AppendKeyString(nil, []byte("key0300")))
		mergeKeyRange(t, append(others[:1:1], srcs[2]), opts, 4096, nil, hi)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := readAll(t, want)
	holdRows(t, []*Part{got}, rows)
	checkDictionary(t, got, "did")
	if !bytes.Equal(got.data, want.data) {
		t.Fatal("the part closed after other merges differs from the one closed at once")
	}
}

func TestCopiedBlocksTakeCodesForTheStringsTheyStored(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	// Parts whose keys follow one another, each with too few second
	// accounts to share them, and with a column of one value a block.
	var srcs []*Part
	var docs [][]string
	for i := range 4 {
		d := keyedDocs(int64(i+1), 12000, 400, 1200)
		for j := range d {
			d[j] = strings.Replace(d[j], `"k":"key`, fmt.Sprintf(`"k":"part%d-key`, i), 1)
		}
		docs = append(docs, d)
		p := plannedPart(t, d, 2048, opts)
		if shared, own := sharedBlocks(t, p, "other"); shared != 0 || own == 0 {
			t.Fatalf("part %d stores the second account as codes in %d blocks and otherwise in %d", i, shared, own)
		}
		srcs = append(srcs, p)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	if err := Merge(w, srcs, 2048); err != nil {
		t.Fatal(err)
	}
	copied := w.copied
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	merged, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if copied < merged.NumBlocks()/2 {
		t.Fatalf("%d of %d blocks were copied; the test expects most", copied, merged.NumBlocks())
	}
	holdRows(t, []*Part{merged}, docs...)
	for _, path := range []string{"did", "other"} {
		if shared, own := sharedBlocks(t, merged, path); shared == 0 || own != 0 {
			t.Fatalf("the merged part stores %s as codes in %d blocks and otherwise in %d", path, shared, own)
		}
		checkDictionary(t, merged, path)
	}
	// The directories of the copied blocks hold nothing of the forms that
	// the columns had.
	var u Usage
	if err := merged.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"directories.unaccounted", "blocks.unaccounted", "footer.unparsed"} {
		if u.Regions[name] != 0 {
			t.Errorf("region %s holds %d bytes", name, u.Regions[name])
		}
	}
	// A merge of the merged part reads the copies.
	again := mergeKeyRange(t, []*Part{merged}, opts, 4096, nil, nil)
	holdRows(t, []*Part{again}, docs...)
}

func TestMergeLeavesAColumnAloneThatWasNotWorthSharing(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	// A tenth of the accounts repeat: more than the merge takes for none,
	// and fewer than a dictionary needs to pay.
	docs := func(seed int64) []string {
		r := rand.New(rand.NewSource(seed))
		out := make([]string, 9000)
		for i := range out {
			n := int(seed)*1_000_000 + i
			if r.Intn(10) == 0 {
				n = r.Intn(400)
			}
			out[i] = fmt.Sprintf(`{"k":"key%04d","id":"%s"}`, r.Intn(300), account(n))
		}

		return out
	}
	var srcs []*Part
	for i := range 3 {
		srcs = append(srcs, plannedPart(t, docs(int64(i+1)), 2048, opts))
	}
	merged := mergeKeyRange(t, srcs, opts, 4096, nil, nil)
	id, _ := merged.PathID("id")
	if shared, _ := sharedBlocks(t, merged, "id"); shared != 0 {
		t.Fatal("the merge shares a column of which a tenth repeats")
	}
	if merged.tried[id] != 27000 {
		t.Fatalf("the part says the column was tried at %d values, want 27000", merged.tried[id])
	}
	// A merge with as much again reads no string of the column to find out
	// the same, and one with more than twice as much looks again.
	more := plannedPart(t, docs(7), 2048, opts)
	again := mergeKeyRange(t, []*Part{merged, more}, opts, 4096, nil, nil)
	if id, _ := again.PathID("id"); again.tried[id] != 27000 {
		t.Fatalf("the second part says the column was tried at %d values, want 27000", again.tried[id])
	}
	var most []*Part
	for i := range 4 {
		most = append(most, plannedPart(t, docs(int64(i+11)), 2048, opts))
	}
	third := mergeKeyRange(t, append(most, again), opts, 4096, nil, nil)
	if id, _ := third.PathID("id"); third.tried[id] != 72000 {
		t.Fatalf("the third part says the column was tried at %d values, want 72000", third.tried[id])
	}
}

// A merge that copies a block and keeps an indexed column of it as codes of
// the part's dictionary checks the chunk without the index of its words,
// also once the checks of the sources were reset after the plan.
func TestMergeRecodesIndexedColumnsOfCopiedBlocks(t *testing.T) {
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	var srcs []*Part
	var docs [][]string
	for i := range 6 {
		// Too few rows a part for its accounts to repeat, and enough in all;
		// keys of their own, so that the merge copies the blocks.
		d := keyedDocs(int64(i+1), 5000, 300, 20000)
		for j := range d {
			d[j] = strings.Replace(d[j], `"k":"key`, fmt.Sprintf(`"k":"part%d-key`, i), 1)
		}
		docs = append(docs, d)
		p := plannedPart(t, d, 2048, opts)
		if shared, _ := sharedBlocks(t, p, "did"); shared != 0 || indexedBlocks(t, p, "did") == 0 {
			t.Fatalf("part %d stores did as codes in %d blocks and indexes it in %d", i, shared, indexedBlocks(t, p, "did"))
		}
		srcs = append(srcs, p)
	}
	afterSharedPlan = func() {
		for _, p := range srcs {
			p.Recheck()
		}
	}
	defer func() { afterSharedPlan = nil }()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	if err := Merge(w, srcs, 2048); err != nil {
		t.Fatal(err)
	}
	copied := w.copied
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	merged, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if shared, _ := sharedBlocks(t, merged, "did"); copied == 0 || shared == 0 {
		t.Fatalf("%d blocks copied, %d store did as codes: the test covers no recoded copy", copied, shared)
	}
	holdRows(t, []*Part{merged}, docs...)
	checkDictionary(t, merged, "did")
}

// indexedBlocks returns the number of blocks of p whose column at path has
// an index of its words.
func indexedBlocks(t testing.TB, p *Part, path string) int {
	t.Helper()
	id, ok := p.PathID(path)
	if !ok {
		return 0
	}
	n := 0
	var b Block
	for k := 0; k < p.NumBlocks(); k++ {
		if err := p.OpenBlock(k, &b); err != nil {
			t.Fatal(err)
		}
		if ref, ok := b.Column(id, vec.KindString); ok && ref.index > 0 {
			n++
		}
	}

	return n
}

func TestMergeDictionaryBudget(t *testing.T) {
	t.Parallel()
	docs := keyedDocs(1, 12000, 400, 1200)
	limit := new(dictionaryLimit)
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true, DictionaryBudget: limit}
	plain := batchPart(t, docs, 2048, opts, false)
	shared := plannedPart(t, docs, 2048, opts)
	checkDictionary(t, shared, "did")

	// Exhaustion must allow the next merge to try the same path again.
	for _, p := range []*Part{plain, shared} {
		got := mergeKeyRange(t, []*Part{p}, opts, 2048, nil, nil)
		holdRows(t, []*Part{got}, docs)
		id, _ := got.PathID("did")
		if _, ok := got.Dictionary(id); ok || got.tried[id] != 0 {
			t.Fatal("a merge without memory shared did or marked it not worth sharing")
		}
	}
	limit.limit.Store(256 << 20)
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	if err := Merge(w, []*Part{plain, shared}, 2048); err != nil {
		t.Fatal(err)
	}
	if held := limit.held.Load(); held < 4*int64(len(docs)) {
		t.Fatalf("plan held %d bytes before Close, less than the gathered codes", held)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if held := limit.held.Load(); held != 0 {
		t.Fatalf("plan held %d bytes after Close", held)
	}
	out, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	checkDictionary(t, out, "did")
	holdRows(t, []*Part{out}, docs, docs)

	reader, failed := io.Pipe()
	reader.Close()
	defer failed.Close()
	w.Reset(failed, opts)
	if err := Merge(w, []*Part{plain, shared}, 2048); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("merge with failed output: %v", err)
	}
	if held := limit.held.Load(); held != 0 {
		t.Fatalf("plan held %d bytes after a write failure", held)
	}
}

func TestValueSetReservesBeforeGrowth(t *testing.T) {
	t.Parallel()
	var set valueSet
	var limit dictionaryLimit
	limit.limit.Store(1 << 20)
	r := mergeReservation{budget: &limit}
	if !set.reserve(128, 4096, &r) {
		t.Fatal("first allocation failed")
	}
	before := set.retained()
	// The larger data buffer fits only after the old one is freed.
	limit.limit.Store(int64(before + 8192 - 4096))
	if set.reserve(128, 8192, &r) || set.retained() != before || limit.held.Load() != int64(before) {
		t.Fatal("unbudgeted growth or leaked reservation")
	}
	limit.limit.Store(int64(before + 8192))
	if !set.reserve(128, 8192, &r) || limit.held.Load() != int64(set.retained()) {
		t.Fatal("replacement did not return the old allocation")
	}
}

func TestMergeSharesBlockDictIdentifiersBelowMinFlatValue(t *testing.T) {
	t.Parallel()
	// Four one-block flushes of 12,500 rows (50,000 rows total) over 2,000
	// 32-byte account identifiers: each flush stays in one block (so flush
	// creates no part dictionary) and block dictionaries store did under
	// minFlatValue (4) bytes per value.
	flushOpts := Options{Ordered: true, Dictionary: true, NoWordIndex: true}
	var srcs []*Part
	var docs [][]string
	var srcDidBytes uint64
	for partIdx := range 4 {
		r := rand.New(rand.NewSource(int64(100 + partIdx)))
		d := make([]string, 12500)
		for i := range d {
			d[i] = fmt.Sprintf(`{"did":"%s","level":"%s","ts":"%d"}`,
				account(r.Intn(2000)), []string{"info", "warn", "error", "debug"}[r.Intn(4)], 1732206349000000+int64(partIdx*12500+i)*200)
		}
		docs = append(docs, d)
		p := plannedPart(t, d, 16384, flushOpts)
		if p.NumBlocks() != 1 {
			t.Fatalf("part %d has %d blocks, want 1", partIdx, p.NumBlocks())
		}
		if shared, own := sharedBlocks(t, p, "did"); shared != 0 || own != 1 {
			t.Fatalf("part %d stores did as codes in %d blocks and otherwise in %d", partIdx, shared, own)
		}
		id, ok := p.PathID("did")
		if !ok {
			t.Fatal("did path missing")
		}
		var b Block
		if err := p.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		ref, ok := b.Column(id, vec.KindString)
		if !ok || ref.enc != encDict {
			t.Fatalf("part %d did enc = %d, want encDict", partIdx, ref.enc)
		}
		srcDidBytes += uint64(ref.length) + uint64(ref.index)
		srcs = append(srcs, p)
	}
	if srcDidBytes >= minFlatValue*50000 {
		t.Fatalf("source did bytes = %d (%.2f B/val), want < %d so test exercises block-dict path",
			srcDidBytes, float64(srcDidBytes)/50000, minFlatValue*50000)
	}

	for _, noWordIndex := range []bool{false, true} {
		t.Run(fmt.Sprintf("noWordIndex=%v", noWordIndex), func(t *testing.T) {
			mergeOpts := Options{Ordered: true, Dictionary: true, NoWordIndex: noWordIndex}
			merged := mergeKeyRange(t, srcs, mergeOpts, 16384, nil, nil)
			holdRows(t, []*Part{merged}, docs...)

			if shared, own := sharedBlocks(t, merged, "did"); shared == 0 || own != 0 {
				t.Fatalf("merged stores did as codes in %d blocks and otherwise in %d", shared, own)
			}
			d := checkDictionary(t, merged, "did")
			if d.Entries() != 2000 {
				t.Fatalf("did dictionary has %d entries, want 2000", d.Entries())
			}

			var u Usage
			if err := merged.AddUsage(&u, nil); err != nil {
				t.Fatal(err)
			}
			col := u.Columns[ColumnKey{Path: "did", Kind: vec.KindString}]
			gotDidBytes := uint64(col.ChunkBytes) + uint64(col.Dictionary.Bytes)
			if gotDidBytes >= srcDidBytes {
				t.Fatalf("shared did bytes = %d >= source encDict bytes = %d", gotDidBytes, srcDidBytes)
			}

			// Low-cardinality block-dict and timed columns must stay unshared
			// and must not even be sampled into tried.
			for _, skip := range []string{"level", "ts"} {
				if shared, _ := sharedBlocks(t, merged, skip); shared != 0 {
					t.Fatalf("merged unexpectedly shared %s in %d blocks", skip, shared)
				}
				if id, ok := merged.PathID(skip); ok && merged.tried[id] != 0 {
					t.Fatalf("merged wasted work trying %s (tried=%d)", skip, merged.tried[id])
				}
			}
		})
	}
}

func TestMergeSharesSparseBlockDictIdentifiers(t *testing.T) {
	t.Parallel()
	// Sparse column (~50% present) of 1,000 32-byte identifiers across 6
	// single-block flushes: inline presence must be excluded from ref.head
	// without preventing a part dictionary when block dictionaries dominate.
	flushOpts := Options{Ordered: true, Dictionary: true, NoWordIndex: true}
	var srcs []*Part
	var docs [][]string
	var srcBytes, srcValues uint64
	for partIdx := range 6 {
		r := rand.New(rand.NewSource(int64(200 + partIdx)))
		d := make([]string, 16000)
		for i := range d {
			if i%2 == 0 {
				d[i] = fmt.Sprintf(`{"seq":%d,"acct":"%s"}`, partIdx*16000+i, account(r.Intn(1000)))
			} else {
				d[i] = fmt.Sprintf(`{"seq":%d}`, partIdx*16000+i)
			}
		}
		docs = append(docs, d)
		p := plannedPart(t, d, 16384, flushOpts)
		if shared, _ := sharedBlocks(t, p, "acct"); shared != 0 {
			t.Fatalf("part %d unexpectedly shared acct", partIdx)
		}
		id, _ := p.PathID("acct")
		var b Block
		if err := p.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		ref, ok := b.Column(id, vec.KindString)
		if !ok || ref.enc != encDict || ref.flags&flagSparse == 0 {
			t.Fatalf("part %d acct: ok=%v enc=%d flags=%d, want sparse encDict", partIdx, ok, ref.enc, ref.flags)
		}
		srcBytes += uint64(ref.length) + uint64(ref.index)
		srcValues += uint64(ref.Count)
		srcs = append(srcs, p)
	}
	if srcBytes >= minFlatValue*srcValues {
		t.Fatalf("sparse acct bytes = %d (%.2f B/val), want < %d", srcBytes, float64(srcBytes)/float64(srcValues), minFlatValue*srcValues)
	}
	merged := mergeKeyRange(t, srcs, Options{Ordered: true, Dictionary: true}, 16384, nil, nil)
	holdRows(t, []*Part{merged}, docs...)
	if shared, own := sharedBlocks(t, merged, "acct"); shared == 0 || own != 0 {
		t.Fatalf("merged stores sparse acct as codes in %d blocks and otherwise in %d", shared, own)
	}
	checkDictionary(t, merged, "acct")
}

func TestPathShareWorthTryingAndPromising(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		sh   pathShare
		want bool
	}{
		{
			name: "too_few_values",
			sh:   pathShare{ownValues: minSharedValues - 1, ownBytes: 200 << 10, ownDictHead: 150 << 10, ownDictMax: 30 << 10},
			want: false,
		},
		{
			name: "issue_226_2000_accounts_50k_rows",
			sh:   pathShare{ownValues: 50000, ownBytes: 184409, ownDictHead: 115000, ownDictMax: 30000},
			want: true,
		},
		{
			name: "low_card_encDict_rejected",
			sh:   pathShare{ownValues: 500000, ownBytes: 250000, ownDictHead: 8000, ownDictMax: 250},
			want: false,
		},
		{
			name: "single_block_encDict_rejected",
			sh:   pathShare{ownValues: 16384, ownBytes: 52528, ownDictHead: 30000, ownDictMax: 30000},
			want: false,
		},
		{
			name: "timed_below_minFlatValue_rejected",
			sh:   pathShare{ownValues: 200000, ownBytes: 360000},
			want: false,
		},
		{
			name: "tiny_dict_savings_below_floor_rejected",
			sh:   pathShare{ownValues: 8192, ownBytes: 24000, ownDictHead: 16000, ownDictMax: 2000},
			want: false,
		},
		{
			name: "mixed_encDict_and_encFlat_below_4B_admitted",
			sh:   pathShare{ownValues: 19384, ownBytes: 65500, ownDictHead: 15000, ownDictMax: 15000, ownFlatGain: 27000},
			want: true,
		},
		{
			name: "flat_above_minFlatValue_admitted",
			sh:   pathShare{ownValues: 20000, ownBytes: 100000},
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.sh.worthTrying(); got != tc.want {
				t.Fatalf("worthTrying(%+v) = %v, want %v", tc.sh, got, tc.want)
			}
		})
	}

	// Verify promising() uses projected distinct code width rather than
	// bits.Len64(ownValues) so 2,000 long identifiers across 1M rows pass
	// without falling back to the 2-pass residual sketch.
	sp := &sharedPlan{}
	sp.layout.bits = 120 // 15 bytes/entry (32-byte base32 DIDs)
	sh := &pathShare{
		ownValues: 1_000_000,
		ownBytes:  3_204_208, // 3.20 B/val (61 blocks x 52.5 KiB)
	}
	seen := [][2]uint64{
		{16384, 2000},
		{32768, 2000},
		{49152, 2000},
		{65536, 2000},
	}
	if !sp.promising(sh, seen) {
		t.Fatal("promising() rejected 2,000 32-byte identifiers across 1M rows")
	}
}
