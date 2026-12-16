package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const presenceBlockRows = 4096

// presenceDocs returns the events of two blocks of presenceBlockRows rows: a,
// b and c and the extra columns x0, x1 and so on hold values in one row of
// three, d in one of five, e and f in all rows but one of ninety-seven, g in
// the rows of a in the first block and in others in the second, and h and i
// in five rows of each block.
func presenceDocs(extra int) []string {
	docs := make([]string, 2*presenceBlockRows)
	for row := range docs {
		in, second := row%presenceBlockRows, row >= presenceBlockRows
		var members []string
		members = append(members, fmt.Sprintf(`"n":%d`, row))
		if row%3 == 0 {
			members = append(members, fmt.Sprintf(`"a":"a%d"`, row%50), fmt.Sprintf(`"b":%d`, row), fmt.Sprintf(`"c":"%016x"`, uint64(row)*0x9e3779b97f4a7c15))
			for k := range extra {
				members = append(members, fmt.Sprintf(`"x%d":"v%d"`, k, row%7))
			}
		}
		if row%5 == 0 {
			members = append(members, fmt.Sprintf(`"d":"d%d"`, row%11))
		}
		if row%97 != 3 {
			members = append(members, fmt.Sprintf(`"e":"e%d"`, row%13), fmt.Sprintf(`"f":%d`, row%17))
		}
		if !second && row%3 == 0 || second && row%3 == 1 {
			members = append(members, fmt.Sprintf(`"g":"g%d"`, row%9))
		}
		if slices.Contains([]int{7, 100, 1000, 2000, 3000}, in) {
			members = append(members, fmt.Sprintf(`"h":"h%d"`, row), fmt.Sprintf(`"i":%d`, row))
		}
		docs[row] = "{" + strings.Join(members, ",") + "}"
	}

	return docs
}

// presenceUsage returns the usage of p with the sections of every column.
func presenceUsage(t testing.TB, p *Part) *Usage {
	t.Helper()
	u := &Usage{}
	if err := p.AddUsage(u, func(string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"blocks.unaccounted", "directories.unaccounted", "footer.unparsed"} {
		if u.Regions[name] != 0 {
			t.Fatalf("region %s holds %d bytes", name, u.Regions[name])
		}
	}

	return u
}

// presenceBytes returns what the presence of the columns of u takes in all.
func presenceBytes(u *Usage) int64 {
	n := u.Regions["presence.shared"]
	for _, c := range u.Columns {
		for name, a := range c.Sections {
			if strings.HasPrefix(name, "presence.") {
				n += a.Bytes
			}
		}
	}

	return n
}

// referringBlocks returns the blocks of p in which the column at path of
// kind refers to a presence section that it shares with other columns.
func referringBlocks(t testing.TB, p *Part, path string, kind vec.Kind) int {
	t.Helper()
	id, ok := p.PathID(path)
	if !ok {
		return 0
	}
	var b Block
	n := 0
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		if ref, ok := b.Column(id, kind); ok && ref.flags&flagSharedPresence != 0 {
			n++
		}
	}

	return n
}

// TestColumnsInTheSameRowsShareOnePresence requires the sparse columns of a
// block that hold values in the same rows to keep one copy of their
// presence, each further column taking only a reference to it, and every
// read of them to give what the events hold: whole, for a few rows, the
// presence alone and the rows of a value.
func TestColumnsInTheSameRowsShareOnePresence(t *testing.T) {
	t.Parallel()
	docs := presenceDocs(0)
	p := buildPart(t, docs, presenceBlockRows, Options{})
	got, _ := readAll(t, p)
	for i := range docs {
		if !sameJSON(t, got[i], docs[i]) {
			t.Fatalf("row %d is %s, want %s", i, got[i], docs[i])
		}
	}
	u := presenceUsage(t, p)
	if u.Regions["presence.shared"] == 0 {
		t.Fatal("no presence section is shared")
	}
	for _, c := range []struct {
		path   string
		kind   vec.Kind
		blocks int
	}{
		{"a", vec.KindString, 2}, {"b", vec.KindInt, 2}, {"c", vec.KindString, 2},
		{"e", vec.KindString, 2}, {"f", vec.KindInt, 2},
		{"g", vec.KindString, 1}, {"d", vec.KindString, 0},
	} {
		if n := referringBlocks(t, p, c.path, c.kind); n != c.blocks {
			t.Errorf("%s shares its presence in %d blocks, want %d", c.path, n, c.blocks)
		}
	}
	// Each column more that holds values in the rows of a takes only a
	// directory reference and no inline presence bytes.
	wide := presenceUsage(t, buildPart(t, presenceDocs(16), presenceBlockRows, Options{}))
	if more := presenceBytes(wide) - presenceBytes(u); more != 0 {
		t.Errorf("16 more columns in the rows of a take %d bytes of presence more", more)
	}

	c, _ := p.PathID("c")
	var b Block
	var col, picked, present vec.Column
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		ref, _ := b.Column(c, vec.KindString)
		if err := b.Decode(ref, &col); err != nil {
			t.Fatal(err)
		}
		if err := b.DecodePresence(ref, &present); err != nil {
			t.Fatal(err)
		}
		rows := []uint32{0, 1, 2, 3, 999, 3000, 4095}
		if err := b.DecodeRows(ref, rows, &picked); err != nil {
			t.Fatal(err)
		}
		for row := 0; row < b.Rows; row++ {
			if col.IsValid(row) != ((i*presenceBlockRows+row)%3 == 0) || present.IsValid(row) != col.IsValid(row) {
				t.Fatalf("block %d row %d: valid %v, presence %v", i, row, col.IsValid(row), present.IsValid(row))
			}
		}
		for _, row := range rows {
			r := int(row)
			if picked.IsValid(r) != col.IsValid(r) || col.IsValid(r) && !bytes.Equal(picked.Bytes(r), col.Bytes(r)) {
				t.Fatalf("block %d row %d of the rows picked is %q, want %q", i, r, picked.Bytes(r), col.Bytes(r))
			}
		}
		at := 999
		for !col.IsValid(at) {
			at++
		}
		want := col.Bytes(at)
		found, searched, err := b.FindEqual(ref, want, nil)
		if err != nil || !searched || !slices.Equal(found, []uint32{uint32(at)}) {
			t.Fatalf("block %d: %q found in rows %v, want %d (searched %v, %v)", i, want, found, at, searched, err)
		}
	}
}

// TestDamagedSharedPresenceIsCaught requires a read of every column whose
// presence lies in a section ahead of the chunks to fail when a byte of that
// section is damaged, and no read to give other rows.
func TestDamagedSharedPresenceIsCaught(t *testing.T) {
	t.Parallel()
	docs := presenceDocs(0)
	var good []byte
	{
		p := buildPart(t, docs, presenceBlockRows, Options{})
		good = p.data
	}
	p, err := Open(good)
	if err != nil {
		t.Fatal(err)
	}
	start := binary.LittleEndian.Uint64(p.index[20:])
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	lead := len(b.data)
	for _, ref := range b.Columns() {
		lead = min(lead, int(ref.off))
	}
	if lead == 0 {
		t.Fatal("the first block shares no presence")
	}
	a, _ := p.PathID("a")
	for at := 0; at < lead; at++ {
		data := bytes.Clone(good)
		data[int(start)+at] ^= 0x10
		damaged, err := Open(data)
		if err != nil {
			t.Fatal(err)
		}
		if err := damaged.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		failed := false
		for _, ref := range b.Columns() {
			var col vec.Column
			err := b.Decode(&ref, &col)
			if err != nil && err != ErrCorrupt {
				t.Fatalf("byte %d: %v", at, err)
			}
			failed = failed || err != nil
			if ref.PathID == a && err == nil {
				for row := 0; row < b.Rows; row++ {
					if col.IsValid(row) != (row%3 == 0) {
						t.Fatalf("byte %d damaged: row %d of a reads as valid %v", at, row, col.IsValid(row))
					}
				}
			}
		}
		if !failed {
			t.Fatalf("byte %d of the shared presence damaged and every column read", at)
		}
	}
}

// presenceSources returns n sources whose services do not overlap, in
// which x, y and z hold values in one event of three, and w in one of four.
func presenceSources(t testing.TB, n, rows, blockRows int) []*Part {
	t.Helper()
	var srcs []*Part
	for src := 0; src < n; src++ {
		docs := make([]string, rows)
		times := make([]int64, rows)
		for seq := range docs {
			doc := fmt.Sprintf(`{"svc":"%c%02d","level":%d,"src":%d,"seq":%d`, 'a'+src, seq%20, seq%6, src, seq)
			if seq%3 == 0 {
				doc += fmt.Sprintf(`,"x":"x%d","y":"y%d","z":%d`, seq%10, seq%7, seq)
			}
			if seq%4 == 0 {
				doc += fmt.Sprintf(`,"w":"w%d"`, seq%5)
			}
			docs[seq], times[seq] = doc+"}", int64(seq%1000)
		}
		srcs = append(srcs, orderedBlocks(t, docs, times, blockRows))
	}

	return srcs
}

// TestMergesKeepSharedPresence requires a merge that copies blocks whose
// columns share their presence, and one that encodes them again, to give
// the rows a merge into another codec gives, with the presence shared.
func TestMergesKeepSharedPresence(t *testing.T) {
	t.Parallel()
	const blockRows = 1024
	srcs := presenceSources(t, 3, 3000, blockRows)
	blocks := 0
	for _, p := range srcs {
		blocks += p.NumBlocks()
	}
	want := encodedAgain(t, srcs, blockRows, nil, nil)
	copied := mergeWith(t, srcs, blockRows, nil, nil, Options{})
	if n := copiedBlocks(t, copied); n != blocks {
		t.Fatalf("%d of %d blocks copied", n, blocks)
	}
	again := mergeWith(t, srcs, blockRows, nil, nil, Options{Stored: func(*Part) bool { return false }})
	if n := copiedBlocks(t, again); n != 0 {
		t.Fatalf("%d blocks copied into a part that takes none", n)
	}
	for name, p := range map[string]*Part{"copied": copied, "encoded again": again} {
		sameRows(t, p, want)
		_ = presenceUsage(t, p)
		for _, path := range []string{"x", "y"} {
			if n := referringBlocks(t, p, path, vec.KindString); n != p.NumBlocks() {
				t.Errorf("%s: %s shares its presence in %d of %d blocks", name, path, n, p.NumBlocks())
			}
		}
	}
}

// TestCopiesThatRecodeAColumnKeepSharedPresence requires a merge that copies
// blocks and turns the strings of a column into codes of a part dictionary
// to keep the presence that the column shares with another readable.
func TestCopiesThatRecodeAColumnKeepSharedPresence(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	var srcs []*Part
	var docs [][]string
	for i := range 4 {
		d := keyedDocs(int64(i+1), 12000, 400, 1200)
		for j := range d {
			d[j] = strings.Replace(d[j], `"k":"key`, fmt.Sprintf(`"k":"part%d-key`, i), 1)
			if strings.Contains(d[j], `"other"`) {
				d[j] = strings.TrimSuffix(d[j], "}") + fmt.Sprintf(`,"along":%d}`, j)
			}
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
	if shared, own := sharedBlocks(t, merged, "other"); shared == 0 || own != 0 {
		t.Fatalf("the merged part stores the second account as codes in %d blocks and otherwise in %d", shared, own)
	}
	holdRows(t, []*Part{merged}, docs...)
	_ = presenceUsage(t, merged)
	if n := referringBlocks(t, merged, "along", vec.KindInt); n != merged.NumBlocks() {
		t.Fatalf("along shares its presence in %d of %d blocks", n, merged.NumBlocks())
	}
	again := mergeKeyRange(t, []*Part{merged}, opts, 4096, nil, nil)
	holdRows(t, []*Part{again}, docs...)
}
