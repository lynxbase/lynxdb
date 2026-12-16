package part

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TestDictionaryEntriesAreReadWithoutTheCodes requires that the distinct
// values of a dictionary column come from the dictionary's bytes alone,
// checked and asked for ahead, and equal the values of its rows; it logs
// the bytes per block that this reads against the whole chunk.
func TestDictionaryEntriesAreReadWithoutTheCodes(t *testing.T) {
	t.Parallel()
	count := 1 << 17
	if raceDetector {
		count = 3 << 15
	}
	for _, users := range []int{1024, 4096, 8192} {
		g := benchdata.New(1, users)
		all := shred.NewBatch(shred.Options{TimeField: "time_us"})
		if errs, _ := all.AddNDJSON(g.Append(nil, count), 0, shred.Intake{}, nil); len(errs) > 0 {
			t.Fatal(errs[0])
		}
		all.SortBy(blueskyKey)
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: blueskyKey})
		block := shred.NewBatch(shred.Options{})
		for from := 0; from < all.Rows; from += 16384 {
			block.Reset()
			all.CopyRows(block, from, min(from+16384, all.Rows))
			if err := w.WriteBatch(block); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		var asked [][2]int
		p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, n}) })
		id, _ := p.PathID("did")
		var blk Block
		var entries, rows vec.Column
		dicts, whole, head, wholePages, headPages, dir := 0, 0, 0, 0, 0, 0
		for i := 0; i < p.NumBlocks(); i++ {
			if err := p.OpenBlock(i, &blk); err != nil {
				t.Fatal(err)
			}
			ref, ok := blk.Column(id, vec.KindString)
			if !ok || ref.enc != encDict {
				continue
			}
			asked = asked[:0]
			if listed, err := blk.DecodeEntries(ref, &entries); err != nil || !listed {
				t.Fatalf("users %d, block %d: entries of a dictionary column: %v, %v", users, i, listed, err)
			}
			start := blk.start + int(ref.off)
			for _, a := range asked {
				if a[0] < start || a[0]+a[1] > start+int(ref.head) {
					t.Fatalf("users %d, block %d: asked for bytes %d to %d, the dictionary is %d to %d", users, i, a[0], a[0]+a[1], start, start+int(ref.head))
				}
			}
			if ref.head >= ref.length {
				t.Fatalf("users %d, block %d: the dictionary takes %d of the chunk's %d bytes", users, i, ref.head, ref.length)
			}
			if err := blk.Decode(ref, &rows); err != nil {
				t.Fatal(err)
			}
			values := map[string]bool{}
			for r := 0; r < blk.Rows; r++ {
				values[string(rows.Bytes(r))] = true
			}
			var listed []string
			for e := 0; e < entries.Rows; e++ {
				listed = append(listed, string(entries.Bytes(e)))
				if !values[listed[e]] || (e > 0 && listed[e] <= listed[e-1]) {
					t.Fatalf("users %d, block %d: entry %d is not the next value the rows hold", users, i, e)
				}
			}
			if len(listed) != len(values) {
				t.Fatalf("users %d, block %d: %d entries, the rows hold %d values", users, i, len(listed), len(values))
			}
			dicts++
			whole += int(ref.length)
			head += int(ref.head)
			// A cold read brings in whole pages.
			pages := func(from, to int) int { return (to+4095)/4096 - from/4096 }
			wholePages += pages(start, start+int(ref.length))
			headPages += pages(start, start+int(ref.head))
			dir += len(blk.dir) + len(blk.stats)
		}
		if dicts == 0 {
			t.Fatalf("users %d: no block holds did as a dictionary", users)
		}
		t.Logf("users %d: %d of %d blocks hold did as a dictionary; per block the chunk is %d bytes in %.1f pages, the dictionary %d bytes (%.0f%%) in %.1f pages, the directory %d bytes",
			users, dicts, p.NumBlocks(), whole/dicts, float64(wholePages)/float64(dicts), head/dicts, 100*float64(head)/float64(whole),
			float64(headPages)/float64(dicts), dir/dicts)
	}
}

// TestDamageToADictionaryOrItsCodesIsFound requires that a byte changed in
// the codes of a dictionary column fails the decode of its rows and not the
// read of its entries, and one changed in the dictionary fails both.
func TestDamageToADictionaryOrItsCodesIsFound(t *testing.T) {
	t.Parallel()
	g := benchdata.New(1, 1024)
	all := shred.NewBatch(shred.Options{TimeField: "time_us"})
	all.AddNDJSON(g.Append(nil, 16384), 0, shred.Intake{}, nil)
	all.SortBy(blueskyKey)
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true, SortKey: blueskyKey})
	if err := w.WriteBatch(all); err != nil || w.Close() != nil {
		t.Fatal("write failed")
	}
	clean, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var blk Block
	if err := clean.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	id, _ := clean.PathID("did")
	ref, ok := blk.Column(id, vec.KindString)
	if !ok || ref.enc != encDict {
		t.Fatal("did is not a dictionary")
	}
	start := blk.start + int(ref.off)
	for _, c := range []struct {
		name    string
		at      int
		entries bool
	}{{"codes", start + int(ref.length) - 1, true}, {"dictionary", start + int(ref.head) - 1, false}} {
		data := bytes.Clone(buf.Bytes())
		data[c.at] ^= 0x40
		p, err := Open(data)
		if err != nil {
			t.Fatal(err)
		}
		var b Block
		var col vec.Column
		if err := p.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		r, _ := b.Column(id, vec.KindString)
		if _, err := b.DecodeEntries(r, &col); (err == nil) != c.entries {
			t.Fatalf("damaged %s: entries read with %v", c.name, err)
		}
		if err := b.Decode(r, &col); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("damaged %s: rows decoded with %v", c.name, err)
		}
	}
}

// TestDecodeCodesUnpagedDictionary verifies DecodeCodes on unpaged encDict
// columns (dense, sparse inline, sparse shared, codes8 and codes16, and v30/v32
// formats), including corruption detection and read-ahead behavior after
// DecodeEntries.
func TestDecodeCodesUnpagedDictionary(t *testing.T) {
	t.Parallel()
	// Dense codes8 (4 entries), dense codes16 (300 entries), sparse inline, and
	// two columns sharing sparse presence (shared_a / shared_b).
	docs := make([]string, 2048)
	for i := range docs {
		var s string
		if i%3 == 0 {
			s = fmt.Sprintf(`,"inline_dict":"iv-%d"`, i%12)
		}
		if i%5 == 0 {
			s += fmt.Sprintf(`,"shared_dict":"sv-%d","shared_peer":%d`, i%10, i)
		}
		k := i % 300
		if i%16 == 0 {
			k = 0
		}
		docs[i] = fmt.Sprintf(`{"ts":%d,"small_dict":"d-%c","wide_dict":"w-%c%c-val"%s}`,
			1_700_000_000_000_000+i, 'a'+i%4, 'a'+k/26, 'a'+k%26, s)
	}
	v32 := buildPart(t, docs, 2048, Options{})
	v30 := openFixture(t, "format30.part", prevPlainVersion)

	checkPart := func(t *testing.T, p *Part, wantPaths []string) {
		t.Helper()
		var b Block
		if err := p.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		var asked [][2]int
		p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
		checked := 0
		for _, path := range wantPaths {
			id, ok := p.PathID(path)
			if !ok {
				t.Fatalf("missing path %q", path)
			}
			ref, ok := b.Column(id, vec.KindString)
			if !ok || ref.enc != encDict || ref.flags&flagPaged != 0 {
				t.Fatalf("%s: want unpaged encDict, got ok=%v enc=%d flags=%d", path, ok, ref.enc, ref.flags)
			}
			var full, entries, codes vec.Column
			if err := b.Decode(ref, &full); err != nil {
				t.Fatalf("%s Decode: %v", path, err)
			}
			p.ForgetReadAhead()
			asked = asked[:0]
			if ok, err := b.DecodeEntries(ref, &entries); err != nil || !ok || entries.Rows != full.DictLen() {
				t.Fatalf("%s DecodeEntries: ok=%v err=%v rows=%d want=%d", path, ok, err, entries.Rows, full.DictLen())
			}
			// Simulate coalesced head read-ahead, then DecodeCodes must ask
			// only for the codes range and not re-advise the head.
			p.ForgetReadAhead()
			asked = asked[:0]
			b.AheadSearch([]*ColumnRef{ref}, false, false)
			headWant := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.head)}
			if len(asked) != 1 || asked[0] != headWant {
				t.Fatalf("%s AheadSearch asked %v, want [%v]", path, asked, headWant)
			}
			asked = asked[:0]
			if ok, err := b.DecodeEntries(ref, &entries); err != nil || !ok {
				t.Fatalf("%s DecodeEntries after AheadSearch: ok=%v err=%v", path, ok, err)
			}
			if len(asked) != 0 {
				t.Fatalf("%s DecodeEntries asked %v after AheadSearch", path, asked)
			}
			n, ok, err := b.DecodeCodes(ref, &codes)
			if err != nil || !ok {
				t.Fatalf("%s DecodeCodes: n=%d ok=%v err=%v", path, n, ok, err)
			}
			codesWant := [2]int{b.start + int(ref.off+ref.head), b.start + int(ref.off+ref.length)}
			if len(asked) != 1 || asked[0] != codesWant {
				t.Fatalf("%s DecodeCodes asked %v, want [%v]", path, asked, codesWant)
			}
			if n != full.DictLen() || !slices.Equal(codes.Codes8, full.Codes8) ||
				!slices.Equal(codes.Codes16, full.Codes16) || !slices.Equal(codes.Valid, full.Valid) {
				t.Fatalf("%s DecodeCodes mismatch: n=%d want=%d", path, n, full.DictLen())
			}
			if path == "wide_dict" && len(codes.Codes16) != b.Rows {
				t.Fatalf("wide_dict: want Codes16 of len %d, got %d", b.Rows, len(codes.Codes16))
			}
			if path == "small_dict" && len(codes.Codes8) != b.Rows {
				t.Fatalf("small_dict: want Codes8 of len %d, got %d", b.Rows, len(codes.Codes8))
			}
			// Corruption in head or codes fails DecodeCodes.
			for _, tc := range []struct {
				name string
				off  int
			}{
				{"head", b.start + int(ref.off+ref.head) - 1},
				{"codes", b.start + int(ref.off+ref.length) - 1},
			} {
				bad := bytes.Clone(p.data)
				bad[tc.off] ^= 0x40
				bp, err := Open(bad)
				if err != nil {
					t.Fatalf("%s %s open: %v", path, tc.name, err)
				}
				var bb Block
				if err := bp.OpenBlock(0, &bb); err != nil {
					t.Fatalf("%s %s open block: %v", path, tc.name, err)
				}
				bref, _ := bb.Column(id, vec.KindString)
				var dst vec.Column
				if _, _, err := bb.DecodeCodes(bref, &dst); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("%s damaged %s: DecodeCodes=%v, want ErrCorrupt", path, tc.name, err)
				}
			}
			checked++
		}
		if checked == 0 {
			t.Fatal("checked no columns")
		}
	}

	t.Run("v32", func(t *testing.T) {
		checkPart(t, v32, []string{"small_dict", "wide_dict", "inline_dict", "shared_dict"})
	})
	t.Run("v30", func(t *testing.T) {
		checkPart(t, v30, []string{"shared_unpaged_a", "shared_holes_a"})
	})
}
