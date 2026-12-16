package part

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// idValue is what one row holds at the path id: a string, null, or nothing.
type idValue struct {
	s            string
	null, absent bool
}

// hexIDs returns n random identifiers of digits hexadecimal digits.
func hexIDs(rng *rand.Rand, n, digits int) []string {
	ids := make([]string, n)
	raw := make([]byte, (digits+1)/2)
	for i := range ids {
		for j := range raw {
			raw[j] = byte(rng.Uint32())
		}
		ids[i] = hex.EncodeToString(raw)[:digits]
	}

	return ids
}

func idDoc(row int, v idValue) string {
	switch {
	case v.absent:
		return fmt.Sprintf(`{"n":%d}`, row)
	case v.null:
		return fmt.Sprintf(`{"n":%d,"id":null}`, row)
	}

	return fmt.Sprintf(`{"n":%d,"id":%q}`, row, v.s)
}

// sectionsOf returns the sections of the string column at path of p.
func sectionsOf(t testing.TB, p *Part, path string) map[string]*Amount {
	t.Helper()
	var u Usage
	if err := p.AddUsage(&u, func(name string) bool { return name == path }); err != nil {
		t.Fatal(err)
	}
	c, ok := u.Columns[ColumnKey{Path: path, Kind: vec.KindString}]
	if !ok {
		t.Fatalf("no string column %s", path)

		return nil
	}

	return c.Sections
}

// packedStrings returns the bytes and the raw bytes of the sections of
// sections that hold strings packed.
func packedStrings(sections map[string]*Amount) (bytes, raw int64) {
	for name, a := range sections {
		if name == "values.packed" || name == "dict.entries.packed" {
			bytes, raw = bytes+a.Bytes, raw+a.RawBytes
		}
	}

	return bytes, raw
}

// TestPackedIdentifiersKeepTheirEmptyValues requires identifiers of one
// length to stay packed at about half their size when some values are
// empty, as flat values and as dictionary entries, and every form of the
// column to give the values it was given: decoded whole, for a few rows,
// and searched for a value, the empty string included.
func TestPackedIdentifiersKeepTheirEmptyValues(t *testing.T) {
	t.Parallel()
	const rows = 4096
	cases := []struct {
		name   string
		value  func(rng *rand.Rand, row int, ids []string) idValue
		ids    int
		digits int
		enc    uint8 // 0 when the writer may choose
		packed bool
	}{
		{"flat, one empty", func(_ *rand.Rand, row int, ids []string) idValue {
			if row == 1000 {
				return idValue{}
			}
			return idValue{s: ids[row]}
		}, rows, 32, encFlat, true},
		{"flat, every other empty", func(_ *rand.Rand, row int, ids []string) idValue {
			if row%2 == 0 {
				return idValue{}
			}
			return idValue{s: ids[row]}
		}, rows, 32, 0, true},
		{"flat, nulls next to empty strings", func(_ *rand.Rand, row int, ids []string) idValue {
			switch {
			case row%5 == 1:
				return idValue{}
			case row%7 == 2:
				return idValue{null: true}
			case row%11 == 3:
				return idValue{absent: true}
			}
			return idValue{s: ids[row]}
		}, rows, 16, encFlat, true},
		{"dictionary, one empty", func(rng *rand.Rand, row int, ids []string) idValue {
			if row == 77 {
				return idValue{}
			}
			return idValue{s: ids[rng.IntN(len(ids))]}
		}, 300, 32, encDict, true},
		{"dictionary, nulls next to empty strings", func(rng *rand.Rand, row int, ids []string) idValue {
			switch {
			case row%5 == 1:
				return idValue{}
			case row%7 == 2:
				return idValue{null: true}
			case row%11 == 3:
				return idValue{absent: true}
			}
			return idValue{s: ids[rng.IntN(len(ids))]}
		}, 300, 16, encDict, true},
		{"two lengths", func(_ *rand.Rand, row int, ids []string) idValue {
			switch {
			case row == 5:
				return idValue{}
			case row%2 == 1:
				return idValue{s: ids[row][:16]}
			}
			return idValue{s: ids[row]}
		}, rows, 32, encFlat, false},
		{"all empty", func(*rand.Rand, int, []string) idValue { return idValue{} }, 1, 32, encConst, false},
		{"all empty but one", func(_ *rand.Rand, row int, ids []string) idValue {
			if row == 9 {
				return idValue{s: ids[0]}
			}
			return idValue{}
		}, 1, 32, encDict, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(7, 8))
			ids := hexIDs(rng, tc.ids, tc.digits)
			vals := make([]idValue, rows)
			docs := make([]string, rows)
			for row := range vals {
				vals[row] = tc.value(rng, row, ids)
				docs[row] = idDoc(row, vals[row])
			}
			p := buildPart(t, docs, rows, Options{})
			path, _ := p.PathID("id")
			var b Block
			if err := p.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			ref, ok := b.Column(path, vec.KindString)
			if !ok {
				t.Fatal("the block has no id column")
			}
			if tc.enc != 0 && ref.enc != tc.enc {
				t.Fatalf("stored with encoding %d, want %d", ref.enc, tc.enc)
			}
			packed, raw := packedStrings(sectionsOf(t, p, "id"))
			if (packed > 0) != tc.packed {
				t.Fatalf("packed strings take %d bytes, want packed %v", packed, tc.packed)
			}
			if packed > 0 && packed*100 > raw*55 {
				t.Fatalf("packed strings take %d bytes of %d", packed, raw)
			}

			var col vec.Column
			if err := b.Decode(ref, &col); err != nil {
				t.Fatal(err)
			}
			for row, v := range vals {
				held := !v.null && !v.absent
				if col.IsValid(row) != held || held && string(col.Bytes(row)) != v.s {
					t.Fatalf("row %d decodes to %q (valid %v), want %+v", row, col.Bytes(row), col.IsValid(row), v)
				}
			}

			var picked vec.Column
			few := []uint32{rows - 1, 1000, 77, 5, 9, 0, 1, 2, 3, 1000, 2047}
			if err := b.DecodeRows(ref, few, &picked); err != nil {
				t.Fatal(err)
			}
			for _, row := range few {
				r := int(row)
				if picked.IsValid(r) != col.IsValid(r) || col.IsValid(r) && string(picked.Bytes(r)) != string(col.Bytes(r)) {
					t.Fatalf("row %d of the rows picked is %q, want %q", r, picked.Bytes(r), col.Bytes(r))
				}
			}

			absent := strings.Repeat("0", tc.digits)
			for _, want := range []string{"", ids[0], ids[len(ids)/2], ids[len(ids)-1], absent, "short"} {
				var expect []uint32
				for row, v := range vals {
					if !v.null && !v.absent && v.s == want {
						expect = append(expect, uint32(row))
					}
				}
				got, searched, err := b.FindEqual(ref, []byte(want), nil)
				if err != nil {
					t.Fatal(err)
				}
				if tc.packed && !searched {
					t.Fatalf("%q: packed strings were not searched as stored", want)
				}
				if searched && !slices.Equal(got, expect) {
					t.Fatalf("%q: rows %v, want %v", want, got, expect)
				}
			}
		})
	}
}

// emptyIDSources returns n sources whose services do not overlap, with
// identifiers that are mostly distinct at id and repeat at ref, some of
// either empty, null or missing.
func emptyIDSources(t testing.TB, n, rows, blockRows int) []*Part {
	t.Helper()
	rng := rand.New(rand.NewPCG(3, 4))
	pool := hexIDs(rng, 100, 32)
	var srcs []*Part
	for src := 0; src < n; src++ {
		ids := hexIDs(rng, rows, 32)
		docs := make([]string, rows)
		times := make([]int64, rows)
		for seq := range docs {
			id, ref := fmt.Sprintf("%q", ids[seq]), fmt.Sprintf("%q", pool[rng.IntN(len(pool))])
			switch seq % 13 {
			case 1:
				id, ref = `""`, `""`
			case 4:
				id, ref = "null", `""`
			case 6:
				ref = "null"
			}
			docs[seq] = fmt.Sprintf(`{"svc":"%c%02d","level":%d,"src":%d,"seq":%d,"id":%s,"ref":%s}`,
				'a'+src, rng.IntN(20), rng.IntN(6), src, seq, id, ref)
			if seq%17 == 2 {
				docs[seq] = fmt.Sprintf(`{"svc":"%c%02d","src":%d,"seq":%d}`, 'a'+src, rng.IntN(20), src, seq)
			}
			times[seq] = int64(rng.IntN(1000))
		}
		srcs = append(srcs, orderedBlocks(t, docs, times, blockRows))
	}

	return srcs
}

// TestMergesKeepEmptyIdentifiersPacked requires a merge that copies blocks
// of packed identifiers with empty values and one that encodes them again
// to give the rows that a merge without packing gives, with the strings
// packed in every block and the empty values found where they are.
func TestMergesKeepEmptyIdentifiersPacked(t *testing.T) {
	t.Parallel()
	const blockRows = 1024
	srcs := emptyIDSources(t, 3, 3000, blockRows)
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
		for _, path := range []string{"id", "ref"} {
			sections := sectionsOf(t, p, path)
			packed := 0
			for _, section := range []string{"values.packed", "dict.entries.packed"} {
				if a := sections[section]; a != nil {
					packed += a.Blocks
				}
			}
			if packed != p.NumBlocks() {
				t.Fatalf("%s: %s is packed in %d of %d blocks", name, path, packed, p.NumBlocks())
			}
			id, _ := p.PathID(path)
			found, empty := 0, 0
			var b Block
			var col vec.Column
			for i := 0; i < p.NumBlocks(); i++ {
				if err := p.OpenBlock(i, &b); err != nil {
					t.Fatal(err)
				}
				ref, _ := b.Column(id, vec.KindString)
				rows, searched, err := b.FindEqual(ref, nil, nil)
				if err != nil || !searched {
					t.Fatalf("%s: block %d: searched %v: %v", name, i, searched, err)
				}
				found += len(rows)
				if err := b.Decode(ref, &col); err != nil {
					t.Fatal(err)
				}
				for row := 0; row < col.Rows; row++ {
					if col.IsValid(row) && len(col.Bytes(row)) == 0 {
						empty++
					}
				}
			}
			if found != empty || empty == 0 {
				t.Fatalf("%s: %d empty values of %s found, %d held", name, found, path, empty)
			}
		}
	}
}

// TestDictionaryEntriesTakeTheSmallerForm requires the entries of a block
// dictionary to go to the general codec when it shrinks them well below
// their packed size, as it does time-based UUIDs that repeat their node and
// clock, and to stay packed when it does not, as for random identifiers,
// with every value read as it was given.
func TestDictionaryEntriesTakeTheSmallerForm(t *testing.T) {
	t.Parallel()
	const rows = 4 * 4096
	rng := rand.New(rand.NewPCG(11, 12))
	ids := hexIDs(rng, 1000, 32)
	times := hexIDs(rng, 1000, 16)
	nodes := []string{"8cb0-ca9da35a6fe9", "9abb-624c7c844f2f", "b8a0-3a118dcda722"}
	uuids := make([]string, len(times))
	for i, h := range times {
		uuids[i] = h[:8] + "-" + h[8:12] + "-11f0-" + nodes[i%len(nodes)]
	}
	docs := make([]string, rows)
	want := make([][2]string, rows)
	for row := range docs {
		want[row] = [2]string{ids[rng.IntN(len(ids))], uuids[rng.IntN(len(uuids))]}
		docs[row] = fmt.Sprintf(`{"id":%q,"uuid":%q}`, want[row][0], want[row][1])
	}
	p := buildPart(t, docs, 4096, Options{})
	// The entries of uuid, 36 KB of text, go to the general codec in pages.
	for _, c := range []struct{ path, section string }{{"id", "dict.entries.packed"}, {"uuid", "dict.entries.paged"}} {
		sections := sectionsOf(t, p, c.path)
		if a := sections[c.section]; a == nil || a.Blocks != p.NumBlocks() {
			t.Fatalf("the entries of %s are not %s in every block: %v", c.path, c.section, a)
		}
	}
	got, _ := readAll(t, p)
	for row := range docs {
		if !sameJSON(t, got[row], docs[row]) {
			t.Fatalf("row %d is %s, want %s", row, got[row], docs[row])
		}
	}
}
