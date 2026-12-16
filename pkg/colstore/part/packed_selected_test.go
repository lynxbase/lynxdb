package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildPackedFlatBlock(t *testing.T, sparse, withEmpty bool) (*Block, *ColumnRef) {
	t.Helper()
	var lines, out bytes.Buffer
	r := rand.New(rand.NewSource(91))
	const hexChars = "0123456789abcdef"
	var id [32]byte
	for row := range 4096 {
		if sparse && row%7 == 0 {
			lines.WriteString("{}\n")

			continue
		}
		if withEmpty && row%11 == 0 {
			lines.WriteString(`{"id":""}` + "\n")

			continue
		}
		for j := range id {
			id[j] = hexChars[r.Intn(16)]
		}
		fmt.Fprintf(&lines, `{"id":"%s"}`+"\n", id[:])
	}
	w := NewWriter(&out, Options{})
	writeNDJSON(t, w, lines.Bytes(), 4096, "")
	p, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	b := new(Block)
	if err := p.OpenBlock(0, b); err != nil {
		t.Fatal(err)
	}
	pid, _ := p.PathID("id")
	ref, ok := b.Column(pid, vec.KindString)
	if !ok || ref.enc != encFlat {
		t.Fatalf("expected encFlat, got ok=%v enc=%d", ok, ref.enc)
	}

	return b, ref
}

func TestPackedTextOfFlatAndMixedEmpty(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		sparse    bool
		withEmpty bool
	}{
		{"dense_fixed", false, false},
		{"sparse_fixed", true, false},
		{"dense_with_empty", false, true},
		{"sparse_with_empty", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ref := buildPackedFlatBlock(t, tc.sparse, tc.withEmpty)
			var all vec.Column
			if err := b.Decode(ref, &all); err != nil {
				t.Fatal(err)
			}
			// Ascending valid rows covering ~20% of the block including boundaries.
			var ids []uint32
			for r := range 4096 {
				if (r == 0 || r == 1 || r == 4095 || r%5 == 0 || r%11 == 0) && all.IsValid(r) {
					ids = append(ids, uint32(r))
				}
			}
			var got vec.Column
			ok, err := b.PackedTextOf(ref, ids, &got)
			if err != nil {
				t.Fatalf("PackedTextOf error: %v", err)
			}
			if !ok {
				t.Fatalf("expected PackedTextOf to handle blobPacked column")
			}
			if got.Rows != len(ids) {
				t.Fatalf("got %d rows, want %d", got.Rows, len(ids))
			}
			for k, r := range ids {
				want := all.Bytes(int(r))
				val := got.Data[got.Offsets[k]:got.Offsets[k+1]]
				if !bytes.Equal(val, want) {
					t.Fatalf("row %d (k=%d): got %q, want %q", r, k, val, want)
				}
			}
		})
	}
}

func TestDecodePackedCodesAndPackedTextOfDict(t *testing.T) {
	t.Parallel()
	for _, sparse := range []bool{false, true} {
		for _, withEmpty := range []bool{false, true} {
			name := fmt.Sprintf("sparse=%v_empty=%v", sparse, withEmpty)
			t.Run(name, func(t *testing.T) {
				r := rand.New(rand.NewSource(123))
				const alphabet = "abcdefghijklmnopqrstuvwxyz234567"
				dict := make([]string, 512)
				for i := range dict {
					if withEmpty && i == 0 {
						dict[i] = ""

						continue
					}
					var id [24]byte
					for j := range id {
						id[j] = alphabet[r.Intn(len(alphabet))]
					}
					dict[i] = "did:plc:" + string(id[:])
				}
				var lines, out bytes.Buffer
				for row := range 8192 {
					if sparse && row%7 == 0 {
						lines.WriteString("{}\n")

						continue
					}
					fmt.Fprintf(&lines, `{"id":%q}`+"\n", dict[r.Intn(len(dict))])
				}
				w := NewWriter(&out, Options{})
				writeNDJSON(t, w, lines.Bytes(), 8192, "")
				p, err := Open(out.Bytes())
				if err != nil {
					t.Fatal(err)
				}
				b := new(Block)
				if err := p.OpenBlock(0, b); err != nil {
					t.Fatal(err)
				}
				pid, _ := p.PathID("id")
				ref, ok := b.Column(pid, vec.KindString)
				if !ok || !ref.Dict() {
					t.Fatalf("expected encDict, got ok=%v enc=%d", ok, ref.enc)
				}
				var all, codes vec.Column
				if err := b.Decode(ref, &all); err != nil {
					t.Fatal(err)
				}
				entries, used, err := b.DecodePackedCodes(ref, &codes)
				if err != nil || !used || entries != all.DictLen() {
					t.Fatalf("DecodePackedCodes: entries=%d used=%v err=%v want entries=%d", entries, used, err, all.DictLen())
				}
				// Verify codes + PackedTextOf for a subset of entries.
				var wantCodes []uint32
				for c := 0; c < entries; c += 3 {
					wantCodes = append(wantCodes, uint32(c))
				}
				var text vec.Column
				ok, err = b.PackedTextOf(ref, wantCodes, &text)
				if err != nil || !ok {
					t.Fatalf("PackedTextOf(dict): ok=%v err=%v", ok, err)
				}
				for k, c := range wantCodes {
					gotVal := text.Data[text.Offsets[k]:text.Offsets[k+1]]
					if !bytes.Equal(gotVal, all.DictValue(int(c))) {
						t.Fatalf("dict entry %d: got %q, want %q", c, gotVal, all.DictValue(int(c)))
					}
				}
				for row := range 8192 {
					if codes.IsValid(row) != all.IsValid(row) {
						t.Fatalf("row %d valid mismatch", row)
					}
					if codes.IsValid(row) && codes.Code(row) != all.Code(row) {
						t.Fatalf("row %d code %d != %d", row, codes.Code(row), all.Code(row))
					}
				}
			})
		}
	}
}

func TestDecodeRowsPagedFlat(t *testing.T) {
	t.Parallel()
	for _, sparse := range []bool{false, true} {
		t.Run(fmt.Sprintf("sparse=%v", sparse), func(t *testing.T) {
			var lines, out bytes.Buffer
			for row := range 4096 {
				if sparse && row%9 == 0 {
					lines.WriteString("{}\n")

					continue
				}
				fmt.Fprintf(&lines, `{"body":"row-%04d %s"}`+"\n", row, bytes.Repeat([]byte{'a' + byte(row%26)}, 100+row%37))
			}
			w := NewWriter(&out, Options{})
			w.pageBytes = 64 << 10
			writeNDJSON(t, w, lines.Bytes(), 4096, "")
			p, err := Open(out.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			b := new(Block)
			if err := p.OpenBlock(0, b); err != nil {
				t.Fatal(err)
			}
			pid, _ := p.PathID("body")
			ref, ok := b.Column(pid, vec.KindString)
			if !ok || !ref.Paged() || ref.Dict() {
				t.Fatalf("expected paged flat column, got ok=%v paged=%v dict=%v", ok, ref.Paged(), ref.Dict())
			}
			var all, picked vec.Column
			if err := b.Decode(ref, &all); err != nil {
				t.Fatal(err)
			}
			// Pick 900 rows (~22%, between Rows/8 and Rows/4) out of order with duplicates.
			rows := make([]uint32, 0, 905)
			for r := 4095; r >= 0; r -= 5 {
				rows = append(rows, uint32(r))
			}
			rows = append(rows, 0, 9, 4095, 100, 100)
			if err := b.DecodeRows(ref, rows, &picked); err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				r := int(row)
				if picked.IsValid(r) != all.IsValid(r) {
					t.Fatalf("row %d valid mismatch", r)
				}
				if picked.IsValid(r) && !bytes.Equal(picked.Bytes(r), all.Bytes(r)) {
					t.Fatalf("row %d: got %q, want %q", r, picked.Bytes(r), all.Bytes(r))
				}
			}
		})
	}
}
