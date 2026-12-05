package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const presenceFormatBlockRows = 1024

// presenceFormatDocs builds events covering every presence encoding (list,
// holes, bitmap, shared) across unpaged, paged, dictionary, packed, constant,
// null and dense columns.
func presenceFormatDocs() []string {
	docs := make([]string, presenceFormatBlockRows)
	longPad := strings.Repeat("abcdefghij", 88)
	medPad := strings.Repeat("mnopqrstuv", 12)
	dictEntries := make([]string, 250)
	for i := range dictEntries {
		dictEntries[i] = fmt.Sprintf("dict-entry-%03d-%s-%d", i, medPad, i%17)
	}
	for row := range docs {
		in := row % presenceFormatBlockRows
		var b strings.Builder
		fmt.Fprintf(&b, `{"dense_unpaged":"du-%d","dense_paged":"dense-paged-%04d-%s"`, row, row, medPad[:16+row%7])
		if in%50 == 0 {
			fmt.Fprintf(&b, `,"list_unpaged":"lu-%d"`, row)
		}
		if in%50 == 1 {
			fmt.Fprintf(&b, `,"list_paged":"lp-%04d-%s"`, row, longPad[:860+row%17])
		}
		if in%50 != 2 {
			fmt.Fprintf(&b, `,"holes_unpaged":"hu-%d"`, row)
		}
		if in%50 != 3 {
			fmt.Fprintf(&b, `,"holes_paged":"holes-paged-%04d-%s"`, row, medPad[:12+row%7])
		}
		if in%2 == 0 {
			fmt.Fprintf(&b, `,"bits_unpaged":"bu-%d"`, row)
		}
		if in%2 == 1 {
			fmt.Fprintf(&b, `,"bits_paged":"bits-paged-%04d-%s"`, row, medPad[:24+row%7])
		}
		if in%3 == 0 {
			fmt.Fprintf(&b, `,"shared_unpaged_a":"sa-%d","shared_unpaged_b":%d,"shared_paged":"shared-paged-%04d-%s"`,
				row%20, row, row, medPad[:44+row%7])
		}
		if in%40 == 7 {
			fmt.Fprintf(&b, `,"shared_list_a":"sla-%d","shared_list_b":%d`, row, row*3)
		}
		if in%40 != 9 {
			fmt.Fprintf(&b, `,"shared_holes_a":"sha-%d","shared_holes_b":%d`, row%30, row)
		}
		if in%5 < 3 {
			fmt.Fprintf(&b, `,"dict_paged":"%s"`, dictEntries[row%len(dictEntries)])
		}
		if in%7 < 3 {
			fmt.Fprintf(&b, `,"packed_sparse":"%016x"`, uint64(row)*0x9e3779b97f4a7c15)
		}
		if in%10 == 4 {
			b.WriteString(`,"const_sparse":"const-only"`)
		}
		if in%5 == 4 {
			b.WriteString(`,"const_shared_a":"const-shared","const_shared_b":42`)
		}
		if in%10 == 6 {
			b.WriteString(`,"null_sparse":null`)
		}
		b.WriteByte('}')
		docs[row] = b.String()
	}

	return docs
}

// sharedDictDocs returns events whose sparse did column repeats across blocks
// so a Dictionary writer writes a version-31/33 part with encShared.
func sharedDictDocs() []string {
	docs := make([]string, 8000)
	for i := range docs {
		if i%4 == 0 {
			docs[i] = fmt.Sprintf(`{"seq":%d}`, i)
		} else {
			docs[i] = fmt.Sprintf(`{"seq":%d,"did":"%s"}`, i, account((i*7)%800))
		}
	}

	return docs
}

func openFixture(t *testing.T, name string, wantVersion uint32) *Part {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	if v := binary.LittleEndian.Uint32(data[4:]); v != wantVersion {
		t.Fatalf("%s has version %d, want %d", name, v, wantVersion)
	}
	p, err := Open(data)
	if err != nil {
		t.Fatalf("Open(%s): %v", name, err)
	}

	return p
}

// TestOpenReadsPreviousFormatVersions requires versions 30 and 31 written by
// earlier builds to remain readable, account for all bytes in AddUsage, and
// re-encode cleanly into versions 32 and 33 on merge.
func TestOpenReadsPreviousFormatVersions(t *testing.T) {
	p30 := openFixture(t, "format30.part", prevPlainVersion)
	if p30.Shares() || p30.presenceStats {
		t.Fatalf("v30 part: shares=%v presenceStats=%v", p30.Shares(), p30.presenceStats)
	}
	docs30 := presenceFormatDocs()
	checkDocs(t, p30, docs30)
	_ = presenceUsage(t, p30)

	p31 := openFixture(t, "format31.part", prevFormatVersion)
	if !p31.Shares() || p31.presenceStats {
		t.Fatalf("v31 part: shares=%v presenceStats=%v", p31.Shares(), p31.presenceStats)
	}
	docs31 := sharedDictDocs()
	checkDocs(t, p31, docs31)
	_ = presenceUsage(t, p31)

	// Merging an old-format part does not copy its blocks verbatim, so
	// compaction re-encodes them into versions 32/33 with presence CRCs.
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
	if w.copies(p30, 0) {
		t.Fatal("writer would copy a version 30 block without re-encoding")
	}
	if w.copies(p31, 0) {
		t.Fatal("writer would copy a version 31 block without re-encoding")
	}
	_ = w.Close()
}

// presenceSpanOf returns the file-level byte range [start, end) of a column's
// presence bytes and its value bytes (or [0,0) when the column has no value
// bytes in its chunk).
func presenceSpanOf(t *testing.T, p *Part, b *Block, ref *ColumnRef) (pres, refBytes, val [2]int) {
	t.Helper()
	if ref.flags&flagSparse == 0 {
		return [2]int{}, [2]int{}, [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.length)}
	}
	chunk := b.data[ref.off : ref.off+ref.length]
	if p.presenceStats {
		pres = [2]int{b.start + int(ref.presenceOff), b.start + int(ref.presenceOff+ref.presence)}
		if ref.flags&flagSharedPresence != 0 {
			if ref.length > 0 {
				val = [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.length)}
			}

			return pres, [2]int{}, val
		}
		if ref.length > ref.presence {
			val = [2]int{b.start + int(ref.off+ref.presence), b.start + int(ref.off+ref.length)}
		}

		return pres, [2]int{}, val
	}
	// Versions 30 and 31: presence or presenceShared reference starts chunk.
	rest, _, ok := skipBlob(chunk[1:])
	if !ok {
		t.Fatalf("skipBlob failed for %s", p.Paths()[ref.PathID])
	}
	inlineLen := len(chunk) - len(rest)
	if chunk[0] == presenceShared {
		refBytes = [2]int{b.start + int(ref.off), b.start + int(ref.off) + inlineLen}
		payload, _, _, err := readBlob(chunk[1:], nil)
		if err != nil {
			t.Fatal(err)
		}
		at, n := binary.Uvarint(payload)
		if n <= 0 {
			t.Fatal("bad shared presence offset")
		}
		srest, _, ok := skipBlob(b.data[at+1:])
		if !ok {
			t.Fatal("bad shared presence section")
		}
		slen := len(b.data[at:]) - len(srest)
		pres = [2]int{b.start + int(at), b.start + int(at) + slen}
	} else {
		pres = [2]int{b.start + int(ref.off), b.start + int(ref.off) + inlineLen}
	}
	if inlineLen < len(chunk) {
		val = [2]int{b.start + int(ref.off) + inlineLen, b.start + int(ref.off+ref.length)}
	}

	return pres, refBytes, val
}

func sampleOffsets(span [2]int) []int {
	if span[1] <= span[0] {
		return nil
	}
	offs := []int{span[0], (span[0] + span[1] - 1) / 2, span[1] - 1}
	slices.Sort(offs)

	return slices.Compact(offs)
}

func openBlockCol(t *testing.T, data []byte, blockIdx int, path string, kind vec.Kind) (*Part, Block, *ColumnRef) {
	t.Helper()
	p, err := Open(data)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var b Block
	if err := p.OpenBlock(blockIdx, &b); err != nil {
		t.Fatalf("OpenBlock: %v", err)
	}
	id, ok := p.PathID(path)
	if !ok {
		t.Fatalf("missing path %s", path)
	}
	ref, ok := b.Column(id, kind)
	if !ok {
		t.Fatalf("missing column %s %s", path, kind)
	}

	return p, b, ref
}

// TestDecodePresenceDenseSkipsValues requires DecodePresence to return
// Valid == nil without reading or verifying the value chunk for dense columns
// (flagSparse == 0), on both old and new formats and for paged and unpaged
// columns, while Decode still catches value corruption.
func TestDecodePresenceDenseSkipsValues(t *testing.T) {
	v30 := openFixture(t, "format30.part", prevPlainVersion)
	v32 := batchPart(t, presenceFormatDocs(), presenceFormatBlockRows, Options{Ordered: true}, false)
	for name, p := range map[string]*Part{"v30": v30, "v32": v32} {
		t.Run(name, func(t *testing.T) {
			var b Block
			if err := p.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			for _, col := range []string{"dense_unpaged", "dense_paged"} {
				id, ok := p.PathID(col)
				if !ok {
					t.Fatalf("missing %s", col)
				}
				ref, ok := b.Column(id, vec.KindString)
				if !ok || ref.flags&flagSparse != 0 || ref.length == 0 {
					t.Fatalf("%s: flags=%d len=%d", col, ref.flags, ref.length)
				}
				_, _, valSpan := presenceSpanOf(t, p, &b, ref)
				for _, off := range sampleOffsets(valSpan) {
					bad := slices.Clone(p.data)
					bad[off] ^= 0x80
					_, bb, bref := openBlockCol(t, bad, 0, col, vec.KindString)
					var got vec.Column
					if err := bb.DecodePresence(bref, &got); err != nil {
						t.Fatalf("%s offset %d: DecodePresence failed on dense value flip: %v", col, off, err)
					}
					if got.Valid != nil || got.Rows != bb.Rows {
						t.Fatalf("%s: Valid=%v Rows=%d", col, got.Valid != nil, got.Rows)
					}
					if err := bb.Decode(bref, &got); err != ErrCorrupt {
						t.Fatalf("%s offset %d: Decode returned %v, want ErrCorrupt", col, off, err)
					}
				}
			}
		})
	}
}

// TestDecodePresenceBitFlips checks corruption detection across every presence
// encoding (list, holes, bitmap, shared), paged and unpaged columns, and both
// old-format (v30/v31) and new-format (v32/v33) parts:
//   - flips in presence bytes fail DecodePresence, Decode, DecodeShared and DecodeCodes;
//   - flips in value bytes of new-format parts leave DecodePresence intact
//     (proving value bytes are neither read nor hashed) while Decode,
//     DecodeShared, DecodeCodes, DecodeRows and Merge still fail with ErrCorrupt;
//   - flips in value bytes of old-format unpaged columns fail DecodePresence
//     (preserving full verification for v30/v31).
func TestDecodePresenceBitFlips(t *testing.T) {
	v30 := openFixture(t, "format30.part", prevPlainVersion)
	v31 := openFixture(t, "format31.part", prevFormatVersion)
	v32 := batchPart(t, presenceFormatDocs(), presenceFormatBlockRows, Options{Ordered: true}, false)
	v33 := plannedPart(t, sharedDictDocs(), 2048, Options{NoTokenFilter: true})

	type colCase struct {
		path      string
		kind      vec.Kind
		wantPaged bool
		wantMode  byte // presenceBitmap/List/Holes for inline, presenceShared for shared
	}
	fullCols := []colCase{
		{"list_unpaged", vec.KindString, false, presenceList},
		{"list_paged", vec.KindString, true, presenceList},
		{"holes_unpaged", vec.KindString, false, presenceHoles},
		{"holes_paged", vec.KindString, true, presenceHoles},
		{"bits_unpaged", vec.KindString, false, presenceBitmap},
		{"bits_paged", vec.KindString, true, presenceBitmap},
		{"shared_unpaged_a", vec.KindString, false, presenceShared},
		{"shared_unpaged_b", vec.KindInt, false, presenceShared},
		{"shared_paged", vec.KindString, true, presenceShared},
		{"shared_list_a", vec.KindString, false, presenceShared},
		{"shared_holes_a", vec.KindString, false, presenceShared},
		{"dict_paged", vec.KindString, true, presenceBitmap},
		{"packed_sparse", vec.KindString, false, presenceBitmap},
		{"const_sparse", vec.KindString, false, presenceBitmap},
		{"const_shared_a", vec.KindString, false, presenceShared},
		{"null_sparse", vec.KindNull, false, presenceBitmap},
	}

	checkPart := func(t *testing.T, p *Part, cols []colCase) {
		var b Block
		if err := p.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		for _, tc := range cols {
			t.Run(tc.path, func(t *testing.T) {
				id, ok := p.PathID(tc.path)
				if !ok {
					t.Fatalf("missing path %s", tc.path)
				}
				ref, ok := b.Column(id, tc.kind)
				if !ok {
					t.Fatalf("missing column %s %s", tc.path, tc.kind)
				}
				if ref.flags&flagSparse == 0 {
					t.Fatalf("%s is not sparse", tc.path)
				}
				if gotPaged := ref.flags&flagPaged != 0; gotPaged != tc.wantPaged {
					t.Fatalf("%s paged=%v, want %v", tc.path, gotPaged, tc.wantPaged)
				}
				if tc.wantMode == presenceShared {
					if p.presenceStats && ref.flags&flagSharedPresence == 0 {
						t.Fatalf("%s expected flagSharedPresence", tc.path)
					}
					if !p.presenceStats && b.data[ref.off] != presenceShared {
						t.Fatalf("%s expected presenceShared", tc.path)
					}
				} else if b.data[ref.off] != tc.wantMode {
					t.Fatalf("%s presence mode=%d, want %d", tc.path, b.data[ref.off], tc.wantMode)
				}

				var wantPres vec.Column
				if err := b.DecodePresence(ref, &wantPres); err != nil {
					t.Fatalf("intact DecodePresence: %v", err)
				}
				wantRows := vec.MaskIndexes(nil, presenceMask(&wantPres))

				presSpan, refSpan, valSpan := presenceSpanOf(t, p, &b, ref)

				// 1. Flip bytes in presence section (and v30/v31 shared ref bytes).
				for _, off := range append(sampleOffsets(presSpan), sampleOffsets(refSpan)...) {
					bad := slices.Clone(p.data)
					bad[off] ^= 0x40
					_, bb, bref := openBlockCol(t, bad, 0, tc.path, tc.kind)
					var c vec.Column
					if err := bb.DecodePresence(bref, &c); err != ErrCorrupt {
						t.Fatalf("presence flip at %d: DecodePresence=%v, want ErrCorrupt", off, err)
					}
					if err := bb.Decode(bref, &c); err != ErrCorrupt {
						t.Fatalf("presence flip at %d: Decode=%v, want ErrCorrupt", off, err)
					}
					if bref.Shared() {
						if _, err := bb.DecodeShared(bref, &c, nil); err != ErrCorrupt {
							t.Fatalf("presence flip at %d: DecodeShared=%v, want ErrCorrupt", off, err)
						}
					}
					if bref.enc == encDict && bref.flags&flagPaged != 0 {
						if _, _, err := bb.DecodeCodes(bref, &c); err != ErrCorrupt {
							t.Fatalf("presence flip at %d: DecodeCodes=%v, want ErrCorrupt", off, err)
						}
					}
				}

				// 2. Flip bytes in value section.
				for _, off := range sampleOffsets(valSpan) {
					bad := slices.Clone(p.data)
					bad[off] ^= 0x20
					bp, bb, bref := openBlockCol(t, bad, 0, tc.path, tc.kind)
					var c vec.Column
					err := bb.DecodePresence(bref, &c)
					if p.presenceStats {
						if err != nil {
							t.Fatalf("value flip at %d: new-format DecodePresence=%v, want nil", off, err)
						}
						gotRows := vec.MaskIndexes(nil, presenceMask(&c))
						if !slices.Equal(gotRows, wantRows) {
							t.Fatalf("value flip at %d: presence rows changed", off)
						}
					} else if !tc.wantPaged {
						if err != ErrCorrupt {
							t.Fatalf("value flip at %d: legacy unpaged DecodePresence=%v, want ErrCorrupt", off, err)
						}
					} else {
						inFront := off < b.start+int(ref.off+ref.front)
						if inFront && err != ErrCorrupt {
							t.Fatalf("front flip at %d: legacy paged DecodePresence=%v, want ErrCorrupt", off, err)
						}
						if !inFront && err != nil {
							t.Fatalf("page flip at %d: legacy paged DecodePresence=%v, want nil", off, err)
						}
					}
					if err := bb.Decode(bref, &c); err != ErrCorrupt {
						t.Fatalf("value flip at %d: Decode=%v, want ErrCorrupt", off, err)
					}
					if bref.Shared() {
						if _, err := bb.DecodeShared(bref, &c, nil); err != ErrCorrupt {
							t.Fatalf("value flip at %d: DecodeShared=%v, want ErrCorrupt", off, err)
						}
						if bp.presenceStats && bref.flags&flagSparse != 0 {
							var absent, present uint32
							for r := 0; r < b.Rows; r++ {
								if wantPres.IsValid(r) {
									present = uint32(r)
								} else {
									absent = uint32(r)
								}
							}
							bp.SetReadAhead(func(int, int) {})
							if err := bb.AheadRows(bref, []uint32{absent}); err != nil {
								t.Fatalf("value flip at %d: AheadRows(absent)=%v, want nil", off, err)
							}
							if err := bb.AheadRows(bref, []uint32{present}); err != ErrCorrupt {
								t.Fatalf("value flip at %d: AheadRows(present)=%v, want ErrCorrupt", off, err)
							}
						}
					}
					if bref.enc == encDict && bref.flags&flagPaged != 0 && off >= b.start+int(ref.off+ref.head) {
						if _, _, err := bb.DecodeCodes(bref, &c); err != ErrCorrupt {
							t.Fatalf("codes flip at %d: DecodeCodes=%v, want ErrCorrupt", off, err)
						}
					}
					if tc.path == "packed_sparse" {
						if err := bb.DecodeRows(bref, []uint32{0, 1, 2}, &c); err != ErrCorrupt {
							t.Fatalf("packed value flip at %d: DecodeRows=%v, want ErrCorrupt", off, err)
						}
						if bp.Ordered() {
							var out bytes.Buffer
							w := NewWriter(&out, Options{Ordered: true, Stored: func(*Part) bool { return false }})
							if err := Merge(w, []*Part{bp}, presenceFormatBlockRows); err != ErrCorrupt {
								t.Fatalf("packed value flip at %d: lazy Merge=%v, want ErrCorrupt", off, err)
							}
						}
					}
				}
			})
		}
	}

	t.Run("v30", func(t *testing.T) { checkPart(t, v30, fullCols) })
	t.Run("v32", func(t *testing.T) { checkPart(t, v32, fullCols) })
	sharedCols := []colCase{{"did", vec.KindString, false, presenceBitmap}}
	t.Run("v31_shared_dict", func(t *testing.T) {
		if !v31.Shares() {
			t.Fatal("v31 has no dictionary")
		}
		checkPart(t, v31, sharedCols)
	})
	t.Run("v33_shared_dict", func(t *testing.T) {
		if !v33.Shares() {
			t.Fatal("v33 has no dictionary")
		}
		checkPart(t, v33, sharedCols)
	})

	// Recheck clears cached soundPresence so subsequent corruption is caught.
	t.Run("recheck", func(t *testing.T) {
		buf := slices.Clone(v32.data)
		p, b, ref := openBlockCol(t, buf, 0, "bits_unpaged", vec.KindString)
		var c vec.Column
		if err := b.DecodePresence(ref, &c); err != nil {
			t.Fatal(err)
		}
		presSpan, _, _ := presenceSpanOf(t, p, &b, ref)
		buf[presSpan[0]] ^= 0x01
		p.Recheck()
		if err := b.DecodePresence(ref, &c); err != ErrCorrupt {
			t.Fatalf("after Recheck and flip: DecodePresence=%v, want ErrCorrupt", err)
		}
	})
}

// TestAheadUsePresence verifies Block.Ahead with UsePresence advises nothing
// for dense columns, only the exact presence bytes for new-format sparse
// columns (inline and shared, paged and unpaged), and follows legacy front or
// full-chunk verification rules on versions 30 and 31.
func TestAheadUsePresence(t *testing.T) {
	v30 := openFixture(t, "format30.part", prevPlainVersion)
	v32 := batchPart(t, presenceFormatDocs(), presenceFormatBlockRows, Options{Ordered: true}, false)

	for name, p := range map[string]*Part{"v30": v30, "v32": v32} {
		t.Run(name, func(t *testing.T) {
			var asked [][2]int
			p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
			var b Block
			if err := p.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			for _, ref := range b.Columns() {
				p.ForgetReadAhead()
				asked = asked[:0]
				b.Ahead([]Want{{ID: ref.PathID, Use: UsePresence}})
				switch {
				case ref.flags&flagSparse == 0:
					if len(asked) != 0 {
						t.Fatalf("%s (dense): UsePresence asked for %v, want none", p.Paths()[ref.PathID], asked)
					}
				case p.presenceStats:
					want := [2]int{b.start + int(ref.presenceOff), b.start + int(ref.presenceOff+ref.presence)}
					if len(asked) != 1 || asked[0] != want {
						t.Fatalf("%s: UsePresence asked for %v, want [%v]", p.Paths()[ref.PathID], asked, want)
					}
				case ref.flags&flagPaged != 0:
					want := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.front)}
					if len(asked) != 1 || asked[0] != want {
						t.Fatalf("%s (legacy paged): UsePresence asked for %v, want [%v]", p.Paths()[ref.PathID], asked, want)
					}
				default:
					want := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.length)}
					if len(asked) != 1 || asked[0] != want {
						t.Fatalf("%s (legacy unpaged): UsePresence asked for %v, want [%v]", p.Paths()[ref.PathID], asked, want)
					}
				}
				// Following DecodePresence asks for nothing more.
				asked = asked[:0]
				var col vec.Column
				if err := b.DecodePresence(&ref, &col); err != nil {
					t.Fatalf("%s DecodePresence: %v", p.Paths()[ref.PathID], err)
				}
				if len(asked) != 0 {
					t.Fatalf("%s: DecodePresence asked for %v after UsePresence", p.Paths()[ref.PathID], asked)
				}
			}

			// Multiple columns sharing one presence section coalesce to one span.
			if p.presenceStats {
				p.ForgetReadAhead()
				asked = asked[:0]
				var wants []Want
				var wantSpan [2]int
				for _, path := range []string{"shared_unpaged_a", "shared_unpaged_b", "shared_paged"} {
					id, _ := p.PathID(path)
					wants = append(wants, Want{ID: id, Use: UsePresence})
					ref := b.Path(id)[0]
					wantSpan = [2]int{b.start + int(ref.presenceOff), b.start + int(ref.presenceOff+ref.presence)}
				}
				b.Ahead(wants)
				if len(asked) != 1 || asked[0] != wantSpan {
					t.Fatalf("shared group UsePresence asked for %v, want [%v]", asked, wantSpan)
				}

				// UseValues on a shared-presence column advises only its chunk
				// span and does not split a separate request for the small
				// shared-presence prefix at the start of the block.
				p.ForgetReadAhead()
				asked = asked[:0]
				sid, _ := p.PathID("shared_unpaged_a")
				sref := b.Path(sid)[0]
				b.Ahead([]Want{{ID: sid, Use: UseValues}})
				wantChunk := [2]int{b.start + int(sref.off), b.start + int(sref.off+sref.length)}
				if len(asked) != 1 || asked[0] != wantChunk {
					t.Fatalf("shared_unpaged_a UseValues asked for %v, want [%v]", asked, wantChunk)
				}

				// DecodePresence without prior Ahead skips read-ahead for
				// presence sections smaller than minReadAhead.
				p.ForgetReadAhead()
				asked = asked[:0]
				var col vec.Column
				if err := b.DecodePresence(&sref, &col); err != nil {
					t.Fatalf("shared_unpaged_a DecodePresence: %v", err)
				}
				if sref.presence < minReadAhead && len(asked) != 0 {
					t.Fatalf("small presence (%d B) DecodePresence asked for %v, want none", sref.presence, asked)
				}
			}
		})
	}
}
