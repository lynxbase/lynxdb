package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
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
// so a Dictionary writer writes an LXPT v1 part with encShared.
func sharedDictDocs() []string {
	// format1_dict.part was written with math/rand's original generator.
	// Keep its identifiers independent of the synthetic workload generator.
	var accounts [800]string
	for i := range accounts {
		r := rand.New(rand.NewSource(int64(i)))
		var id [24]byte
		for j := range id {
			id[j] = testBase32[r.Intn(len(testBase32))]
		}
		accounts[i] = "did:plc:" + string(id[:])
	}
	docs := make([]string, 8000)
	for i := range docs {
		if i%4 == 0 {
			docs[i] = fmt.Sprintf(`{"seq":%d}`, i)
		} else {
			docs[i] = fmt.Sprintf(`{"seq":%d,"did":"%s"}`, i, accounts[(i*7)%len(accounts)])
		}
	}

	return docs
}

func openFixture(t *testing.T, name string) *Part {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	if v := binary.LittleEndian.Uint32(data[4:]); v != formatVersion {
		t.Fatalf("%s header has version %d, want %d", name, v, formatVersion)
	}
	if v := binary.LittleEndian.Uint32(data[len(data)-trailerSize+trailerVersionOffset:]); v != formatVersion {
		t.Fatalf("%s trailer has version %d, want %d", name, v, formatVersion)
	}
	p, err := Open(data)
	if err != nil {
		t.Fatalf("Open(%s): %v", name, err)
	}

	return p
}

// TestOpenReadsGoldenFixtures verifies deterministic LXPT v1 plain and dict
// golden fixtures for decode parity, 100% AddUsage byte accounting, and cold
// CachedKinds accuracy before any block directory is opened.
func TestOpenReadsGoldenFixtures(t *testing.T) {
	t.Parallel()
	plain := openFixture(t, "format1_plain.part")
	if plain.Shares() || plain.IncompatFlags()&IncompatPartDict != 0 {
		t.Fatalf("plain fixture: shares=%v incompat=%#x", plain.Shares(), plain.IncompatFlags())
	}
	assertColdKindsMatchDirectories(t, plain)
	checkDocs(t, plain, presenceFormatDocs())
	_ = presenceUsage(t, plain)

	dict := openFixture(t, "format1_dict.part")
	if !dict.Shares() || dict.IncompatFlags()&IncompatPartDict == 0 {
		t.Fatalf("dict fixture: shares=%v incompat=%#x", dict.Shares(), dict.IncompatFlags())
	}
	assertColdKindsMatchDirectories(t, dict)
	checkDocs(t, dict, sharedDictDocs())
	_ = presenceUsage(t, dict)
}

func assertColdKindsMatchDirectories(t *testing.T, p *Part) {
	t.Helper()
	// Snapshot CachedKinds before any block directory is opened.
	cold := make([]uint8, len(p.Paths()))
	for id := range p.Paths() {
		k, ok := p.CachedKinds(uint32(id))
		if !ok {
			t.Fatalf("cold CachedKinds(%q) returned ok=false", p.Paths()[id])
		}
		cold[id] = k
	}
	// Independently compute the union of column kinds from all block directories.
	want := make([]uint8, len(p.Paths()))
	var b Block
	for blk := range p.NumBlocks() {
		if err := p.OpenBlock(blk, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			want[ref.PathID] |= 1 << ref.Kind
		}
	}
	for id, path := range p.Paths() {
		if cold[id] != want[id] {
			t.Fatalf("cold CachedKinds(%q) = %#x, directory union = %#x", path, cold[id], want[id])
		}
	}
}

// presenceSpanOf returns the file-level byte range [start, end) of a column's
// presence bytes and its value bytes (or [0,0) when the column has no value
// bytes in its chunk).
func presenceSpanOf(t *testing.T, p *Part, b *Block, ref *ColumnRef) (pres, val [2]int) {
	t.Helper()
	if ref.flags&flagSparse == 0 {
		return [2]int{}, [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.length)}
	}
	pres = [2]int{b.start + int(ref.presenceOff), b.start + int(ref.presenceOff+ref.presence)}
	if ref.flags&flagSharedPresence != 0 {
		if ref.length > 0 {
			val = [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.length)}
		}

		return pres, val
	}
	if ref.length > ref.presence {
		val = [2]int{b.start + int(ref.off+ref.presence), b.start + int(ref.off+ref.length)}
	}

	return pres, val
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
// (flagSparse == 0), for paged and unpaged columns, while Decode still catches
// value corruption.
func TestDecodePresenceDenseSkipsValues(t *testing.T) {
	t.Parallel()
	golden := openFixture(t, "format1_plain.part")
	fresh := batchPart(t, presenceFormatDocs(), presenceFormatBlockRows, Options{Ordered: true}, false)
	for name, p := range map[string]*Part{"golden": golden, "fresh": fresh} {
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
				_, valSpan := presenceSpanOf(t, p, &b, ref)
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
// plain and shared-dictionary LXPT v1 parts:
//   - flips in presence bytes fail DecodePresence, Decode, DecodeShared and DecodeCodes;
//   - flips in value bytes leave DecodePresence intact (proving value bytes are
//     neither read nor hashed) while Decode, DecodeShared, DecodeCodes,
//     DecodeRows and Merge still fail with ErrCorrupt.
func TestDecodePresenceBitFlips(t *testing.T) {
	t.Parallel()
	goldenPlain := openFixture(t, "format1_plain.part")
	goldenDict := openFixture(t, "format1_dict.part")
	freshPlain := batchPart(t, presenceFormatDocs(), presenceFormatBlockRows, Options{Ordered: true}, false)
	freshDict := plannedPart(t, sharedDictDocs(), 2048, Options{NoTokenFilter: true})

	type colCase struct {
		path       string
		kind       vec.Kind
		wantPaged  bool
		wantShared bool
		wantMode   byte // presenceBitmap/List/Holes for inline
	}
	fullCols := []colCase{
		{"list_unpaged", vec.KindString, false, false, presenceList},
		{"list_paged", vec.KindString, true, false, presenceList},
		{"holes_unpaged", vec.KindString, false, false, presenceHoles},
		{"holes_paged", vec.KindString, true, false, presenceHoles},
		{"bits_unpaged", vec.KindString, false, false, presenceBitmap},
		{"bits_paged", vec.KindString, true, false, presenceBitmap},
		{"shared_unpaged_a", vec.KindString, false, true, 0},
		{"shared_unpaged_b", vec.KindInt, false, true, 0},
		{"shared_paged", vec.KindString, true, true, 0},
		{"shared_list_a", vec.KindString, false, true, 0},
		{"shared_holes_a", vec.KindString, false, true, 0},
		{"dict_paged", vec.KindString, true, false, presenceBitmap},
		{"packed_sparse", vec.KindString, false, false, presenceBitmap},
		{"const_sparse", vec.KindString, false, false, presenceBitmap},
		{"const_shared_a", vec.KindString, false, true, 0},
		{"null_sparse", vec.KindNull, false, false, presenceBitmap},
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
				if tc.wantShared {
					if ref.flags&flagSharedPresence == 0 {
						t.Fatalf("%s expected flagSharedPresence", tc.path)
					}
				} else if b.data[ref.off] != tc.wantMode {
					t.Fatalf("%s presence mode=%d, want %d", tc.path, b.data[ref.off], tc.wantMode)
				}

				var wantPres vec.Column
				if err := b.DecodePresence(ref, &wantPres); err != nil {
					t.Fatalf("intact DecodePresence: %v", err)
				}
				wantRows := vec.MaskIndexes(nil, presenceMask(&wantPres))

				presSpan, valSpan := presenceSpanOf(t, p, &b, ref)

				// 1. Flip bytes in presence section.
				for _, off := range sampleOffsets(presSpan) {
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
					if bref.enc == encDict {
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
					if err := bb.DecodePresence(bref, &c); err != nil {
						t.Fatalf("value flip at %d: DecodePresence=%v, want nil", off, err)
					}
					gotRows := vec.MaskIndexes(nil, presenceMask(&c))
					if !slices.Equal(gotRows, wantRows) {
						t.Fatalf("value flip at %d: presence rows changed", off)
					}
					if err := bb.Decode(bref, &c); err != ErrCorrupt {
						t.Fatalf("value flip at %d: Decode=%v, want ErrCorrupt", off, err)
					}
					if bref.Shared() {
						if _, err := bb.DecodeShared(bref, &c, nil); err != ErrCorrupt {
							t.Fatalf("value flip at %d: DecodeShared=%v, want ErrCorrupt", off, err)
						}
						if bref.flags&flagSparse != 0 {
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
					if bref.enc == encDict && off >= b.start+int(ref.off+ref.head) {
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

	t.Run("golden_plain", func(t *testing.T) { checkPart(t, goldenPlain, fullCols) })
	t.Run("fresh_plain", func(t *testing.T) { checkPart(t, freshPlain, fullCols) })
	sharedCols := []colCase{{"did", vec.KindString, false, false, presenceBitmap}}
	t.Run("golden_dict", func(t *testing.T) {
		if !goldenDict.Shares() {
			t.Fatal("golden dict fixture has no dictionary")
		}
		checkPart(t, goldenDict, sharedCols)
	})
	t.Run("fresh_dict", func(t *testing.T) {
		if !freshDict.Shares() {
			t.Fatal("fresh dict part has no dictionary")
		}
		checkPart(t, freshDict, sharedCols)
	})

	// Recheck clears cached soundPresence so subsequent corruption is caught.
	t.Run("recheck", func(t *testing.T) {
		buf := slices.Clone(freshPlain.data)
		p, b, ref := openBlockCol(t, buf, 0, "bits_unpaged", vec.KindString)
		var c vec.Column
		if err := b.DecodePresence(ref, &c); err != nil {
			t.Fatal(err)
		}
		presSpan, _ := presenceSpanOf(t, p, &b, ref)
		buf[presSpan[0]] ^= 0x01
		p.Recheck()
		if err := b.DecodePresence(ref, &c); err != ErrCorrupt {
			t.Fatalf("after Recheck and flip: DecodePresence=%v, want ErrCorrupt", err)
		}
	})
}

// TestAheadUsePresence verifies Block.Ahead with UsePresence advises nothing
// for dense columns and only the exact presence bytes for sparse columns
// (inline and shared, paged and unpaged).
func TestAheadUsePresence(t *testing.T) {
	t.Parallel()
	golden := openFixture(t, "format1_plain.part")
	fresh := batchPart(t, presenceFormatDocs(), presenceFormatBlockRows, Options{Ordered: true}, false)

	for name, p := range map[string]*Part{"golden": golden, "fresh": fresh} {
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
				if ref.flags&flagSparse == 0 {
					if len(asked) != 0 {
						t.Fatalf("%s (dense): UsePresence asked for %v, want none", p.Paths()[ref.PathID], asked)
					}
				} else {
					want := [2]int{b.start + int(ref.presenceOff), b.start + int(ref.presenceOff+ref.presence)}
					if len(asked) != 1 || asked[0] != want {
						t.Fatalf("%s: UsePresence asked for %v, want [%v]", p.Paths()[ref.PathID], asked, want)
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
		})
	}
}
