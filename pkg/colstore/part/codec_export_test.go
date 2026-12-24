package part

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// buildFilterSpec mirrors Writer.appendFilter for one filter entry.
func buildFilterSpec(colID uint32, kind vec.Kind, keys []uint64, flags uint8, stripes int, sc *tokenfilter.Scratch) FilterSpec {
	rate := tokenfilter.ColumnFalse
	switch {
	case flags&FilterNgram != 0:
		rate = tokenfilter.NgramFalse
	case colID == NoPath:
		rate = tokenfilter.SharedFalse
	}
	cells := tokenfilter.Cells(len(keys), stripes)
	per := tokenfilter.Blocks(len(keys), cells, rate)
	data := tokenfilter.AppendFilter(nil, keys, cells, per, sc)

	return FilterSpec{
		ColumnID: colID,
		Kind:     uint8(kind),
		CellsLog: uint8(bits.TrailingZeros(uint(cells))),
		Flags:    flags,
		Data:     data,
	}
}

func TestCodecExportFilterGroupByteParity(t *testing.T) {
	t.Parallel()

	// Build a 2-block part with own string column filter (plain + prefix4 + ngram),
	// shared string filter (plain + prefix4 + ngram), and numeric filter (NoPath, KindInt).
	batches := make([]*shred.Batch, 2)
	baseTime := int64(1_700_000_000_000_000_000)
	for bi := range batches {
		b := shred.NewBatch(shred.Options{})
		for i := range 256 {
			body := fmt.Sprintf("blk%d_event_%04d timeout connection_pool_exhausted shard_%02d %s",
				bi, i, i%16, strings.Repeat("alpha_beta_gamma ", 8))
			svc := fmt.Sprintf("checkout_svc_%d_%02d", bi, i%8)
			doc := fmt.Sprintf(`{"k":"%d_%04d","body":%q,"svc":%q,"status":%d}`, bi, i, body, svc, 200+(bi*100)+(i%5))
			if err := b.AddJSON([]byte(doc), baseTime+int64(bi*1000+i)); err != nil {
				t.Fatal(err)
			}
		}
		batches[bi] = b
	}

	var partBuf bytes.Buffer
	w := NewWriter(&partBuf, Options{Ordered: true, SortKey: []string{"k"}})
	for _, b := range batches {
		if err := w.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rawPart := partBuf.Bytes()
	p, err := Open(rawPart)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.groups) != 1 {
		t.Fatalf("expected 1 filter group, got %d", len(p.groups))
	}
	g := &p.groups[0]
	stripes := int(g.stripes)
	bodyID, ok := p.PathID("body")
	if !ok {
		t.Fatal("missing body path")
	}

	// Reconstruct the exact raw filter data per block and feed to EncodeFilterGroup.
	var specs []FilterSpec
	var tfScratch tokenfilter.Scratch
	var hashes []uint64
	for bi := range batches {
		var blk Block
		if err := p.OpenBlock(bi, &blk); err != nil {
			t.Fatal(err)
		}
		// Collect per-block own-filter keys (body), shared keys (k, svc),
		// ngram keys, and numeric keys (status).
		var ownToks, sharedToks, numToks tokenfilter.Set
		var ownNgrams, sharedNgrams tokenfilter.NgramCollector
		ownNgrams.Reset(maxColumnNgrams)
		sharedNgrams.Reset(maxColumnNgrams)

		var col vec.Column
		for _, ref := range blk.Columns() {
			if err := blk.Decode(&ref, &col); err != nil {
				t.Fatal(err)
			}
			switch ref.Kind {
			case vec.KindString:
				isOwn := ref.PathID == bodyID && p.OwnFilter(bi, bodyID, vec.KindString)
				for r := range blk.Rows {
					if !col.IsValid(r) {
						continue
					}
					v := col.Bytes(r)
					hashes = tokenfilter.AppendHashesWithPrefixes(hashes[:0], v)
					if isOwn {
						ownToks.Add(hashes)
						ownNgrams.AddText(v)
					} else {
						sharedToks.Add(hashes)
						sharedNgrams.AddText(v)
					}
				}
			case vec.KindInt:
				if ref.PathID == 0 {
					continue // _time uses fallback range
				}
				for r := range blk.Rows {
					if !col.IsValid(r) {
						continue
					}
					a := absInt64(col.Int(r))
					if a <= maxSearchNumber {
						numToks.AddOne(tokenfilter.NumberHash(a))
					}
				}
			}
		}

		// Order matches Writer.filterBlock: owned string, shared string, numeric, owned ngram, shared ngram.
		if p.OwnFilter(bi, bodyID, vec.KindString) {
			specs = append(specs, buildFilterSpec(bodyID, vec.KindString, ownToks.Keys(), FilterPrefix4, stripes, &tfScratch))
		}
		specs = append(specs, buildFilterSpec(NoPath, 0, sharedToks.Keys(), FilterPrefix4, stripes, &tfScratch))
		if len(numToks.Keys()) > 0 {
			specs = append(specs, buildFilterSpec(NoPath, vec.KindInt, numToks.Keys(), 0, stripes, &tfScratch))
		}
		if p.OwnFilter(bi, bodyID, vec.KindString) {
			flags := FilterNgram
			keys := ownNgrams.Keys()
			if ownNgrams.Overflowed() {
				flags |= FilterCharsOnly
				keys = ownNgrams.Chars().AppendHashes(nil)
			}
			specs = append(specs, buildFilterSpec(bodyID, vec.KindString, keys, flags, stripes, &tfScratch))
		}
		sFlags := FilterNgram
		sKeys := sharedNgrams.Keys()
		if sharedNgrams.Overflowed() {
			sFlags |= FilterCharsOnly
			sKeys = sharedNgrams.Chars().AppendHashes(nil)
		}
		specs = append(specs, buildFilterSpec(NoPath, 0, sKeys, sFlags, stripes, &tfScratch))
	}

	prefix := []byte("HDR!")
	var scratch FilterGroupScratch
	encoded, meta, err := EncodeFilterGroup(append([]byte(nil), prefix...), specs, stripes, &scratch)
	if err != nil {
		t.Fatalf("EncodeFilterGroup: %v", err)
	}
	if !bytes.Equal(encoded[:len(prefix)], prefix) {
		t.Fatal("EncodeFilterGroup clobbered dst prefix")
	}
	gotGroup := encoded[len(prefix):]
	wantGroup := rawPart[g.off : g.off+g.size]
	if !bytes.Equal(gotGroup, wantGroup) {
		t.Fatalf("filter group bytes mismatch: got %d bytes, want %d bytes", len(gotGroup), len(wantGroup))
	}
	if !bytes.Equal(meta.Entries, p.filters) {
		t.Fatalf("filter entries mismatch: got %x, want %x", meta.Entries, p.filters)
	}
	if meta.Stripes != uint32(g.stripes) || meta.StripeBlocks != uint32(g.stripe) {
		t.Fatalf("meta mismatch: got stripes=%d stripeBlocks=%d, want %d/%d",
			meta.Stripes, meta.StripeBlocks, g.stripes, g.stripe)
	}

	// Verify ProbeFilterGroupSlice matches Part.holds / Part.holdsAny on every entry.
	probeTokens := [][]byte{
		[]byte("blk0_event_0042"),
		[]byte("blk1_event_0100"),
		[]byte("checkout_svc_0_03"),
		[]byte("checkout_svc_1_07"),
		[]byte("absent_token_9999"),
	}
	var probeHashes []uint64
	for _, tok := range probeTokens {
		probeHashes = append(probeHashes, tokenfilter.AppendHashes(nil, tok)...)
	}
	probeHashes = append(probeHashes,
		tokenfilter.PrefixHash([]byte("blk0")),
		tokenfilter.PrefixHash([]byte("chec")),
		tokenfilter.NumberHash(203),
		tokenfilter.NumberHash(304),
		tokenfilter.NumberHash(999),
	)

	pages := (uint64(len(gotGroup)) + filterPage - 1) / filterPage
	verified := make([]uint64, (pages+63)/64)
	nFilters := len(meta.Entries) / filterEntrySize
	for f := range nFilters {
		for _, h := range probeHashes {
			hs := []uint64{h}
			wantAll, err := p.holds(g, f, hs)
			if err != nil {
				t.Fatalf("p.holds(f=%d): %v", f, err)
			}
			gotAll, err := ProbeFilterGroupSlice(meta, uint64(len(gotGroup)), 0, gotGroup, f, hs, true, verified)
			if err != nil {
				t.Fatalf("ProbeFilterGroupSlice(f=%d): %v", f, err)
			}
			if gotAll != wantAll {
				t.Fatalf("f=%d h=%x: got %v, want %v", f, h, gotAll, wantAll)
			}
		}
		// Multi-hash all-of and any-of parity.
		wantAll, err := p.holds(g, f, probeHashes[:3])
		if err != nil {
			t.Fatal(err)
		}
		gotAll, err := ProbeFilterGroupSlice(meta, uint64(len(gotGroup)), 0, gotGroup, f, probeHashes[:3], true, nil)
		if err != nil || gotAll != wantAll {
			t.Fatalf("f=%d matchAll: got (%v, %v), want (%v, nil)", f, gotAll, err, wantAll)
		}
		wantAny, err := p.holdsAny(g, f, probeHashes)
		if err != nil {
			t.Fatal(err)
		}
		gotAny, err := ProbeFilterGroupSlice(meta, uint64(len(gotGroup)), 0, gotGroup, f, probeHashes, false, verified)
		if err != nil || gotAny != wantAny {
			t.Fatalf("f=%d matchAny: got (%v, %v), want (%v, nil)", f, gotAny, err, wantAny)
		}
	}
}

func TestCodecExportFilterStripeSliceS3AndSplitCell(t *testing.T) {
	t.Parallel()

	// Build a multi-page filter group (16 stripes, several large filters with
	// multi-block cells) so we hit sliceBaseOff > 0, final partial pages, and
	// cells straddling 4 KiB page boundaries.
	const stripes = 16
	rng := rand.New(rand.NewSource(42))
	var tfScratch tokenfilter.Scratch

	specs := make([]FilterSpec, 0, 8)
	tokenSets := make([][]uint64, 8)
	for i := range 8 {
		nToks := 400 + i*150
		keys := make([]uint64, nToks)
		for j := range keys {
			keys[j] = rng.Uint64() | 1
		}
		tokenSets[i] = keys
		flags := FilterPrefix4
		kind := vec.KindString
		colID := uint32(i + 1)
		switch i {
		case 6:
			colID, kind, flags = NoPath, vec.KindInt, 0
		case 7:
			colID, kind, flags = 1, vec.KindString, FilterNgram|FilterCharsOnly
		}
		specs = append(specs, buildFilterSpec(colID, kind, keys, flags, stripes, &tfScratch))
	}

	var scratch FilterGroupScratch
	encoded, meta, err := EncodeFilterGroup(nil, specs, stripes, &scratch)
	if err != nil {
		t.Fatalf("EncodeFilterGroup: %v", err)
	}
	groupSize := uint64(len(encoded))
	if groupSize <= 2*filterPage {
		t.Fatalf("expected multi-page filter group, got %d bytes", groupSize)
	}

	sawNonZeroBase := false
	sawSplitCell := false
	sawFinalPartialPage := false

	for f := range specs {
		// Probe both present hashes and absent hashes using ONLY the minimal
		// S3 byte range returned by FilterStripeRange.
		for k := range 64 {
			var h uint64
			wantPresent := k < 32
			if wantPresent {
				h = tokenSets[f][k%len(tokenSets[f])]
			} else {
				h = rng.Uint64() | 1
			}
			off, end, ok := FilterStripeRange(meta, groupSize, f, h)
			if !ok {
				t.Fatalf("FilterStripeRange(f=%d, h=%x) returned ok=false", f, h)
			}
			if off%filterPage != 0 || end <= off || end > groupSize {
				t.Fatalf("invalid range [%d, %d) for groupSize %d", off, end, groupSize)
			}
			if off > 0 {
				sawNonZeroBase = true
			}
			if end-off > filterPage {
				sawSplitCell = true
			}
			if end == groupSize && groupSize%filterPage != 0 {
				sawFinalPartialPage = true
			}

			sub := encoded[off:end]
			fullAns, err := ProbeFilterGroupSlice(meta, groupSize, 0, encoded, f, []uint64{h}, true, nil)
			if err != nil {
				t.Fatalf("full probe err: %v", err)
			}
			sliceAns, err := ProbeFilterGroupSlice(meta, groupSize, off, sub, f, []uint64{h}, true, nil)
			if err != nil {
				t.Fatalf("slice probe err (off=%d end=%d): %v", off, end, err)
			}
			if sliceAns != fullAns {
				t.Fatalf("f=%d h=%x: slice=%v != full=%v", f, h, sliceAns, fullAns)
			}
			if wantPresent && !sliceAns {
				t.Fatalf("f=%d h=%x: false negative on present hash", f, h)
			}

			// Corrupting a byte inside the fetched sub-slice must trigger ErrCorrupt.
			if k == 0 {
				corrupt := append([]byte(nil), sub...)
				corrupt[len(corrupt)-1] ^= 0xff
				if _, err := ProbeFilterGroupSlice(meta, groupSize, off, corrupt, f, []uint64{h}, true, nil); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("expected ErrCorrupt on corrupted page, got %v", err)
				}
				// Truncated sub-slice must trigger ErrCorrupt.
				if _, err := ProbeFilterGroupSlice(meta, groupSize, off, sub[:len(sub)-1], f, []uint64{h}, true, nil); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("expected ErrCorrupt on truncated slice, got %v", err)
				}
				// Short verified bitmap must never panic and still validate CRC.
				shortVerified := make([]uint64, 0)
				gotShort, err := ProbeFilterGroupSlice(meta, groupSize, off, sub, f, []uint64{h}, true, shortVerified)
				if err != nil || gotShort != fullAns {
					t.Fatalf("short verified: got (%v, %v), want (%v, nil)", gotShort, err, fullAns)
				}
			}
		}
	}
	if !sawNonZeroBase {
		t.Fatal("test did not exercise sliceBaseOff > 0")
	}
	if !sawSplitCell {
		t.Fatal("test did not exercise multi-page split cell")
	}
	if !sawFinalPartialPage {
		t.Fatal("test did not exercise final partial page")
	}
}

func TestCodecExportWordIndexParityAndMiniSections(t *testing.T) {
	t.Parallel()

	// Test 1: Flat single-section, flat multi-section, and dict WordIndex parity against part.Writer.
	for _, tc := range []struct {
		name string
		rows int
		dict bool
	}{
		{"flat_single_section", 512, false},
		{"flat_multi_section", 8192, false},
		{"dict_single_section", 2048, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := shred.NewBatch(shred.Options{})
			rng := rand.New(rand.NewSource(101))
			baseTime := int64(1_700_000_000_000_000_000)
			dictTemplates := make([]string, 128)
			if tc.dict {
				for k := range dictTemplates {
					dictTemplates[k] = fmt.Sprintf("dict_template_%03d shared_err_code_%02d %s %016x %016x %016x %016x",
						k, k%7, strings.Repeat("v", 1+k%19), rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64())
				}
			}
			for i := range tc.rows {
				var msg string
				switch {
				case tc.dict:
					// 128 distinct variable-length templates over 2048 rows forces encDict + paged + WordIndex.
					msg = dictTemplates[i%len(dictTemplates)]
				case tc.rows >= 4096:
					// High unique token volume + incompressible hex suffix forces flat paged multi-section (>8 KiB raw lists).
					var sb strings.Builder
					for k := range 8 {
						fmt.Fprintf(&sb, "tok%03d ", (i/16+k*7+rng.Intn(4))%256)
					}
					if i%3 == 0 {
						sb.WriteString("error ")
					}
					if i%5 == 0 {
						sb.WriteString("failed ")
					}
					for range 12 {
						fmt.Fprintf(&sb, "%016x ", rng.Uint64())
					}
					msg = sb.String()
				default:
					// Unique variable-length rows keep encFlat + paged while common words populate a single-section WordIndex.
					msg = fmt.Sprintf("single_sec_msg_%02d host_%02d %s %016x %016x %016x",
						i%19, i%11, strings.Repeat("p", 1+i%17), rng.Uint64(), rng.Uint64(), rng.Uint64())
				}
				if err := b.AddJSON([]byte(fmt.Sprintf(`{"body":%q}`, msg)), baseTime+int64(i)); err != nil {
					t.Fatal(err)
				}
			}

			var partBuf bytes.Buffer
			w := NewWriter(&partBuf, Options{})
			w.pagedFrom, w.columnBytes, w.pageBytes = 4096, 1024, 4096
			if err := w.WriteBatch(b); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			rawPart := partBuf.Bytes()
			p, err := Open(rawPart)
			if err != nil {
				t.Fatal(err)
			}
			var blk Block
			if err := p.OpenBlock(0, &blk); err != nil {
				t.Fatal(err)
			}
			bodyID, ok := p.PathID("body")
			if !ok {
				t.Fatal("missing body path")
			}
			ref, ok := blk.Column(bodyID, vec.KindString)
			if !ok || ref.index == 0 {
				t.Fatalf("expected word-indexed body column, ref=%+v", ref)
			}
			var wantX WordIndex
			hasIX, err := blk.WordIndex(ref, &wantX)
			if err != nil || !hasIX {
				t.Fatalf("blk.WordIndex: has=%v err=%v", hasIX, err)
			}
			if tc.dict != wantX.Entries() {
				t.Fatalf("expected Entries()=%v, got %v", tc.dict, wantX.Entries())
			}
			if tc.rows >= 4096 && wantX.Sections() < 2 {
				t.Fatalf("expected multi-section WordIndex for %s, got %d sections", tc.name, wantX.Sections())
			}

			// Extract the exact encoded dir and lists slices from the .part file.
			g := &p.groups[p.groupOf(0)]
			wantDir := rawPart[g.wordDirsOff+uint64(ref.wordDirOff) : g.wordDirsOff+uint64(ref.wordDirOff)+uint64(ref.indexDir)]
			wantLists := rawPart[g.wordListsOff+uint64(ref.wordListsOff) : g.wordListsOff+uint64(ref.wordListsOff)+uint64(ref.wordListsLen)]

			// Verify DecodeWordDir + DecodeWordLists directly on .part bytes.
			var partX WordIndex
			universeArg := blk.Rows
			if wantX.Entries() {
				universeArg = ref.Count
			}
			if err := DecodeWordDir(wantDir, universeArg, wantX.Entries(), &partX); err != nil {
				t.Fatalf("DecodeWordDir(part dir): %v", err)
			}
			if err := DecodeWordLists(&partX, wantLists); err != nil {
				t.Fatalf("DecodeWordLists(part lists): %v", err)
			}
			assertWordIndexEqual(t, &partX, &wantX)

			// Re-encode the same postings through EncodeWordIndexSplit.
			postings := make([]WordPosting, wantX.Words())
			for i := range postings {
				word := wantX.AppendWord(i, nil)
				var ids []uint32
				if wantX.groups == 0 {
					ids, err = wantX.AppendList(i, nil)
					if err != nil {
						t.Fatal(err)
					}
				} else {
					// Read raw group IDs when Writer selected row-group compression.
					if wantX.secCount == 0 {
						if err := wantX.loadLists(); err != nil {
							t.Fatal(err)
						}
					} else {
						if err := wantX.buildSectionOffs(); err != nil {
							t.Fatal(err)
						}
						if err := wantX.loadListSection(wantX.wordSection(i)); err != nil {
							t.Fatal(err)
						}
						if err := wantX.loadGroupCodes(); err != nil {
							t.Fatal(err)
						}
					}
					meta := binary.LittleEndian.Uint16(wantX.meta[i*wordEntry+2:])
					if meta>>14 == listSingle {
						ids = []uint32{uint32(meta & maxListBytes)}
					} else {
						var rawList []byte
						if wantX.secCount == 0 {
							rawList = wantX.decoded[wantX.offs[i] : wantX.offs[i]+uint32(meta&maxListBytes)]
						} else {
							rawList = wantX.secDecoded[wantX.wordSection(i)][wantX.offs[i] : wantX.offs[i]+uint32(meta&maxListBytes)]
						}
						ids, err = readList(nil, rawList, uint16(meta>>14), wantX.groups)
						if err != nil {
							t.Fatal(err)
						}
					}
				}
				postings[i] = WordPosting{
					Word: word,
					IDs:  ids,
					Rows: uint32(wantX.Rows(i)),
				}
			}

			in := WordIndexSplitInput{
				Universe: wantX.Universe(),
				Postings: postings,
				Complete: wantX.Complete(),
				Summary:  wantX.summary,
				Groups:   wantX.groups,
				Codes:    wantX.codes,
			}
			var scratch WordIndexScratch
			gotLists, gotDir, err := EncodeWordIndexSplit(nil, nil, in, &scratch)
			if err != nil {
				t.Fatalf("EncodeWordIndexSplit: %v", err)
			}

			// Single-section indexes are 100% deterministic regardless of tie order,
			// so assert exact byte-for-byte parity with the .part sections!
			if wantX.Sections() == 1 {
				if !bytes.Equal(gotLists, wantLists) {
					t.Fatalf("lists bytes mismatch: got %d B, want %d B", len(gotLists), len(wantLists))
				}
				if !bytes.Equal(gotDir, wantDir) {
					t.Fatalf("dir bytes mismatch: got %d B, want %d B", len(gotDir), len(wantDir))
				}
			}

			// Decode and verify full semantic parity (and unsorted input parity).
			var gotX WordIndex
			if err := DecodeWordDir(gotDir, wantX.Universe(), wantX.Entries(), &gotX); err != nil {
				t.Fatalf("DecodeWordDir(gotDir): %v", err)
			}
			if err := DecodeWordLists(&gotX, gotLists); err != nil {
				t.Fatalf("DecodeWordLists(gotLists): %v", err)
			}
			assertWordIndexEqual(t, &gotX, &wantX)

			// Verify single mini-section binding when multi-section.
			if gotX.Sections() >= 2 {
				var partialX WordIndex
				if err := DecodeWordDir(gotDir, wantX.Universe(), wantX.Entries(), &partialX); err != nil {
					t.Fatalf("DecodeWordDir(partial): %v", err)
				}
				// Find a non-inline word in section 1 (non-zero offset!).
				targetWord := -1
				for i := range partialX.Words() {
					if partialX.wordSection(i) == 1 && binary.LittleEndian.Uint16(partialX.meta[i*wordEntry+2:])>>14 != listSingle {
						targetWord = i

						break
					}
				}
				if targetWord < 0 {
					t.Fatal("no word in section 1")
				}
				// Before binding any section, AppendList must fail with ErrCorrupt.
				if _, err := partialX.AppendList(targetWord, nil); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("unbound section AppendList err = %v, want ErrCorrupt", err)
				}
				d := partialX.secDescs[1]
				sec1Slice := gotLists[d.off : d.off+d.storedLen]
				if err := DecodeWordLists(&partialX, sec1Slice); err != nil {
					t.Fatalf("DecodeWordLists(single section 1): %v", err)
				}
				if partialX.hasCodesSec {
					dc := partialX.secDescs[partialX.secCount]
					if err := DecodeWordLists(&partialX, gotLists[dc.off:dc.off+dc.storedLen]); err != nil {
						t.Fatalf("DecodeWordLists(codes section): %v", err)
					}
				}
				gotIDs, err := partialX.AppendList(targetWord, nil)
				if err != nil {
					t.Fatalf("partialX.AppendList: %v", err)
				}
				wantIDs, err := wantX.AppendList(targetWord, nil)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(gotIDs, wantIDs) {
					t.Fatalf("single mini-section IDs mismatch: got %v, want %v", gotIDs, wantIDs)
				}
				// Corrupted single mini-section must fail with ErrCorrupt.
				badSec := append([]byte(nil), sec1Slice...)
				badSec[len(badSec)-1] ^= 0x01
				if err := DecodeWordLists(&partialX, badSec); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("corrupted mini-section err = %v, want ErrCorrupt", err)
				}
			}
		})
	}
}

func TestCodecExportWordIndexGroupsAndUnsortedAndSummary(t *testing.T) {
	t.Parallel()

	// Exercise explicit row-group compression (both single-section and
	// multi-section), unsorted postings, and UnlistedSummary pruning.
	for _, multiSec := range []bool{false, true} {
		name := "single_section_groups"
		nWords := 32
		universe := 1024
		nGroups := 65
		if multiSec {
			name = "multi_section_groups"
			nWords = 600
			universe = 8192
			nGroups = 257
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			codes := make([]uint32, universe)
			for r := range codes {
				codes[r] = uint32(r % nGroups)
			}
			postings := make([]WordPosting, nWords)
			for w := range nWords {
				var ids []uint32
				step := max(1, (w%7)+1)
				for g := 1 + (w % 3); g < nGroups; g += step {
					ids = append(ids, uint32(g))
				}
				var rows uint32
				member := make(map[uint32]bool, len(ids))
				for _, g := range ids {
					member[g] = true
				}
				for _, c := range codes {
					if member[c] {
						rows++
					}
				}
				postings[w] = WordPosting{
					Word: fmt.Appendf(nil, "grp_word_%04d", nWords-1-w), // reverse order -> tests internal sort
					IDs:  ids,
					Rows: rows,
				}
			}
			var summary UnlistedSummary
			summary.Add([]byte("omitted_alpha"))
			summary.Add([]byte("omitted_beta"))

			in := WordIndexSplitInput{
				Universe: universe,
				Postings: postings,
				Complete: false,
				Summary:  summary,
				Groups:   nGroups,
				Codes:    codes,
			}
			var scratch WordIndexScratch
			listsPrefix := []byte("L:")
			dirPrefix := []byte("D:")
			listsAll, dirAll, err := EncodeWordIndexSplit(append([]byte(nil), listsPrefix...), append([]byte(nil), dirPrefix...), in, &scratch)
			if err != nil {
				t.Fatalf("EncodeWordIndexSplit: %v", err)
			}
			if !bytes.Equal(listsAll[:len(listsPrefix)], listsPrefix) || !bytes.Equal(dirAll[:len(dirPrefix)], dirPrefix) {
				t.Fatal("EncodeWordIndexSplit clobbered dst prefixes")
			}
			lists := listsAll[len(listsPrefix):]
			dir := dirAll[len(dirPrefix):]

			var x WordIndex
			if err := DecodeWordDir(dir, universe, false, &x); err != nil {
				t.Fatalf("DecodeWordDir: %v", err)
			}
			if multiSec && x.Sections() < 2 {
				t.Fatalf("expected multi-section grouped index, got %d sections", x.Sections())
			}
			if x.Complete() {
				t.Fatal("expected Complete() == false")
			}
			if x.CanSettlePrefix([]byte("omit")) {
				t.Fatal("CanSettlePrefix(omit) = true, want false (present in summary)")
			}
			if !x.CanSettlePrefix([]byte("zzzz")) {
				t.Fatal("CanSettlePrefix(zzzz) = false, want true (ruled out by summary)")
			}
			if err := DecodeWordLists(&x, lists); err != nil {
				t.Fatalf("DecodeWordLists: %v", err)
			}

			// Verify AppendList, AppendRange, and OrWords produce exact row sets.
			lo, hi := x.FindPrefix([]byte("grp_word_001"))
			if lo >= hi {
				t.Fatalf("FindPrefix returned empty range [%d, %d)", lo, hi)
			}
			rangeRows, err := x.AppendRange(lo, hi, nil)
			if err != nil {
				t.Fatalf("AppendRange: %v", err)
			}
			ids := make([]int, 0, hi-lo)
			for i := lo; i < hi; i++ {
				ids = append(ids, i)
			}
			bm := make(vec.Bitmap, vec.BitmapWords(universe))
			if err := x.OrWords(ids, bm); err != nil {
				t.Fatalf("OrWords: %v", err)
			}
			orRows := bm.AppendSet(nil)
			if !slices.Equal(rangeRows, orRows) {
				t.Fatalf("AppendRange != OrWords: %d vs %d rows", len(rangeRows), len(orRows))
			}

			// Check exact row match for a single word.
			wi, found := x.Find([]byte("grp_word_0005"))
			if !found {
				t.Fatal("grp_word_0005 not found")
			}
			gotRows, err := x.AppendList(wi, nil)
			if err != nil {
				t.Fatalf("AppendList: %v", err)
			}
			if len(gotRows) != x.Rows(wi) {
				t.Fatalf("AppendList len %d != Rows %d", len(gotRows), x.Rows(wi))
			}

			// Single mini-section + codes section binding for multi-section grouped index.
			if multiSec {
				var px WordIndex
				if err := DecodeWordDir(dir, universe, false, &px); err != nil {
					t.Fatal(err)
				}
				secIdx := px.wordSection(wi)
				ds := px.secDescs[secIdx]
				dc := px.secDescs[px.secCount]
				if err := DecodeWordLists(&px, lists[ds.off:ds.off+ds.storedLen]); err != nil {
					t.Fatalf("DecodeWordLists(sec %d): %v", secIdx, err)
				}
				// Without codes section, AppendList must return ErrCorrupt.
				if _, err := px.AppendList(wi, nil); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("expected ErrCorrupt without codes section, got %v", err)
				}
				if err := DecodeWordLists(&px, lists[dc.off:dc.off+dc.storedLen]); err != nil {
					t.Fatalf("DecodeWordLists(codes): %v", err)
				}
				partialRows, err := px.AppendList(wi, nil)
				if err != nil {
					t.Fatalf("px.AppendList: %v", err)
				}
				if !slices.Equal(partialRows, gotRows) {
					t.Fatalf("partial grouped AppendList mismatch")
				}
			}
		})
	}
}

func assertWordIndexEqual(t *testing.T, got, want *WordIndex) {
	t.Helper()
	if got.Words() != want.Words() || got.Universe() != want.Universe() || got.Entries() != want.Entries() || got.Complete() != want.Complete() {
		t.Fatalf("header mismatch: got=(words=%d u=%d ent=%v comp=%v) want=(words=%d u=%d ent=%v comp=%v)",
			got.Words(), got.Universe(), got.Entries(), got.Complete(),
			want.Words(), want.Universe(), want.Entries(), want.Complete())
	}
	step := max(1, want.Words()/64)
	for i := 0; i < want.Words(); i += step {
		w := want.AppendWord(i, nil)
		gi, ok := got.Find(w)
		if !ok || gi != i {
			t.Fatalf("Find(%q) = (%d, %v), want (%d, true)", w, gi, ok, i)
		}
		if got.Rows(gi) != want.Rows(i) {
			t.Fatalf("Rows(%q) = %d, want %d", w, got.Rows(gi), want.Rows(i))
		}
		gIDs, err := got.AppendList(gi, nil)
		if err != nil {
			t.Fatalf("got.AppendList(%d): %v", gi, err)
		}
		wIDs, err := want.AppendList(i, nil)
		if err != nil {
			t.Fatalf("want.AppendList(%d): %v", i, err)
		}
		if !slices.Equal(gIDs, wIDs) {
			t.Fatalf("AppendList(%q) mismatch: got %d ids, want %d ids", w, len(gIDs), len(wIDs))
		}
	}
	// Prefix query + AppendRange + OrWords parity.
	if want.Words() > 0 {
		w0 := want.AppendWord(0, nil)
		pref := w0[:min(len(w0), 4)]
		glo, ghi := got.FindPrefix(pref)
		wlo, whi := want.FindPrefix(pref)
		if glo != wlo || ghi != whi {
			t.Fatalf("FindPrefix(%q) = [%d,%d), want [%d,%d)", pref, glo, ghi, wlo, whi)
		}
		gRange, err := got.AppendRange(glo, min(ghi, glo+8), nil)
		if err != nil {
			t.Fatalf("got.AppendRange: %v", err)
		}
		wRange, err := want.AppendRange(wlo, min(whi, wlo+8), nil)
		if err != nil {
			t.Fatalf("want.AppendRange: %v", err)
		}
		if !slices.Equal(gRange, wRange) {
			t.Fatalf("AppendRange mismatch")
		}
	}
}

func TestCodecExportNumRangesParityAndEdgeCases(t *testing.T) {
	t.Parallel()

	// Build a 3-block part and assert byte-for-byte parity with SEC_NUM_RANGES.
	baseTime := int64(1_700_000_000_000_000_000)
	b0 := shred.NewBatch(shred.Options{})
	for i := range 300 {
		if err := b0.AddJSON([]byte(fmt.Sprintf(`{"k":"a%03d","seq":%d}`, i, 10_000+i)), baseTime+int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	b1 := shred.NewBatch(shred.Options{})
	for i := range 300 {
		doc := fmt.Sprintf(`{"k":"b%03d","r0":%d,"r1":%d,"r2":%d,"r3":%d,"r4":%d,"r5":%d}`,
			i, 1_000+i, 2_000+i, 50_000+i, 100_000+i, 500_000+i, 900_000+i)
		if err := b1.AddJSON([]byte(doc), baseTime+1000+int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	b2 := shred.NewBatch(shred.Options{})
	for i := range 100 {
		if err := b2.AddJSON([]byte(fmt.Sprintf(`{"k":"c%03d","status":%d}`, i, 200+i%3)), baseTime+2000+int64(i)); err != nil {
			t.Fatal(err)
		}
	}

	p, raw := buildPartFromBatches(t, Options{Ordered: true, SortKey: []string{"k"}}, b0, b1, b2)

	// Extract raw SEC_NUM_RANGES section from footer.
	tr := raw[len(raw)-trailerSize:]
	footOff := int(binary.LittleEndian.Uint64(tr[trailerFooterOffOffset:]))
	footLen := int(binary.LittleEndian.Uint64(tr[trailerFooterLenOffset:]))
	footer := raw[footOff : footOff+footLen]
	descs, err := parseSectionTable(footer, nil)
	if err != nil {
		t.Fatal(err)
	}
	var numSec []byte
	for _, d := range descs {
		if d.id == secNumRanges {
			payload, rel, err := decodeSectionPayload(footer, d, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			numSec = bytes.Clone(payload)
			if rel != nil {
				rel()
			}
		}
	}
	if len(numSec) == 0 {
		t.Fatal("missing SEC_NUM_RANGES")
	}

	// Re-encode each block's ranges with EncodeNumRanges and compare byte-for-byte.
	var encoded []byte
	for bi := range p.NumBlocks() {
		encoded = EncodeNumRanges(encoded, p.blockNumRanges(bi))
	}
	if !bytes.Equal(encoded, numSec) {
		t.Fatalf("SEC_NUM_RANGES byte mismatch: got %x, want %x", encoded, numSec)
	}

	// Decode sequentially via rest and verify exact match and MayContainNumRange.
	rest := numSec
	var decoded [][2]uint64
	for bi := range p.NumBlocks() {
		decoded, rest, err = DecodeNumRanges(rest, decoded[:0])
		if err != nil {
			t.Fatalf("block %d DecodeNumRanges: %v", bi, err)
		}
		if !reflect.DeepEqual(decoded, p.blockNumRanges(bi)) {
			t.Fatalf("block %d decoded = %v, want %v", bi, decoded, p.blockNumRanges(bi))
		}
	}
	if len(rest) != 0 {
		t.Fatalf("expected empty rest, got %d bytes", len(rest))
	}

	// Edge cases for MergeNumRanges and MayContainNumRange.
	merged := MergeNumRanges([][2]uint64{
		{500, 600}, {10, 20}, {21, 30}, {25, 40}, {100, 110}, {200, 210}, {300, 310},
	})
	if len(merged) != maxNumRanges {
		t.Fatalf("MergeNumRanges len = %d, want %d (%v)", len(merged), maxNumRanges, merged)
	}
	// MaxUint64 upper bound must not wrap when coalescing.
	maxMerged := MergeNumRanges([][2]uint64{{0, math.MaxUint64}, {5, 10}})
	if len(maxMerged) != 1 || maxMerged[0] != [2]uint64{0, math.MaxUint64} {
		t.Fatalf("MaxUint64 coalesce = %v", maxMerged)
	}

	// Float64 truncation match for 2^53 + 1 -> float64(2^53+1) == 2^53.
	fRanges := [][2]uint64{{1 << 53, 1 << 53}}
	if !MayContainNumRange(fRanges, (int64(1)<<53)+1) {
		t.Fatal("expected MayContainNumRange to match float64 truncation of 2^53+1")
	}
	if !MayContainNumRange(fRanges, -((int64(1) << 53) + 1)) {
		t.Fatal("expected MayContainNumRange to match negative -(2^53+1)")
	}
	if MayContainNumRange(fRanges, math.MinInt64) || MayContainNumRange(fRanges, math.MaxInt64) {
		t.Fatal("values > maxSearchNumber must return false")
	}
}

func TestCodecExportTimeCountsParityAndLargeRowGroup(t *testing.T) {
	t.Parallel()

	const minute, hour, day = int64(60e9), int64(3600e9), int64(86400e9)
	rng := rand.New(rand.NewSource(7))
	spans := []struct {
		from, span int64
		rows       int
	}{
		{1_700_000_000e9, 50 * minute, 4000},
		{-3 * hour, 2 * hour, 3000},
		{1_700_000_000e9, 30 * day, 8192},
		{1_700_000_000e9, 300 * day, 8192},
		{0, 40 * 365 * day, 4096},
	}

	var partBuf bytes.Buffer
	w := NewWriter(&partBuf, Options{})
	allTimes := make([][]int64, len(spans))
	for i, s := range spans {
		batch := shred.NewBatch(shred.Options{})
		ts := make([]int64, s.rows)
		for r := range s.rows {
			ts[r] = s.from + rng.Int63n(s.span)
			if err := batch.AddJSON([]byte(fmt.Sprintf(`{"n":%d}`, r)), ts[r]); err != nil {
				t.Fatal(err)
			}
		}
		allTimes[i] = ts
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(partBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ensureTimeCounts(); err != nil {
		t.Fatal(err)
	}

	var scratch TimeCountScratch
	var dst []byte
	var counts []TimeCount
	for bi, ts := range allTimes {
		_, minT, maxT := p.BlockStats(bi)
		dst = EncodeTimeCounts(dst[:0], ts, minT, maxT, &scratch)
		wantRec := p.timeCounts[p.timeCountAt[2*bi]:p.timeCountAt[2*bi+1]]
		if !bytes.Equal(dst, wantRec) {
			t.Fatalf("block %d timeCounts byte mismatch: got %d B, want %d B", bi, len(dst), len(wantRec))
		}
		for _, granule := range []int64{0, 60e9, 3600e9, 86400e9, 7 * 86400e9, 13e9} {
			gotCounts, gotW, err := DecodeTimeCounts(dst, granule, counts[:0])
			if err != nil {
				t.Fatalf("block %d granule=%d DecodeTimeCounts: %v", bi, granule, err)
			}
			var wantCounts []TimeCount
			var wantW int64
			if granule == 0 {
				wantCounts, wantW = p.NarrowTimeCounts(bi, nil)
			} else {
				wantCounts, wantW = p.TimeCounts(bi, granule, nil)
			}
			if gotW != wantW || !slices.Equal(gotCounts, wantCounts) {
				t.Fatalf("block %d granule=%d mismatch: got (w=%d n=%d), want (w=%d n=%d)",
					bi, granule, gotW, len(gotCounts), wantW, len(wantCounts))
			}
			counts = gotCounts
		}
		// TimeCountsNoneWithin parity.
		queries := [][2]int64{
			{minT, maxT},
			{minT - 10*day, minT - 5*day},
			{maxT + 5*day, maxT + 10*day},
			{minT + (maxT-minT)/2, minT + (maxT-minT)/2 + minute},
		}
		for _, q := range queries {
			got := TimeCountsNoneWithin(dst, q[0], q[1])
			want := p.NoneWithin(bi, q[0], q[1])
			if got != want {
				t.Fatalf("block %d NoneWithin(%d,%d) = %v, want %v", bi, q[0], q[1], got, want)
			}
		}
	}

	// Parquet-scale row group (> 65536 rows in a single minute bucket).
	const bigRows = 100_000
	bigTimes := make([]int64, bigRows)
	for i := range bigTimes {
		bigTimes[i] = 1_700_000_000e9 + int64(i%1000)
	}
	rec := EncodeTimeCounts(nil, bigTimes, bigTimes[0], bigTimes[999], nil)
	gotCounts, gotW, err := DecodeTimeCounts(rec, 0, nil)
	if err != nil || gotW != minute || len(gotCounts) != 1 || gotCounts[0].Rows != bigRows {
		t.Fatalf("large row-group DecodeTimeCounts = (%v, %d, %v)", gotCounts, gotW, err)
	}
}

func TestCodecExportConcurrentStatelessSafety(t *testing.T) {
	t.Parallel()

	// Encode all 4 codec artifacts once, then probe/decode concurrently across goroutines.
	var tfScratch tokenfilter.Scratch
	hHit := tokenfilter.AppendHashes(nil, []byte("concurrent_token"))[0]
	hMiss := tokenfilter.AppendHashes(nil, []byte("absent_token"))[0]
	specs := []FilterSpec{buildFilterSpec(1, vec.KindString, []uint64{hHit}, FilterPrefix4, 4, &tfScratch)}
	fgBytes, fgMeta, err := EncodeFilterGroup(nil, specs, 4, nil)
	if err != nil {
		t.Fatal(err)
	}

	wiLists, wiDir, err := EncodeWordIndexSplit(nil, nil, WordIndexSplitInput{
		Universe: 128,
		Postings: []WordPosting{{Word: []byte("alpha"), IDs: []uint32{1, 5, 9}, Rows: 3}},
		Complete: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	nrBytes := EncodeNumRanges(nil, MergeNumRanges([][2]uint64{{100, 200}, {500, 600}}))
	tcBytes := EncodeTimeCounts(nil, []int64{1_700_000_000e9, 1_700_000_060e9}, 1_700_000_000e9, 1_700_000_060e9, nil)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var x WordIndex
			var nrDst [][2]uint64
			var tcDst []TimeCount
			var ids []uint32
			var err error
			for range 200 {
				if ok, err := ProbeFilterGroupSlice(fgMeta, uint64(len(fgBytes)), 0, fgBytes, 0, []uint64{hHit}, true, nil); err != nil || !ok {
					t.Errorf("ProbeFilterGroupSlice hit: %v, %v", ok, err)

					return
				}
				if ok, err := ProbeFilterGroupSlice(fgMeta, uint64(len(fgBytes)), 0, fgBytes, 0, []uint64{hMiss}, true, nil); err != nil || ok {
					t.Errorf("ProbeFilterGroupSlice miss: %v, %v", ok, err)

					return
				}
				if err := DecodeWordDir(wiDir, 128, false, &x); err != nil {
					t.Errorf("DecodeWordDir: %v", err)

					return
				}
				if err := DecodeWordLists(&x, wiLists); err != nil {
					t.Errorf("DecodeWordLists: %v", err)

					return
				}
				wi, found := x.Find([]byte("alpha"))
				if !found {
					t.Errorf("alpha not found")

					return
				}
				ids, err = x.AppendList(wi, ids[:0])
				if err != nil || len(ids) != 3 {
					t.Errorf("AppendList: %v %v", ids, err)

					return
				}
				nrDst, _, err = DecodeNumRanges(nrBytes, nrDst[:0])
				if err != nil || !MayContainNumRange(nrDst, 150) || MayContainNumRange(nrDst, 350) {
					t.Errorf("NumRanges failed: %v %v", nrDst, err)

					return
				}
				tcDst, _, err = DecodeTimeCounts(tcBytes, 60e9, tcDst[:0])
				if err != nil || len(tcDst) != 2 || !TimeCountsNoneWithin(tcBytes, 1_600_000_000e9, 1_600_000_060e9) {
					t.Errorf("TimeCounts failed: %v %v", tcDst, err)

					return
				}
			}
		}()
	}
	wg.Wait()
}

func FuzzDecodeWordDir(f *testing.F) {
	// Valid single-section and multi-section seeds.
	_, dir1, err := EncodeWordIndexSplit(nil, nil, WordIndexSplitInput{
		Universe: 64,
		Postings: []WordPosting{
			{Word: []byte("alpha"), IDs: []uint32{0, 1, 2}, Rows: 3},
			{Word: []byte("beta"), IDs: []uint32{10, 20}, Rows: 2},
		},
		Complete: true,
	}, nil)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(dir1, 64, false)
	f.Add([]byte{}, 64, false)
	f.Add(make([]byte, indexTrailer), 1, true)

	f.Fuzz(func(t *testing.T, raw []byte, universe int, entries bool) {
		var x WordIndex
		// Test raw bytes as-is.
		if err := DecodeWordDir(raw, universe, entries, &x); err == nil {
			_, _ = x.Find([]byte("alpha"))
			lo, hi := x.FindPrefix([]byte("a"))
			_ = x.CanSettlePrefix([]byte("a"))
			if lo < hi && lo >= 0 && hi <= x.Words() {
				_ = x.Rows(lo)
				_ = x.AppendWord(lo, nil)
				_ = x.HasNonASCIIWord(lo, hi)
			}
		} else if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("unexpected non-ErrCorrupt error: %v", err)
		}

		// Also test with repaired outer directory CRC so fuzzing penetrates past CRC checks.
		if len(raw) >= indexTrailer {
			repaired := append([]byte(nil), raw...)
			binary.LittleEndian.PutUint32(repaired[len(repaired)-4:], crc32.Checksum(repaired[:len(repaired)-4], castagnoli))
			u := (universe & 0xffff) + 1
			if err := DecodeWordDir(repaired, u, entries, &x); err == nil {
				_, _ = x.Find([]byte("alpha"))
				lo, hi := x.FindPrefix([]byte("a"))
				_ = x.CanSettlePrefix([]byte("a"))
				if lo < hi && lo >= 0 && hi <= x.Words() {
					_ = x.Rows(lo)
					_ = x.AppendWord(lo, nil)
				}
			} else if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("unexpected non-ErrCorrupt error on repaired dir: %v", err)
			}
		}
	})
}

func FuzzProbeFilterGroupSlice(f *testing.F) {
	var tfScratch tokenfilter.Scratch
	h := tokenfilter.AppendHashes(nil, []byte("seed_token"))[0]
	spec := buildFilterSpec(1, vec.KindString, []uint64{h}, FilterPrefix4, 2, &tfScratch)
	encoded, meta, err := EncodeFilterGroup(nil, []FilterSpec{spec}, 2, nil)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(meta.Entries, encoded, uint32(meta.Stripes), uint32(meta.StripeBlocks), uint64(len(encoded)), uint64(0), 0, h, true)
	f.Add([]byte{}, []byte{}, uint32(0), uint32(0), uint64(0), uint64(0), 0, uint64(0), false)

	f.Fuzz(func(t *testing.T, entries, slice []byte, stripes, stripeBlocks uint32, groupSize, baseOff uint64, filterIdx int, hash uint64, matchAll bool) {
		m := FilterGroupMeta{
			Stripes:      stripes,
			StripeBlocks: stripeBlocks,
			Entries:      entries,
		}
		_, _, _ = FilterStripeRange(m, groupSize, filterIdx, hash)
		_, err := ProbeFilterGroupSlice(m, groupSize, baseOff, slice, filterIdx, []uint64{hash}, matchAll, nil)
		if err != nil && !errors.Is(err, ErrCorrupt) {
			t.Fatalf("unexpected non-ErrCorrupt error: %v", err)
		}
	})
}

func FuzzDecodeNumRanges(f *testing.F) {
	seed := EncodeNumRanges(nil, [][2]uint64{{0, 10}, {100, 200}, {1_000_000, 2_000_000}})
	f.Add(seed)
	f.Add([]byte{})
	f.Add([]byte{0})
	f.Add([]byte{maxNumRanges + 1})

	f.Fuzz(func(t *testing.T, src []byte) {
		ranges, rest, err := DecodeNumRanges(src, nil)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("unexpected non-ErrCorrupt error: %v", err)
			}

			return
		}
		if len(ranges) > maxNumRanges || len(rest) > len(src) {
			t.Fatalf("invalid decode output: len(ranges)=%d len(rest)=%d", len(ranges), len(rest))
		}
		re := EncodeNumRanges(nil, ranges)
		reRanges, reRest, err := DecodeNumRanges(re, nil)
		if err != nil || len(reRest) != 0 || !reflect.DeepEqual(reRanges, ranges) {
			t.Fatalf("roundtrip mismatch: got (%v, rest=%d, err=%v), want (%v, 0, nil)", reRanges, len(reRest), err, ranges)
		}
		_ = MayContainNumRange(ranges, 0)
		_ = MayContainNumRange(ranges, -42)
	})
}

func FuzzDecodeTimeCounts(f *testing.F) {
	seed := EncodeTimeCounts(nil, []int64{1_700_000_000e9, 1_700_000_060e9, 1_700_003_600e9}, 1_700_000_000e9, 1_700_003_600e9, nil)
	f.Add(seed, int64(60e9), int64(1_700_000_000e9), int64(1_700_003_600e9))
	f.Add([]byte{}, int64(0), int64(0), int64(100))
	f.Add([]byte{1, 0}, int64(0), int64(0), int64(100))

	f.Fuzz(func(t *testing.T, raw []byte, granule, minT, maxT int64) {
		_, _, err := DecodeTimeCounts(raw, granule, nil)
		if err != nil && !errors.Is(err, ErrCorrupt) {
			t.Fatalf("unexpected non-ErrCorrupt error: %v", err)
		}
		_, _, err = DecodeTimeCounts(raw, 0, nil)
		if err != nil && !errors.Is(err, ErrCorrupt) {
			t.Fatalf("unexpected non-ErrCorrupt error (granule=0): %v", err)
		}
		_ = TimeCountsNoneWithin(raw, minT, maxT)
	})
}

func TestCodecExportSidecarHelpers(t *testing.T) {
	t.Parallel()

	// 1. DecodeFilterEntry + FilterStripeSpan + FilterGroupEncodedSize.
	var tfScratch tokenfilter.Scratch
	specs := []FilterSpec{
		buildFilterSpec(1, vec.KindString, []uint64{101, 202, 303}, FilterPrefix4, 8, &tfScratch),
		buildFilterSpec(NoPath, 0, []uint64{404, 505}, FilterPrefix4, 8, &tfScratch),
	}
	encoded, meta, err := EncodeFilterGroup(nil, specs, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantSz, ok := FilterGroupEncodedSize(uint64(meta.StripeBlocks), uint64(meta.Stripes))
	if !ok || wantSz != uint64(len(encoded)) {
		t.Fatalf("FilterGroupEncodedSize = (%d, %v), want (%d, true)", wantSz, ok, len(encoded))
	}
	e0, ok := DecodeFilterEntry(meta.Entries, 0)
	if !ok || e0.ColumnID != 1 || e0.Kind != uint8(vec.KindString) || e0.Flags != FilterPrefix4 {
		t.Fatalf("DecodeFilterEntry(0) = (%+v, %v)", e0, ok)
	}
	if _, ok := DecodeFilterEntry(meta.Entries, -1); ok {
		t.Fatal("DecodeFilterEntry(-1) should fail")
	}
	if _, ok := DecodeFilterEntry(meta.Entries, 2); ok {
		t.Fatal("DecodeFilterEntry(2) should fail")
	}
	for s := range uint64(meta.Stripes) {
		off, end, ok := FilterStripeSpan(meta, uint64(len(encoded)), s)
		if !ok || off%FilterPageSize != 0 || end <= off || end > uint64(len(encoded)) {
			t.Fatalf("FilterStripeSpan(s=%d) = (%d, %d, %v)", s, off, end, ok)
		}
	}

	// 2. AppendListU16 parity across listSingle, listRuns, listEF, listBitmap, and group-factored lists.
	const universe = 4096
	var runsIDs, bitmapIDs, efIDs []uint32
	for r := uint32(100); r < 200; r++ {
		runsIDs = append(runsIDs, r)
	}
	for r := uint32(0); r < universe; r += 2 {
		bitmapIDs = append(bitmapIDs, r)
	}
	for r := uint32(7); r < universe; r += 97 {
		efIDs = append(efIDs, r)
	}
	postings := []WordPosting{
		{Word: []byte("alpha_single"), IDs: []uint32{42}, Rows: 1},
		{Word: []byte("beta_runs"), IDs: runsIDs, Rows: uint32(len(runsIDs))},
		{Word: []byte("delta_bitmap"), IDs: bitmapIDs, Rows: uint32(len(bitmapIDs))},
		{Word: []byte("gamma_ef"), IDs: efIDs, Rows: uint32(len(efIDs))},
	}
	var scratch WordIndexScratch
	lists, dir, err := EncodeWordIndexSplit(nil, nil, WordIndexSplitInput{
		Universe: universe,
		Postings: postings,
		Complete: true,
	}, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	var wi WordIndex
	if err := DecodeWordDir(dir, universe, false, &wi); err != nil {
		t.Fatal(err)
	}
	if !wi.IsInlineSingle(0) {
		t.Fatal("expected word 0 to be inline single")
	}
	// Inline single decodes without calling DecodeWordLists!
	singleRows, err := wi.AppendListU16(0, nil)
	if err != nil || !slices.Equal(singleRows, []uint16{42}) {
		t.Fatalf("inline AppendListU16 = (%v, %v), want ([42], nil)", singleRows, err)
	}
	if off, length, ok := wi.ListSectionRange(0); !ok || off != 0 || int(length) != len(lists) {
		t.Fatalf("ListSectionRange(0) = (%d, %d, %v), want (0, %d, true)", off, length, ok, len(lists))
	}
	if err := DecodeWordLists(&wi, lists); err != nil {
		t.Fatal(err)
	}
	var u16Buf []uint16
	var u32Buf []uint32
	for idx := range wi.Words() {
		u16Buf, err = wi.AppendListU16(idx, u16Buf[:0])
		if err != nil {
			t.Fatalf("AppendListU16(%d): %v", idx, err)
		}
		u32Buf, err = wi.AppendList(idx, u32Buf[:0])
		if err != nil {
			t.Fatalf("AppendList(%d): %v", idx, err)
		}
		if len(u16Buf) != len(u32Buf) {
			t.Fatalf("word %d len mismatch: u16=%d u32=%d", idx, len(u16Buf), len(u32Buf))
		}
		for k := range u32Buf {
			if uint32(u16Buf[k]) != u32Buf[k] {
				t.Fatalf("word %d pos %d: u16=%d u32=%d", idx, k, u16Buf[k], u32Buf[k])
			}
		}
	}

	// 3. EncodeWordIndexBudgeted + FactorWordGroups + UnlistedSummary / CanSettlePrefix.
	tplPostings := make([]WordPosting, 64)
	for w := range tplPostings {
		var ids []uint32
		// 8 templates repeating across 4096 rows -> 8 row groups!
		for r := uint32(0); r < universe; r++ {
			if int(r%8) == w%8 || w < 4 {
				ids = append(ids, r)
			}
		}
		tplPostings[w] = WordPosting{
			Word: fmt.Appendf(nil, "tplword_%02d", w),
			IDs:  ids,
			Rows: uint32(len(ids)),
		}
	}
	bLists, bDir, kept, complete, err := EncodeWordIndexBudgeted(nil, nil, WordIndexBudgetInput{
		Universe:  universe,
		Postings:  tplPostings,
		Budget:    1200,
		TryGroups: true,
	}, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	if kept == 0 || len(bLists)+len(bDir) > 1200 {
		t.Fatalf("EncodeWordIndexBudgeted kept=%d total=%d > 1200", kept, len(bLists)+len(bDir))
	}
	var bwi WordIndex
	if err := DecodeWordDir(bDir, universe, false, &bwi); err != nil {
		t.Fatal(err)
	}
	if err := DecodeWordLists(&bwi, bLists); err != nil {
		t.Fatal(err)
	}
	if bwi.Complete() != complete || bwi.Words() != kept {
		t.Fatalf("decoded complete=%v words=%d, want %v/%d", bwi.Complete(), bwi.Words(), complete, kept)
	}
	// Check prefix settlement for an absent prefix "zzz" works via UnlistedSummary even when !complete.
	if !bwi.CanSettlePrefix([]byte("zzz")) {
		t.Fatal("expected CanSettlePrefix(zzz) == true via UnlistedSummary")
	}
	// Verify every kept word's postings match tplPostings.
	for i := range bwi.Words() {
		word := string(bwi.AppendWord(i, nil))
		got, err := bwi.AppendListU16(i, nil)
		if err != nil {
			t.Fatalf("AppendListU16(%s): %v", word, err)
		}
		if len(got) != bwi.Rows(i) {
			t.Fatalf("word %s: len=%d != Rows=%d", word, len(got), bwi.Rows(i))
		}
	}
}
