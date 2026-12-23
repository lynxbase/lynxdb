package part

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestHeavySketchRecallAndBounds(t *testing.T) {
	t.Parallel()
	if got := sketchBytesFor(1 << 30); got != maxSketchBytes {
		t.Fatalf("sketchBytesFor(1B) = %d, want %d (4 MiB cap)", got, maxSketchBytes)
	}
	if got := sketchBytesFor(10); got != minSketchBytes {
		t.Fatalf("sketchBytesFor(10) = %d, want %d", got, minSketchBytes)
	}

	var sk heavySketch
	const heavyN = 5000
	const singleN = 100000
	bytesAlloc := sk.reset(heavyN*3 + singleN)
	if bytesAlloc > maxSketchBytes {
		t.Fatalf("allocated %d bytes > %d", bytesAlloc, maxSketchBytes)
	}

	heavy := make([][]byte, heavyN)
	for i := range heavy {
		heavy[i] = []byte(fmt.Sprintf("at://did:plc:heavy%019d/app.bsky.feed.post/%013d", i, i))
		sk.add(heavy[i])
		sk.add(heavy[i])
	}
	singles := make([][]byte, singleN)
	for i := range singles {
		singles[i] = []byte(fmt.Sprintf("at://did:plc:singl%019d/app.bsky.feed.post/%013d", i, i))
		sk.add(singles[i])
	}
	// 100% recall for count >= 2.
	for i, v := range heavy {
		if !sk.atLeast2(v) {
			t.Fatalf("heavy hitter %d missed by heavySketch (recall < 100%%)", i)
		}
	}
	// Low false-positive rate on singletons.
	fp := 0
	for _, v := range singles {
		if sk.atLeast2(v) {
			fp++
		}
	}
	fpRate := float64(fp) / float64(singleN)
	if fpRate > 0.08 {
		t.Fatalf("singleton false positive rate = %.3f (%d/%d), want <= 0.08", fpRate, fp, singleN)
	}
}

// atURI builds a realistic Bluesky AT-URI across multiple collections of
// differing byte lengths (feed.post=70B, feed.repost=72B, graph.follow=73B,
// graph.list=71B, actor.profile=65B).
func atURI(seed int64, collection string) string {
	r := rand.New(rand.NewSource(seed))
	var did [24]byte
	for i := range did {
		did[i] = testBase32[r.Intn(32)]
	}
	if collection == "app.bsky.actor.profile" {
		return "at://did:plc:" + string(did[:]) + "/app.bsky.actor.profile/self"
	}
	var rkey [13]byte
	for i := range rkey {
		rkey[i] = testBase32[r.Intn(32)]
	}

	return "at://did:plc:" + string(did[:]) + "/" + collection + "/" + string(rkey[:])
}

func TestCompactDictExceptionsMultiCollectionATURI(t *testing.T) {
	t.Parallel()
	// Build a multi-collection AT-URI column where ~35% of distinct entries
	// have lengths other than the modal length (feed.post=70B), which the old
	// maxDictOthers=64 rejected and which must now pack with zero wasted slot
	// bits and Zstd-compressed exception pages.
	const nDocs = 24000
	const nModal = 1200
	const nExc = 600 // 33% exceptions
	modal := make([]string, nModal)
	for i := range modal {
		modal[i] = atURI(int64(1000+i), "app.bsky.feed.post")
	}
	excCols := []string{"app.bsky.feed.repost", "app.bsky.graph.follow", "app.bsky.graph.list", "app.bsky.actor.profile"}
	excs := make([]string, nExc)
	for i := range excs {
		excs[i] = atURI(int64(100000+i), excCols[i%len(excCols)])
	}
	excs[0] = ""
	excs[1] = "at://did:web:" + strings.Repeat("longhost", 35) + ".example/app.bsky.feed.post/3lbh4z33hfr2y"

	rng := rand.New(rand.NewSource(17))
	docs := make([]string, nDocs)
	for i := range docs {
		var u string
		if rng.Intn(3) == 0 {
			u = excs[rng.Intn(nExc)]
		} else {
			u = modal[rng.Intn(nModal)]
		}
		if rng.Intn(5) == 0 {
			docs[i] = fmt.Sprintf(`{"seq":%d}`, i)
		} else {
			docs[i] = fmt.Sprintf(`{"seq":%d,"uri":%q}`, i, u)
		}
	}

	p := plannedPart(t, docs, 2048, Options{})
	checkDocs(t, p, docs)

	if p.IncompatFlags()&IncompatCompactDictExceptions == 0 {
		t.Fatalf("expected IncompatCompactDictExceptions flag set, got %#x", p.IncompatFlags())
	}
	id, ok := p.PathID("uri")
	if !ok {
		t.Fatal("missing uri path")
	}
	d, ok := p.Dictionary(id)
	if !ok || !d.compactExc || d.exceptions < nExc-50 {
		t.Fatalf("expected compact-exception dictionary with ~%d exceptions, got ok=%v compact=%v exc=%d", nExc, ok, d != nil && d.compactExc, d.exceptions)
	}
	// Verify slots pack ONLY (stored - exceptions) modal-length entries.
	wantSlots := (uint64(d.stored-d.exceptions)*uint64(d.reader.slot)+7)/8 + 8
	if d.slotsLen != wantSlots {
		t.Fatalf("slotsLen = %d, want %d for %d packed entries (total stored=%d, exc=%d)", d.slotsLen, wantSlots, d.stored-d.exceptions, d.stored, d.exceptions)
	}
	// Verify local & remote differential behavior (Value, Find, Decode, DecodeRows, FindEqual, AppendOdd, widestEntry).
	verifyDictDifferential(t, p, "uri", false)

	// Verify Usage accounts for every byte cleanly.
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	for name, n := range u.Regions {
		if name == "blocks.unaccounted" || name == "directories.unaccounted" || name == "footer.unparsed" {
			if n != 0 {
				t.Fatalf("region %s = %d", name, n)
			}
		}
	}
	// Verify bit-flip corruption across the compact exception section is caught.
	crng := rand.New(rand.NewSource(9))
	for try := 0; try < 100; try++ {
		data := bytes.Clone(p.data)
		at := int(d.off) + crng.Intn(int(d.size))
		data[at] ^= 1 << crng.Intn(8)
		cp, err := Open(data)
		if err != nil {
			continue
		}
		if err := decodeAll(cp, "uri"); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("bit flip at dict offset %d/%d: decodeAll returned %v, want ErrCorrupt", at-int(d.off), d.size, err)
		}
	}
}

// zipfURIDocs generates n events with a Zipfian multi-collection AT-URI column
// combining repeated heavy hitters (with optional mixed-length exceptions) and
// a large tail of count == 1 singletons.
func zipfURIDocs(seed int64, n, heavyCount int, singleFrac float64, heavyExceptions, singleExceptions, withGaps bool, keyPrefix string) (docs []string, heavyURIs, singleURIs []string) {
	rng := rand.New(rand.NewSource(seed))
	excCols := []string{"app.bsky.feed.repost", "app.bsky.graph.follow", "app.bsky.graph.list"}
	heavyURIs = make([]string, heavyCount)
	for i := range heavyURIs {
		col := "app.bsky.feed.post"
		if heavyExceptions && i%4 == 0 {
			col = excCols[i%len(excCols)]
		}
		heavyURIs[i] = atURI(seed*1_000_000+int64(i), col)
	}
	docs = make([]string, n)
	singleSeq := seed*10_000_000 + 5_000_000
	for i := range docs {
		var sb strings.Builder
		fmt.Fprintf(&sb, `{"k":"%s%04d","seq":%d`, keyPrefix, rng.Intn(200), i)
		if !withGaps || rng.Intn(5) != 0 {
			var uri string
			if rng.Float64() < singleFrac {
				col := "app.bsky.feed.post"
				if singleExceptions && i%3 == 0 {
					col = excCols[i%len(excCols)]
				}
				uri = atURI(singleSeq, col)
				singleSeq++
				singleURIs = append(singleURIs, uri)
			} else {
				// Draw across the heavy pool so repeats span blocks rather than
				// collapsing inside a single block's Zstd window.
				uri = heavyURIs[rng.Intn(heavyCount)]
			}
			fmt.Fprintf(&sb, `,"uri":%q`, uri)
		}
		sb.WriteString("}")
		docs[i] = sb.String()
	}

	return docs, heavyURIs, singleURIs
}

func residualBlockCounts(t *testing.T, p *Part, path string) (shared, residual, other int) {
	t.Helper()
	id, ok := p.PathID(path)
	if !ok {
		return 0, 0, 0
	}
	var b Block
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		if ref, ok := b.Column(id, vec.KindString); ok {
			switch {
			case ref.Shared():
				shared++
			case ref.SharedResidual():
				residual++
			default:
				other++
			}
		}
	}

	return shared, residual, other
}

// verifyResidualInvariants checks disjointness between part.Dictionary and
// block residuals, DecodeValues, DecodeRows, FindEqual (local + remote), and
// Usage accounting for every block of p at path.
func verifyResidualInvariants(t *testing.T, p *Part, path string, probeHeavy, probeSingle []string) {
	t.Helper()
	id, ok := p.PathID(path)
	if !ok {
		t.Fatalf("missing path %s", path)
	}
	d, ok := p.Dictionary(id)
	if !ok {
		t.Fatalf("missing dictionary for %s", path)
	}

	// Open a remote PartSource twin to verify remote parity on encSharedResidual.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudget(64<<20, cancel)
	bctx := mem.WithBudget(ctx, budget)
	src := newMockRemoteSource(p.data, remoteS3Policy())
	rp, err := OpenSource(bctx, src, p.TailHint())
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}

	var lb, rb Block
	rb.SetContext(bctx)
	defer lb.Release()
	defer rb.Release()

	for bi := 0; bi < p.NumBlocks(); bi++ {
		if err := p.OpenBlock(bi, &lb); err != nil {
			t.Fatal(err)
		}
		if err := rp.OpenBlock(bi, &rb); err != nil {
			t.Fatal(err)
		}
		lref, lok := lb.Column(id, vec.KindString)
		rref, rok := rb.Column(id, vec.KindString)
		if lok != rok {
			t.Fatalf("block %d presence mismatch", bi)
		}
		if !lok {
			continue
		}
		var lFull, rFull, lVals, rVals vec.Column
		if err := lb.Decode(lref, &lFull); err != nil {
			t.Fatalf("block %d local Decode: %v", bi, err)
		}
		if err := rb.Decode(rref, &rFull); err != nil {
			t.Fatalf("block %d remote Decode: %v", bi, err)
		}
		if err := lb.DecodeValues(lref, &lVals); err != nil {
			t.Fatalf("block %d local DecodeValues: %v", bi, err)
		}
		if err := rb.DecodeValues(rref, &rVals); err != nil {
			t.Fatalf("block %d remote DecodeValues: %v", bi, err)
		}
		if lVals.Rows != lb.Rows || rVals.Rows != rb.Rows {
			t.Fatalf("block %d DecodeValues rows mismatch", bi)
		}
		// Compare Decode vs DecodeValues and local vs remote byte-for-byte.
		valOrd := 0
		for row := 0; row < lb.Rows; row++ {
			if lFull.IsValid(row) != rFull.IsValid(row) || lFull.IsValid(row) != lVals.IsValid(row) || lFull.IsValid(row) != rVals.IsValid(row) {
				t.Fatalf("block %d row %d validity mismatch", bi, row)
			}
			if !lFull.IsValid(row) {
				continue
			}
			lv := lFull.Bytes(row)
			if !bytes.Equal(lv, rFull.Bytes(row)) {
				t.Fatalf("block %d row %d local vs remote Decode mismatch", bi, row)
			}
			if !bytes.Equal(lv, lVals.Bytes(valOrd)) || !bytes.Equal(lv, rVals.Bytes(valOrd)) {
				t.Fatalf("block %d row %d Decode vs DecodeValues mismatch", bi, row)
			}
			valOrd++
		}

		// Verify strict disjointness on encSharedResidual blocks: no residual
		// string may appear in part.Dictionary.
		if lref.SharedResidual() {
			chunk, err := lb.chunk(lref)
			if err != nil {
				t.Fatal(err)
			}
			if lref.flags&flagSparse != 0 {
				var dummy vec.Column
				chunk, err = lb.readColPresence(lref, chunk, lref.Count, &dummy)
				if err != nil {
					t.Fatal(err)
				}
			}
			sentinel := uint32(d.Len())
			codes, resBytes, ok := parseSharedResidualCodes(nil, chunk, lref.Count, uint64(sentinel)+1)
			if !ok {
				t.Fatalf("block %d parseSharedResidualCodes failed", bi)
			}
			resCount, resLens, resData, err := decodeResidualSubChunk(resBytes, lref.Count, lb.d)
			if err != nil {
				t.Fatalf("block %d decodeResidualSubChunk: %v", bi, err)
			}
			off := uint64(0)
			for r := 0; r < resCount; r++ {
				l := uint64(resLens[r])
				val := resData[off : off+l]
				off += l
				if _, found, err := d.Find(val); err != nil || found {
					t.Fatalf("block %d residual %d (%q) is also in part.Dictionary (found=%v err=%v): disjointness violated!", bi, r, val, found, err)
				}
			}
			// Picked DecodeRows: test heavy-only selection, residual-only selection, and mixed selection.
			var heavyRows, resRows []uint32
			vi := 0
			for row := 0; row < lb.Rows; row++ {
				if !lFull.IsValid(row) {
					continue
				}
				if codes[vi] == sentinel {
					if len(resRows) < 8 {
						resRows = append(resRows, uint32(row))
					}
				} else if len(heavyRows) < 8 {
					heavyRows = append(heavyRows, uint32(row))
				}
				vi++
			}
			for _, pick := range [][]uint32{heavyRows, resRows, append(slices.Clone(heavyRows), resRows...)} {
				if len(pick) == 0 {
					continue
				}
				if err := lb.AheadRows(lref, pick); err != nil {
					t.Fatalf("block %d local AheadRows: %v", bi, err)
				}
				var lpCol, rpCol vec.Column
				if err := lb.DecodeRows(lref, pick, &lpCol); err != nil {
					t.Fatalf("block %d local DecodeRows: %v", bi, err)
				}
				if err := rb.DecodeRows(rref, pick, &rpCol); err != nil {
					t.Fatalf("block %d remote DecodeRows: %v", bi, err)
				}
				for _, row := range pick {
					r := int(row)
					if !bytes.Equal(lpCol.Bytes(r), lFull.Bytes(r)) || !bytes.Equal(rpCol.Bytes(r), lFull.Bytes(r)) {
						t.Fatalf("block %d DecodeRows row %d mismatch", bi, r)
					}
				}
			}
		}

		// Verify FindEqual matches full-scan ground truth for heavy, singleton, and absent URIs.
		probes := make([]string, 0, len(probeHeavy)+len(probeSingle)+2)
		probes = append(probes, probeHeavy...)
		probes = append(probes, probeSingle...)
		probes = append(probes, "at://did:plc:absentabsentabsentabsent/app.bsky.feed.post/0000000000000", "")
		for _, want := range probes {
			var expected []uint32
			for row := 0; row < lb.Rows; row++ {
				if lFull.IsValid(row) && string(lFull.Bytes(row)) == want {
					expected = append(expected, uint32(row))
				}
			}
			lGot, lOK, lErr := lb.FindEqual(lref, []byte(want), nil)
			if lErr != nil || !lOK || !slices.Equal(lGot, expected) {
				t.Fatalf("block %d local FindEqual(%q) = (%v,%v,%v), want (%v,true,nil)", bi, want, lGot, lOK, lErr, expected)
			}
			rGot, rOK, rErr := rb.FindEqual(rref, []byte(want), nil)
			if rErr != nil || !rOK || !slices.Equal(rGot, expected) {
				t.Fatalf("block %d remote FindEqual(%q) = (%v,%v,%v), want (%v,true,nil)", bi, want, rGot, rOK, rErr, expected)
			}
		}
	}

	// Verify Usage accounts for every byte with zero unparsed/unaccounted bytes.
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	total := int64(0)
	for name, n := range u.Regions {
		if n < 0 || (n != 0 && (name == "blocks.unaccounted" || name == "directories.unaccounted" || name == "footer.unparsed")) {
			t.Fatalf("region %s = %d", name, n)
		}
		total += n
	}
	for key, c := range u.Columns {
		total += c.ChunkBytes + c.DirectoryBytes + c.FilterBytes
		if c.Dictionary != nil {
			total += c.Dictionary.Bytes
		}
		secSum := int64(0)
		for name, a := range c.Sections {
			if name == "unparsed" {
				t.Fatalf("%s: %d unparsed bytes", key.Path, a.Bytes)
			}
			secSum += a.Bytes
		}
		if secSum != c.ChunkBytes {
			t.Fatalf("%s: sections sum %d != ChunkBytes %d", key.Path, secSum, c.ChunkBytes)
		}
	}
	if total != u.Bytes || u.Bytes != int64(p.Size()) {
		t.Fatalf("usage total %d != part size %d", total, p.Size())
	}
}

func TestSharedResidualFlushWithAndWithoutExceptions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		heavyCount      int
		singleFrac      float64
		heavyExceptions bool
		withGaps        bool
	}{
		{"uniform_dict_dense", 2200, 0.56, false, false},
		{"exceptions_dense", 2200, 0.56, true, false},
		{"exceptions_sparse", 2200, 0.56, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			docs, heavy, singles := zipfURIDocs(42, 32000, tc.heavyCount, tc.singleFrac, tc.heavyExceptions, true, tc.withGaps, "k")
			p := plannedPart(t, docs, 2048, Options{})
			checkDocs(t, p, docs)
			shared, residual, other := residualBlockCounts(t, p, "uri")
			if residual == 0 || other != 0 {
				t.Fatalf("uri encodings: shared=%d residual=%d other=%d, want residual>0 and other==0", shared, residual, other)
			}
			if p.IncompatFlags()&IncompatSharedResidual == 0 || p.IncompatFlags()&IncompatPartDict == 0 {
				t.Fatalf("missing incompat flags: %#x", p.IncompatFlags())
			}
			id, _ := p.PathID("uri")
			d, ok := p.Dictionary(id)
			if !ok {
				t.Fatal("missing dictionary")
			}
			if tc.heavyExceptions {
				if !d.compactExc || d.exceptions == 0 {
					t.Fatalf("expected compact exceptions alongside encSharedResidual, got compact=%v exc=%d", d.compactExc, d.exceptions)
				}
			} else if d.exceptions != 0 {
				t.Fatalf("expected 0 dictionary exceptions for uniform heavy hitters, got %d", d.exceptions)
			}
			verifyResidualInvariants(t, p, "uri", heavy[:min(10, len(heavy))], singles[:min(10, len(singles))])
		})
	}
}

func TestSharedResidualMergeAndCrossPartPromotion(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}

	// Craft 3 parts exercising every promotion path:
	// - crossSingleA_B: singleton in Part 0 AND singleton in Part 1 -> MUST promote to merged part.Dictionary!
	// - crossDictA_ResB: heavy hitter in Part 0 (in D_0) AND singleton in Part 1 (in R_1) -> MUST promote from R_1!
	// - crossResA_FlatC: singleton in Part 0 (in R_0) AND singleton in Part 2 (encFlat, no dict) -> MUST promote!
	// - trueSingle: appears once in Part 0 only -> MUST remain a residual!
	crossSingleA_B := atURI(990001, "app.bsky.feed.post")
	crossSingleA_B_Exc := atURI(990002, "app.bsky.graph.follow") // exception length!
	crossDictA_ResB := atURI(990003, "app.bsky.feed.post")
	crossDictA_ResB_Exc := atURI(990004, "app.bsky.feed.repost") // exception length!
	crossResA_FlatC := atURI(990005, "app.bsky.feed.post")
	trueSingle := atURI(990006, "app.bsky.graph.list")

	docs0, heavy0, singles0 := zipfURIDocs(101, 24000, 1600, 0.56, true, true, true, "key")
	docs1, _, singles1 := zipfURIDocs(202, 24000, 1600, 0.56, true, true, true, "key")
	// Part 2 has non-overlapping keys ("zzz...") and is written WITHOUT part_dictionary
	// (so its blocks are encFlat/encDict) to exercise copyBlock + flat->residual promotion.
	docs2, _, _ := zipfURIDocs(303, 6000, 400, 0.56, true, true, true, "zzz")

	// Inject the specific promotion test URIs.
	docs0[10] = fmt.Sprintf(`{"k":"key0001","seq":900001,"uri":%q}`, crossSingleA_B)
	docs0[11] = fmt.Sprintf(`{"k":"key0001","seq":900002,"uri":%q}`, crossSingleA_B_Exc)
	docs0[12] = fmt.Sprintf(`{"k":"key0002","seq":900003,"uri":%q}`, crossDictA_ResB)
	docs0[13] = fmt.Sprintf(`{"k":"key0002","seq":900004,"uri":%q}`, crossDictA_ResB)
	docs0[14] = fmt.Sprintf(`{"k":"key0002","seq":900005,"uri":%q}`, crossDictA_ResB_Exc)
	docs0[15] = fmt.Sprintf(`{"k":"key0002","seq":900006,"uri":%q}`, crossDictA_ResB_Exc)
	docs0[16] = fmt.Sprintf(`{"k":"key0003","seq":900007,"uri":%q}`, crossResA_FlatC)
	docs0[17] = fmt.Sprintf(`{"k":"key0003","seq":900008,"uri":%q}`, trueSingle)

	docs1[10] = fmt.Sprintf(`{"k":"key0005","seq":910001,"uri":%q}`, crossSingleA_B)
	docs1[11] = fmt.Sprintf(`{"k":"key0005","seq":910002,"uri":%q}`, crossSingleA_B_Exc)
	docs1[12] = fmt.Sprintf(`{"k":"key0006","seq":910003,"uri":%q}`, crossDictA_ResB)
	docs1[13] = fmt.Sprintf(`{"k":"key0006","seq":910004,"uri":%q}`, crossDictA_ResB_Exc)

	docs2[10] = fmt.Sprintf(`{"k":"zzz0001","seq":920001,"uri":%q}`, crossResA_FlatC)

	p0 := plannedPart(t, docs0, 2048, opts)
	p1 := plannedPart(t, docs1, 2048, opts)
	p2 := batchPart(t, docs2, 2048, Options{Ordered: true, SortKey: sharedKey}, false)

	// Confirm pre-merge invariants: crossSingleA_B is NOT in p0's or p1's dictionary.
	for idx, p := range []*Part{p0, p1} {
		id, _ := p.PathID("uri")
		d, ok := p.Dictionary(id)
		if !ok {
			t.Fatalf("part %d missing uri dictionary", idx)
		}
		if _, found, err := d.Find([]byte(crossSingleA_B)); err != nil || found {
			t.Fatalf("part %d unexpectedly contains crossSingleA_B before merge", idx)
		}
	}

	// EstimateMergeBounds must succeed on encSharedResidual + compactExc inputs.
	if est, err := EstimateMergeRange([]*Part{p0, p1, p2}, nil, nil, true); err != nil || est.Bytes(4096) <= 0 {
		t.Fatalf("EstimateMergeRange = (%+v, %v)", est, err)
	}

	// Full merge of all 3 parts.
	merged := mergeKeyRange(t, []*Part{p0, p1, p2}, opts, 4096, nil, nil)
	holdRows(t, []*Part{merged}, docs0, docs1, docs2)

	shared, residual, other := residualBlockCounts(t, merged, "uri")
	if residual == 0 || other != 0 {
		t.Fatalf("merged uri encodings: shared=%d residual=%d other=%d, want residual>0 and other==0", shared, residual, other)
	}

	// Verify ALL promoted URIs are now in the merged part.Dictionary and trueSingle is NOT.
	mid, _ := merged.PathID("uri")
	md, ok := merged.Dictionary(mid)
	if !ok || !md.compactExc || md.exceptions == 0 {
		t.Fatalf("merged dictionary: ok=%v compact=%v exc=%d", ok, md != nil && md.compactExc, md.exceptions)
	}
	for name, uri := range map[string]string{
		"crossSingleA_B":      crossSingleA_B,
		"crossSingleA_B_Exc":  crossSingleA_B_Exc,
		"crossDictA_ResB":     crossDictA_ResB,
		"crossDictA_ResB_Exc": crossDictA_ResB_Exc,
		"crossResA_FlatC":     crossResA_FlatC,
	} {
		if _, found, err := md.Find([]byte(uri)); err != nil || !found {
			t.Fatalf("promoted URI %s (%q) missing from merged dictionary: found=%v err=%v", name, uri, found, err)
		}
	}
	if _, found, err := md.Find([]byte(trueSingle)); err != nil || found {
		t.Fatalf("trueSingle unexpectedly admitted into merged dictionary: found=%v err=%v", found, err)
	}

	probesHeavy := append([]string{crossSingleA_B, crossSingleA_B_Exc, crossDictA_ResB, crossDictA_ResB_Exc, crossResA_FlatC}, heavy0[:5]...)
	probesSingle := append([]string{trueSingle}, singles0[:3]...)
	probesSingle = append(probesSingle, singles1[:3]...)
	verifyResidualInvariants(t, merged, "uri", probesHeavy, probesSingle)

	// Key-range merge (producing liveLen > 0 sparse codes alongside compactExc + encSharedResidual).
	lo := AppendKeyString(nil, []byte("key0040"))
	hi := AppendKeyString(nil, []byte("key0160"))
	ranged := mergeKeyRange(t, []*Part{p0, p1}, opts, 2048, lo, hi)
	verifyResidualInvariants(t, ranged, "uri", heavy0[:5], singles0[:3])
}

func TestSharedResidualIntroducedDuringMergeFromFlatParts(t *testing.T) {
	t.Parallel()
	// Parts written WITHOUT part_dictionary (pure encFlat) merged WITH
	// part_dictionary: true must discover heavy hitters via the bounded 2-bit
	// Count-Min sketch and produce encSharedResidual + compact exceptions.
	plainOpts := Options{Ordered: true, SortKey: sharedKey}
	dictOpts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}

	var srcs []*Part
	var allDocs [][]string
	var heavySample, singleSample []string
	for i := range 3 {
		docs, heavy, singles := zipfURIDocs(int64(500+i), 12000, 1200, 0.45, true, true, true, "key")
		// Share the same heavy hitters across parts by using seed 500's heavy pool for half.
		if i > 0 {
			for j := 0; j < len(docs); j += 2 {
				docs[j] = fmt.Sprintf(`{"k":"key%04d","seq":%d,"uri":%q}`, j%200, i*100000+j, heavySample[j%len(heavySample)])
			}
		} else {
			heavySample = heavy
			singleSample = singles
		}
		allDocs = append(allDocs, docs)
		srcs = append(srcs, batchPart(t, docs, 2048, plainOpts, false))
	}

	merged := mergeKeyRange(t, srcs, dictOpts, 4096, nil, nil)
	holdRows(t, []*Part{merged}, allDocs...)
	shared, residual, other := residualBlockCounts(t, merged, "uri")
	if residual == 0 || other != 0 {
		t.Fatalf("merged-from-flat uri encodings: shared=%d residual=%d other=%d, want residual>0 and other==0", shared, residual, other)
	}
	verifyResidualInvariants(t, merged, "uri", heavySample[:5], singleSample[:5])
}

func TestSharedResidualIncompatFlagValidation(t *testing.T) {
	t.Parallel()
	docs, _, _ := zipfURIDocs(42, 32000, 2200, 0.56, true, true, false, "k")
	p := plannedPart(t, docs, 2048, Options{})
	if p.IncompatFlags()&(IncompatPartDict|IncompatSharedResidual|IncompatCompactDictExceptions) !=
		(IncompatPartDict | IncompatSharedResidual | IncompatCompactDictExceptions) {
		t.Fatalf("expected all three incompat flags set, got %#x", p.IncompatFlags())
	}

	// Clearing IncompatCompactDictExceptions while leaving lead==dictLeadCompact must fail Open.
	badCompact := bytes.Clone(p.data)
	rewriteV1Trailer(badCompact, func(tr *trailerV1) { tr.incompatFlags &^= IncompatCompactDictExceptions })
	if _, err := Open(badCompact); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("missing IncompatCompactDictExceptions: got %v, want ErrCorrupt", err)
	}

	// Clearing IncompatSharedResidual must reject encSharedResidual decoding.
	badRes := bytes.Clone(p.data)
	rewriteV1Trailer(badRes, func(tr *trailerV1) { tr.incompatFlags &^= IncompatSharedResidual })
	rp, err := Open(badRes)
	if err != nil {
		t.Fatalf("Open without IncompatSharedResidual failed unexpectedly: %v", err)
	}
	if err := decodeAll(rp, "uri"); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("decode encSharedResidual without IncompatSharedResidual: got %v, want ErrCorrupt", err)
	}
}

func BenchmarkSharedResidualFindEqual(b *testing.B) {
	docs, heavy, singles := zipfURIDocs(88, 65536, 4000, 0.56, true, true, false, "k")
	var flatBuf, resBuf bytes.Buffer
	write := func(dst *bytes.Buffer, dict bool) *Part {
		w := NewWriter(dst, Options{Dictionary: dict})
		batch := shred.NewBatch(shred.Options{})
		for i, d := range docs {
			if err := batch.AddJSON([]byte(d), int64(1000+i)); err != nil {
				b.Fatal(err)
			}
		}
		if dict {
			w.Share([]shred.Run{{Batch: batch, From: 0, To: batch.Rows}})
		}
		blk := shred.NewBatch(shred.Options{})
		for from := 0; from < batch.Rows; from += 8192 {
			blk.Reset()
			batch.CopyRows(blk, from, min(from+8192, batch.Rows))
			if err := w.WriteBatch(blk); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		p, err := Open(dst.Bytes())
		if err != nil {
			b.Fatal(err)
		}

		return p
	}
	flatPart := write(&flatBuf, false)
	resPart := write(&resBuf, true)
	b.Logf("part size: flat=%d bytes, shared_residual=%d bytes (%.1f%%)",
		flatPart.Size(), resPart.Size(), 100*float64(resPart.Size()-flatPart.Size())/float64(flatPart.Size()))

	wantHeavy := []byte(heavy[0])
	wantSingle := []byte(singles[0])

	for _, tc := range []struct {
		name string
		p    *Part
		want []byte
	}{
		{"flat_heavy", flatPart, wantHeavy},
		{"shared_residual_heavy", resPart, wantHeavy},
		{"shared_residual_singleton", resPart, wantSingle},
	} {
		b.Run(tc.name, func(b *testing.B) {
			id, _ := tc.p.PathID("uri")
			var blk Block
			var col vec.Column
			var out []uint32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				matches := 0
				for bi := 0; bi < tc.p.NumBlocks(); bi++ {
					if err := tc.p.OpenBlock(bi, &blk); err != nil {
						b.Fatal(err)
					}
					ref, ok := blk.Column(id, vec.KindString)
					if !ok {
						continue
					}
					var searched bool
					var err error
					out, searched, err = blk.FindEqual(ref, tc.want, out[:0])
					if err != nil {
						b.Fatal(err)
					}
					if searched {
						matches += len(out)
					} else {
						if err := blk.Decode(ref, &col); err != nil {
							b.Fatal(err)
						}
						for r := 0; r < blk.Rows; r++ {
							if col.IsValid(r) && bytes.Equal(col.Bytes(r), tc.want) {
								matches++
							}
						}
					}
				}
				if matches == 0 {
					b.Fatal("expected matches > 0")
				}
			}
		})
	}
}

// TestSharedResidualParallelWriter verifies that parallel column encoding
// propagates IncompatSharedResidual and writes byte-identical parts.
func TestSharedResidualParallelWriter(t *testing.T) {
	t.Parallel()
	docs, heavy, singles := zipfURIDocs(42, 32000, 2200, 0.56, true, true, true, "k")
	// Add a second heavy string column so writeColumnsParallel activates.
	for i := range docs {
		docs[i] = docs[i][:len(docs[i])-1] + fmt.Sprintf(`,"extra":%q}`, strings.Repeat("x", 64)+fmt.Sprintf("%08d", i))
	}
	seq := plannedPart(t, docs, 4096, Options{})
	par := plannedPart(t, docs, 4096, Options{
		AcquireCore: func() (func(), bool) { return func() {}, true },
	})
	if !bytes.Equal(seq.data, par.data) {
		t.Fatalf("parallel writer output differs from sequential (%d vs %d bytes)", len(par.data), len(seq.data))
	}
	verifyResidualInvariants(t, par, "uri", heavy[:5], singles[:5])
}
