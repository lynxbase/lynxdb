package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildWordCountsPart(t *testing.T, blocks [][]string, opts Options) ([]byte, *Part) {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	ts := int64(1_700_000_000_000_000_000)
	for _, bodies := range blocks {
		b := shred.NewBatch(shred.Options{})
		for _, body := range bodies {
			doc := fmt.Sprintf(`{"ts":%d,"Body":%q}`, ts, body)
			if err := b.AddJSON([]byte(doc), ts); err != nil {
				t.Fatalf("AddJSON: %v", err)
			}
			ts += 1_000_000
			b.Bytes += len(doc)
		}
		if err := w.WriteBatch(b); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw := buf.Bytes()
	p, err := Open(raw)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	return raw, p
}

func TestPartWordCountsRoundtripAndUsage(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(42))
	blocks := make([][]string, 6)
	want := map[string]uint64{}
	for bi := range blocks {
		rows := 512
		if bi == 5 {
			// Tiny tail block (< pagedFrom) must remain covered and exact.
			rows = 12
		}
		bodies := make([]string, rows)
		for i := range rows {
			var parts []string
			parts = append(parts, "service", "request", "alpha", "beta", "gamma", "delta")
			if (bi*rows+i)%5 == 0 {
				parts = append(parts, "error")
			}
			if (bi*rows+i)%7 == 0 {
				parts = append(parts, "payment")
			}
			if (bi*rows+i)%11 == 0 {
				parts = append(parts, "cache")
			}
			if bi == 2 && i%3 == 0 {
				parts = append(parts, "uniqueonlyblocktwo")
			}
			parts = append(parts, fmt.Sprintf("%016x", rng.Uint64()), fmt.Sprintf("%016x", rng.Uint64()))
			body := strings.Join(parts, " ")
			bodies[i] = body
			seen := map[string]struct{}{}
			for _, w := range parts {
				if _, dup := seen[w]; dup {
					continue
				}
				seen[w] = struct{}{}
				want[w]++
			}
		}
		blocks[bi] = bodies
	}

	raw, p := buildWordCountsPart(t, blocks, Options{})
	if !p.HasPartWordCounts() {
		t.Fatalf("expected SEC_PART_WORD_COUNTS on 6-block part")
	}

	var u Usage
	if err := p.AddUsage(&u, nil); err != nil {
		t.Fatalf("AddUsage: %v", err)
	}
	if u.Regions["footer.unparsed"] != 0 {
		t.Fatalf("footer.unparsed = %d, want 0", u.Regions["footer.unparsed"])
	}
	if u.Regions["footer.word_counts"] == 0 {
		t.Fatalf("expected footer.word_counts > 0 in Usage.Regions")
	}

	bodyID, ok := p.PathID("Body")
	if !ok {
		t.Fatalf("missing Body path")
	}
	pwc, err := p.PartWordCounts(bodyID)
	if err != nil || pwc == nil {
		t.Fatalf("PartWordCounts(Body) = (%v, %v), want non-nil", pwc, err)
	}
	if pwc.ColRows() != p.Rows {
		t.Fatalf("ColRows() = %d, want %d", pwc.ColRows(), p.Rows)
	}
	if !pwc.AllASCII() {
		t.Fatalf("expected AllASCII() == true")
	}

	for _, word := range []string{"service", "error", "payment", "cache", "uniqueonlyblocktwo"} {
		got, settled := pwc.Find([]byte(word))
		if !settled || got != want[word] {
			t.Errorf("Find(%q) = (%d, %v), want (%d, true)", word, got, settled, want[word])
		}
	}
	if got, settled := pwc.Find([]byte("nonexistentxyz")); !settled || got != 0 {
		t.Errorf("Find(nonexistentxyz) = (%d, %v), want (0, true)", got, settled)
	}

	// Single-word prefix and pattern settlement.
	if got, settled := pwc.SettlePrefix([]byte("paym"), false); !settled || got != want["payment"] {
		t.Errorf("SettlePrefix(paym) = (%d, %v), want (%d, true)", got, settled, want["payment"])
	}
	globPat, err := tokenfilter.Glob("c?che")
	if err != nil {
		t.Fatal(err)
	}
	globPat = globPat.IgnoreCase()
	if got, settled := pwc.SettlePattern(&globPat, true); !settled || got != want["cache"] {
		t.Errorf("SettlePattern(c?che) = (%d, %v), want (%d, true)", got, settled, want["cache"])
	}

	// Verify Detach clones wordCountsRaw cleanly.
	cloned := bytes.Clone(raw)
	p2, err := Open(cloned)
	if err != nil {
		t.Fatalf("Open(cloned): %v", err)
	}
	p2.Detach()
	clear(cloned)
	pwc2, err := p2.PartWordCounts(bodyID)
	if err != nil || pwc2 == nil {
		t.Fatalf("PartWordCounts after Detach: (%v, %v)", pwc2, err)
	}
	if got, settled := pwc2.Find([]byte("error")); !settled || got != want["error"] {
		t.Fatalf("Find(error) after Detach = (%d, %v), want (%d, true)", got, settled, want["error"])
	}
}

func TestPartWordCountsLegacyCompatWithoutSection(t *testing.T) {
	t.Parallel()
	pads := []string{"", " extra payload", " longer message details here", " short"}
	blocks := make([][]string, 4)
	for bi := range blocks {
		bodies := make([]string, 512)
		for i := range bodies {
			bodies[i] = fmt.Sprintf("alpha beta gamma delta error payment timeout %016x%s", uint64(bi*1000+i), pads[i%len(pads)])
		}
		blocks[bi] = bodies
	}
	raw, p := buildWordCountsPart(t, blocks, Options{})
	if !p.HasPartWordCounts() {
		t.Fatalf("expected SEC_PART_WORD_COUNTS before stripping")
	}

	// Strip secPartWordCounts from TLV footer and rewrite trailer CRC.
	oldFooter := raw[p.footerOff : p.footerOff+p.footerLen]
	descs, err := parseSectionTable(oldFooter, nil)
	if err != nil {
		t.Fatal(err)
	}
	var fb tlvFooterBuilder
	for _, d := range descs {
		if d.id == secPartWordCounts {
			continue
		}
		fb.sections = append(fb.sections, footerSection{
			id: d.id, flags: d.flags, rawLen: d.rawLen,
			payload: oldFooter[d.off : d.off+d.storedLen],
		})
		if d.flags&secZstd != 0 {
			fb.anyZstd = true
		}
	}
	newFooter := fb.finish(nil)
	out := make([]byte, 0, int(p.footerOff)+len(newFooter)+trailerSize)
	out = append(out, raw[:p.footerOff]...)
	out = append(out, newFooter...)
	eof := p.footerOff + uint64(len(newFooter)) + trailerSize
	var tr [trailerSize]byte
	encodeTrailerV1(tr[:], trailerV1{
		footerOff:       p.footerOff,
		footerLen:       uint64(len(newFooter)),
		hotTailOff:      computeHotTailOff(uint64(p.dirsOff), p.footerOff, eof),
		compatFlags:     p.compatFlags,
		incompatFlags:   p.incompatFlags,
		footerCRC:       crc32.Checksum(newFooter, castagnoli),
		tokenUnicodeVer: p.tokenUnicodeVer,
		dirsCRC:         p.dirsCRC,
	})
	out = append(out, tr[:]...)

	legacy, err := Open(out)
	if err != nil {
		t.Fatalf("Open stripped legacy part: %v", err)
	}
	if legacy.HasPartWordCounts() {
		t.Fatalf("expected HasPartWordCounts() == false on stripped part")
	}
	bodyID, _ := legacy.PathID("Body")
	pwc, err := legacy.PartWordCounts(bodyID)
	if err != nil || pwc != nil {
		t.Fatalf("PartWordCounts on legacy part = (%v, %v), want (nil, nil)", pwc, err)
	}
}

func TestPartWordCountsCopiedMergeExactness(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(99))
	makePart := func(seed int, extraWord string) (*Part, uint64, uint64) {
		blocks := make([][]string, 4)
		var errRows, extraRows uint64
		for bi := range blocks {
			bodies := make([]string, 512)
			for i := range bodies {
				extra := ""
				if (bi+i)%3 == 0 {
					extra += " error"
					errRows++
				}
				if bi == 0 && i < 20 {
					extra += " " + extraWord
					extraRows++
				}
				bodies[i] = fmt.Sprintf("service handler request alpha beta gamma%s %016x %016x",
					extra, rng.Uint64(), rng.Uint64())
			}
			blocks[bi] = bodies
		}
		_, p := buildWordCountsPart(t, blocks, Options{Ordered: true})

		return p, errRows, extraRows
	}

	p1, err1, extra1 := makePart(1, "rareomega")
	p2, err2, _ := makePart(2, "raretheta")

	var mergedBuf bytes.Buffer
	mw := NewWriter(&mergedBuf, Options{Ordered: true})
	if err := Merge(mw, []*Part{p1, p2}, 512); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Close merged: %v", err)
	}
	mp, err := Open(mergedBuf.Bytes())
	if err != nil {
		t.Fatalf("Open merged: %v", err)
	}
	if !mp.HasPartWordCounts() {
		t.Fatalf("expected SEC_PART_WORD_COUNTS on merged part")
	}
	bodyID, ok := mp.PathID("Body")
	if !ok {
		t.Fatal("missing Body path")
	}
	pwc, err := mp.PartWordCounts(bodyID)
	if err != nil || pwc == nil {
		t.Fatalf("PartWordCounts on merged part: (%v, %v)", pwc, err)
	}
	if got, settled := pwc.Find([]byte("error")); !settled || got != err1+err2 {
		t.Fatalf("merged Find(error) = (%d, %v), want (%d, true)", got, settled, err1+err2)
	}
	if got, settled := pwc.Find([]byte("rareomega")); settled && got != extra1 {
		t.Fatalf("merged Find(rareomega) settled with wrong count %d, want %d", got, extra1)
	}
}

func TestPartWordCountsUnicodeHasIKAndOverflowSafety(t *testing.T) {
	t.Parallel()
	pads := []string{"", " ok", " details here", " upstream worker"}
	longTok := strings.Repeat("z", 300)
	blocks := make([][]string, 4)
	for bi := range blocks {
		bodies := make([]string, 512)
		for i := range bodies {
			extra := pads[i%len(pads)]
			if bi == 1 && i == 5 {
				// Non-ASCII Turkish dotted I and >255B overflow word.
				extra += " İstanbul " + longTok
			}
			bodies[i] = fmt.Sprintf("alpha beta gamma delta error payment %016x%s", uint64(bi*1000+i), extra)
		}
		blocks[bi] = bodies
	}
	_, p := buildWordCountsPart(t, blocks, Options{})
	bodyID, _ := p.PathID("Body")
	pwc, err := p.PartWordCounts(bodyID)
	if err != nil || pwc == nil {
		t.Fatalf("PartWordCounts: (%v, %v)", pwc, err)
	}
	if pwc.Complete() {
		t.Fatalf("expected Complete() == false when >255B overflow word exists")
	}
	if pwc.AllASCII() {
		t.Fatalf("expected AllASCII() == false when non-ASCII token exists")
	}
	if _, settled := pwc.SettlePrefix([]byte("ist"), true); settled {
		t.Fatalf("expected SettlePrefix with hasIK=true to decline settlement on non-ASCII column")
	}
	rePat, err := tokenfilter.TokenRegexp("ist.*")
	if err != nil {
		t.Fatal(err)
	}
	rePat = rePat.IgnoreCase()
	if _, settled := pwc.SettlePattern(&rePat, true); settled {
		t.Fatalf("expected SettlePattern with hasIK=true to decline settlement on non-ASCII column")
	}
	// Exact word without overflow still settles accurately.
	if got, settled := pwc.Find([]byte("error")); !settled || got != 4*512 {
		t.Fatalf("Find(error) = (%d, %v), want (%d, true)", got, settled, 4*512)
	}
	// Overflow word must NOT be settled as 0.
	if got, settled := pwc.Find([]byte(longTok)); settled && got == 0 {
		t.Fatalf("overflow word settled as 0")
	}
}

func TestPartWordCountsParallelMatchesSequential(t *testing.T) {
	t.Parallel()
	pads := []string{"", " ok", " worker details", " upstream timeout retry"}
	rng := rand.New(rand.NewSource(7))
	blocks := make([][]string, 4)
	for bi := range blocks {
		bodies := make([]string, 2048)
		for i := range bodies {
			bodies[i] = fmt.Sprintf("service request worker alpha beta gamma error payment %016x %016x %016x %016x%s",
				rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64(), pads[i%len(pads)])
		}
		blocks[bi] = bodies
	}
	// Include a second large string column so writeColumnsParallel activates.
	buildTwoCols := func(acquire func() (func(), bool)) *Part {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{AcquireCore: acquire})
		ts := int64(1_700_000_000_000_000_000)
		for _, bodies := range blocks {
			b := shred.NewBatch(shred.Options{})
			for _, body := range bodies {
				doc := fmt.Sprintf(`{"ts":%d,"Body":%q,"Extra":%q}`, ts, body, body+" extraonly")
				if err := b.AddJSON([]byte(doc), ts); err != nil {
					t.Fatal(err)
				}
				ts += 1_000_000
				b.Bytes += len(doc)
			}
			if err := w.WriteBatch(b); err != nil {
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

		return p
	}
	pSeq := buildTwoCols(nil)
	pPar := buildTwoCols(func() (func(), bool) { return func() {}, true })
	for _, col := range []string{"Body", "Extra"} {
		idSeq, _ := pSeq.PathID(col)
		idPar, _ := pPar.PathID(col)
		cSeq, err := pSeq.PartWordCounts(idSeq)
		if err != nil || cSeq == nil {
			t.Fatalf("seq %s: (%v, %v)", col, cSeq, err)
		}
		cPar, err := pPar.PartWordCounts(idPar)
		if err != nil || cPar == nil {
			t.Fatalf("par %s: (%v, %v)", col, cPar, err)
		}
		if cSeq.ColRows() != cPar.ColRows() || cSeq.NumWords() != cPar.NumWords() || cSeq.Complete() != cPar.Complete() {
			t.Fatalf("%s mismatch: seq=(%d,%d,%v) par=(%d,%d,%v)",
				col, cSeq.ColRows(), cSeq.NumWords(), cSeq.Complete(), cPar.ColRows(), cPar.NumWords(), cPar.Complete())
		}
		for _, w := range []string{"error", "payment", "extraonly"} {
			r1, s1 := cSeq.Find([]byte(w))
			r2, s2 := cPar.Find([]byte(w))
			if r1 != r2 || s1 != s2 {
				t.Fatalf("%s Find(%q): seq=(%d,%v) par=(%d,%v)", col, w, r1, s1, r2, s2)
			}
		}
	}
}

func TestPartWordCountsHighCardinalityEviction(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(123))
	blocks := make([][]string, 4)
	var errRows uint64
	for bi := range blocks {
		bodies := make([]string, 1024)
		for i := range bodies {
			// Generate >20,000 unique hex tokens across the part to trigger eviction.
			var sb strings.Builder
			sb.WriteString("service request alpha ")
			if (bi+i)%2 == 0 {
				sb.WriteString("error ")
				errRows++
			}
			for range 6 {
				fmt.Fprintf(&sb, "%016x ", rng.Uint64())
			}
			bodies[i] = sb.String()
		}
		blocks[bi] = bodies
	}
	_, p := buildWordCountsPart(t, blocks, Options{})
	bodyID, _ := p.PathID("Body")
	pwc, err := p.PartWordCounts(bodyID)
	if err != nil || pwc == nil {
		t.Fatalf("PartWordCounts: (%v, %v)", pwc, err)
	}
	if pwc.NumWords() > maxPartWordCountWords {
		t.Fatalf("NumWords() = %d exceeds cap %d", pwc.NumWords(), maxPartWordCountWords)
	}
	if got, settled := pwc.Find([]byte("error")); !settled || got != errRows {
		t.Fatalf("Find(error) = (%d, %v), want (%d, true)", got, settled, errRows)
	}
	if got, settled := pwc.Find([]byte("service")); !settled || got != 4*1024 {
		t.Fatalf("Find(service) = (%d, %v), want (%d, true)", got, settled, 4*1024)
	}
	// Verify UnlistedSummary MayMatchExact roundtrip through binary encoding.
	var rawBuf [unlistedSummaryFullSize]byte
	var s UnlistedSummary
	s.Add([]byte("abcdef1234567890"))
	s.put(rawBuf[:])
	var s2 UnlistedSummary
	s2.readFrom(rawBuf[:])
	if !s2.MayMatchExact([]byte("abcdef1234567890")) {
		t.Fatalf("MayMatchExact missed added token")
	}
	if s2.MayMatchExact([]byte("abcdef")) {
		t.Fatalf("MayMatchExact false positive on shorter prefix")
	}
	// Sanity-check buckets format.
	if len(pwc.buckets) != ((pwc.NumWords()+wordBucket-1)/wordBucket)*4 {
		t.Fatalf("unexpected bucket table size %d", len(pwc.buckets))
	}
	_ = binary.LittleEndian.Uint32(pwc.buckets[:4])
}

func TestPartWordCountsCopyBlockMixedEncodings(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(777))
	opts := Options{Ordered: true, SortKey: []string{"ServiceName"}}
	ts := int64(1_700_000_000_000_000_000)

	type docSpec struct {
		svc  string
		body string
		null bool
	}
	makePart := func(blocks [][]docSpec, highColBytes bool) *Part {
		var buf bytes.Buffer
		w := NewWriter(&buf, opts)
		if highColBytes {
			// Prevent WordIndex on this source part so uncounted encDict blocks stay unindexed.
			w.columnBytes = 1 << 24
		}
		for _, rows := range blocks {
			b := shred.NewBatch(shred.Options{})
			for _, d := range rows {
				var doc string
				if d.null {
					doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q}`, ts, d.svc)
				} else {
					doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, d.svc, d.body)
				}
				if err := b.AddJSON([]byte(doc), ts); err != nil {
					t.Fatal(err)
				}
				ts += 1_000_000
				b.Bytes += len(doc)
			}
			if err := w.WriteBatch(b); err != nil {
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

		return p
	}

	// Part 1: block 0 = encConst, block 1 = counted unindexed encDict (10 distinct values).
	blk0Const := make([]docSpec, 512)
	for i := range blk0Const {
		blk0Const[i] = docSpec{svc: "svc-00", body: "heartbeat steady ok"}
	}
	blk1Dict := make([]docSpec, 512)
	for i := range blk1Dict {
		if i%17 == 0 {
			blk1Dict[i] = docSpec{svc: "svc-01", null: true}
			continue
		}
		if i%10 == 0 {
			blk1Dict[i] = docSpec{svc: "svc-01", body: fmt.Sprintf("probe template %d payment ok", i%10)}
		} else {
			blk1Dict[i] = docSpec{svc: "svc-01", body: fmt.Sprintf("probe template %d status ok", i%10)}
		}
	}
	p1 := makePart([][]docSpec{blk0Const, blk1Dict}, false)

	// Part 2: uncounted unindexed encDict (>256 distinct values, 300 distinct across 960 rows).
	blk2UncountedDict := make([]docSpec, 960)
	for i := range blk2UncountedDict {
		idx := i % 300
		extra := ""
		if idx%50 == 0 {
			extra = " payment"
		}
		blk2UncountedDict[i] = docSpec{
			svc:  "svc-02",
			body: fmt.Sprintf("uncounted dict template%04d%s ok", idx, extra),
		}
	}
	p2 := makePart([][]docSpec{blk2UncountedDict}, true)
	// Confirm block 0 of p2 is indeed unindexed uncounted encDict.
	var chk Block
	if err := p2.OpenBlock(0, &chk); err != nil {
		t.Fatal(err)
	}
	bodyID2, _ := p2.PathID("Body")
	ref2, ok := chk.Column(bodyID2, vec.KindString)
	if !ok || ref2.enc != encDict || ref2.Counted() || ref2.Indexed() {
		t.Fatalf("p2 block 0 Body: enc=%d counted=%v indexed=%v, want unindexed uncounted encDict",
			ref2.enc, ref2.Counted(), ref2.Indexed())
	}
	chk.Release()

	// Part 3: 3 indexed WordIndex blocks + 1 small unindexed encFlat tail block (16 rows).
	pads := []string{"", " ok", " handled request", " upstream worker latency check"}
	p3Blocks := make([][]docSpec, 4)
	for bi := range 3 {
		rows := make([]docSpec, 512)
		for i := range rows {
			extra := ""
			if (bi*512+i)%19 == 0 {
				extra = " payment"
			}
			if (bi*512+i)%7 == 0 {
				extra += " error"
			}
			rows[i] = docSpec{
				svc: fmt.Sprintf("svc-0%d", bi+3),
				body: fmt.Sprintf("indexed handler alpha beta gamma delta%s req=%016x trace=%016x%s",
					extra, rng.Uint64(), rng.Uint64(), pads[i%len(pads)]),
			}
		}
		p3Blocks[bi] = rows
	}
	tailBlk := make([]docSpec, 16)
	for i := range tailBlk {
		extra := ""
		if i == 3 || i == 11 {
			extra = " payment"
		}
		tailBlk[i] = docSpec{
			svc:  "svc-99",
			body: fmt.Sprintf("tail unindexed flat%s %016x", extra, rng.Uint64()),
		}
	}
	p3Blocks[3] = tailBlk
	p3 := makePart(p3Blocks, false)

	// Merge p1 + p2 + p3 via CopyBlock (target blockRows=512 keeps disjoint blocks copied).
	var mergedBuf bytes.Buffer
	mw := NewWriter(&mergedBuf, opts)
	if err := Merge(mw, []*Part{p1, p2, p3}, 512); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Close merged: %v", err)
	}
	mp, err := Open(mergedBuf.Bytes())
	if err != nil {
		t.Fatalf("Open merged: %v", err)
	}
	if !mp.HasPartWordCounts() {
		t.Fatalf("expected SEC_PART_WORD_COUNTS on merged part with mixed unindexed/indexed blocks")
	}

	// Low-cardinality ServiceName never had a WordIndex block and must NOT be emitted in SEC_PART_WORD_COUNTS.
	svcID, _ := mp.PathID("ServiceName")
	if svcPwc, err := mp.PartWordCounts(svcID); err != nil || svcPwc != nil {
		t.Fatalf("PartWordCounts(ServiceName) = (%v, %v), want (nil, nil)", svcPwc, err)
	}

	bodyID, _ := mp.PathID("Body")
	pwc, err := mp.PartWordCounts(bodyID)
	if err != nil || pwc == nil {
		t.Fatalf("PartWordCounts(Body) = (%v, %v), want non-nil", pwc, err)
	}

	// Compute ground truth by decoding every block of mp.
	wantCounts := map[string]uint64{}
	var wantColRows uint64
	var b Block
	var col vec.Column
	var spans []uint32
	for bi := range mp.NumBlocks() {
		if err := mp.OpenBlock(bi, &b); err != nil {
			t.Fatal(err)
		}
		ref, ok := b.Column(bodyID, vec.KindString)
		if !ok {
			b.Release()
			continue
		}
		if err := b.Decode(ref, &col); err != nil {
			t.Fatal(err)
		}
		for r := range col.Rows {
			if !col.IsValid(r) {
				continue
			}
			wantColRows++
			val := col.Bytes(r)
			_, spans = tokenfilter.AppendHashesSpans(nil, spans[:0], val)
			seen := map[string]struct{}{}
			for k := 0; k < len(spans); k += 2 {
				folded := string(tokenfilter.AppendFolded(nil, val[spans[k]:spans[k+1]]))
				if _, dup := seen[folded]; dup {
					continue
				}
				seen[folded] = struct{}{}
				wantCounts[folded]++
			}
		}
		b.Release()
	}

	if pwc.ColRows() != wantColRows {
		t.Fatalf("ColRows() = %d, want %d", pwc.ColRows(), wantColRows)
	}
	for _, word := range []string{"heartbeat", "probe", "uncounted", "indexed", "tail", "payment", "error", "ok", "absentwordxyz"} {
		got, settled := pwc.Find([]byte(word))
		if !settled || got != wantCounts[word] {
			t.Errorf("Find(%q) = (%d, %v), want (%d, true)", word, got, settled, wantCounts[word])
		}
	}
}

func TestPartWordCountsFooterSizeGuard(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(31415))
	pads := []string{"", " ok", " handled request", " upstream worker latency check"}
	buildWithCap := func(capBytes int) *Part {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{})
		w.pwcMaxBytes = capBytes
		ts := int64(1_700_000_000_000_000_000)
		for bi := range 4 {
			b := shred.NewBatch(shred.Options{})
			for i := range 512 {
				body := fmt.Sprintf("alpha beta gamma delta word%04d error payment %016x %016x%s",
					(bi*512+i)%1000, rng.Uint64(), rng.Uint64(), pads[i%len(pads)])
				doc := fmt.Sprintf(`{"ts":%d,"Body":%q}`, ts, body)
				if err := b.AddJSON([]byte(doc), ts); err != nil {
					t.Fatal(err)
				}
				ts += 1_000_000
				b.Bytes += len(doc)
			}
			if err := w.WriteBatch(b); err != nil {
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

		return p
	}

	pDefault := buildWithCap(0)
	if !pDefault.HasPartWordCounts() {
		t.Fatalf("expected SEC_PART_WORD_COUNTS under default cap")
	}
	var u Usage
	if err := pDefault.AddUsage(&u, nil); err != nil {
		t.Fatal(err)
	}
	wcBytes := u.Regions["footer.word_counts"]
	if wcBytes == 0 {
		t.Fatalf("expected footer.word_counts > 0")
	}

	// Cap strictly below the compressed size must omit SEC_PART_WORD_COUNTS cleanly.
	pCapped := buildWithCap(int(wcBytes) / 2)
	if pCapped.HasPartWordCounts() {
		t.Fatalf("expected SEC_PART_WORD_COUNTS to be omitted when compressed size (%d) exceeds cap (%d)",
			wcBytes, wcBytes/2)
	}
}

func TestUnlistedSummaryMergeV1ThenAddNonHexPreservesNoFalseNegatives(t *testing.T) {
	t.Parallel()
	// Simulate a 120-byte v1 summary containing non-hex word "w32" without v2 bitmaps.
	var src UnlistedSummary
	src.Add([]byte("w32"))
	var v1Buf [unlistedSummaryFullSize]byte
	src.put(v1Buf[:])

	var v1Only UnlistedSummary
	v1Only.readFrom(v1Buf[:])
	if v1Only.hasV2 {
		t.Fatal("expected 120B summary to decode with hasV2 == false")
	}

	// Merge v1Only into dst and then Add another non-hex word ("failed"):
	// dst must keep hasV2 == false so "w32" is never rejected by partial nh* bitmaps.
	var dst UnlistedSummary
	dst.Add([]byte("deadbeef"))
	dst.Merge(&v1Only)
	dst.Add([]byte("failed"))

	if dst.hasV2 {
		t.Fatal("expected dst.hasV2 == false after merging v1 non-hex summary and adding non-hex word")
	}
	if !dst.MayMatchExact([]byte("w32")) {
		t.Fatal("MayMatchExact(\"w32\") = false after Merge(v1) + Add(\"failed\"), want true")
	}
	if !dst.MayMatchExact([]byte("failed")) {
		t.Fatal("MayMatchExact(\"failed\") = false, want true")
	}
	if !dst.MayMatchPrefix([]byte("w3")) {
		t.Fatal("MayMatchPrefix(\"w3\") = false, want true")
	}
}
