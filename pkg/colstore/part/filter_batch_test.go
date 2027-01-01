package part

import (
	"bytes"
	"context"
	"fmt"
	"math/bits"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildFilterBatchTestPart(tb testing.TB, nBlocks, blockRows, groupBlocks int, withSpecial bool) []byte {
	tb.Helper()
	var buf bytes.Buffer
	opts := Options{
		FilterGroupBlocks: groupBlocks,
		FilterGroupBytes:  CompactFilterGroupBytes,
		NoWords:           []string{"secret"},
	}
	w := NewWriter(&buf, opts)
	w.pagedFrom, w.columnBytes, w.pageBytes = 4096, 1024, 4096
	rng := rand.New(rand.NewSource(4242))
	baseTime := int64(1_700_000_000_000_000_000)
	rareWords := []string{
		"payment", "exception", "refused", "send",
		"confirmation", "email", "expected", "deadline",
		"timeout", "retry", "circuit", "breaker",
		"throttle", "quota", "overflow", "corrupt",
		"replica", "quorum", "leader", "follower",
	}

	for bi := range nBlocks {
		b := shred.NewBatch(shred.Options{})
		// Exercise absent column, encConst column, and filterCharsOnly overflow blocks.
		absentBody := withSpecial && bi%31 == 7
		constBody := withSpecial && bi%31 == 13
		highEntropyTrace := withSpecial && bi%17 == 3
		nRows := blockRows
		if highEntropyTrace && nRows < 2500 {
			// Ensure > maxColumnNgrams distinct 4-grams so trace_id overflows to filterCharsOnly.
			nRows = 2500
		}
		for i := range nRows {
			ts := baseTime + int64(bi*100_000+i)
			var trace string
			if highEntropyTrace {
				trace = fmt.Sprintf("%016x%016x", uint64(i+1)*0x9e3779b97f4a7c15^uint64(bi), uint64(i+7)*0xbf58476d1ce4e5b9)
			} else {
				trace = fmt.Sprintf("trace-%04d", i%16)
			}
			var doc string
			switch {
			case absentBody:
				doc = fmt.Sprintf(`{"service":"svc-%02d","trace_id":%q,"secret":"hidden_secret"}`, bi%8, trace)
			case constBody:
				doc = fmt.Sprintf(`{"service":"svc-%02d","body":"constant body payload","trace_id":%q,"secret":"hidden_secret"}`, bi%8, trace)
			default:
				var sb strings.Builder
				sb.WriteString("alpha beta gamma delta service request upstream worker gateway handler")
				if bi%7 == 0 && i == 0 {
					sb.WriteString(" ")
					sb.WriteString(rareWords[(bi/7)%len(rareWords)])
				}
				if bi%11 == 0 && i == 1 {
					sb.WriteString(" connect connected connection")
				}
				if bi%19 == 0 && i == 2 {
					sb.WriteString(" database deadlock exhausted")
				}
				if bi%5 == 0 && i == 3 {
					sb.WriteString(" error failed")
				}
				for k := range 8 {
					fmt.Fprintf(&sb, " b%02d_%04x", k, (i*13+k*7)&0xfff)
				}
				fmt.Fprintf(&sb, " req=%08x", rng.Uint32())
				doc = fmt.Sprintf(`{"service":"svc-%02d","body":%q,"trace_id":%q,"secret":"hidden_secret"}`, bi%8, sb.String(), trace)
			}
			if err := b.AddJSON([]byte(doc), ts); err != nil {
				tb.Fatal(err)
			}
		}
		if err := w.WriteBatch(b); err != nil {
			tb.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		tb.Fatal(err)
	}

	return buf.Bytes()
}

func TestGroupFilterBatchParityLocalAndRemote(t *testing.T) {
	t.Parallel()
	// Mixed part with filterCharsOnly overflow, absent/const blocks, and multi-group layout.
	raw := buildFilterBatchTestPart(t, 64, 64, 64, true)
	// Uniform 160-block part with groupBlocks=128 creates a true 128-block group (>64 blocks)
	// plus a 32-block trailing group.
	rawLargeGroup := buildFilterBatchTestPart(t, 160, 128, 128, false)

	wordHash := func(w string) uint64 { return tokenfilter.Word(w).IgnoreCase().Tokens(nil)[0] }
	rare8 := []uint64{
		wordHash("payment"), wordHash("exception"), wordHash("refused"), wordHash("send"),
		wordHash("confirmation"), wordHash("email"), wordHash("expected"), wordHash("deadline"),
	}
	// 20 hashes exercises the >16 heap fallback path in sortHashesByStripe.
	rare20 := append(append([]uint64(nil), rare8...),
		wordHash("timeout"), wordHash("retry"), wordHash("circuit"), wordHash("breaker"),
		wordHash("throttle"), wordHash("quota"), wordHash("overflow"), wordHash("corrupt"),
		wordHash("replica"), wordHash("quorum"), wordHash("leader"), wordHash("follower"),
	)

	probes := []struct {
		name string
		col  string
		any  bool
		hs   []uint64
		fp   FilterProbe
	}{
		{"any_1", "body", true, []uint64{wordHash("payment")}, FilterProbe{}},
		{"any_8_q08", "body", true, rare8, FilterProbe{}},
		{"any_20_spill", "body", true, rare20, FilterProbe{}},
		{"all_1", "body", false, nil, FilterProbe{Hashes: []uint64{wordHash("error")}}},
		{"all_2", "body", false, nil, FilterProbe{Hashes: []uint64{wordHash("error"), wordHash("failed")}}},
		{"all_20_spill", "body", false, nil, FilterProbe{Hashes: rare20}},
		{"prefix_conn", "body", false, nil, probeForPattern(tokenfilter.Prefix("conn").IgnoreCase())},
		{"regexp_conn", "body", false, nil, probeForPattern(mustRegexp(t, "conn.*"))},
		{"ngram_substr_body", "body", false, nil, probeForPattern(tokenfilter.Substring("eadloc").IgnoreCase())},
		{"ngram_substr_trace_overflow", "trace_id", false, nil, probeForPattern(tokenfilter.Substring("eadloc").IgnoreCase())},
		{"ngram_no_chars_trace", "trace_id", false, nil, FilterProbe{Ngrams: probeForPattern(tokenfilter.Substring("eadloc").IgnoreCase()).Ngrams}},
		{"combined_word_prefix_ngram", "body", false, nil, FilterProbe{
			Hashes:   []uint64{wordHash("alpha")},
			Prefixes: tokenfilter.Prefix("conn").IgnoreCase().PrefixHashes(nil),
			Ngrams:   tokenfilter.Substring("nect").IgnoreCase().NgramHashes(nil),
			Chars:    tokenfilter.Substring("nect").IgnoreCase().CharHashes(nil),
		}},
		{"nowords_secret", "secret", false, nil, FilterProbe{Hashes: []uint64{wordHash("neverpresent")}}},
		{"empty_probe", "body", false, nil, FilterProbe{}},
	}

	verifyPart := func(t *testing.T, p *Part, label string) {
		t.Helper()
		ctx := context.Background()
		var fcRef, fcBatch FilterCursor
		fcRef.Reset(p, ctx)
		fcBatch.Reset(p, ctx)
		defer fcRef.Close()
		defer fcBatch.Close()

		var fb GroupFilterBatch
		for _, tc := range probes {
			pathID, ok := p.PathID(tc.col)
			if !ok {
				t.Fatalf("%s: missing path %q", label, tc.col)
			}
			for gi := range p.NumGroups() {
				sBlk, eBlk := p.GroupBlockRange(gi)
				for chunkStart := sBlk; chunkStart < eBlk; chunkStart += 64 {
					n := min(64, eBlk-chunkStart)
					fullMask := ^uint64(0) >> (64 - uint(n))
					// Test both full mask and a sparse subset mask.
					for _, mask := range []uint64{fullMask, fullMask & 0x5555_aaaa_3333_cccc} {
						fb.Reset(&fcBatch, gi, pathID, vec.KindString, chunkStart, n)
						var gotMask uint64
						var err error
						if tc.any {
							gotMask, err = fb.FilterAnyMask(mask, tc.hs)
						} else {
							gotMask, err = fb.FilterProbeMask(mask, tc.fp)
						}
						if err != nil {
							t.Fatalf("%s %s g=%d chunk=%d: batch err: %v", label, tc.name, gi, chunkStart, err)
						}
						var wantMask uint64
						for m := mask; m != 0; m &= m - 1 {
							i := bits.TrailingZeros64(m)
							var may bool
							if tc.any {
								may, err = fcRef.MayContainAnyTokenIn(chunkStart+i, pathID, vec.KindString, tc.hs)
							} else if tc.fp.Empty() {
								may = true
							} else {
								may, err = fcRef.MayContainProbeIn(chunkStart+i, pathID, vec.KindString, tc.fp)
							}
							if err != nil {
								t.Fatalf("%s %s blk=%d: ref err: %v", label, tc.name, chunkStart+i, err)
							}
							if may {
								wantMask |= uint64(1) << i
							}
						}
						if gotMask != wantMask {
							t.Fatalf("%s %s g=%d chunk=%d mask=%#x: got %#x, want %#x",
								label, tc.name, gi, chunkStart, mask, gotMask, wantMask)
						}
					}
				}
			}
		}
	}

	// 1. Local mmap part.
	localPart, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if localPart.NumGroups() < 2 {
		t.Fatalf("expected >= 2 groups, got %d", localPart.NumGroups())
	}
	// Verify trace_id actually produced at least one filterCharsOnly block.
	traceID, _ := localPart.PathID("trace_id")
	foundCharsOnly := false
	for bi := range localPart.NumBlocks() {
		_, first, end := localPart.blockFilters(bi)
		if fn, _ := localPart.columnNgramFilter(first, end, traceID, vec.KindString); fn >= 0 {
			if localPart.filters[fn*filterEntrySize+6]&filterCharsOnly != 0 {
				foundCharsOnly = true
				break
			}
		}
	}
	if !foundCharsOnly {
		t.Fatal("expected at least one filterCharsOnly block in trace_id")
	}
	verifyPart(t, localPart, "local")

	// 2. Local mmap with filterPrefix4 cleared on half the blocks (verifying
	// blocks without filterPrefix4 remain set on prefix-only probes).
	noPfxPart, err := Open(bytes.Clone(raw))
	if err != nil {
		t.Fatal(err)
	}
	bodyID, _ := noPfxPart.PathID("body")
	mutFilters := bytes.Clone(noPfxPart.filters)
	clearedCount := 0
	for bi := 0; bi < noPfxPart.NumBlocks(); bi += 2 {
		_, first, end := noPfxPart.blockFilters(bi)
		if f, _ := noPfxPart.columnFilter(first, end, bodyID, vec.KindString); f >= 0 {
			mutFilters[f*filterEntrySize+6] &^= filterPrefix4
			clearedCount++
		}
	}
	if clearedCount == 0 {
		t.Fatal("expected to clear filterPrefix4 on at least one block")
	}
	noPfxPart.filters = mutFilters
	verifyPart(t, noPfxPart, "local_mixed_prefix4")

	// 3. Remote PartSource part (mixed + overflow).
	src := newMockRemoteSource(raw, IOPolicy{})
	remotePart, err := OpenSource(context.Background(), src, TailHint{})
	if err != nil {
		t.Fatal(err)
	}
	verifyPart(t, remotePart, "remote_mixed")

	// 4. Uniform 128-block group (>64 blocks) on local & remote + verify stripe-first
	// eliminates 4-slot pin thrashing.
	largeLocal, err := Open(rawLargeGroup)
	if err != nil {
		t.Fatal(err)
	}
	sBlk, eBlk := largeLocal.GroupBlockRange(0)
	if eBlk-sBlk < 128 {
		t.Fatalf("large group 0 blocks = %d, want >= 128", eBlk-sBlk)
	}
	verifyPart(t, largeLocal, "local_128blk_group")

	srcLarge := newMockRemoteSource(rawLargeGroup, IOPolicy{})
	remoteLarge, err := OpenSource(context.Background(), srcLarge, TailHint{})
	if err != nil {
		t.Fatal(err)
	}
	verifyPart(t, remoteLarge, "remote_128blk_group")

	// Compare remote PinRange count on 8-hash Any across the 128-block group 0.
	sBlk, eBlk = remoteLarge.GroupBlockRange(0)
	largeBodyID, _ := remoteLarge.PathID("body")
	srcLarge.mu.Lock()
	srcLarge.gets = nil
	srcLarge.mu.Unlock()
	var fcOld FilterCursor
	fcOld.Reset(remoteLarge, context.Background())
	for blk := sBlk; blk < eBlk; blk++ {
		if _, err := fcOld.MayContainAnyTokenIn(blk, largeBodyID, vec.KindString, rare8); err != nil {
			t.Fatal(err)
		}
	}
	fcOld.Close()
	srcLarge.mu.Lock()
	oldPins := len(srcLarge.gets)
	srcLarge.gets = nil
	srcLarge.mu.Unlock()

	var fcNew FilterCursor
	fcNew.Reset(remoteLarge, context.Background())
	var fb GroupFilterBatch
	for chunkStart := sBlk; chunkStart < eBlk; chunkStart += 64 {
		n := min(64, eBlk-chunkStart)
		mask := ^uint64(0) >> (64 - uint(n))
		fb.Reset(&fcNew, 0, largeBodyID, vec.KindString, chunkStart, n)
		if _, err := fb.FilterAnyMask(mask, rare8); err != nil {
			t.Fatal(err)
		}
	}
	fcNew.Close()
	srcLarge.mu.Lock()
	newPins := len(srcLarge.gets)
	activePins := len(srcLarge.active)
	doubleRel := srcLarge.doubleReleased
	srcLarge.mu.Unlock()

	if activePins != 0 || doubleRel != 0 {
		t.Fatalf("remote pin leak/double-release: active=%d double=%d", activePins, doubleRel)
	}
	// Two 64-block chunks x <= 8 stripes = <= 16 PinRanges, vs hundreds with 4-slot block-major thrashing.
	if newPins > 16 || newPins*4 >= oldPins {
		t.Fatalf("stripe-first remote PinRange count = %d, old block-major = %d; expected <= 16 and >=4x reduction", newPins, oldPins)
	}
}

func TestGroupFilterBatchCorruptFilterPage(t *testing.T) {
	t.Parallel()
	raw := buildFilterBatchTestPart(t, 16, 64, 16, false)
	h := tokenfilter.Word("payment").IgnoreCase().Tokens(nil)[0]

	// Local corrupt filter page -> ErrCorrupt.
	corruptRaw := bytes.Clone(raw)
	p, err := Open(corruptRaw)
	if err != nil {
		t.Fatal(err)
	}
	bodyID, _ := p.PathID("body")
	sBlk, eBlk := p.GroupBlockRange(0)
	n := min(64, eBlk-sBlk)
	g := &p.groups[0]
	stripe := uint64(tokenfilter.Block(h, int(g.stripes)))
	corruptOff := g.off + (stripe*g.stripe/pageBlocks)*filterPage + 8
	p.blocks[corruptOff] ^= 0xFF
	p.Recheck()

	var fc FilterCursor
	fc.Reset(p, context.Background())
	var fb GroupFilterBatch
	mask := ^uint64(0) >> (64 - uint(n))
	fb.Reset(&fc, 0, bodyID, vec.KindString, sBlk, n)
	if _, err := fb.FilterAnyMask(mask, []uint64{h}); err != ErrCorrupt {
		t.Fatalf("local FilterAnyMask corrupt page err = %v, want ErrCorrupt", err)
	}
	fb.Reset(&fc, 0, bodyID, vec.KindString, sBlk, n)
	if _, err := fb.FilterProbeMask(mask, FilterProbe{Hashes: []uint64{h}}); err != ErrCorrupt {
		t.Fatalf("local FilterProbeMask corrupt page err = %v, want ErrCorrupt", err)
	}
	fc.Close()

	// Remote corruptOnce -> invalidates and retries cleanly.
	srcOnce := newMockRemoteSource(raw, IOPolicy{})
	srcOnce.corruptOnce = func(off, length int64) bool {
		return uint64(off) >= g.off && uint64(off) < g.off+g.size
	}
	rpOnce, err := OpenSource(context.Background(), srcOnce, TailHint{})
	if err != nil {
		t.Fatal(err)
	}
	fc.Reset(rpOnce, context.Background())
	fb.Reset(&fc, 0, bodyID, vec.KindString, sBlk, n)
	if _, err := fb.FilterAnyMask(mask, []uint64{h}); err != nil {
		t.Fatalf("remote corruptOnce should recover via invalidation, got err=%v", err)
	}
	fc.Close()
	if len(srcOnce.invalidations) == 0 {
		t.Fatal("expected at least one RangeInvalidator call on corruptOnce")
	}
	if len(srcOnce.active) != 0 || srcOnce.doubleReleased != 0 {
		t.Fatalf("remote corruptOnce pin accounting: active=%d double=%d", len(srcOnce.active), srcOnce.doubleReleased)
	}

	// Remote corruptAlways -> ErrCorrupt with zero leaked pins.
	srcAlways := newMockRemoteSource(raw, IOPolicy{})
	srcAlways.corruptAlways = func(off, length int64) bool {
		return uint64(off) >= g.off && uint64(off) < g.off+g.size
	}
	rpAlways, err := OpenSource(context.Background(), srcAlways, TailHint{})
	if err != nil {
		t.Fatal(err)
	}
	fc.Reset(rpAlways, context.Background())
	fb.Reset(&fc, 0, bodyID, vec.KindString, sBlk, n)
	if _, err := fb.FilterProbeMask(mask, FilterProbe{Hashes: []uint64{h}}); err != ErrCorrupt {
		t.Fatalf("remote corruptAlways err = %v, want ErrCorrupt", err)
	}
	fc.Close()
	if len(srcAlways.active) != 0 || srcAlways.doubleReleased != 0 {
		t.Fatalf("remote corruptAlways pin accounting: active=%d double=%d", len(srcAlways.active), srcAlways.doubleReleased)
	}
}

func TestGroupWordCursorLazyAndSubrangeLocalAndRemote(t *testing.T) {
	t.Parallel()
	// 128 blocks in 2 uniform groups of 64 blocks each, with co-located GroupWordDirs.
	raw := buildIndexed512BlockPart(t, 128, Options{
		FilterGroupBlocks: 64,
		FilterGroupBytes:  CompactFilterGroupBytes,
	})
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if p.NumGroups() != 2 {
		t.Fatalf("NumGroups = %d, want 2", p.NumGroups())
	}
	bodyID, ok := p.PathID("body")
	if !ok {
		t.Fatal("missing body path")
	}
	g0 := &p.groups[0]
	ci0, col0 := g0.findWordCol(bodyID, vec.KindString)
	if col0 == nil || col0.dirsLen == 0 {
		t.Fatal("missing group 0 body word col")
	}
	g0DirsFrom := int(g0.wordDirsOff + col0.dirsOff)
	g0DirsTo := int(g0.wordDirsOff + col0.dirsOff + col0.dirsLen)

	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	p.ForgetReadAhead()

	var cur GroupWordCursor
	defer cur.Close()

	// 1. InitLazy alone issues 0 readAhead calls.
	if !cur.InitLazy(context.Background(), p, 0, bodyID) {
		t.Fatal("InitLazy returned false")
	}
	if len(asked) != 0 {
		t.Fatalf("InitLazy eagerly issued readAhead: %v", asked)
	}

	// 2. PrepareBlocks with only Absent + Const blocks on a mixed-block part issues 0 readAhead calls.
	rawMixed := buildFilterBatchTestPart(t, 16, 64, 16, true)
	pMixed, err := Open(rawMixed)
	if err != nil {
		t.Fatal(err)
	}
	mixedBodyID, _ := pMixed.PathID("body")
	var mixedAsked [][2]int
	pMixed.SetReadAhead(func(off, n int) { mixedAsked = append(mixedAsked, [2]int{off, off + n}) })
	pMixed.ForgetReadAhead()
	var mixedCur GroupWordCursor
	defer mixedCur.Close()
	for _, blk := range []int{7, 13} {
		gi := pMixed.groupOf(blk)
		if !mixedCur.InitLazy(context.Background(), pMixed, gi, mixedBodyID) {
			continue
		}
		ents, err := mixedCur.PrepareBlocks([]int{blk}, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantSt := GroupBlockAbsent
		if blk == 13 {
			wantSt = GroupBlockConst
		}
		if len(ents) != 1 || ents[0].Status != wantSt {
			t.Fatalf("block %d status = %+v, want %v", blk, ents, wantSt)
		}
	}
	if len(mixedAsked) != 0 {
		t.Fatalf("absent/const PrepareBlocks issued readAhead: %v", mixedAsked)
	}

	// 3. PrepareBlocks with 1 indexed block advises ONLY that block's indexDir, not full col0.dirsLen.
	entries, err := cur.PrepareBlocks([]int{2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Status != GroupBlockIndexed {
		t.Fatalf("block 2 status = %+v, want GroupBlockIndexed", entries)
	}
	wantBlk2 := [2]int{
		int(g0.wordDirsOff + uint64(entries[0].Ref.wordDirOff)),
		int(g0.wordDirsOff + uint64(entries[0].Ref.wordDirOff) + uint64(entries[0].Ref.indexDir)),
	}
	if len(asked) != 1 || asked[0] != wantBlk2 {
		t.Fatalf("single-block PrepareBlocks readAhead = %v, want [%v]", asked, wantBlk2)
	}
	if uint64(entries[0].Ref.indexDir)*4 >= col0.dirsLen {
		t.Fatalf("expected single block dir (%d) << group dirsLen (%d)", entries[0].Ref.indexDir, col0.dirsLen)
	}
	// Partial advice MUST NOT set g0.wordDirsAdvised!
	if g0.wordDirsAdvised[ci0>>6].Load()&(uint64(1)<<(uint(ci0)&63)) != 0 {
		t.Fatal("partial group readAhead must not set g.wordDirsAdvised")
	}

	// Verify BindResolved matches BindBlock.
	var wxResolved, wxDirect WordIndex
	if err := cur.BindResolved(entries[0], &wxResolved); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := cur.BindBlock(2, &wxDirect); err != nil {
		t.Fatal(err)
	}
	wi1, ok1 := wxResolved.Find([]byte("error"))
	wi2, ok2 := wxDirect.Find([]byte("error"))
	if !ok1 || !ok2 || wxResolved.Rows(wi1) != wxDirect.Rows(wi2) {
		t.Fatalf("BindResolved vs BindBlock mismatch: (%v,%d) vs (%v,%d)", ok1, wxResolved.Rows(wi1), ok2, wxDirect.Rows(wi2))
	}
	wxResolved.Release()
	wxDirect.Release()

	// 4. Re-preparing block 2 does not re-advise it; preparing block 60 (sub-job 2) DOES advise block 60!
	asked = asked[:0]
	if !cur.InitLazy(context.Background(), p, 0, bodyID) {
		t.Fatal("InitLazy(0) failed")
	}
	entries, err = cur.PrepareBlocks([]int{2}, entries[:0])
	if err != nil {
		t.Fatal(err)
	}
	if len(asked) != 0 {
		t.Fatalf("already-advised block 2 re-advised: %v", asked)
	}
	entries, err = cur.PrepareBlocks([]int{60}, entries[:0])
	if err != nil {
		t.Fatal(err)
	}
	if len(asked) != 1 || asked[0][1]-asked[0][0] != int(entries[0].Ref.indexDir) {
		t.Fatalf("sub-job block 60 readAhead = %v, want single span of %d bytes", asked, entries[0].Ref.indexDir)
	}

	// 5. After ForgetReadAhead, preparing distant blocks [1, 61] with small CoalesceGap
	// issues 2 disjoint spans, skipping the dead middle bytes!
	p.ForgetReadAhead()
	p.policy.CoalesceGap = 1024
	asked = asked[:0]
	if !cur.InitLazy(context.Background(), p, 0, bodyID) {
		t.Fatal("InitLazy failed")
	}
	entries, err = cur.PrepareBlocks([]int{1, 61}, entries[:0])
	if err != nil {
		t.Fatal(err)
	}
	if len(asked) != 2 {
		t.Fatalf("distant blocks [1,61] readAhead = %v, want 2 disjoint spans", asked)
	}
	advisedBytes := (asked[0][1] - asked[0][0]) + (asked[1][1] - asked[1][0])
	if uint64(advisedBytes)*4 >= col0.dirsLen {
		t.Fatalf("distant blocks advised %d bytes out of %d; expected dead middle skipped", advisedBytes, col0.dirsLen)
	}

	// 6. All blocks of group 0 coalesce into 1 full-group span and set g.wordDirsAdvised.
	p.ForgetReadAhead()
	p.policy.CoalesceGap = aheadGap
	asked = asked[:0]
	allG0 := make([]int, 64)
	for i := range allG0 {
		allG0[i] = i
	}
	entries, err = cur.PrepareBlocks(allG0, entries[:0])
	if err != nil {
		t.Fatal(err)
	}
	if len(asked) != 1 || asked[0] != [2]int{g0DirsFrom, g0DirsTo} {
		t.Fatalf("full-group PrepareBlocks readAhead = %v, want single [%v]", asked, [2]int{g0DirsFrom, g0DirsTo})
	}
	if g0.wordDirsAdvised[ci0>>6].Load()&(uint64(1)<<(uint(ci0)&63)) == 0 {
		t.Fatal("full-group readAhead should set g.wordDirsAdvised")
	}

	// 7. Remote PartSource: InitLazy pins nothing; PrepareBlocks pins ONLY tight subrange!
	src := newMockRemoteSource(raw, IOPolicy{})
	rp, err := OpenSource(context.Background(), src, TailHint{})
	if err != nil {
		t.Fatal(err)
	}
	var rCur GroupWordCursor
	if !rCur.InitLazy(context.Background(), rp, 0, bodyID) {
		t.Fatal("remote InitLazy failed")
	}
	// Remote InitLazy alone must not pin any GroupWordDirs bytes.
	src.mu.Lock()
	var dirPins int
	for _, br := range src.gets {
		if uint64(br.Off) >= g0.wordDirsOff && uint64(br.Off) < g0.wordDirsOff+g0.wordDirsLen {
			dirPins++
		}
	}
	src.gets = nil
	src.mu.Unlock()
	if dirPins != 0 {
		t.Fatalf("remote InitLazy pinned %d GroupWordDirs ranges, want 0", dirPins)
	}
	// Remote PrepareBlocks with empty slice must not pin GroupWordDirs.
	if _, err := rCur.PrepareBlocks(nil, nil); err != nil {
		t.Fatal(err)
	}
	src.mu.Lock()
	for _, br := range src.gets {
		if uint64(br.Off) >= g0.wordDirsOff && uint64(br.Off) < g0.wordDirsOff+g0.wordDirsLen {
			dirPins++
		}
	}
	src.gets = nil
	src.mu.Unlock()
	if dirPins != 0 {
		t.Fatalf("remote empty PrepareBlocks pinned %d GroupWordDirs ranges, want 0", dirPins)
	}

	// Pinning [10, 12] should issue 1 PinRange covering ONLY [blk10.wordDirOff .. blk12.end).
	entries, err = rCur.PrepareBlocks([]int{10, 12}, entries[:0])
	if err != nil {
		t.Fatal(err)
	}
	var gotWordDirPins []ByteRange
	src.mu.Lock()
	for _, br := range src.gets {
		if uint64(br.Off) >= g0.wordDirsOff && uint64(br.Off) < g0.wordDirsOff+g0.wordDirsLen {
			gotWordDirPins = append(gotWordDirPins, br)
		}
	}
	src.mu.Unlock()
	wantSubOff := int64(g0.wordDirsOff + uint64(entries[0].Ref.wordDirOff))
	wantSubLen := int64(uint64(entries[1].Ref.wordDirOff) + uint64(entries[1].Ref.indexDir) - uint64(entries[0].Ref.wordDirOff))
	if len(gotWordDirPins) != 1 || gotWordDirPins[0] != (ByteRange{Off: wantSubOff, Len: wantSubLen}) {
		t.Fatalf("remote subrange [10,12] GroupWordDirs pins = %v, want [{Off:%d Len:%d}]", gotWordDirPins, wantSubOff, wantSubLen)
	}
	if uint64(wantSubLen)*4 >= col0.dirsLen {
		t.Fatalf("remote subrange len = %d vs full col0.dirsLen = %d", wantSubLen, col0.dirsLen)
	}
	for _, e := range entries {
		var wx WordIndex
		if err := rCur.BindResolved(e, &wx); err != nil {
			t.Fatalf("remote BindResolved blk %d: %v", e.Blk, err)
		}
		if _, found := wx.Find([]byte("error")); !found {
			t.Fatalf("remote blk %d missing word error", e.Blk)
		}
		wx.Release()
	}
	rCur.Close()
	if len(src.active) != 0 || src.doubleReleased != 0 {
		t.Fatalf("remote GroupWordCursor pin leak/double-release: active=%d double=%d", len(src.active), src.doubleReleased)
	}
}

func mustRegexp(tb testing.TB, expr string) tokenfilter.Pattern {
	tb.Helper()
	p, err := tokenfilter.TokenRegexp(expr)
	if err != nil {
		tb.Fatal(err)
	}

	return p.IgnoreCase()
}

func BenchmarkFilterAny8Hashes(b *testing.B) {
	// 4 filter groups x 64 blocks = 256 blocks, 8-hash q08-style Any probe.
	raw := buildFilterBatchTestPart(b, 256, 256, 64, false)
	p, err := Open(raw)
	if err != nil {
		b.Fatal(err)
	}
	bodyID, ok := p.PathID("body")
	if !ok {
		b.Fatal("missing body path")
	}
	wordHash := func(w string) uint64 { return tokenfilter.Word(w).IgnoreCase().Tokens(nil)[0] }
	hashes := []uint64{
		wordHash("payment"), wordHash("exception"), wordHash("refused"), wordHash("send"),
		wordHash("confirmation"), wordHash("email"), wordHash("expected"), wordHash("deadline"),
	}

	for _, withRA := range []struct {
		name string
		ra   bool
	}{
		{"NoReadAhead", false},
		{"WithReadAhead", true},
	} {
		if withRA.ra {
			p.SetReadAhead(func(int, int) {})
		} else {
			p.SetReadAhead(nil)
		}
		b.Run("PerBlock_"+withRA.name, func(b *testing.B) {
			var fc FilterCursor
			fc.Reset(p, context.Background())
			defer fc.Close()
			b.ReportAllocs()
			b.ResetTimer()
			var hits int
			for range b.N {
				hits = 0
				for blk := range p.NumBlocks() {
					may, err := fc.MayContainAnyTokenIn(blk, bodyID, vec.KindString, hashes)
					if err != nil {
						b.Fatal(err)
					}
					if may {
						hits++
					}
				}
			}
			if hits == 0 {
				b.Fatal("expected hits > 0")
			}
		})

		b.Run("StripeFirst_"+withRA.name, func(b *testing.B) {
			var fc FilterCursor
			fc.Reset(p, context.Background())
			defer fc.Close()
			var fb GroupFilterBatch
			b.ReportAllocs()
			b.ResetTimer()
			var hits int
			for range b.N {
				hits = 0
				for gi := range p.NumGroups() {
					sBlk, eBlk := p.GroupBlockRange(gi)
					for chunkStart := sBlk; chunkStart < eBlk; chunkStart += 64 {
						n := min(64, eBlk-chunkStart)
						mask := ^uint64(0) >> (64 - uint(n))
						fb.Reset(&fc, gi, bodyID, vec.KindString, chunkStart, n)
						out, err := fb.FilterAnyMask(mask, hashes)
						if err != nil {
							b.Fatal(err)
						}
						hits += bits.OnesCount64(out)
					}
				}
			}
			if hits == 0 {
				b.Fatal("expected hits > 0")
			}
		})
	}
	p.SetReadAhead(nil)
}
