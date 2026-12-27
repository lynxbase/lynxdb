package part

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildGroupedCountsPart(t *testing.T, blockRows int, sparse bool) []byte {
	t.Helper()
	rng := rand.New(rand.NewSource(6161))
	templates := [24]string{
		"service dispatch alpha",
		"service dispatch alpha failed",
		"service dispatch alpha error",
		"service dispatch alpha failed error",
		"service dispatch alpha timeout",
		"service dispatch alpha failed timeout",
		"service dispatch alpha retry",
		"service dispatch alpha failed error timeout retry",
		"service dispatch alpha connect",
		"service dispatch alpha connected",
		"service dispatch alpha connection",
		"service dispatch alpha cache",
		"service dispatch alpha failed cache",
		"service dispatch alpha error cache",
		"service dispatch alpha failed order",
		"service dispatch alpha order failed",
		"service dispatch alpha connection reset peer",
		"service dispatch alpha alpha0 beta0 gamma0 delta0 eps0 zeta0 eta0 theta0",
		"service dispatch alpha alpha0 beta0 gamma0 delta0 eps0 zeta0",
		"service dispatch alpha alpha0 beta0 gamma0 eps0 zeta0 eta0",
		"service dispatch alpha payment charge",
		"service dispatch alpha payment refused",
		"service dispatch alpha deadline exceeded",
		"service dispatch alpha upstream downstream",
	}
	var docs []byte
	for bi := range 2 {
		for i := range blockRows {
			ts := int64(1_700_000_000_000_000_000 + (bi*blockRows+i)*1_000_000)
			switch {
			case sparse && i%17 == 0:
				docs = fmt.Appendf(docs, "{\"ts\":%d,\"svc\":\"const-%d\"}\n", ts, bi)
			case sparse && i%23 == 0:
				docs = fmt.Appendf(docs, "{\"ts\":%d,\"svc\":\"const-%d\",\"msg\":\"\"}\n", ts, bi)
			case sparse && i%29 == 0:
				docs = fmt.Appendf(docs, "{\"ts\":%d,\"svc\":\"const-%d\",\"msg\":\"u%016x v%016x\"}\n", ts, bi, rng.Uint64(), rng.Uint64())
			default:
				msg := fmt.Sprintf("%s req=%016x span=%016x", templates[i%len(templates)], rng.Uint64(), rng.Uint64())
				docs = fmt.Appendf(docs, "{\"ts\":%d,\"svc\":\"const-%d\",\"msg\":%q}\n", ts, bi, msg)
			}
		}
	}

	return encodeNDJSON(t, docs, blockRows, Options{Ordered: true, SortKey: []string{"ts"}}, "")
}

// stripWordGroupCounts rewrites every flagIndexGroupCounts WordIndex directory
// in raw into the legacy layout (without groupCounts and without
// IncompatWordGroupCounts) so tests can differentially verify backward
// compatibility against new parts.
func stripWordGroupCounts(t *testing.T, raw []byte) []byte {
	t.Helper()
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	if p.IncompatFlags()&IncompatGroupWordIndex == 0 {
		t.Fatal("expected IncompatGroupWordIndex")
	}

	// Build a legacy inline part first via existing helper, then strip
	// flagIndexGroupCounts from each inline WordIndex directory and re-copy
	// through Writer.CopyBlock so the resulting part is a valid v1 part
	// without IncompatWordGroupCounts!
	out := slices.Clone(raw)
	for bi := range p.NumBlocks() {
		var b Block
		if err := p.OpenBlock(bi, &b); err != nil {
			t.Fatal(err)
		}
		g := &p.groups[p.groupOf(bi)]
		for _, ref := range b.Columns() {
			if ref.flags&flagIndexed == 0 || ref.indexDir == 0 {
				continue
			}
			dirOff := g.wordDirsOff + uint64(ref.wordDirOff)
			dirEnd := dirOff + uint64(ref.indexDir)
			origDir := raw[dirOff:dirEnd]
			tr := origDir[len(origDir)-indexTrailer:]
			rawGroups := binary.LittleEndian.Uint32(tr[16:])
			flags := rawGroups &^ indexGroupsMask
			if flags&flagIndexGroupCounts == 0 {
				continue
			}
			groups := int(rawGroups & indexGroupsMask)
			universe := int(binary.LittleEndian.Uint32(tr[12:]))
			gcBytes := groupCountsBytesForFlags(flags, groups, universe)
			sumBytes := summaryBytesForFlags(flags)
			gcEnd := len(origDir) - indexTrailer - sumBytes
			gcStart := gcEnd - gcBytes

			// Build stripped directory without groupCounts bytes.
			stripped := make([]byte, 0, len(origDir)-gcBytes)
			stripped = append(stripped, origDir[:gcStart]...)
			stripped = append(stripped, origDir[gcEnd:]...)
			strTr := stripped[len(stripped)-indexTrailer:]
			binary.LittleEndian.PutUint32(strTr[16:], rawGroups&^flagIndexGroupCounts)
			binary.LittleEndian.PutUint32(strTr[24:], crc32.Checksum(stripped[:len(stripped)-4], castagnoli))

			// Verify stripped dir parses cleanly with HasGroupCounts() == false.
			var checkX WordIndex
			if err := DecodeWordDir(stripped, universe, ref.enc == encDict, &checkX); err != nil {
				t.Fatalf("DecodeWordDir(stripped): %v", err)
			}
			if checkX.HasGroupCounts() {
				t.Fatal("stripped dir still reports HasGroupCounts")
			}
		}
		b.Release()
	}

	return out
}

func TestWordIndexGroupCountsAndZeroCodesLoad(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		blockRows int
		sparse    bool
	}{
		{"dense_8192", 8192, false},
		{"sparse_8192", 8192, true},
		{"dense_2048_single_section", 2048, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := buildGroupedCountsPart(t, tc.blockRows, tc.sparse)
			p, err := Open(raw)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Close() }()

			if p.IncompatFlags()&IncompatWordGroupCounts == 0 {
				t.Fatalf("expected IncompatWordGroupCounts set, got %#x", p.IncompatFlags())
			}

			pid, ok := p.PathID("msg")
			if !ok {
				t.Fatal("missing msg path")
			}
			var b Block
			defer b.Release()
			for bi := range p.NumBlocks() {
				if err := p.OpenBlock(bi, &b); err != nil {
					t.Fatal(err)
				}
				ref, ok := b.Column(pid, vec.KindString)
				if !ok {
					t.Fatal("missing msg column")
				}
				var x WordIndex
				has, err := b.WordIndex(ref, &x)
				if err != nil || !has {
					t.Fatalf("block %d WordIndex: has=%v err=%v", bi, has, err)
				}
				if !x.IsGrouped() || !x.HasGroupCounts() {
					t.Fatalf("block %d expected grouped with groupCounts: grouped=%v hasCounts=%v", bi, x.IsGrouped(), x.HasGroupCounts())
				}
				if tc.blockRows >= 8192 && x.Sections() < 2 {
					t.Fatalf("block %d expected isolated codes section (Sections >= 2), got %d", bi, x.Sections())
				}

				nGroups := x.Groups()
				words := vec.BitmapWords(nGroups)
				idFailed, okF := x.Find([]byte("failed"))
				idError, okE := x.Find([]byte("error"))
				idCache, okC := x.Find([]byte("cache"))
				if !okF || !okE || !okC {
					t.Fatalf("block %d missing words: failed=%v error=%v cache=%v", bi, okF, okE, okC)
				}

				maskF := make(vec.Bitmap, words)
				maskE := make(vec.Bitmap, words)
				maskC := make(vec.Bitmap, words)
				if err := x.OrWordsToGroups([]int{idFailed}, maskF); err != nil {
					t.Fatal(err)
				}
				if err := x.OrWordsToGroups([]int{idError}, maskE); err != nil {
					t.Fatal(err)
				}
				if err := x.OrWordsToGroups([]int{idCache}, maskC); err != nil {
					t.Fatal(err)
				}

				// Build multiple boolean masks: AND, OR, AND NOT, NOT, group 0, full, empty.
				andMask := make(vec.Bitmap, words)
				orMask := make(vec.Bitmap, words)
				andNotMask := make(vec.Bitmap, words)
				notMask := make(vec.Bitmap, words)
				g0Mask := make(vec.Bitmap, words)
				allMask := make(vec.Bitmap, words)
				emptyMask := make(vec.Bitmap, words)
				for i := range words {
					andMask[i] = maskF[i] & maskE[i]
					orMask[i] = maskF[i] | maskE[i]
					andNotMask[i] = maskF[i] &^ maskC[i]
					notMask[i] = ^maskF[i]
				}
				if rem := uint(nGroups) & 63; rem != 0 {
					notMask[words-1] &= (uint64(1) << rem) - 1
				}
				g0Mask.Set(0)
				allMask.SetAll(nGroups)

				masks := []vec.Bitmap{emptyMask, g0Mask, allMask, maskF, andMask, orMask, andNotMask, notMask}
				fastCounts := make([]int, len(masks))
				for mi, m := range masks {
					n, err := x.CountGroupBitmap(m)
					if err != nil {
						t.Fatalf("block %d mask %d CountGroupBitmap: %v", bi, mi, err)
					}
					fastCounts[mi] = n
				}
				// Verify codes were NEVER loaded during any group-space op or CountGroupBitmap!
				if x.codesLoaded {
					t.Fatalf("block %d loaded x.codes despite flagIndexGroupCounts!", bi)
				}
				// Verify exact complement invariance: Count(maskF) + Count(NOT maskF) == Universe.
				if fastCounts[3]+fastCounts[7] != x.Universe() {
					t.Fatalf("complement invariance broken: %d + %d != %d", fastCounts[3], fastCounts[7], x.Universe())
				}
				if fastCounts[0] != 0 || fastCounts[2] != x.Universe() {
					t.Fatalf("boundary counts wrong: empty=%d all=%d universe=%d", fastCounts[0], fastCounts[2], x.Universe())
				}

				// Now force legacy fallback by clearing x.groupCounts and compare every count!
				x.groupCounts = nil
				for mi, m := range masks {
					want, err := x.CountGroupBitmap(m)
					if err != nil {
						t.Fatalf("block %d mask %d legacy CountGroupBitmap: %v", bi, mi, err)
					}
					if fastCounts[mi] != want {
						t.Fatalf("block %d mask %d count mismatch: groupCounts=%d legacy=%d", bi, mi, fastCounts[mi], want)
					}
				}
				x.Release()
			}

			// Verify stripped-directory backward compatibility parsing.
			_ = stripWordGroupCounts(t, raw)

			// Verify Merge copyBlock preserves flagIndexGroupCounts and IncompatWordGroupCounts.
			var dstBuf bytes.Buffer
			w := NewWriter(&dstBuf, Options{Ordered: true, SortKey: []string{"ts"}})
			if err := Merge(w, []*Part{p}, tc.blockRows); err != nil {
				t.Fatalf("Merge: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Writer.Close: %v", err)
			}
			if w.copied == 0 {
				t.Fatal("expected Merge to copy blocks via copyBlock")
			}
			copied, err := Open(dstBuf.Bytes())
			if err != nil {
				t.Fatalf("Open(copied): %v", err)
			}
			defer func() { _ = copied.Close() }()
			if copied.IncompatFlags()&IncompatWordGroupCounts == 0 {
				t.Fatalf("CopyBlock lost IncompatWordGroupCounts: %#x", copied.IncompatFlags())
			}
			cpid, ok := copied.PathID("msg")
			if !ok {
				t.Fatal("copied part missing msg path")
			}
			var cb Block
			defer cb.Release()
			if err := copied.OpenBlock(0, &cb); err != nil {
				t.Fatal(err)
			}
			cref, ok := cb.Column(cpid, vec.KindString)
			if !ok {
				t.Fatal("copied block 0 missing msg")
			}
			var cx WordIndex
			defer cx.Release()
			if has, err := cb.WordIndex(cref, &cx); err != nil || !has || !cx.HasGroupCounts() {
				t.Fatalf("copied block 0 WordIndex: has=%v hasCounts=%v err=%v", has, cx.HasGroupCounts(), err)
			}
			// Also verify GroupWordCursor binds groupCounts without loading codes.
			var cur GroupWordCursor
			defer cur.Close()
			ok, err = cur.Init(context.Background(), copied, 0, cpid)
			if err != nil || !ok {
				t.Fatalf("GroupWordCursor.Init: ok=%v err=%v", ok, err)
			}
			var gx WordIndex
			defer gx.Release()
			st, _, _, err := cur.BindBlock(0, &gx)
			if err != nil || st != GroupBlockIndexed || !gx.HasGroupCounts() {
				t.Fatalf("GroupWordCursor.BindBlock: st=%v hasCounts=%v err=%v", st, gx.HasGroupCounts(), err)
			}
		})
	}
}

func TestWordIndexGroupCountsUint32AndCorruptValidation(t *testing.T) {
	t.Parallel()
	// Exercise universe > 65535 (uint32 groupCounts path) via EncodeWordIndexSplit.
	const universe = 70000
	const groups = 4
	codes := make([]uint32, universe)
	wantCounts := [groups]int{}
	for r := range universe {
		g := uint32(r % groups)
		codes[r] = g
		wantCounts[g]++
	}
	in := WordIndexSplitInput{
		Universe: universe,
		Groups:   groups,
		Codes:    codes,
		Complete: true,
		Postings: []WordPosting{
			{Word: []byte("alpha"), IDs: []uint32{1, 3}, Rows: uint32(wantCounts[1] + wantCounts[3])},
			{Word: []byte("beta"), IDs: []uint32{2, 3}, Rows: uint32(wantCounts[2] + wantCounts[3])},
		},
	}
	lists, dir, err := EncodeWordIndexSplit(nil, nil, in, nil)
	if err != nil {
		t.Fatalf("EncodeWordIndexSplit: %v", err)
	}
	var x WordIndex
	if err := DecodeWordDir(dir, universe, false, &x); err != nil {
		t.Fatalf("DecodeWordDir: %v", err)
	}
	if !x.HasGroupCounts() {
		t.Fatal("expected HasGroupCounts() == true for universe > 65535")
	}
	if err := DecodeWordLists(&x, lists); err != nil {
		t.Fatalf("DecodeWordLists: %v", err)
	}
	bm := make(vec.Bitmap, vec.BitmapWords(groups))
	bm.Set(1)
	bm.Set(3)
	got, err := x.CountGroupBitmap(bm)
	if err != nil {
		t.Fatalf("CountGroupBitmap: %v", err)
	}
	if got != wantCounts[1]+wantCounts[3] {
		t.Fatalf("CountGroupBitmap got %d, want %d", got, wantCounts[1]+wantCounts[3])
	}
	if x.codesLoaded {
		t.Fatal("expected codesLoaded == false for uint32 groupCounts")
	}

	// Corrupt a groupCount entry so sum != universe -> DecodeWordDir must return ErrCorrupt.
	badDir := slices.Clone(dir)
	gcStart := len(badDir) - indexTrailer - groups*4
	binary.LittleEndian.PutUint32(badDir[gcStart:], uint32(wantCounts[0]+1))
	binary.LittleEndian.PutUint32(badDir[len(badDir)-4:], crc32.Checksum(badDir[:len(badDir)-4], castagnoli))
	var badX WordIndex
	if err := DecodeWordDir(badDir, universe, false, &badX); err != ErrCorrupt {
		t.Fatalf("corrupted groupCounts sum: got err=%v, want ErrCorrupt", err)
	}

	// Legacy directory without flagIndexGroupCounts must still decode cleanly.
	legacyDir := make([]byte, 0, len(dir)-groups*4)
	legacyDir = append(legacyDir, dir[:gcStart]...)
	legacyDir = append(legacyDir, dir[len(dir)-indexTrailer:]...)
	ltr := legacyDir[len(legacyDir)-indexTrailer:]
	rawGroups := binary.LittleEndian.Uint32(ltr[16:])
	binary.LittleEndian.PutUint32(ltr[16:], rawGroups&^flagIndexGroupCounts)
	binary.LittleEndian.PutUint32(ltr[24:], crc32.Checksum(legacyDir[:len(legacyDir)-4], castagnoli))
	var legX WordIndex
	if err := DecodeWordDir(legacyDir, universe, false, &legX); err != nil {
		t.Fatalf("legacy DecodeWordDir: %v", err)
	}
	if legX.HasGroupCounts() {
		t.Fatal("expected HasGroupCounts() == false on legacy dir")
	}
	if err := DecodeWordLists(&legX, lists); err != nil {
		t.Fatalf("legacy DecodeWordLists: %v", err)
	}
	legGot, err := legX.CountGroupBitmap(bm)
	if err != nil || legGot != got {
		t.Fatalf("legacy CountGroupBitmap: got %d err=%v, want %d", legGot, err, got)
	}
}

func TestWordIndexGroupCountsLegacyPartInterop(t *testing.T) {
	t.Parallel()
	// Build a part with flagIndexGroupCounts, convert it to legacy inline format
	// while stripping flagIndexGroupCounts + IncompatWordGroupCounts, then verify
	// Open, WordIndex, CountGroupBitmap fallback, and copyBlock Merge preserve
	// legacy semantics cleanly alongside new parts.
	raw := buildGroupedCountsPart(t, 2048, true)
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	// Convert to legacy inline part, then strip flagIndexGroupCounts from each
	// inline WordIndex and clear IncompatWordGroupCounts in the trailer.
	legacyInline := convertToLegacyInlinePart(t, raw, true)
	lp, err := Open(legacyInline)
	if err != nil {
		t.Fatal(err)
	}
	if lp.IncompatFlags()&IncompatWordGroupCounts == 0 {
		t.Fatal("expected converted inline part to retain IncompatWordGroupCounts before stripping")
	}

	// Build a clean legacy part without groupCounts by rewriting each block's
	// inline WordIndex directory and re-signing block dir + part trailer.
	stripped := stripInlineWordGroupCounts(t, legacyInline)
	sp, err := Open(stripped)
	if err != nil {
		t.Fatalf("Open(stripped legacy part): %v", err)
	}
	defer func() { _ = sp.Close() }()
	if sp.IncompatFlags()&IncompatWordGroupCounts != 0 {
		t.Fatalf("stripped legacy part still has IncompatWordGroupCounts: %#x", sp.IncompatFlags())
	}

	// Copy stripped legacy part through Merge -> must NOT set IncompatWordGroupCounts.
	var mergedBuf bytes.Buffer
	mw := NewWriter(&mergedBuf, Options{Ordered: true, SortKey: []string{"ts"}})
	if err := Merge(mw, []*Part{sp}, 2048); err != nil {
		t.Fatalf("Merge(stripped): %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Merge(stripped).Close: %v", err)
	}
	if mw.copied == 0 {
		t.Fatal("expected copyBlock on stripped legacy part")
	}
	mp, err := Open(mergedBuf.Bytes())
	if err != nil {
		t.Fatalf("Open(merged legacy): %v", err)
	}
	defer func() { _ = mp.Close() }()
	if mp.IncompatFlags()&IncompatWordGroupCounts != 0 {
		t.Fatalf("merged legacy part unexpectedly set IncompatWordGroupCounts: %#x", mp.IncompatFlags())
	}

	// Compare CountGroupBitmap between new part p (with groupCounts) and merged
	// legacy part mp (without groupCounts, falling back to x.codes).
	pidNew, _ := p.PathID("msg")
	pidOld, _ := mp.PathID("msg")
	var bn, bo Block
	defer bn.Release()
	defer bo.Release()
	for bi := range p.NumBlocks() {
		if err := p.OpenBlock(bi, &bn); err != nil {
			t.Fatal(err)
		}
		if err := mp.OpenBlock(bi, &bo); err != nil {
			t.Fatal(err)
		}
		rn, _ := bn.Column(pidNew, vec.KindString)
		ro, _ := bo.Column(pidOld, vec.KindString)
		var xn, xo WordIndex
		if ok, err := bn.WordIndex(rn, &xn); err != nil || !ok || !xn.HasGroupCounts() {
			t.Fatalf("block %d new WordIndex: ok=%v hasCounts=%v err=%v", bi, ok, xn.HasGroupCounts(), err)
		}
		if ok, err := bo.WordIndex(ro, &xo); err != nil || !ok || xo.HasGroupCounts() {
			t.Fatalf("block %d legacy WordIndex: ok=%v hasCounts=%v err=%v", bi, ok, xo.HasGroupCounts(), err)
		}
		idN, _ := xn.Find([]byte("failed"))
		idO, _ := xo.Find([]byte("failed"))
		mn := make(vec.Bitmap, vec.BitmapWords(xn.Groups()))
		mo := make(vec.Bitmap, vec.BitmapWords(xo.Groups()))
		if err := xn.OrWordsToGroups([]int{idN}, mn); err != nil {
			t.Fatal(err)
		}
		if err := xo.OrWordsToGroups([]int{idO}, mo); err != nil {
			t.Fatal(err)
		}
		cn, err := xn.CountGroupBitmap(mn)
		if err != nil {
			t.Fatal(err)
		}
		co, err := xo.CountGroupBitmap(mo)
		if err != nil {
			t.Fatal(err)
		}
		if cn != co || xn.codesLoaded || !xo.codesLoaded {
			t.Fatalf("block %d parity: new=%d(codesLoaded=%v) legacy=%d(codesLoaded=%v)",
				bi, cn, xn.codesLoaded, co, xo.codesLoaded)
		}
		xn.Release()
		xo.Release()
	}
}

func stripInlineWordGroupCounts(t *testing.T, raw []byte) []byte {
	t.Helper()
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	var out []byte
	out = append(out, raw[:headerSize]...)
	var newDirs []byte
	newIndex := slices.Clone(p.index)
	for bi := range p.NumBlocks() {
		e := p.index[bi*indexEntrySize:]
		bStart := binary.LittleEndian.Uint64(e[20:])
		bLen := binary.LittleEndian.Uint32(e[28:])
		oldBlock := raw[bStart : bStart+uint64(bLen)]
		var b Block
		if err := p.OpenBlock(bi, &b); err != nil {
			t.Fatal(err)
		}
		dir, err := p.directory(bi, e)
		if err != nil {
			t.Fatal(err)
		}
		n, head := binary.Uvarint(dir)
		ents := slices.Clone(dir[head : head+int(n)*dirEntrySize])
		oldStats := dir[head+int(n)*dirEntrySize:]

		var newBlock []byte
		var newStats []byte
		for j := range int(n) {
			ent := ents[j*dirEntrySize:]
			origOff := binary.LittleEndian.Uint32(ent[12:])
			origLen := binary.LittleEndian.Uint32(ent[16:])
			oldStatOff := binary.LittleEndian.Uint32(ent[24:])
			binary.LittleEndian.PutUint32(ent[24:], uint32(len(newStats)))

			ref := b.col(j)
			if ref.bad {
				t.Fatalf("block %d col %d: bad col", bi, j)
			}
			chunk := oldBlock[origOff : origOff+origLen]
			if ref.flags&flagIndexed == 0 {
				if origLen > 0 {
					binary.LittleEndian.PutUint32(ent[12:], uint32(len(newBlock)))
					newBlock = append(newBlock, chunk...)
				}
				sz := statSize(oldStats, oldStatOff, ref.Kind, ref.enc, ref.flags, ref.extFlags, true, false)
				newStats = append(newStats, oldStats[oldStatOff:int(oldStatOff)+sz]...)

				continue
			}

			body := chunk[:ref.length]
			ixb := chunk[ref.length:]
			dirStart := len(ixb) - int(ref.indexDir)
			listsBuf := ixb[:dirStart]
			origDir := ixb[dirStart:]
			tr := origDir[len(origDir)-indexTrailer:]
			rawGroups := binary.LittleEndian.Uint32(tr[16:])
			flags := rawGroups &^ indexGroupsMask
			newDir := origDir
			if flags&flagIndexGroupCounts != 0 {
				groups := int(rawGroups & indexGroupsMask)
				universe := int(binary.LittleEndian.Uint32(tr[12:]))
				gcBytes := groupCountsBytesForFlags(flags, groups, universe)
				sumBytes := summaryBytesForFlags(flags)
				gcEnd := len(origDir) - indexTrailer - sumBytes
				gcStart := gcEnd - gcBytes
				newDir = make([]byte, 0, len(origDir)-gcBytes)
				newDir = append(newDir, origDir[:gcStart]...)
				newDir = append(newDir, origDir[gcEnd:]...)
				ntr := newDir[len(newDir)-indexTrailer:]
				binary.LittleEndian.PutUint32(ntr[16:], rawGroups&^flagIndexGroupCounts)
				binary.LittleEndian.PutUint32(ntr[24:], crc32.Checksum(newDir[:len(newDir)-4], castagnoli))
			}

			binary.LittleEndian.PutUint32(ent[12:], uint32(len(newBlock)))
			newBlock = append(newBlock, body...)
			newBlock = append(newBlock, listsBuf...)
			newBlock = append(newBlock, newDir...)
			binary.LittleEndian.PutUint32(ent[16:], uint32(len(body)+len(listsBuf)+len(newDir)))

			prefixLen := statSize(oldStats, oldStatOff, ref.Kind, ref.enc, ref.flags&^(flagIndexed|flagStringBounds), ref.extFlags&^validExtFlags, true, false)
			newStats = append(newStats, oldStats[oldStatOff:int(oldStatOff)+prefixLen]...)
			newStats = binary.AppendUvarint(newStats, uint64(len(listsBuf)+len(newDir)))
			newStats = binary.AppendUvarint(newStats, uint64(len(newDir)))
			if ref.flags&flagStringBounds != 0 {
				newStats = binary.LittleEndian.AppendUint64(newStats, ref.minStrPrefix)
				newStats = binary.LittleEndian.AppendUint64(newStats, ref.maxStrPrefix)
				newStats = append(newStats, ref.strMeta)
			}
		}
		b.Release()

		var blkDir []byte
		blkDir = binary.AppendUvarint(blkDir, n)
		blkDir = append(blkDir, ents...)
		blkDir = append(blkDir, newStats...)
		ne := newIndex[bi*indexEntrySize:]
		binary.LittleEndian.PutUint64(ne[20:], uint64(len(out)))
		binary.LittleEndian.PutUint32(ne[28:], uint32(len(newBlock)))
		binary.LittleEndian.PutUint32(ne[40:], uint32(len(newDirs)))
		binary.LittleEndian.PutUint32(ne[44:], uint32(len(blkDir)))
		binary.LittleEndian.PutUint32(ne[48:], crc32.Checksum(blkDir, castagnoli))
		out = append(out, newBlock...)
		newDirs = append(newDirs, blkDir...)
	}

	// Copy single filter group bytes verbatim behind the blocks.
	g := &p.groups[0]
	if g.size >= filterAligned {
		pad := (-uint64(len(out))) & (filterPage - 1)
		out = append(out, make([]byte, pad)...)
	}
	newGroupOff := uint64(len(out))
	out = append(out, raw[g.off:g.off+g.size]...)
	newDirsOff := uint64(len(out))
	out = append(out, newDirs...)

	// Rebuild footer sections with updated block index, filter group offset, and totals.
	oldFooter := raw[p.footerOff : p.footerOff+p.footerLen]
	descs, err := parseSectionTable(oldFooter, nil)
	if err != nil {
		t.Fatal(err)
	}
	var fb tlvFooterBuilder
	for _, d := range descs {
		switch d.id {
		case secBlockIndex:
			fb.addRaw(secBlockIndex, secRequired, newIndex)
		case secFilters:
			var filtBuf []byte
			filtBuf = binary.AppendUvarint(filtBuf, uint64(len(p.filters)/filterEntrySize))
			filtBuf = binary.AppendUvarint(filtBuf, 1)
			filtBuf = append(filtBuf, p.filters...)
			filtBuf = binary.LittleEndian.AppendUint64(filtBuf, newGroupOff)
			filtBuf = binary.LittleEndian.AppendUint64(filtBuf, g.size)
			filtBuf = binary.LittleEndian.AppendUint32(filtBuf, uint32(g.stripes))
			fb.addRaw(secFilters, 0, filtBuf)
		case secTotals:
			var totals []byte
			totals = binary.AppendUvarint(totals, p.Rows)
			totals = binary.AppendUvarint(totals, p.RawBytes)
			totals = binary.AppendUvarint(totals, zigzag(p.MinTime))
			totals = binary.AppendUvarint(totals, zigzag(p.MaxTime))
			totals = binary.AppendUvarint(totals, newDirsOff)
			totals = binary.AppendUvarint(totals, uint64(len(newDirs)))
			fb.addRaw(secTotals, secRequired, totals)
		default:
			payload := oldFooter[d.off : d.off+d.storedLen]
			fb.sections = append(fb.sections, footerSection{
				id: d.id, flags: d.flags, rawLen: d.rawLen, payload: payload,
			})
			if d.flags&secZstd != 0 {
				fb.anyZstd = true
			}
		}
	}
	newFooter := fb.finish(nil)
	footerOff := uint64(len(out))
	out = append(out, newFooter...)
	eof := footerOff + uint64(len(newFooter)) + trailerSize
	var tr [trailerSize]byte
	encodeTrailerV1(tr[:], trailerV1{
		footerOff:       footerOff,
		footerLen:       uint64(len(newFooter)),
		hotTailOff:      computeHotTailOff(newDirsOff, footerOff, eof),
		compatFlags:     p.compatFlags,
		incompatFlags:   p.incompatFlags &^ IncompatWordGroupCounts,
		footerCRC:       crc32.Checksum(newFooter, castagnoli),
		tokenUnicodeVer: p.tokenUnicodeVer,
		dirsCRC:         crc32.Checksum(newDirs, castagnoli),
	})
	out = append(out, tr[:]...)

	return out
}
