package part

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// decodeAll decodes the string column at path in every block of p.
func decodeAll(p *Part, path string) error {
	id, _ := p.PathID(path)
	var b Block
	var col vec.Column
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			return err
		}
		if ref, ok := b.Column(id, vec.KindString); ok {
			if err := b.Decode(ref, &col); err != nil {
				return err
			}
		}
	}

	return nil
}

func TestDamageToADictionaryIsFound(t *testing.T) {
	t.Parallel()
	docs := accountDocs(20000, 1500, 97, 4)
	whole := plannedPart(t, docs, 2048, Options{})
	id, _ := whole.PathID("did")
	d, ok := whole.Dictionary(id)
	if !ok || d.exceptions == 0 {
		t.Fatalf("no dictionary with strings kept as they are")
	}
	rng := rand.New(rand.NewSource(1))
	for try := 0; try < 200; try++ {
		data := bytes.Clone(whole.data)
		// Any bit of the sections: slots, strings kept as they are, and the
		// checksums of their pages.
		at := int(d.off) + rng.Intn(int(d.size))
		data[at] ^= 1 << rng.Intn(8)
		p, err := Open(data)
		if err != nil {
			t.Fatalf("a part with a damaged dictionary does not open: %v", err)
		}
		if err := decodeAll(p, "did"); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("a flipped bit at byte %d of the dictionary's %d: decoding returned %v", at-int(d.off), d.size, err)
		}
		// The column beside it reads as before.
		if err := decodeAll(p, "unique"); err != nil {
			t.Fatal(err)
		}
	}
	// A page is checked once, and again after Recheck.
	data := bytes.Clone(whole.data)
	p, err := Open(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := decodeAll(p, "did"); err != nil {
		t.Fatal(err)
	}
	data[int(d.off)+100] ^= 4
	if err := decodeAll(p, "did"); err != nil {
		t.Fatalf("a page seen to be sound was checked again: %v", err)
	}
	p.Recheck()
	if err := decodeAll(p, "did"); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("after Recheck decoding returned %v", err)
	}
}

func TestDictionaryOfStringsThatDoNotPack(t *testing.T) {
	t.Parallel()
	// Strings of one length whose bytes come from more symbols than a
	// packed section takes stay in the forms of single blocks.
	r := rand.New(rand.NewSource(5))
	values := make([]string, 300)
	for i := range values {
		b := make([]byte, 16)
		for j := range b {
			b[j] = byte(33 + r.Intn(90))
		}
		values[i] = string(bytes.ReplaceAll(bytes.ReplaceAll(b, []byte(`"`), []byte("x")), []byte(`\`), []byte("y")))
	}
	docs := make([]string, 12000)
	for i := range docs {
		docs[i] = `{"v":"` + values[r.Intn(len(values))] + `"}`
	}
	p := plannedPart(t, docs, 2048, Options{})
	checkDocs(t, p, docs)
	if shared, _ := sharedBlocks(t, p, "v"); shared != 0 {
		t.Fatalf("%d blocks share a column whose strings do not pack", shared)
	}
}

func TestDamageToADictionaryWithGapsIsFound(t *testing.T) {
	t.Parallel()
	opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
	var srcs []*Part
	for i := range 3 {
		srcs = append(srcs, plannedPart(t, keyedDocs(int64(i+1), 12000, 400, 1200), 2048, opts))
	}
	// A range leaves codes without strings when rows outside it, in the
	// blocks at its ends, hold strings that no row inside it does.
	var whole *Part
	var d *Dictionary
	cuts := [][]byte{nil, AppendKeyString(nil, []byte("key0100")), AppendKeyString(nil, []byte("key0250")), nil}
	for i := 0; i+1 < len(cuts) && (d == nil || d.liveLen == 0); i++ {
		whole = mergeKeyRange(t, srcs, opts, 4096, cuts[i], cuts[i+1])
		id, _ := whole.PathID("did")
		d, _ = whole.Dictionary(id)
	}
	if d == nil || d.liveLen == 0 {
		t.Fatal("no dictionary whose codes lack strings")
	}
	rng := rand.New(rand.NewSource(2))
	for try := 0; try < 200; try++ {
		data := bytes.Clone(whole.data)
		// Any bit of the bits that tell which codes have a string, or of
		// the numbers of strings before every run of them.
		at := int(d.off+d.slotsLen+d.exceptLen) + rng.Intn(int(d.liveLen))
		data[at] ^= 1 << rng.Intn(8)
		p, err := Open(data)
		if err != nil {
			t.Fatalf("a part with a damaged dictionary does not open: %v", err)
		}
		if err := decodeAll(p, "did"); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("a flipped bit at byte %d of %d: decoding returned %v", at-int(d.off+d.slotsLen+d.exceptLen), d.liveLen, err)
		}
		// A merge that reads the codes of the part finds it too.
		var buf bytes.Buffer
		w := NewWriter(&buf, opts)
		if err := Merge(w, []*Part{p, srcs[0]}, 4096); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("a merge of the damaged part returned %v", err)
		}
	}
}

// pagesRead counts the pages of d that were read, and so checked, since the
// last Recheck.
func pagesRead(d *Dictionary) int {
	n := 0
	for i := range d.sound {
		n += bits.OnesCount64(d.sound[i].Load())
	}

	return n
}

func TestALookupReadsFewPagesOfADictionary(t *testing.T) {
	t.Parallel()
	docs := accountDocs(60000, 40000, 0, 0)
	p := plannedPart(t, docs, 8192, Options{})
	id, _ := p.PathID("did")
	d, ok := p.Dictionary(id)
	if !ok {
		t.Fatal("no dictionary")
	}
	pages := int((d.dataLen + dictPage - 1) / dictPage)
	if pages < 64 {
		t.Fatalf("a dictionary of %d pages is too small to tell a lookup from a scan", pages)
	}
	var b Block
	var col vec.Column
	if err := p.OpenBlock(3, &b); err != nil {
		t.Fatal(err)
	}
	ref, _ := b.Column(id, vec.KindString)
	if err := b.Decode(ref, &col); err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(col.Bytes(77))

	// The code of one string: a page for every halving of the dictionary
	// at most.
	p.Recheck()
	if _, found, err := d.Find(want); err != nil || !found {
		t.Fatalf("Find: %v, %v", found, err)
	}
	if got, most := pagesRead(d), bits.Len(uint(d.Entries()))+1; got > most {
		t.Fatalf("a search of %d strings read %d of %d pages, want at most %d", d.Entries(), got, pages, most)
	}
	// The rows of one block that hold the string, and the strings of a few
	// rows: the pages of those strings.
	p.Recheck()
	rows, searched, err := b.FindEqual(ref, want, nil)
	if err != nil || !searched || len(rows) == 0 {
		t.Fatalf("FindEqual: %v, %v, %v", rows, searched, err)
	}
	picked := []uint32{5, 77, 4000, 8191}
	if err := b.DecodeRows(ref, picked, &col); err != nil {
		t.Fatal(err)
	}
	if string(col.Bytes(77)) != string(want) {
		t.Fatalf("row 77 read alone is %q, want %q", col.Bytes(77), want)
	}
	if got, most := pagesRead(d), bits.Len(uint(d.Entries()))+1+2*len(picked); got > most {
		t.Fatalf("a search and %d rows read %d of %d pages, want at most %d", len(picked), got, pages, most)
	}
	// A whole block reads strings from all over the dictionary.
	p.Recheck()
	if err := b.Decode(ref, &col); err != nil {
		t.Fatal(err)
	}
	if got := pagesRead(d); got < pages/2 {
		t.Fatalf("a whole block read %d of %d pages; the test expects it to read most", got, pages)
	}
}

// sortedBase32 is a 32-character alphabet in strictly ascending ASCII order so
// base32-encoded sequential integers sort in strictly ascending byte order.
const sortedBase32 = "234567abcdefghijklmnopqrstuvwxyz"

// syntheticPackedDict builds an in-memory Part holding one packed dictionary
// with n strictly-ordered 32-byte base32 identifiers ("did:plc:" + 24 chars),
// written directly through dictWriter and parsed via readDictionaries so tests
// can exercise realistic multi-macro-page and 10M-entry dictionaries quickly.
func syntheticPackedDict(t testing.TB, n int) (*Part, *Dictionary, []byte) {
	t.Helper()
	var key [32]byte
	copy(key[:8], "did:plc:")
	formatKey := func(i int) []byte {
		v := uint64(i)
		for pos := 31; pos >= 8; pos-- {
			key[pos] = sortedBase32[v&31]
			v >>= 5
		}

		return key[:]
	}
	// Seed entryStats with 32 strings covering every base32 symbol at every position.
	var st entryStats
	st.reset(32)
	var sample [32]byte
	copy(sample[:8], "did:plc:")
	for s := range 32 {
		for pos := 8; pos < 32; pos++ {
			sample[pos] = sortedBase32[s]
		}
		st.add(sample[:])
	}
	var layout packLayout
	if !layout.set(&st) {
		t.Fatal("packLayout.set failed on synthetic base32 keys")
	}

	// Pre-size buffer to avoid repeated reallocations at 10M entries (~151 MiB).
	estBytes := int(layout.size(uint64(n), 0, 0, uint64(n))) + headerSize + 4096
	rawBuf := bytes.NewBuffer(make([]byte, 0, estBytes))
	w := NewWriter(rawBuf, Options{Dictionary: true})
	dictOff := w.off
	dw := &w.dictw
	dw.begin(w, &layout)
	for i := range n {
		dw.add(formatKey(i))
	}
	slotsLen, exceptLen, metaTailOff, metaTailLen := dw.finish(n, nil)
	if w.err != nil {
		t.Fatalf("dictWriter error: %v", w.err)
	}
	endOff := w.off
	raw := rawBuf.Bytes()

	// Encode SEC_DICTIONARIES payload matching writeDictionaries.
	var sec []byte
	sec = binary.AppendUvarint(sec, 1) // 1 dictionary
	sec = binary.AppendUvarint(sec, 0) // pathID 0
	sec = binary.AppendUvarint(sec, uint64(n))
	sec = binary.AppendUvarint(sec, uint64(n))
	sec = binary.AppendUvarint(sec, uint64(n))
	sec = binary.AppendUvarint(sec, uint64(n)*32)
	sec = binary.AppendUvarint(sec, dictOff)
	sec = binary.AppendUvarint(sec, slotsLen)
	sec = binary.AppendUvarint(sec, 0)
	sec = binary.AppendUvarint(sec, exceptLen)
	sec = append(sec, byte(layout.lead))
	sec = binary.AppendUvarint(sec, uint64(len(layout.head)))
	sec = append(sec, layout.head...)
	sec = binary.AppendUvarint(sec, metaTailOff)
	sec = binary.AppendUvarint(sec, metaTailLen)
	sec = binary.AppendUvarint(sec, 0) // 0 tried

	p := &Part{
		data:        raw,
		paths:       []string{"did"},
		compatFlags: CompatDictMetaTail,
		totalSize:   endOff,
	}
	dr := reader{buf: sec}
	if !p.readDictionaries(&dr, endOff) || len(dr.buf) != 0 {
		t.Fatal("readDictionaries failed on synthetic dictionary")
	}
	d, ok := p.Dictionary(0)
	if !ok {
		t.Fatal("missing dictionary 0")
	}

	return p, d, raw
}

func syntheticKey(i int) []byte {
	var key [32]byte
	copy(key[:8], "did:plc:")
	v := uint64(i)
	for pos := 31; pos >= 8; pos-- {
		key[pos] = sortedBase32[v&31]
		v >>= 5
	}

	return key[:]
}

func TestDictMetaTailFenceSearchAndDifferential(t *testing.T) {
	t.Parallel()
	// Build three dictionary shapes:
	// 1) plain packed across multiple 256 KiB macro-pages (> 30k distinct entries)
	// 2) exception-bearing including empty "" and >255-byte long exceptions
	// 3) sparse-live (liveLen > 0) from a keyed range merge
	t.Run("plain_multi_macropage", func(t *testing.T) {
		t.Parallel()
		docs := accountDocs(60000, 35000, 0, 0)
		localPart := plannedPart(t, docs, 4096, Options{})
		if localPart.CompatFlags()&CompatDictMetaTail == 0 {
			t.Fatal("CompatDictMetaTail bit not set in trailer")
		}
		verifyDictDifferential(t, localPart, "did", true)
	})

	t.Run("exceptions_including_long_and_empty", func(t *testing.T) {
		t.Parallel()
		rng := rand.New(rand.NewSource(42))
		longExc1 := "did:web:" + strings.Repeat("a", 300) + ".example"
		longExc2 := "did:web:" + strings.Repeat("z", 340) + ".example"
		docs := make([]string, 60000)
		for i := range docs {
			var id string
			switch {
			case i%1511 == 1:
				id = ""
			case i%1511 == 2:
				id = longExc1
			case i%1511 == 3:
				id = longExc2
			case i%211 == 0:
				id = fmt.Sprintf("did:web:host%03d.example", rng.Intn(40))
			default:
				id = account(rng.Intn(12000))
			}
			docs[i] = fmt.Sprintf(`{"seq":%d,"did":%q}`, i, id)
		}
		localPart := plannedPart(t, docs, 4096, Options{})
		id, _ := localPart.PathID("did")
		d, ok := localPart.Dictionary(id)
		if !ok || d.exceptions == 0 {
			t.Fatal("expected exception-bearing part dictionary")
		}
		verifyDictDifferential(t, localPart, "did", false)
		// Explicitly verify empty and >255-byte exceptions via Find & FindContext.
		for _, want := range []string{"", longExc1, longExc2} {
			code, found, err := d.Find([]byte(want))
			if err != nil || !found {
				t.Fatalf("Find(%q len=%d) = (%d,%v,%v), want found", want[:min(len(want), 24)], len(want), code, found, err)
			}
			got, err := d.Value(nil, code)
			if err != nil || string(got) != want {
				t.Fatalf("Value(%d) len=%d err=%v, want len=%d", code, len(got), err, len(want))
			}
		}
	})

	t.Run("sparse_live_codes", func(t *testing.T) {
		t.Parallel()
		opts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true}
		var srcs []*Part
		for i := range 3 {
			srcs = append(srcs, plannedPart(t, keyedDocs(int64(i+1), 12000, 400, 1200), 2048, opts))
		}
		var whole *Part
		var d *Dictionary
		cuts := [][]byte{nil, AppendKeyString(nil, []byte("key0100")), AppendKeyString(nil, []byte("key0250")), nil}
		for i := 0; i+1 < len(cuts) && (d == nil || d.liveLen == 0); i++ {
			whole = mergeKeyRange(t, srcs, opts, 4096, cuts[i], cuts[i+1])
			id, _ := whole.PathID("did")
			d, _ = whole.Dictionary(id)
		}
		if d == nil || d.liveLen == 0 {
			t.Fatal("expected sparse-live dictionary")
		}
		verifyDictDifferential(t, whole, "did", false)
	})
}

func verifyDictDifferential(t *testing.T, localPart *Part, path string, requireMultiFence bool) {
	t.Helper()
	id, ok := localPart.PathID(path)
	if !ok {
		t.Fatalf("missing path %s", path)
	}
	ld, ok := localPart.Dictionary(id)
	if !ok {
		t.Fatalf("missing dictionary for %s", path)
	}
	if err := ld.ensureMeta(context.Background()); err != nil {
		t.Fatalf("local ensureMeta: %v", err)
	}
	if requireMultiFence && len(ld.fences) < 2 {
		t.Fatalf("expected >= 2 fences for multi-macropage dict, got %d (slotsLen=%d)", len(ld.fences), ld.slotsLen)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudget(32<<20, cancel)
	bctx := mem.WithBudget(ctx, budget)
	src := newMockRemoteSource(localPart.data, remoteS3Policy())
	rp, err := OpenSource(bctx, src, localPart.TailHint())
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	rd, ok := rp.Dictionary(id)
	if !ok {
		t.Fatalf("remote missing dictionary for %s", path)
	}

	// Check every fence boundary, entry right before/after every fence, first/last entry, and misses.
	probeIdx := []int{0, ld.stored - 1}
	for _, f := range ld.fences {
		idx := int(f.entry)
		if idx > 0 {
			probeIdx = append(probeIdx, idx-1)
		}
		probeIdx = append(probeIdx, idx)
		if idx+1 < ld.stored {
			probeIdx = append(probeIdx, idx+1)
		}
	}
	step := max(1, ld.stored/64)
	for i := 0; i < ld.stored; i += step {
		probeIdx = append(probeIdx, i)
	}
	slices.Sort(probeIdx)
	probeIdx = slices.Compact(probeIdx)

	var val []byte
	for _, idx := range probeIdx {
		lcode, err := ld.code(idx)
		if err != nil {
			t.Fatalf("local code(%d): %v", idx, err)
		}
		val, err = ld.Value(val[:0], lcode)
		if err != nil {
			t.Fatalf("local Value(%d): %v", lcode, err)
		}
		rval, err := rd.ValueContext(bctx, nil, lcode)
		if err != nil || !bytes.Equal(val, rval) {
			t.Fatalf("ValueContext(%d) = (%q,%v), want %q", lcode, rval, err, val)
		}
		lfCode, lfOK, lfErr := ld.Find(val)
		rfCode, rfOK, rfErr := rd.FindContext(bctx, val)
		if lfErr != nil || !lfOK || lfCode != lcode {
			t.Fatalf("local Find(%q) = (%d,%v,%v), want (%d,true,nil)", val, lfCode, lfOK, lfErr, lcode)
		}
		if rfErr != nil || !rfOK || rfCode != lcode {
			t.Fatalf("remote FindContext(%q) = (%d,%v,%v), want (%d,true,nil)", val, rfCode, rfOK, rfErr, lcode)
		}
		// Probe miss right after val.
		miss := append(bytes.Clone(val), 0x00)
		if _, lok, lerr := ld.Find(miss); lerr != nil || lok {
			t.Fatalf("local Find(miss) = (%v,%v), want false,nil", lok, lerr)
		}
		if _, rok, rerr := rd.FindContext(bctx, miss); rerr != nil || rok {
			t.Fatalf("remote FindContext(miss) = (%v,%v), want false,nil", rok, rerr)
		}
	}
	// Miss before first and after last.
	for _, miss := range [][]byte{{0x00}, []byte("~~~~~~not-present~~~~~~")} {
		_, lok, lerr := ld.Find(miss)
		_, rok, rerr := rd.FindContext(bctx, miss)
		if lerr != nil || rerr != nil || lok != rok {
			t.Fatalf("Find(%q): local=(%v,%v) remote=(%v,%v)", miss, lok, lerr, rok, rerr)
		}
	}

	// Differential Decode, DecodeRows, FindEqual, AppendOdd, widestEntry.
	var lb, rb Block
	rb.SetContext(bctx)
	defer lb.Release()
	defer rb.Release()
	for bi := 0; bi < localPart.NumBlocks(); bi++ {
		if err := localPart.OpenBlock(bi, &lb); err != nil {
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
		var lc, rc vec.Column
		if err := lb.Decode(lref, &lc); err != nil {
			t.Fatal(err)
		}
		if err := rb.Decode(rref, &rc); err != nil {
			t.Fatalf("remote Decode block %d: %v", bi, err)
		}
		assertEqualColumn(t, &lc, &rc, fmt.Sprintf("block %d Decode", bi))

		pick := []uint32{0, 1, 7, uint32(lb.Rows / 2), uint32(lb.Rows - 1)}
		var lp, rpCol vec.Column
		if err := lb.DecodeRows(lref, pick, &lp); err != nil {
			t.Fatal(err)
		}
		if err := rb.DecodeRows(rref, pick, &rpCol); err != nil {
			t.Fatalf("remote DecodeRows block %d: %v", bi, err)
		}
		for _, r := range pick {
			if lp.IsValid(int(r)) != rpCol.IsValid(int(r)) ||
				(lp.IsValid(int(r)) && !bytes.Equal(lp.Bytes(int(r)), rpCol.Bytes(int(r)))) {
				t.Fatalf("block %d row %d DecodeRows mismatch", bi, r)
			}
		}
		if lc.IsValid(0) {
			want := lc.Bytes(0)
			lrows, ls, lerr := lb.FindEqual(lref, want, nil)
			rrows, rs, rerr := rb.FindEqual(rref, want, nil)
			if lerr != nil || rerr != nil || ls != rs || !slices.Equal(lrows, rrows) {
				t.Fatalf("FindEqual block %d mismatch: (%v,%v,%v) vs (%v,%v,%v)", bi, lrows, ls, lerr, rrows, rs, rerr)
			}
		}
		rb.Release()
	}

	if ld.Odd() {
		var codes []uint32
		for i := 0; i < ld.stored; i += max(1, ld.stored/500) {
			c, err := ld.code(i)
			if err != nil {
				t.Fatal(err)
			}
			codes = append(codes, c)
		}
		lodd, lerr := ld.AppendOdd(nil, codes)
		rodd, rerr := rd.AppendOdd(nil, codes)
		if lerr != nil || rerr != nil || !slices.Equal(lodd, rodd) {
			t.Fatalf("AppendOdd mismatch: local=(%v,%v) remote=(%v,%v)", lodd, lerr, rodd, rerr)
		}
	}
	lw, lerr := ld.widestEntry()
	rw, rerr := rd.widestEntryRemote(bctx)
	if lerr != nil || rerr != nil || lw != rw {
		t.Fatalf("widestEntry mismatch: local=(%d,%v) remote=(%d,%v)", lw, lerr, rw, rerr)
	}

	_ = rp.Close()
	if used := budget.Used(); used != 0 {
		t.Fatalf("budget.Used() = %d after Part.Close(), want 0", used)
	}
	if leaked := src.CheckNoLeakedPins(); leaked != 0 {
		t.Fatalf("leaked pins after Part.Close() = %d, want 0", leaked)
	}
}

func TestDictMetaTailRemote10MFindGETs(t *testing.T) {
	t.Parallel()
	entries := 10_000_000
	if testing.Short() || raceDetector {
		entries = 500_000
	}
	localPart, ld, raw := syntheticPackedDict(t, entries)

	// Storage size delta gate: fenceIndex + 16 B trailer <= 0.15% of dataLen.
	fenceOverhead := ld.metaTailLen - ld.crcTableLen()
	overheadPct := 100.0 * float64(fenceOverhead) / float64(ld.dataLen)
	t.Logf("entries=%d dataLen=%d B metaTailLen=%d B fenceOverhead=%d B (%.4f%%)",
		entries, ld.dataLen, ld.metaTailLen, fenceOverhead, overheadPct)
	if overheadPct > 0.15 {
		t.Fatalf("fence overhead = %.4f%%, want <= 0.15%%", overheadPct)
	}

	// Mount a remote view of the same dictionary over MockRemoteSource.
	policy := remoteS3Policy()
	src := newMockRemoteSource(raw, policy)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudget(16<<20, cancel)
	bctx := mem.WithBudget(ctx, budget)

	rd := &Dictionary{}
	*rd = Dictionary{
		pathID:      ld.pathID,
		codes:       ld.codes,
		stored:      ld.stored,
		values:      ld.values,
		flat:        ld.flat,
		off:         ld.off,
		size:        ld.size,
		slotsLen:    ld.slotsLen,
		exceptLen:   ld.exceptLen,
		liveLen:     ld.liveLen,
		dataLen:     ld.dataLen,
		metaTailOff: ld.metaTailOff,
		metaTailLen: ld.metaTailLen,
		hasMetaTail: ld.hasMetaTail,
		exceptions:  ld.exceptions,
		head:        ld.head,
		source:      src,
		policy:      &policy,
		partBudget:  budget,
		reader:      ld.reader,
		sound:       make([]atomic.Uint64, len(ld.sound)),
		wanted:      make([]atomic.Uint64, len(ld.wanted)),
	}
	rd.reader.codes = nil
	rp := &Part{dicts: []*Dictionary{rd}, source: src, policy: policy, memBudget: budget}

	// 1. Cold FindContext on an interior entry: <= 2 GETs (1 DictMetaTail + 1 macro-page).
	targetIdx := entries*2/3 + 123
	wantKey := syntheticKey(targetIdx)
	code, ok, err := rd.FindContext(bctx, wantKey)
	if err != nil || !ok || int(code) != targetIdx {
		t.Fatalf("cold FindContext(%d) = (%d,%v,%v)", targetIdx, code, ok, err)
	}
	coldGets, _, _, coldBytes, _ := src.stats()
	if coldGets > 2 {
		t.Fatalf("cold FindContext issued %d GETs (%d bytes), want <= 2", coldGets, coldBytes)
	}
	if len(rd.fences) < 10 {
		t.Fatalf("expected >= 10 macro-page fences, got %d", len(rd.fences))
	}

	// 2. Warm FindContext on another interior entry: exactly 1 GET (~256 KiB macro-page).
	src.resetStats()
	target2 := entries/5 + 777
	code2, ok2, err2 := rd.FindContext(bctx, syntheticKey(target2))
	if err2 != nil || !ok2 || int(code2) != target2 {
		t.Fatalf("warm FindContext(%d) = (%d,%v,%v)", target2, code2, ok2, err2)
	}
	warmGets, _, _, warmBytes, _ := src.stats()
	if warmGets != 1 {
		t.Fatalf("warm FindContext issued %d GETs (%d bytes), want 1", warmGets, warmBytes)
	}
	if warmBytes > int64(dictMacroPageBytes+dictPage) {
		t.Fatalf("warm FindContext fetched %d bytes, want <= %d", warmBytes, dictMacroPageBytes+dictPage)
	}

	// 3. Warm exact fence boundary hit and before-first miss: 0 payload GETs.
	src.resetStats()
	fenceEntry := int(rd.fences[len(rd.fences)/2].entry)
	fc, fok, ferr := rd.FindContext(bctx, syntheticKey(fenceEntry))
	if ferr != nil || !fok || int(fc) != fenceEntry {
		t.Fatalf("fence boundary FindContext(%d) = (%d,%v,%v)", fenceEntry, fc, fok, ferr)
	}
	if _, mok, merr := rd.FindContext(bctx, []byte("aaaaaaaa")); merr != nil || mok {
		t.Fatalf("before-first FindContext = (%v,%v), want false,nil", mok, merr)
	}
	if zeroGets, _, _, _, _ := src.stats(); zeroGets != 0 {
		t.Fatalf("warm fence hit + before-first miss issued %d GETs, want 0", zeroGets)
	}

	// 4. Warm miss inside a macro-page: 1 GET.
	src.resetStats()
	missKey := append(bytes.Clone(syntheticKey(entries/2+17)), '!')
	if _, mok, merr := rd.FindContext(bctx, missKey); merr != nil || mok {
		t.Fatalf("warm miss FindContext = (%v,%v), want false,nil", mok, merr)
	}
	if missGets, _, _, _, _ := src.stats(); missGets != 1 {
		t.Fatalf("warm interior miss issued %d GETs, want 1", missGets)
	}

	// 5. Cancellation during FindContext leaks 0 pins.
	canceledCtx, ccancel := context.WithCancel(context.Background())
	ccancel()
	if _, _, cerr := rd.FindContext(canceledCtx, syntheticKey(entries/3+9)); !errors.Is(cerr, context.Canceled) {
		t.Fatalf("canceled FindContext err = %v, want context.Canceled", cerr)
	}

	// 6. Sparse remote fillContext and resolveCodesRemote fetch only touched macro-pages.
	src.resetStats()
	sparseCodes := []uint32{uint32(entries/10 + 1), uint32(entries/10 + 2), uint32(entries*9/10 + 3)}
	var sparseCol vec.Column
	if err := rd.fillContext(bctx, &sparseCol, sparseCodes, false, len(sparseCodes)); err != nil {
		t.Fatalf("sparse fillContext: %v", err)
	}
	for i, c := range sparseCodes {
		if !bytes.Equal(sparseCol.Bytes(i), syntheticKey(int(c))) {
			t.Fatalf("sparse fillContext[%d] = %q, want %q", i, sparseCol.Bytes(i), syntheticKey(int(c)))
		}
	}
	sGets, _, _, sBytes, _ := src.stats()
	if sGets > 2 || sBytes >= int64(ld.dataLen)/2 {
		t.Fatalf("sparse fillContext fetched %d GETs / %d bytes (dataLen=%d), want <= 2 GETs", sGets, sBytes, ld.dataLen)
	}

	// Release cached DictMetaTail via Part.Close() and assert zero leaked pins and zero retained budget.
	_ = localPart.Close()
	_ = rp.Close()
	if used := budget.Used(); used != 0 {
		t.Fatalf("budget.Used() = %d after Part.Close(), want 0", used)
	}
	if leaked := src.CheckNoLeakedPins(); leaked != 0 {
		t.Fatalf("leaked pins = %d, want 0", leaked)
	}
}

func TestDictMetaTailCorruptRetryAndErrors(t *testing.T) {
	t.Parallel()
	docs := accountDocs(40000, 22000, 97, 0)
	localPart := plannedPart(t, docs, 4096, Options{})
	id, _ := localPart.PathID("did")
	ld, ok := localPart.Dictionary(id)
	if !ok || ld.exceptions == 0 {
		t.Fatal("expected dictionary with exceptions")
	}
	wantKey, err := ld.Value(nil, uint32(ld.stored/2+7))
	if err != nil {
		t.Fatal(err)
	}
	// Find an exception code for corrupt-exception testing.
	var excKey []byte
	for c := 0; c < ld.stored; c++ {
		v, verr := ld.Value(nil, uint32(c))
		if verr != nil {
			t.Fatal(verr)
		}
		if len(v) != ld.reader.stride {
			excKey = bytes.Clone(v)

			break
		}
	}
	if excKey == nil {
		t.Fatal("no exception key found")
	}

	// 1. Corrupt metaCRC on local mmap returns ErrCorrupt.
	badMeta := bytes.Clone(localPart.data)
	badMeta[ld.metaTailOff+ld.metaTailLen-1] ^= 0xFF
	bp, err := Open(badMeta)
	if err != nil {
		t.Fatal(err)
	}
	bd, _ := bp.Dictionary(id)
	if _, _, err := bd.Find(wantKey); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("local corrupt metaCRC Find err = %v, want ErrCorrupt", err)
	}
	if _, err := bd.Value(nil, 0); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("local corrupt metaCRC Value err = %v, want ErrCorrupt", err)
	}

	// 2. Remote transient corrupt metaCRC recovers via single InvalidateRange retry.
	{
		src := newMockRemoteSource(localPart.data, remoteS3Policy())
		src.corruptOnce = func(off, length int64) bool {
			return uint64(off) == ld.metaTailOff && uint64(length) == ld.metaTailLen
		}
		rp, err := OpenSource(context.Background(), src, localPart.TailHint())
		if err != nil {
			t.Fatal(err)
		}
		rd, _ := rp.Dictionary(id)
		if _, found, err := rd.FindContext(context.Background(), wantKey); err != nil || !found {
			t.Fatalf("corruptOnce metaCRC FindContext = (%v,%v), want found", found, err)
		}
		_, _, _, _, inv := src.stats()
		if inv != 1 {
			t.Fatalf("corruptOnce metaCRC invalidations = %d, want 1", inv)
		}
		_ = rp.Close()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins = %d", leaked)
		}
	}

	// 3. Remote persistent corrupt metaCRC fails after 1 retry with ErrCorrupt and 0 leaked pins.
	{
		src := newMockRemoteSource(localPart.data, remoteS3Policy())
		src.corruptAlways = func(off, length int64) bool {
			return uint64(off) == ld.metaTailOff && uint64(length) == ld.metaTailLen
		}
		rp, err := OpenSource(context.Background(), src, localPart.TailHint())
		if err != nil {
			t.Fatal(err)
		}
		rd, _ := rp.Dictionary(id)
		if _, _, err := rd.FindContext(context.Background(), wantKey); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("corruptAlways metaCRC err = %v, want ErrCorrupt", err)
		}
		_, _, _, _, inv := src.stats()
		if inv != 1 {
			t.Fatalf("corruptAlways metaCRC invalidations = %d, want 1", inv)
		}
		_ = rp.Close()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins = %d", leaked)
		}
	}

	// 4. Remote transient and persistent corrupt 4 KiB payload page in FindContext.
	for _, persistent := range []bool{false, true} {
		src := newMockRemoteSource(localPart.data, remoteS3Policy())
		isPayload := func(off, _ int64) bool {
			return uint64(off) >= ld.off && uint64(off) < ld.off+ld.dataLen
		}
		if persistent {
			src.corruptAlways = isPayload
		} else {
			src.corruptOnce = isPayload
		}
		rp, err := OpenSource(context.Background(), src, localPart.TailHint())
		if err != nil {
			t.Fatal(err)
		}
		rd, _ := rp.Dictionary(id)
		_, found, ferr := rd.FindContext(context.Background(), wantKey)
		if persistent {
			if !errors.Is(ferr, ErrCorrupt) {
				t.Fatalf("persistent payload corrupt err = %v, want ErrCorrupt", ferr)
			}
		} else if ferr != nil || !found {
			t.Fatalf("transient payload corrupt = (%v,%v), want found", found, ferr)
		}
		_, _, _, _, inv := src.stats()
		if inv != 1 {
			t.Fatalf("payload corrupt (persistent=%v) invalidations = %d, want 1", persistent, inv)
		}
		_ = rp.Close()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins = %d", leaked)
		}
	}

	// 5. Remote transient corrupt exception page recovers during FindContext.
	{
		src := newMockRemoteSource(localPart.data, remoteS3Policy())
		src.corruptOnce = func(off, length int64) bool {
			return uint64(off) <= ld.off+ld.slotsLen && uint64(off+length) >= ld.off+ld.slotsLen+ld.exceptLen
		}
		rp, err := OpenSource(context.Background(), src, localPart.TailHint())
		if err != nil {
			t.Fatal(err)
		}
		rd, _ := rp.Dictionary(id)
		if _, found, err := rd.FindContext(context.Background(), excKey); err != nil || !found {
			t.Fatalf("transient exception corrupt FindContext = (%v,%v), want found", found, err)
		}
		_ = rp.Close()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins = %d", leaked)
		}
	}
}

func TestDictMetaTailLegacyV1RemoteCompat(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("testdata", "format1_dict.part"))
	if err != nil {
		t.Fatal(err)
	}
	lp, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if lp.CompatFlags()&CompatDictMetaTail != 0 {
		t.Fatal("legacy format1_dict.part unexpectedly has CompatDictMetaTail")
	}
	src := newMockRemoteSource(raw, remoteS3Policy())
	rp, err := OpenSource(context.Background(), src, lp.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	for id, path := range lp.Paths() {
		ld, ok := lp.Dictionary(uint32(id))
		if !ok {
			continue
		}
		rd, ok := rp.Dictionary(uint32(id))
		if !ok {
			t.Fatalf("remote missing dictionary %s", path)
		}
		for _, c := range []uint32{0, uint32(ld.stored / 2), uint32(ld.stored - 1)} {
			lv, lerr := ld.Value(nil, c)
			rv, rerr := rd.ValueContext(context.Background(), nil, c)
			if lerr != nil || rerr != nil || !bytes.Equal(lv, rv) {
				t.Fatalf("legacy %s Value(%d): (%q,%v) vs (%q,%v)", path, c, lv, lerr, rv, rerr)
			}
			lc, lok, lerr := ld.Find(lv)
			rc, rok, rerr := rd.FindContext(context.Background(), lv)
			if lerr != nil || rerr != nil || lok != rok || lc != rc {
				t.Fatalf("legacy %s Find(%q): (%d,%v,%v) vs (%d,%v,%v)", path, lv, lc, lok, lerr, rc, rok, rerr)
			}
		}
	}
	_ = rp.Close()
	if leaked := src.CheckNoLeakedPins(); leaked != 0 {
		t.Fatalf("leaked pins on legacy remote part = %d", leaked)
	}
}

func TestDictFillColdPrefetchGuardAndCoalesce(t *testing.T) {
	t.Parallel()
	// Synthetic 300k-entry (~4.5 MiB, 18 macro-pages) dictionary.
	localPart, d, _ := syntheticPackedDict(t, 300_000)
	var requests asked
	localPart.SetReadAhead(requests.ask)

	// 1. Two codes 48 KiB apart (< 64 KiB dictAheadGap) must coalesce into 1 span,
	// plus 1 span for DictMetaTail up front.
	gapCodes := []uint32{10, 10 + 3200} // ~48 KiB apart (15 bytes/slot)
	spans := d.aheadOf(gapCodes, nil)
	if d.asked.Load() {
		t.Fatal("2 sparse codes unexpectedly promoted to whole dictionary")
	}
	if !requests.covers(int(d.metaTailOff), int(d.metaTailLen)) {
		t.Fatalf("aheadOf did not advise DictMetaTail [%d..%d); spans=%v", d.metaTailOff, d.metaTailOff+d.metaTailLen, requests.spans)
	}
	if len(requests.spans) != 2 {
		t.Fatalf("expected 2 readAhead calls (DictMetaTail + 1 coalesced 48 KiB span), got %d: %v", len(requests.spans), requests.spans)
	}

	// 2. Codes touching >= 25% of 256 KiB macro-pages (even when len(codes)*4KiB < 25%*dataLen)
	// must promote to whole-dictionary sequential read-ahead.
	localPart.ForgetReadAhead()
	requests.spans = requests.spans[:0]
	var spreadCodes []uint32
	for i := 0; i < d.stored; i += d.stored / 10 {
		spreadCodes = append(spreadCodes, uint32(i))
	}
	_ = d.aheadOf(spreadCodes, spans)
	if !d.asked.Load() {
		t.Fatal("codes touching >= 25% of 256 KiB macro-pages did not promote to whole dictionary")
	}
	if !requests.covers(int(d.off), int(d.size)) {
		t.Fatalf("whole-dict promotion did not cover [%d..%d): %v", d.off, d.off+d.size, requests.spans)
	}
}

func TestDictionaryLowerBound(t *testing.T) {
	t.Parallel()
	docs := accountDocs(40000, 22000, 97, 0)
	localPart := plannedPart(t, docs, 4096, Options{})
	id, _ := localPart.PathID("did")
	ld, ok := localPart.Dictionary(id)
	if !ok {
		t.Fatal("missing local dictionary")
	}

	src := newMockRemoteSource(localPart.data, remoteS3Policy())
	rp, err := OpenSource(context.Background(), src, localPart.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = rp.Close()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins = %d", leaked)
		}
	}()
	rd, ok := rp.Dictionary(id)
	if !ok {
		t.Fatal("missing remote dictionary")
	}

	// Collect sample keys covering before-first, first, exact fence, between entries,
	// middle, last, and after-last.
	firstVal, err := ld.Value(nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	midCode := uint32(ld.Len() / 2)
	midVal, err := ld.Value(nil, midCode)
	if err != nil {
		t.Fatal(err)
	}
	lastCode := uint32(ld.Len() - 1)
	lastVal, err := ld.Value(nil, lastCode)
	if err != nil {
		t.Fatal(err)
	}

	type probe struct {
		name      string
		key       []byte
		wantCode  uint32
		wantExact bool
	}
	probes := []probe{
		{"empty_before_first", nil, 0, false},
		{"before_first", []byte("000"), 0, false},
		{"exact_first", firstVal, 0, true},
		{"just_after_first", append(bytes.Clone(firstVal), 0), 1, false},
		{"exact_mid", midVal, midCode, true},
		{"just_after_mid", append(bytes.Clone(midVal), 0), midCode + 1, false},
		{"exact_last", lastVal, lastCode, true},
		{"after_last", append(bytes.Clone(lastVal), 0), uint32(ld.Len()), false},
		{"way_after_last", []byte("\xff\xff\xff\xff"), uint32(ld.Len()), false},
	}
	for _, pr := range probes {
		lc, lexact, lerr := ld.LowerBound(pr.key)
		if lerr != nil || lc != pr.wantCode || lexact != pr.wantExact {
			t.Fatalf("local LowerBound(%s): got (%d, %v, %v), want (%d, %v, nil)",
				pr.name, lc, lexact, lerr, pr.wantCode, pr.wantExact)
		}
		rc, rexact, rerr := rd.LowerBoundContext(context.Background(), pr.key)
		if rerr != nil || rc != pr.wantCode || rexact != pr.wantExact {
			t.Fatalf("remote LowerBoundContext(%s): got (%d, %v, %v), want (%d, %v, nil)",
				pr.name, rc, rexact, rerr, pr.wantCode, pr.wantExact)
		}
	}

	// Verify fence-exact and before-first incur zero payload GETs on warm remote source.
	if err := rd.ensureMeta(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(rd.fences) > 0 {
		fk := rd.fenceKey(0)
		src.resetStats()
		c, exact, err := rd.LowerBoundContext(context.Background(), fk)
		if err != nil || !exact || c != 0 {
			t.Fatalf("fenceExact got (%d,%v,%v)", c, exact, err)
		}
		if gets, _, _, _, _ := src.stats(); gets != 0 {
			t.Fatalf("fenceExact issued %d remote GETs, want 0", gets)
		}
		src.resetStats()
		c, exact, err = rd.LowerBoundContext(context.Background(), nil)
		if err != nil || exact || c != 0 {
			t.Fatalf("fenceBefore got (%d,%v,%v)", c, exact, err)
		}
		if gets, _, _, _, _ := src.stats(); gets != 0 {
			t.Fatalf("fenceBefore issued %d remote GETs, want 0", gets)
		}
	}
}

func TestDictBuildAdjacentValues(t *testing.T) {
	var d dictBuilder
	for _, promoted := range []bool{false, true} {
		c := shred.Column{Kind: vec.KindString}
		if promoted {
			c.Ends64 = []uint64{}
		}
		for i, v := range []string{"", "", "ba", "ba", "aa", "aa", "ba", "ba", "", ""} {
			c.AppendBytes(2*i, []byte(v))
		}
		for _, wide := range []bool{false, true} {
			if n, ok := d.build(&c, wide); !ok || n != 3 {
				t.Fatalf("build = (%d, %t), want (3, true)", n, ok)
			}
			if !slices.Equal(d.codes, []uint32{0, 0, 1, 1, 2, 2, 1, 1, 0, 0}) ||
				!slices.Equal(d.first, []uint32{0, 2, 4}) || !slices.Equal(d.rank, []uint32{0, 2, 1}) {
				t.Fatalf("codes %v, first %v, rank %v", d.codes, d.first, d.rank)
			}
		}
	}
}
