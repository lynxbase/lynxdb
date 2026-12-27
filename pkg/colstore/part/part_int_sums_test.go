package part

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildIntSumsPart(t *testing.T, batches []*shred.Batch, opts Options) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	for _, b := range batches {
		if err := w.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes()
}

func stripTLVSection(t *testing.T, raw []byte, dropID uint16) []byte {
	t.Helper()
	tr, err := decodeTrailerV1(raw[len(raw)-trailerSize:], uint64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	oldFooter := raw[tr.footerOff : tr.footerOff+tr.footerLen]
	descs, err := parseSectionTable(oldFooter, nil)
	if err != nil {
		t.Fatal(err)
	}
	var fb tlvFooterBuilder
	for _, d := range descs {
		if d.id == dropID {
			continue
		}
		fb.sections = append(fb.sections, footerSection{
			id:      d.id,
			flags:   d.flags,
			rawLen:  d.rawLen,
			payload: bytes.Clone(oldFooter[d.off : d.off+d.storedLen]),
		})
	}
	newFooter := fb.finish(nil)
	out := make([]byte, 0, int(tr.footerOff)+len(newFooter)+trailerSize)
	out = append(out, raw[:tr.footerOff]...)
	out = append(out, newFooter...)
	var newTr [trailerSize]byte
	tr.footerLen = uint64(len(newFooter))
	tr.footerCRC = crc32.Checksum(newFooter, castagnoli)
	encodeTrailerV1(newTr[:], tr)
	out = append(out, newTr[:]...)

	return out
}

func TestMulInt64ToInt128(t *testing.T) {
	t.Parallel()
	cases := []struct {
		v     int64
		count uint64
		want  vec.Int128
	}{
		{0, 100, vec.Int128{Lo: 0, Hi: 0}},
		{42, 0, vec.Int128{Lo: 0, Hi: 0}},
		{1, 5, vec.Int128{Lo: 5, Hi: 0}},
		{-1, 5, vec.Int128{Lo: ^uint64(4), Hi: -1}},
		{math.MaxInt64, 1, vec.Int128{Lo: math.MaxInt64, Hi: 0}},
		{math.MaxInt64, 2, vec.Int128{Lo: ^uint64(1), Hi: 0}},
		{math.MaxInt64, 4, vec.Int128{Lo: ^uint64(3), Hi: 1}},
		{math.MinInt64, 1, vec.Int128{Lo: 1 << 63, Hi: -1}},
		{math.MinInt64, 2, vec.Int128{Lo: 0, Hi: -1}},
		{math.MinInt64, 3, vec.Int128{Lo: 1 << 63, Hi: -2}},
	}
	for _, tc := range cases {
		got := mulInt64ToInt128(tc.v, tc.count)
		if got != tc.want {
			t.Errorf("mulInt64ToInt128(%d, %d) = %+v, want %+v", tc.v, tc.count, got, tc.want)
		}
	}
}

func TestPartIntSumsRoundTripAndExtremes(t *testing.T) {
	t.Parallel()
	// Build 4 blocks exercising:
	// - flat positive/negative 128-bit overflow and cancellation ("extreme")
	// - constant positive & MinInt64 blocks ("const_pos", "const_min")
	// - sparse column present only in some rows/blocks ("sparse_val")
	// - time-unit integer column ("ts_ms", encTime)
	// - path 0 timestamps
	const blockRows = 128
	var batches []*shred.Batch
	wantTotal := map[string]vec.Int128{}
	wantCount := map[string]uint64{}
	wantBlockSum := map[string][]vec.Int128{}
	wantBlockCnt := map[string][]uint32{}

	addVal := func(name string, blk int, v int64) {
		if len(wantBlockSum[name]) <= blk {
			wantBlockSum[name] = append(wantBlockSum[name], make([]vec.Int128, blk+1-len(wantBlockSum[name]))...)
			wantBlockCnt[name] = append(wantBlockCnt[name], make([]uint32, blk+1-len(wantBlockCnt[name]))...)
		}
		tot := wantTotal[name]
		tot.AddInt64(v)
		wantTotal[name] = tot
		wantCount[name]++
		wantBlockSum[name][blk].AddInt64(v)
		wantBlockCnt[name][blk]++
	}

	ts := int64(1_700_000_000_000_000_000)
	for blk := range 4 {
		b := shred.NewBatch(shred.Options{})
		for r := range blockRows {
			var ext int64
			switch blk {
			case 0:
				ext = math.MaxInt64 - int64(r)
			case 1:
				ext = math.MinInt64 + int64(r)
			case 2:
				if r%2 == 0 {
					ext = math.MaxInt64
				} else {
					ext = math.MinInt64
				}
			default:
				ext = int64(r) - 64
			}
			cPos := int64(5_000_000_000_000_000_000)
			cMin := int64(math.MinInt64)
			tsMS := ts / 1_000_000

			// Sparse column absent in block 1, sparse in blocks 0 and 2, dense in block 3.
			hasSparse := blk == 3 || (blk != 1 && r%3 == 0)
			sparseVal := int64((blk+1)*1000 - r*17)

			var doc []byte
			if hasSparse {
				doc = fmtIntSumsDoc(tsMS, ext, cPos, cMin, &sparseVal)
			} else {
				doc = fmtIntSumsDoc(tsMS, ext, cPos, cMin, nil)
			}
			if err := b.AddJSON(doc, ts); err != nil {
				t.Fatal(err)
			}
			addVal(TimePath, blk, ts)
			addVal("ts_ms", blk, tsMS)
			addVal("extreme", blk, ext)
			addVal("const_pos", blk, cPos)
			addVal("const_min", blk, cMin)
			if hasSparse {
				addVal("sparse_val", blk, sparseVal)
			}
			ts += 1_000_000
		}
		b.Bytes = blockRows * 96
		batches = append(batches, b)
	}

	modes := []struct {
		name string
		opts Options
	}{
		{"serial", Options{}},
		{"parallel", Options{AcquireCore: func() (func(), bool) { return func() {}, true }}},
	}
	for _, mode := range modes {
		raw := buildIntSumsPart(t, batches, mode.opts)
		p, err := Open(raw)
		if err != nil {
			t.Fatalf("%s Open: %v", mode.name, err)
		}
		if !p.HasPartIntSums() {
			t.Fatalf("%s expected HasPartIntSums() == true", mode.name)
		}
		p.Detach()

		for name, wTot := range wantTotal {
			pid, ok := p.PathID(name)
			if !ok {
				t.Fatalf("%s missing path %q", mode.name, name)
			}
			pis, err := p.PartIntSums(pid)
			if err != nil {
				t.Fatalf("%s PartIntSums(%q): %v", mode.name, name, err)
			}
			if pis == nil {
				t.Fatalf("%s PartIntSums(%q) == nil", mode.name, name)
			}
			if pis.TotalSum != wTot || pis.TotalCount != wantCount[name] {
				t.Fatalf("%s %q total=(%+v, %d), want (%+v, %d)",
					mode.name, name, pis.TotalSum, pis.TotalCount, wTot, wantCount[name])
			}
			for blk := range 4 {
				var wbSum vec.Int128
				var wbCnt uint32
				if blk < len(wantBlockSum[name]) {
					wbSum = wantBlockSum[name][blk]
					wbCnt = wantBlockCnt[name][blk]
				}
				if pis.BlockSums[blk] != wbSum || pis.BlockCounts[blk] != wbCnt {
					t.Fatalf("%s %q blk=%d got (%+v, %d), want (%+v, %d)",
						mode.name, name, blk, pis.BlockSums[blk], pis.BlockCounts[blk], wbSum, wbCnt)
				}
			}
		}

		// Verify footer usage accounts for SEC_PART_INT_SUMS with 0 unparsed bytes.
		var u Usage
		if err := p.AddUsage(&u, anyPath); err != nil {
			t.Fatalf("%s AddUsage: %v", mode.name, err)
		}
		if u.Regions["footer.int_sums"] <= 0 {
			t.Fatalf("%s footer.int_sums = %d, want > 0", mode.name, u.Regions["footer.int_sums"])
		}
		if u.Regions["footer.unparsed"] != 0 {
			t.Fatalf("%s footer.unparsed = %d, want 0", mode.name, u.Regions["footer.unparsed"])
		}
	}
}

func fmtIntSumsDoc(tsMS, ext, cPos, cMin int64, sparse *int64) []byte {
	var b bytes.Buffer
	b.WriteString(`{"ts_ms":`)
	b.Write(appendInt64(nil, tsMS))
	b.WriteString(`,"extreme":`)
	b.Write(appendInt64(nil, ext))
	b.WriteString(`,"const_pos":`)
	b.Write(appendInt64(nil, cPos))
	b.WriteString(`,"const_min":`)
	b.Write(appendInt64(nil, cMin))
	if sparse != nil {
		b.WriteString(`,"sparse_val":`)
		b.Write(appendInt64(nil, *sparse))
	}
	b.WriteByte('}')

	return b.Bytes()
}

func appendInt64(dst []byte, v int64) []byte {
	if v == 0 {
		return append(dst, '0')
	}
	neg := v < 0
	var u uint64
	if neg {
		u = uint64(-v)
	} else {
		u = uint64(v)
	}
	var tmp [24]byte
	i := len(tmp)
	for u > 0 {
		i--
		tmp[i] = byte('0' + u%10)
		u /= 10
	}
	if neg {
		i--
		tmp[i] = '-'
	}

	return append(dst, tmp[i:]...)
}

func TestPartIntSumsCopyBlockMerge(t *testing.T) {
	t.Parallel()
	makePart := func(baseTS int64, valOff int64) []byte {
		var batches []*shred.Batch
		ts := baseTS
		for blk := range 2 {
			b := shred.NewBatch(shred.Options{})
			for r := range 64 {
				v := valOff + int64(blk*64+r)
				c := int64(777)
				doc := fmtIntSumsDoc(ts/1_000_000, v, c, -c, nil)
				if err := b.AddJSON(doc, ts); err != nil {
					t.Fatal(err)
				}
				ts += 1_000_000
			}
			b.Bytes = 64 * 80
			batches = append(batches, b)
		}

		return buildIntSumsPart(t, batches, Options{Ordered: true})
	}

	raw1 := makePart(1_700_000_000_000_000_000, 100)
	raw2 := makePart(1_700_001_000_000_000_000, -500)
	p1, err := Open(raw1)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := Open(raw2)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Merge two new parts via copyBlock (disjoint timestamps -> zero-decode copyBlock).
	var mergedBuf bytes.Buffer
	mw := NewWriter(&mergedBuf, Options{Ordered: true})
	if err := Merge(mw, []*Part{p1, p2}, 64); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	mp, err := Open(mergedBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if !mp.HasPartIntSums() || mp.NumBlocks() != 4 {
		t.Fatalf("merged HasPartIntSums=%v NumBlocks=%d", mp.HasPartIntSums(), mp.NumBlocks())
	}
	for _, col := range []string{"extreme", "const_pos", "const_min"} {
		id1, _ := p1.PathID(col)
		id2, _ := p2.PathID(col)
		idm, _ := mp.PathID(col)
		s1, err := p1.PartIntSums(id1)
		if err != nil {
			t.Fatal(err)
		}
		s2, err := p2.PartIntSums(id2)
		if err != nil {
			t.Fatal(err)
		}
		sm, err := mp.PartIntSums(idm)
		if err != nil {
			t.Fatal(err)
		}
		want := s1.TotalSum
		want.Add(s2.TotalSum)
		if sm == nil || sm.TotalSum != want || sm.TotalCount != s1.TotalCount+s2.TotalCount {
			t.Fatalf("merged %q got %+v, want sum=%+v count=%d", col, sm, want, s1.TotalCount+s2.TotalCount)
		}
	}

	// 2. Merge legacy part (without SEC_PART_INT_SUMS) + new part via copyBlock:
	// flat column must be cleanly disqualified, while const column is preserved.
	legacyRaw := stripTLVSection(t, raw1, secPartIntSums)
	lp, err := Open(legacyRaw)
	if err != nil {
		t.Fatal(err)
	}
	if lp.HasPartIntSums() {
		t.Fatal("legacy part unexpectedly reports HasPartIntSums() == true")
	}
	var mixBuf bytes.Buffer
	mxw := NewWriter(&mixBuf, Options{Ordered: true})
	if err := Merge(mxw, []*Part{lp, p2}, 64); err != nil {
		t.Fatal(err)
	}
	if err := mxw.Close(); err != nil {
		t.Fatal(err)
	}
	mx, err := Open(mixBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	idExt, _ := mx.PathID("extreme")
	if got, err := mx.PartIntSums(idExt); err != nil || got != nil {
		t.Fatalf("mixed legacy flat column: got (%+v, %v), want (nil, nil)", got, err)
	}
	idConst, _ := mx.PathID("const_pos")
	if got, err := mx.PartIntSums(idConst); err != nil || got == nil || got.TotalCount != 256 {
		t.Fatalf("mixed legacy const column: got (%+v, %v), want count=256", got, err)
	}
}

func TestPartIntSumsCorruptSection(t *testing.T) {
	t.Parallel()
	b := shred.NewBatch(shred.Options{})
	for r := range 16 {
		if err := b.AddJSON(fmtIntSumsDoc(int64(r+1), int64(r), 10, -10, nil), int64(r+1)*1_000_000); err != nil {
			t.Fatal(err)
		}
	}
	b.Bytes = 1024
	base := stripTLVSection(t, buildIntSumsPart(t, []*shred.Batch{b}, Options{}), secPartIntSums)

	badPayloads := []struct {
		name    string
		payload []byte
	}{
		{"empty", []byte{}},
		{"bad_version", []byte{99, 0}},
		{"bad_flags", func() []byte {
			var out []byte
			out = append(out, partIntSumsVersion)
			out = binary.AppendUvarint(out, 1)
			out = binary.AppendUvarint(out, 0)
			out = append(out, 0x80)
			out = binary.AppendUvarint(out, 16)
			out = binary.AppendUvarint(out, 0)
			out = binary.AppendUvarint(out, 0)

			return out
		}()},
		{"sum_mismatch", func() []byte {
			var out []byte
			out = append(out, partIntSumsVersion)
			out = binary.AppendUvarint(out, 1)
			out = binary.AppendUvarint(out, 0)
			out = append(out, intSumsFlagAllDense)
			out = binary.AppendUvarint(out, 16)
			out = binary.AppendUvarint(out, zigzag(999)) // wrong total
			out = binary.AppendUvarint(out, 0)
			out = binary.AppendUvarint(out, zigzag(1)) // block sum != 999

			return out
		}()},
	}

	for _, tc := range badPayloads {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := injectTLVSection(t, base, secPartIntSums, 0, tc.payload)
			p, err := Open(corrupt)
			if err != nil {
				t.Fatalf("Open should defer decode (lazy): %v", err)
			}
			if _, err := p.PartIntSums(0); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("PartIntSums: got %v, want ErrCorrupt", err)
			}
		})
	}
}
