package part

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func makeCIDv1(rng *rand.Rand) string {
	const base32 = "abcdefghijklmnopqrstuvwxyz234567"
	var b [59]byte
	copy(b[:7], "bafyrei")
	for i := 7; i < len(b); i++ {
		b[i] = base32[rng.IntN(len(base32))]
	}

	return string(b[:])
}

func makeCIDv0(rng *rand.Rand) string {
	const base58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
	var b [46]byte
	b[0], b[1] = 'Q', 'm'
	for i := 2; i < len(b); i++ {
		b[i] = base58[rng.IntN(len(base58))]
	}

	return string(b[:])
}

func TestPackedOutliersFlatAndDictRoundTrip(t *testing.T) {
	t.Parallel()
	const rows = 2048
	const base32 = "abcdefghijklmnopqrstuvwxyz234567"

	cases := []struct {
		name      string
		sparse    bool
		withEmpty bool
		dict      bool
		mode      string // "len", "alpha65", "alphaHexUpper", "both"
	}{
		{"flat_len_dense", false, false, false, "len"},
		{"flat_len_sparse", true, false, false, "len"},
		{"flat_len_empty", false, true, false, "len"},
		{"flat_len_sparse_empty", true, true, false, "len"},
		{"flat_alpha65_dense", false, false, false, "alpha65"},
		{"flat_alpha_hex_upper", false, false, false, "alphaHexUpper"},
		{"flat_both_sparse", true, true, false, "both"},
		{"dict_len_dense", false, false, true, "len"},
		{"dict_len_sparse_empty", true, true, true, "len"},
		{"dict_both_dense", false, false, true, "both"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(42, uint64(len(tc.name))))

			// Build unique values or repeating dictionary pool.
			poolSize := rows
			if tc.dict {
				poolSize = 400
			}
			pool := make([]string, poolSize)
			for i := range pool {
				switch tc.mode {
				case "alphaHexUpper":
					pool[i] = fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
				case "alpha65":
					// 62-symbol base62 body of length 24.
					const b62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
					var buf [24]byte
					for j := range buf {
						buf[j] = b62[rng.IntN(len(b62))]
					}
					pool[i] = string(buf[:])
				default:
					pool[i] = makeCIDv1(rng)
				}
			}
			// Inject outliers within maxPackedOutliers budget.
			outlierPositions := []int{0, 17, poolSize / 2, poolSize - 1}
			var outliers []string
			for k, idx := range outlierPositions {
				var v string
				switch tc.mode {
				case "len":
					if k%2 == 0 {
						v = makeCIDv0(rng)
					} else {
						v = "bafy" + strings.Repeat(string(base32[k+1]), 62)
					}
				case "alpha65":
					// Same length 24, introducing 4 extra punctuation symbols > 64 total.
					v = fmt.Sprintf("!@#$%%^&*()-+=[]{}|;:,.?%d", k)[:24]
				case "alphaHexUpper":
					v = fmt.Sprintf("%016X%016X", rng.Uint64(), rng.Uint64())
				case "both":
					if k%2 == 0 {
						v = makeCIDv0(rng)
					} else {
						// Same length 59, non-base32 uppercase/punctuation.
						v = "bafyrei" + strings.Repeat("Z!@#", 13)
					}
				}
				pool[idx] = v
				outliers = append(outliers, v)
			}

			batch := shred.NewBatch(shred.Options{})
			wantVals := make([]string, rows)
			wantPresent := make([]bool, rows)
			for r := range rows {
				batch.Times = append(batch.Times, 1_700_000_000_000+int64(r)*1000)
				if tc.sparse && r%7 == 0 {
					continue
				}
				wantPresent[r] = true
				var val string
				switch {
				case tc.withEmpty && r%19 == 3:
					val = ""
				case tc.dict:
					val = pool[r%poolSize]
				default:
					val = pool[r]
				}
				wantVals[r] = val
				batch.Col("cid", vec.KindString).AppendBytes(r, []byte(val))
			}
			batch.Rows = rows

			var buf bytes.Buffer
			w := NewWriter(&buf, Options{NoTokenFilter: true})
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			raw := buf.Bytes()

			p, err := Open(raw)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if p.IncompatFlags()&IncompatPackedExceptions == 0 {
				t.Fatalf("expected IncompatPackedExceptions to be set, got %#x", p.IncompatFlags())
			}

			// Verify 100% Usage accounting and packed section presence.
			var u Usage
			if err := p.AddUsage(&u, anyPath); err != nil {
				t.Fatal(err)
			}
			colU := u.Columns[ColumnKey{Path: "cid", Kind: vec.KindString}]
			if colU == nil {
				t.Fatal("missing cid in Usage")
			}
			if tc.dict {
				if colU.Sections["dict.entries.packed"] == nil {
					t.Fatalf("expected dict.entries.packed, got sections: %v", colU.Sections)
				}
			} else {
				if colU.Sections["values.packed"] == nil {
					t.Fatalf("expected values.packed, got sections: %v", colU.Sections)
				}
			}

			cidID, _ := p.PathID("cid")
			var b Block
			if err := p.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			defer b.Release()
			ref, ok := b.Column(cidID, vec.KindString)
			if !ok {
				t.Fatal("missing cid column")
			}

			// 1. Full Decode matches ground truth.
			var full vec.Column
			if err := b.Decode(ref, &full); err != nil {
				t.Fatalf("Decode: %v", err)
			}
			for r := range rows {
				if full.IsValid(r) != wantPresent[r] {
					t.Fatalf("row %d valid=%v, want %v", r, full.IsValid(r), wantPresent[r])
				}
				if wantPresent[r] && string(full.Bytes(r)) != wantVals[r] {
					t.Fatalf("row %d = %q, want %q", r, full.Bytes(r), wantVals[r])
				}
			}

			// 2. DecodeLengths matches ground truth.
			var lenCol vec.Column
			if used, err := b.DecodeLengths(ref, &lenCol); err != nil || !used {
				t.Fatalf("DecodeLengths = (%v, %v), want (true, nil)", used, err)
			}
			for r := range rows {
				if lenCol.IsValid(r) != wantPresent[r] {
					t.Fatalf("DecodeLengths row %d valid=%v, want %v", r, lenCol.IsValid(r), wantPresent[r])
				}
				if wantPresent[r] && lenCol.Int(r) != int64(len(wantVals[r])) {
					t.Fatalf("DecodeLengths row %d = %d, want %d", r, lenCol.Int(r), len(wantVals[r]))
				}
			}

			// 3. DecodePackedHex16 falls back cleanly (ok == false, err == nil).
			var hx Hex16Column
			if hxOK, err := b.DecodePackedHex16(ref, &hx); err != nil || hxOK {
				t.Fatalf("DecodePackedHex16 = (%v, %v), want (false, nil)", hxOK, err)
			}

			// 4. FindEqual on conforming values (including first conforming = template!),
			// outlier values, empty string, and absent values of both modal and non-modal lengths.
			var firstConforming string
			for r := range rows {
				if wantPresent[r] && wantVals[r] != "" && !slices.Contains(outliers, wantVals[r]) {
					firstConforming = wantVals[r]

					break
				}
			}
			probes := []string{
				firstConforming,
				outliers[0],
				outliers[len(outliers)-1],
				"",
				"absent-short",
				makeCIDv1(rng),
			}
			for _, want := range probes {
				var expect []uint32
				for r := range rows {
					if wantPresent[r] && wantVals[r] == want {
						expect = append(expect, uint32(r))
					}
				}
				got, searched, err := b.FindEqual(ref, []byte(want), nil)
				if err != nil || !searched {
					t.Fatalf("FindEqual(%q) = (%v, %v, %v), want searched=true", want, got, searched, err)
				}
				if !slices.Equal(got, expect) {
					t.Fatalf("FindEqual(%q) = %v, want %v", want, got, expect)
				}
			}

			// 5. DecodeRows: conforming-only subset, outlier-only subset, mixed unsorted subset.
			var conformingRows, outlierRows, mixedRows []uint32
			for r := range rows {
				if !wantPresent[r] {
					continue
				}
				if slices.Contains(outliers, wantVals[r]) {
					if len(outlierRows) < 8 {
						outlierRows = append(outlierRows, uint32(r))
					}
				} else if wantVals[r] != "" && len(conformingRows) < 16 {
					conformingRows = append(conformingRows, uint32(r))
				}
			}
			mixedRows = append(mixedRows, outlierRows...)
			mixedRows = append(mixedRows, conformingRows[:min(6, len(conformingRows))]...)
			if tc.sparse {
				mixedRows = append(mixedRows, 0, 7, 14) // absent rows
			}
			slices.Reverse(mixedRows) // unsorted order

			for _, sub := range [][]uint32{conformingRows, outlierRows, mixedRows} {
				var partial vec.Column
				if err := b.DecodeRows(ref, sub, &partial); err != nil {
					t.Fatalf("DecodeRows(%v): %v", sub, err)
				}
				for _, r := range sub {
					ri := int(r)
					if partial.IsValid(ri) != wantPresent[ri] {
						t.Fatalf("DecodeRows row %d valid=%v, want %v", ri, partial.IsValid(ri), wantPresent[ri])
					}
					if wantPresent[ri] && string(partial.Bytes(ri)) != wantVals[ri] {
						t.Fatalf("DecodeRows row %d = %q, want %q", ri, partial.Bytes(ri), wantVals[ri])
					}
				}
			}

			// 6. PackedTextOf for flat (valid row IDs) or dict (entry IDs).
			if !tc.dict {
				var ids []uint32
				for r := range rows {
					if wantPresent[r] && (slices.Contains(outliers, wantVals[r]) || r%97 == 0) {
						ids = append(ids, uint32(r))
					}
				}
				var pt vec.Column
				used, err := b.PackedTextOf(ref, ids, &pt)
				if err != nil || !used {
					t.Fatalf("PackedTextOf = (%v, %v), want (true, nil)", used, err)
				}
				for k, r := range ids {
					if string(pt.Bytes(k)) != wantVals[r] {
						t.Fatalf("PackedTextOf[%d] row %d = %q, want %q", k, r, pt.Bytes(k), wantVals[r])
					}
				}
			} else {
				var entries vec.Column
				ok, err := b.DecodeEntries(ref, &entries)
				if err != nil || !ok {
					t.Fatalf("DecodeEntries = (%v, %v)", ok, err)
				}
				var ids []uint32
				for e := 0; e < entries.Rows; e += 13 {
					ids = append(ids, uint32(e))
				}
				if entries.Rows > 0 && (len(ids) == 0 || ids[len(ids)-1] != uint32(entries.Rows-1)) {
					ids = append(ids, uint32(entries.Rows-1))
				}
				var pt vec.Column
				used, err := b.PackedTextOf(ref, ids, &pt)
				if err != nil || !used {
					t.Fatalf("dict PackedTextOf = (%v, %v), want (true, nil)", used, err)
				}
				for k, eid := range ids {
					if string(pt.Bytes(k)) != string(entries.Bytes(int(eid))) {
						t.Fatalf("dict PackedTextOf[%d] entry %d = %q, want %q", k, eid, pt.Bytes(k), entries.Bytes(int(eid)))
					}
				}
			}

			// 7. Remote PartSource differential check.
			src := newMockRemoteSource(raw, remoteS3Policy())
			rp, err := OpenSource(t.Context(), src, p.TailHint())
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			defer func() { _ = rp.Close() }()
			var rb Block
			if err := rp.OpenBlock(0, &rb); err != nil {
				t.Fatal(err)
			}
			defer rb.Release()
			rref, ok := rb.Column(cidID, vec.KindString)
			if !ok {
				t.Fatal("remote missing cid column")
			}
			for _, want := range probes {
				lGot, lOK, lErr := b.FindEqual(ref, []byte(want), nil)
				rGot, rOK, rErr := rb.FindEqual(rref, []byte(want), nil)
				if lErr != nil || rErr != nil || lOK != rOK || !slices.Equal(lGot, rGot) {
					t.Fatalf("remote FindEqual(%q) = (%v,%v,%v), local = (%v,%v,%v)", want, rGot, rOK, rErr, lGot, lOK, lErr)
				}
			}
			var rPartial vec.Column
			if err := rb.DecodeRows(rref, mixedRows, &rPartial); err != nil {
				t.Fatalf("remote DecodeRows: %v", err)
			}
			for _, r := range mixedRows {
				ri := int(r)
				if rPartial.IsValid(ri) != wantPresent[ri] || (wantPresent[ri] && string(rPartial.Bytes(ri)) != wantVals[ri]) {
					t.Fatalf("remote DecodeRows row %d mismatch", ri)
				}
			}
		})
	}
}

func TestPackedOutliersCopyBlockAndParallelBitIdentical(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 9))
	const rows = 4096
	batch := shred.NewBatch(shred.Options{})
	for r := range rows {
		batch.Times = append(batch.Times, 1_700_000_000_000+int64(r)*1000)
		cid := makeCIDv1(rng)
		if r == 10 || r == 2000 {
			cid = makeCIDv0(rng)
		}
		batch.Col("cid", vec.KindString).AppendBytes(r, []byte(cid))
		batch.Col("svc", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("svc-%02d", r%8)))
		batch.Col("msg", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("request id=%08x completed cleanly in %d ms", r, r%50)))
	}
	batch.Rows = rows

	encode := func(cores int) []byte {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, AcquireCore: testCoreAcquirer(cores)})
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return bytes.Clone(buf.Bytes())
	}

	seq := encode(1)
	par := encode(4)
	if !bytes.Equal(seq, par) {
		t.Fatalf("parallel WriteBatch with packedExceptions differed from sequential (%d vs %d bytes)", len(par), len(seq))
	}
	p, err := Open(seq)
	if err != nil {
		t.Fatal(err)
	}
	if p.IncompatFlags()&IncompatPackedExceptions == 0 {
		t.Fatal("expected IncompatPackedExceptions on sequential part")
	}

	// CopyBlock via merge must preserve IncompatPackedExceptions and decode identically.
	var merged bytes.Buffer
	mw := NewWriter(&merged, Options{Ordered: true})
	if err := Merge(mw, []*Part{p}, rows); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	mp, err := Open(merged.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if mp.IncompatFlags()&IncompatPackedExceptions == 0 {
		t.Fatal("expected IncompatPackedExceptions after copyBlock merge")
	}
	cidID, _ := mp.PathID("cid")
	var b1, b2 Block
	if err := p.OpenBlock(0, &b1); err != nil {
		t.Fatal(err)
	}
	if err := mp.OpenBlock(0, &b2); err != nil {
		t.Fatal(err)
	}
	r1, _ := b1.Column(cidID, vec.KindString)
	r2, _ := b2.Column(cidID, vec.KindString)
	var c1, c2 vec.Column
	if err := b1.Decode(r1, &c1); err != nil {
		t.Fatal(err)
	}
	if err := b2.Decode(r2, &c2); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(c1.Data, c2.Data) || !slices.Equal(c1.Offsets, c2.Offsets) {
		t.Fatal("merged packedExceptions column differed from source")
	}
}

func TestPackedOutliersCorruptTrailersRejected(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(11, 13))
	const n = 128
	var payload []byte
	lens := make([]int64, n)
	for i := range n {
		var s string
		if i == 5 || i == 77 {
			s = makeCIDv0(rng)
		} else {
			s = makeCIDv1(rng)
		}
		lens[i] = int64(len(s))
		payload = append(payload, s...)
	}
	bc := blobCodec{codec: CodecZstd, level: LevelFast}
	body, ok := appendSymbolsWithOutliers(nil, payload, lens, 59, &bc)
	if !ok {
		t.Fatal("appendSymbolsWithOutliers unexpectedly declined")
	}

	// Valid baseline.
	var s packScratch
	got, err := readSymbols(nil, body, len(payload), &s)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("baseline readSymbols: err=%v equal=%v", err, bytes.Equal(got, payload))
	}

	// Truncations at every byte position must return ErrCorrupt without panicking.
	for cut := 0; cut < len(body); cut++ {
		if _, err := readSymbols(nil, body[:cut], len(payload), &s); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("truncation at %d: err=%v, want ErrCorrupt", cut, err)
		}
		if _, err := findPacked(nil, body[:cut], len(payload), []byte("QmShort")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("findPacked truncation at %d: err=%v, want ErrCorrupt", cut, err)
		}
	}

	// Corrupt rawLen mismatch.
	if _, err := readSymbols(nil, body, len(payload)+1, &s); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad rawLen: err=%v, want ErrCorrupt", err)
	}

	// Trailing garbage byte after exception trailer.
	withTail := append(bytes.Clone(body), 0x00)
	if _, err := readSymbols(nil, withTail, len(payload), &s); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing byte: err=%v, want ErrCorrupt", err)
	}

	// Corrupt reserved excFlags bit.
	var r packedReader
	trailer, err := r.openEx(body, len(payload), &s)
	if err != nil {
		t.Fatal(err)
	}
	trailerOff := len(body) - len(trailer)
	badFlags := bytes.Clone(body)
	_, cntBytes := binary.Uvarint(badFlags[trailerOff:])
	badFlags[trailerOff+cntBytes] = 0x02 // reserved flag bit
	if _, err := readSymbols(nil, badFlags, len(payload), &s); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad excFlags: err=%v, want ErrCorrupt", err)
	}

	// Unsorted / duplicate excIdx.
	badOrder := bytes.Clone(body)
	idxOff := trailerOff + cntBytes + 1
	binary.LittleEndian.PutUint16(badOrder[idxOff:], 77)
	binary.LittleEndian.PutUint16(badOrder[idxOff+2:], 5)
	if _, err := readSymbols(nil, badOrder, len(payload), &s); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("unsorted excIdx: err=%v, want ErrCorrupt", err)
	}

	// Out-of-range excIdx.
	badRange := bytes.Clone(body)
	binary.LittleEndian.PutUint16(badRange[idxOff+2:], uint16(n))
	if _, err := readSymbols(nil, badRange, len(payload), &s); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range excIdx: err=%v, want ErrCorrupt", err)
	}

	// Nested blobPacked inside exception trailer must be rejected as ErrCorrupt.
	badNested := bytes.Clone(body)
	excBlobOff := idxOff + 2*2
	h, hn := binary.Uvarint(badNested[excBlobOff:])
	nestedHead := binary.AppendUvarint(nil, (h&^3)|blobPacked)
	if len(nestedHead) == hn {
		copy(badNested[excBlobOff:], nestedHead)
		if _, err := readSymbols(nil, badNested, len(payload), &s); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("nested blobPacked in excBlob: err=%v, want ErrCorrupt", err)
		}
	}
}

func TestPackedUniformOverMaxPackedSlotsAndWeighNoIncompatLeak(t *testing.T) {
	t.Parallel()
	// Uniform > maxPackedSlots (65536) must still use standard blobPacked
	// without setting IncompatPackedExceptions.
	const bigN = maxPackedSlots + 16
	lens := make([]int64, bigN)
	for i := range lens {
		lens[i] = 16
	}
	stride, nonEmpty, lenOut := modalLength(lens)
	if stride != 16 || nonEmpty != bigN || lenOut != 0 {
		t.Fatalf("modalLength(>65536 uniform) = (%d,%d,%d), want (16,%d,0)", stride, nonEmpty, lenOut, bigN)
	}
	lens[0] = 10 // non-uniform over maxPackedSlots cannot use uint16 exception indices
	stride, _, _ = modalLength(lens)
	if stride != 0 {
		t.Fatalf("modalLength(>65536 non-uniform) = %d, want 0", stride)
	}

	// Dry-run weigh() on an outlier-packable column chosen for encShared must
	// not leak IncompatPackedExceptions onto a part with zero packedExceptions.
	rng := rand.New(rand.NewPCG(77, 88))
	vals := make([]string, 128)
	for i := range vals {
		vals[i] = makeCIDv1(rng)
	}
	vals[0] = makeCIDv0(rng) // length+alphabet outlier that makes block-local dict use packedExceptions

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true, Dictionary: true, NoTokenFilter: true})
	const blkRows = 2048
	for blk := range 3 {
		batch := shred.NewBatch(shred.Options{})
		for r := range blkRows {
			batch.Times = append(batch.Times, int64(blk*blkRows+r)*1000)
			batch.Col("cid", vec.KindString).AppendBytes(r, []byte(vals[r%len(vals)]))
		}
		batch.Rows = blkRows
		if err := w.WriteBatch(batch); err != nil {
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
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	cidID, _ := p.PathID("cid")
	ref, _ := b.Column(cidID, vec.KindString)
	if ref.Shared() && p.IncompatFlags()&IncompatPackedExceptions != 0 {
		t.Fatalf("IncompatPackedExceptions leaked by dry-run weigh() on encShared column: %#x", p.IncompatFlags())
	}
}
