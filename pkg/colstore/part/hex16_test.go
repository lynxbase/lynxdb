package part

import (
	"bytes"
	"encoding/hex"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestParseFormatCompareHex32(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	samples := make([]string, 0, 128)
	samples = append(samples,
		"00000000000000000000000000000000",
		"00000000000000000000000000000001",
		"0123456789abcdeffedcba9876543210",
		"9999999999999999aaaaaaaaaaaaaaaa",
		"fffffffffffffffffffffffffffffffe",
		"ffffffffffffffffffffffffffffffff",
	)
	var raw [16]byte
	for range 100 {
		for j := range raw {
			raw[j] = byte(rng.Uint32())
		}
		samples = append(samples, hex.EncodeToString(raw[:]))
	}
	parsed := make([][2]uint64, len(samples))
	for i, s := range samples {
		lo, hi, ok := ParseHex32([]byte(s))
		if !ok {
			t.Fatalf("ParseHex32(%q) returned false", s)
		}
		parsed[i] = [2]uint64{lo, hi}
		got := string(FormatHex32(nil, lo, hi))
		if got != s {
			t.Fatalf("FormatHex32(ParseHex32(%q)) = %q", s, got)
		}
	}
	for i := range samples {
		for j := range samples {
			want := bytes.Compare([]byte(samples[i]), []byte(samples[j]))
			got := CompareHex16(parsed[i], parsed[j])
			if (got < 0) != (want < 0) || (got > 0) != (want > 0) {
				t.Fatalf("CompareHex16(%q, %q) = %d, want %d", samples[i], samples[j], got, want)
			}
		}
	}

	for _, bad := range []string{
		"",
		"0123456789abcdef",
		"0123456789abcdeffedcba987654321",
		"0123456789abcdeffedcba98765432100",
		"0123456789ABCDEffedcba9876543210",
		"0123456789abcdegfedcba9876543210",
		"0123456789abcdef-edcba9876543210",
	} {
		if _, _, ok := ParseHex32([]byte(bad)); ok {
			t.Fatalf("ParseHex32(%q) = true, want false", bad)
		}
	}

	// Exhaustively verify every byte value 0..255 in every position 0..31.
	var probe [32]byte
	for pos := 0; pos < 32; pos++ {
		for b := 0; b < 256; b++ {
			for k := range probe {
				probe[k] = '0'
			}
			probe[pos] = byte(b)
			wantOK := (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')
			lo, hi, gotOK := ParseHex32(probe[:])
			if gotOK != wantOK {
				t.Fatalf("ParseHex32(pos=%d, byte=0x%02x) ok=%v, want %v", pos, b, gotOK, wantOK)
			}
			if gotOK {
				if got := string(FormatHex32(nil, lo, hi)); got != string(probe[:]) {
					t.Fatalf("roundtrip pos=%d byte=0x%02x: got %q, want %q", pos, b, got, string(probe[:]))
				}
			}
		}
	}
}

func writeTestPartStrings(t *testing.T, vals []string, present []bool, opts Options) (*Part, *Block, *ColumnRef) {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	batch := shred.NewBatch(shred.Options{})
	for i, s := range vals {
		ts := int64(1_700_000_000_000_000_000) + int64(i)*1000
		var doc []byte
		if present != nil && !present[i] {
			doc = []byte(`{"other":1}`)
		} else {
			doc = []byte(`{"tid":"` + s + `"}`)
		}
		if err := batch.AddJSON(doc, ts); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(bytes.Clone(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	pid, ok := p.PathID("tid")
	if !ok {
		t.Fatal("missing tid path")
	}
	ref, ok := b.Column(pid, vec.KindString)
	if !ok {
		t.Fatal("missing tid string column")
	}

	return p, &b, ref
}

func randomHex32(rng *rand.Rand) string {
	var raw [16]byte
	for j := range raw {
		raw[j] = byte(rng.Uint32())
	}

	return hex.EncodeToString(raw[:])
}

func TestDecodePackedHex16MatchesDecode(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(42, 99))

	verify := func(t *testing.T, vals []string, present []bool, opts Options, wantOK bool) {
		t.Helper()
		_, b, ref := writeTestPartStrings(t, vals, present, opts)

		var col vec.Column
		if err := b.Decode(ref, &col); err != nil {
			t.Fatalf("Decode: %v", err)
		}

		var hx Hex16Column
		ok, err := b.DecodePackedHex16(ref, &hx)
		if err != nil {
			t.Fatalf("DecodePackedHex16 err = %v", err)
		}
		if ok != wantOK {
			t.Fatalf("DecodePackedHex16 ok = %v, want %v (enc=%d flags=%#x head=%d)", ok, wantOK, ref.enc, ref.flags, ref.head)
		}
		flatVals, flatEmpty, vok, verr := b.DecodePackedHex16Values(ref, nil)
		if verr != nil {
			t.Fatalf("DecodePackedHex16Values err = %v", verr)
		}
		if vok != wantOK {
			t.Fatalf("DecodePackedHex16Values ok = %v, want %v", vok, wantOK)
		}
		if !wantOK {
			return
		}

		if hx.Rows != b.Rows {
			t.Fatalf("Rows = %d, want %d", hx.Rows, b.Rows)
		}
		for r := 0; r < b.Rows; r++ {
			wantValid := col.IsValid(r)
			if hx.IsValid(r) != wantValid {
				t.Fatalf("row %d valid = %v, want %v", r, hx.IsValid(r), wantValid)
			}
			if !wantValid {
				continue
			}
			var got string
			switch hx.Layout {
			case vec.Const:
				if !hx.HasEmpty {
					got = string(FormatHex32(nil, hx.Values[0][0], hx.Values[0][1]))
				}
			case vec.Flat:
				if hx.Empty == nil || !hx.Empty.Get(r) {
					v := hx.Values[r]
					got = string(FormatHex32(nil, v[0], v[1]))
				}
			case vec.Dict:
				code := hx.Code(r)
				if hx.HasEmpty {
					if code != 0 {
						v := hx.Values[code-1]
						got = string(FormatHex32(nil, v[0], v[1]))
					}
				} else {
					v := hx.Values[code]
					got = string(FormatHex32(nil, v[0], v[1]))
				}
			default:
				t.Fatalf("unexpected layout %v", hx.Layout)
			}
			want := string(col.Bytes(r))
			if got != want {
				t.Fatalf("row %d = %q, want %q", r, got, want)
			}
		}

		// Verify DecodePackedHex16Values covers the exact same set of unique values.
		wantSet := map[string]bool{}
		for r := 0; r < b.Rows; r++ {
			if col.IsValid(r) {
				wantSet[string(col.Bytes(r))] = true
			}
		}
		gotSet := map[string]bool{}
		if flatEmpty {
			gotSet[""] = true
		}
		for _, v := range flatVals {
			gotSet[string(FormatHex32(nil, v[0], v[1]))] = true
		}
		if len(gotSet) != len(wantSet) {
			t.Fatalf("values set len = %d, want %d", len(gotSet), len(wantSet))
		}
		for k := range wantSet {
			if !gotSet[k] {
				t.Fatalf("values missing %q", k)
			}
		}

		// Verify DecodePackedHex16Rows on sparse subsets for encFlat and encDict.
		if ref.enc == encFlat || ref.enc == encDict {
			var ids []uint32
			if ref.enc == encFlat {
				for r := 0; r < b.Rows; r++ {
					if col.IsValid(r) && (r%7 == 0 || r == b.Rows-1) {
						ids = append(ids, uint32(r))
					}
				}
			} else {
				for e := 0; e < col.DictLen(); e++ {
					if e == 0 || e%3 == 0 || e == col.DictLen()-1 {
						ids = append(ids, uint32(e))
					}
				}
			}
			var hr Hex16Rows
			rok, rerr := b.DecodePackedHex16Rows(ref, ids, &hr)
			if rerr != nil {
				t.Fatalf("DecodePackedHex16Rows err = %v", rerr)
			}
			if !rok {
				t.Fatalf("DecodePackedHex16Rows ok = false, want true")
			}
			if len(hr.Values) != len(ids) {
				t.Fatalf("DecodePackedHex16Rows len = %d, want %d", len(hr.Values), len(ids))
			}
			for k, id := range ids {
				var got string
				if !hr.HasEmpty || hr.Empty[k] == 0 {
					v := hr.Values[k]
					got = string(FormatHex32(nil, v[0], v[1]))
				}
				var want string
				if ref.enc == encFlat {
					want = string(col.Bytes(int(id)))
				} else {
					want = string(col.DictValue(int(id)))
				}
				if got != want {
					t.Fatalf("DecodePackedHex16Rows[%d] (id=%d) = %q, want %q", k, id, got, want)
				}
			}
			// Empty id list should succeed and return empty Values.
			rok, rerr = b.DecodePackedHex16Rows(ref, nil, &hr)
			if rerr != nil || !rok || len(hr.Values) != 0 {
				t.Fatalf("DecodePackedHex16Rows(nil) = (%v, %v, len=%d), want (true, nil, 0)", rok, rerr, len(hr.Values))
			}
		}
	}

	t.Run("flat_dense_direct", func(t *testing.T) {
		vals := make([]string, 512)
		for i := range vals {
			vals[i] = randomHex32(rng)
		}
		verify(t, vals, nil, Options{}, true)
	})

	t.Run("flat_sparse_direct", func(t *testing.T) {
		vals := make([]string, 512)
		present := make([]bool, 512)
		for i := range vals {
			if i%5 != 0 {
				vals[i] = randomHex32(rng)
				present[i] = true
			}
		}
		verify(t, vals, present, Options{}, true)
	})

	t.Run("flat_constant_prefix", func(t *testing.T) {
		vals := make([]string, 256)
		for i := range vals {
			vals[i] = "00000000" + randomHex32(rng)[8:]
		}
		verify(t, vals, nil, Options{}, true)
	})

	t.Run("dict_small_codes8", func(t *testing.T) {
		pool := make([]string, 32)
		for i := range pool {
			pool[i] = randomHex32(rng)
		}
		vals := make([]string, 512)
		present := make([]bool, 512)
		for i := range vals {
			if i%7 != 0 {
				vals[i] = pool[i%len(pool)]
				present[i] = true
			}
		}
		verify(t, vals, present, Options{}, true)
	})

	t.Run("dict_codes16", func(t *testing.T) {
		pool := make([]string, 300)
		for i := range pool {
			pool[i] = randomHex32(rng)
		}
		vals := make([]string, 8000)
		for i := range vals {
			vals[i] = pool[rng.IntN(len(pool))]
		}
		verify(t, vals, nil, Options{}, true)
	})

	t.Run("const_dense_and_sparse", func(t *testing.T) {
		one := randomHex32(rng)
		vals := make([]string, 128)
		present := make([]bool, 128)
		for i := range vals {
			vals[i] = one
			present[i] = i%3 != 0
		}
		verify(t, vals, nil, Options{}, true)
		verify(t, vals, present, Options{}, true)
	})

	t.Run("uppercase_hex_rejected", func(t *testing.T) {
		vals := make([]string, 128)
		for i := range vals {
			s := []byte(randomHex32(rng))
			if i == 50 {
				s[0] = 'A'
			}
			vals[i] = string(s)
		}
		verify(t, vals, nil, Options{}, false)
	})

	t.Run("flat_with_empty_dense_and_sparse", func(t *testing.T) {
		vals := make([]string, 512)
		present := make([]bool, 512)
		for i := range vals {
			present[i] = i%7 != 0
			if i%11 == 0 {
				vals[i] = ""
			} else {
				vals[i] = randomHex32(rng)
			}
		}
		verify(t, vals, nil, Options{}, true)
		verify(t, vals, present, Options{}, true)
	})

	t.Run("dict_with_empty_dense_and_sparse", func(t *testing.T) {
		pool := make([]string, 32)
		pool[0] = ""
		for i := 1; i < len(pool); i++ {
			pool[i] = randomHex32(rng)
		}
		vals := make([]string, 512)
		present := make([]bool, 512)
		for i := range vals {
			present[i] = i%5 != 0
			vals[i] = pool[i%len(pool)]
		}
		verify(t, vals, nil, Options{}, true)
		verify(t, vals, present, Options{}, true)
	})

	t.Run("const_empty_dense_and_sparse", func(t *testing.T) {
		vals := make([]string, 128)
		present := make([]bool, 128)
		for i := range vals {
			vals[i] = ""
			present[i] = i%3 != 0
		}
		verify(t, vals, nil, Options{}, true)
		verify(t, vals, present, Options{}, true)
	})

	t.Run("wrong_length_rejected", func(t *testing.T) {
		vals := make([]string, 128)
		for i := range vals {
			vals[i] = randomHex32(rng)[:16]
		}
		verify(t, vals, nil, Options{}, false)
	})

	t.Run("corrupt_checksum", func(t *testing.T) {
		vals := make([]string, 128)
		for i := range vals {
			vals[i] = randomHex32(rng)
		}
		_, b, ref := writeTestPartStrings(t, vals, nil, Options{})
		b.data[ref.off+ref.length-1] ^= 0xFF
		var hx Hex16Column
		if _, err := b.DecodePackedHex16(ref, &hx); err != ErrCorrupt {
			t.Fatalf("DecodePackedHex16 err = %v, want ErrCorrupt", err)
		}
		if _, _, _, err := b.DecodePackedHex16Values(ref, nil); err != ErrCorrupt {
			t.Fatalf("DecodePackedHex16Values err = %v, want ErrCorrupt", err)
		}
		var hr Hex16Rows
		if _, err := b.DecodePackedHex16Rows(ref, []uint32{0, 1}, &hr); err != ErrCorrupt {
			t.Fatalf("DecodePackedHex16Rows err = %v, want ErrCorrupt", err)
		}
	})
}
