package spill

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestSortKeyEncodingEdgeCases(t *testing.T) {
	type sample struct {
		name string
		kind vec.Kind
		iv   int64
		fv   float64
		bv   bool
		raw  []byte
		rank int // expected ascending order group (equal rank => equal key)
	}

	// Ordered ascending (NullsFirst=false => nulls last).
	ordered := []sample{
		{name: "false", kind: vec.KindBool, bv: false, rank: 1},
		{name: "true", kind: vec.KindBool, bv: true, rank: 2},
		{name: "-Inf", kind: vec.KindFloat, fv: math.Inf(-1), rank: 3},
		{name: "-1e20", kind: vec.KindFloat, fv: -1e20, rank: 4},
		{name: "MinInt64", kind: vec.KindInt, iv: math.MinInt64, rank: 5},
		{name: "MinInt64+1", kind: vec.KindInt, iv: math.MinInt64 + 1, rank: 6},
		{name: "-2^53-2", kind: vec.KindFloat, fv: float64(-(1 << 53) - 2), rank: 7},
		{name: "-2^53-1", kind: vec.KindInt, iv: -(1 << 53) - 1, rank: 8},
		{name: "-2^53_int", kind: vec.KindInt, iv: -(1 << 53), rank: 9},
		{name: "-2^53_f64", kind: vec.KindFloat, fv: float64(-(1 << 53)), rank: 9},
		{name: "-1.5", kind: vec.KindFloat, fv: -1.5, rank: 10},
		{name: "-1e-300", kind: vec.KindFloat, fv: -1e-300, rank: 11},
		{name: "-0.0", kind: vec.KindFloat, fv: math.Copysign(0, -1), rank: 12},
		{name: "0_int", kind: vec.KindInt, iv: 0, rank: 12},
		{name: "+0.0", kind: vec.KindFloat, fv: 0.0, rank: 12},
		{name: "str_0", kind: vec.KindString, raw: []byte("0"), rank: 13},
		{name: "+1e-300", kind: vec.KindFloat, fv: 1e-300, rank: 14},
		{name: "42_int", kind: vec.KindInt, iv: 42, rank: 15},
		{name: "42_f64", kind: vec.KindFloat, fv: 42.0, rank: 15},
		{name: "str_space_42", kind: vec.KindString, raw: []byte(" 42"), rank: 16},
		{name: "str_42", kind: vec.KindString, raw: []byte("42"), rank: 17},
		{name: "str_42.0", kind: vec.KindString, raw: []byte("42.0"), rank: 18},
		{name: "2^53_int", kind: vec.KindInt, iv: 1 << 53, rank: 19},
		{name: "2^53_f64", kind: vec.KindFloat, fv: float64(1 << 53), rank: 19},
		{name: "2^53+1_int", kind: vec.KindInt, iv: (1 << 53) + 1, rank: 20},
		{name: "ts1", kind: vec.KindInt, iv: 1700000000000000001, rank: 21},
		{name: "ts2", kind: vec.KindInt, iv: 1700000000000000002, rank: 22},
		{name: "MaxInt64", kind: vec.KindInt, iv: math.MaxInt64, rank: 23},
		{name: "2^63_f64", kind: vec.KindFloat, fv: math.Ldexp(1, 63), rank: 24},
		{name: "+Inf", kind: vec.KindFloat, fv: math.Inf(1), rank: 25},
		{name: "NaN", kind: vec.KindFloat, fv: math.NaN(), rank: 26},
		{name: "str_empty", kind: vec.KindString, raw: []byte(""), rank: 27},
		{name: "str_nul", kind: vec.KindString, raw: []byte{0x00}, rank: 28},
		{name: "str_NaN", kind: vec.KindString, raw: []byte("NaN"), rank: 29},
		{name: "str_a", kind: vec.KindString, raw: []byte("a"), rank: 30},
		{name: "str_a_nul", kind: vec.KindString, raw: []byte{'a', 0x00}, rank: 31},
		{name: "str_a_nul_a", kind: vec.KindString, raw: []byte{'a', 0x00, 'a'}, rank: 32},
		{name: "str_ab", kind: vec.KindString, raw: []byte("ab"), rank: 33},
		{name: "variant", kind: vec.KindVariant, raw: []byte{1, 2, 3}, rank: 34},
		{name: "null", kind: vec.KindNull, rank: 35},
	}

	for _, desc := range []bool{false, true} {
		for _, nullsFirst := range []bool{false, true} {
			keys := make([][]byte, len(ordered))
			for i, s := range ordered {
				keys[i] = AppendSortKey(nil, s.kind, s.iv, s.fv, s.bv, s.raw, desc, nullsFirst)
			}
			for i := range ordered {
				for j := range ordered {
					got := bytes.Compare(keys[i], keys[j])
					var want int
					iNull := ordered[i].kind == vec.KindNull
					jNull := ordered[j].kind == vec.KindNull
					switch {
					case iNull && jNull:
						want = 0
					case iNull:
						if nullsFirst {
							want = -1
						} else {
							want = 1
						}
					case jNull:
						if nullsFirst {
							want = 1
						} else {
							want = -1
						}
					default:
						if ordered[i].rank < ordered[j].rank {
							want = -1
						} else if ordered[i].rank > ordered[j].rank {
							want = 1
						}
						if desc {
							want = -want
						}
					}
					if (got < 0 && want >= 0) || (got > 0 && want <= 0) || (got == 0 && want != 0) {
						t.Fatalf("desc=%v nullsFirst=%v: %s vs %s: got=%d want=%d (k1=%x k2=%x)",
							desc, nullsFirst, ordered[i].name, ordered[j].name, got, want, keys[i], keys[j])
					}
				}
			}
		}
	}
}

func TestSortKeyLexicalEncodingEdgeCases(t *testing.T) {
	type sample struct {
		name string
		kind vec.Kind
		iv   int64
		fv   float64
		bv   bool
		raw  []byte
		rank int
	}
	ordered := []sample{
		{name: "false", kind: vec.KindBool, bv: false, rank: 1},
		{name: "true", kind: vec.KindBool, bv: true, rank: 2},
		{name: "int_0", kind: vec.KindInt, iv: 0, rank: 3},
		{name: "int_42", kind: vec.KindInt, iv: 42, rank: 4},
		{name: "str_empty", kind: vec.KindString, raw: []byte(""), rank: 5},
		{name: "str_exis", kind: vec.KindString, raw: []byte("'exis"), rank: 6},
		{name: "str_plus100", kind: vec.KindString, raw: []byte("+100"), rank: 7},
		{name: "str_neg5", kind: vec.KindString, raw: []byte("-5"), rank: 8},
		{name: "str_100", kind: vec.KindString, raw: []byte("100"), rank: 9},
		{name: "str_2013", kind: vec.KindString, raw: []byte("2013"), rank: 10},
		{name: "str_alpha", kind: vec.KindString, raw: []byte("alpha"), rank: 11},
		{name: "variant", kind: vec.KindVariant, raw: []byte{1, 2}, rank: 12},
		{name: "null", kind: vec.KindNull, rank: 13},
	}
	for _, desc := range []bool{false, true} {
		for _, nullsFirst := range []bool{false, true} {
			keys := make([][]byte, len(ordered))
			for i, s := range ordered {
				keys[i] = AppendSortKeyWithLexical(nil, s.kind, s.iv, s.fv, s.bv, s.raw, desc, nullsFirst, true)
			}
			for i := range ordered {
				for j := range ordered {
					got := bytes.Compare(keys[i], keys[j])
					var want int
					iNull := ordered[i].kind == vec.KindNull
					jNull := ordered[j].kind == vec.KindNull
					switch {
					case iNull && jNull:
						want = 0
					case iNull:
						if nullsFirst {
							want = -1
						} else {
							want = 1
						}
					case jNull:
						if nullsFirst {
							want = 1
						} else {
							want = -1
						}
					default:
						if ordered[i].rank < ordered[j].rank {
							want = -1
						} else if ordered[i].rank > ordered[j].rank {
							want = 1
						}
						if desc {
							want = -want
						}
					}
					if (got < 0 && want >= 0) || (got > 0 && want <= 0) || (got == 0 && want != 0) {
						t.Fatalf("lexical desc=%v nullsFirst=%v: %s vs %s: got=%d want=%d",
							desc, nullsFirst, ordered[i].name, ordered[j].name, got, want)
					}
				}
			}
		}
	}
}

func TestExtSorterInMemoryAndMultiPassExternal(t *testing.T) {
	const totalRows = 45000
	rng := rand.New(rand.NewPCG(42, 99))

	type row struct {
		ts  int64
		str string
		seq uint32
	}
	input := make([]row, totalRows)
	for i := range input {
		// Mix unique timestamps and deliberate duplicates to exercise tie-breaking & stability.
		ts := int64(1700000000000000000) + rng.Int64N(5000)*1000
		if i%7 == 0 {
			ts = 1700000000000000000
		}
		input[i] = row{
			ts:  ts,
			str: fmt.Sprintf("k-%04d\x00%02d", rng.IntN(200), i%11),
			seq: uint32(i),
		}
	}

	runSort := func(t *testing.T, forceSpill bool) []uint32 {
		t.Helper()
		var store Store
		var budget *mem.Budget
		if forceSpill {
			cfg := DefaultConfig(t.TempDir())
			cfg.ChunkBytes = 16 << 10
			ls := NewLocalStore(cfg)
			defer ls.Close()
			store = ls
			budget = mem.NewBudget(2<<20, nil)
		}
		sorter := NewExtSorter(ExtSorterConfig{
			Store:      store,
			QueryID:    "test-sort",
			Budget:     budget,
			ChunkBytes: 16 << 10,
			MaxFanIn:   4, // force multi-pass merge!
		})
		defer sorter.Close()

		var keyBuf []byte
		var payBuf [4]byte
		for i, r := range input {
			keyBuf = AppendSortKeyInt(keyBuf[:0], r.ts, true)
			keyBuf = AppendSortKeyString(keyBuf, []byte(r.str), false)
			binary.LittleEndian.PutUint32(payBuf[:], r.seq)
			if err := sorter.Add(keyBuf, payBuf[:]); err != nil {
				t.Fatalf("Add(%d): %v", i, err)
			}
			// Force frequent runs to exercise multi-pass loser tree (>4 runs).
			if forceSpill && i > 0 && i%5000 == 0 {
				if err := sorter.SpillRun(); err != nil {
					t.Fatalf("SpillRun: %v", err)
				}
			}
		}
		if forceSpill && sorter.SpilledRuns() <= 4 {
			t.Fatalf("expected >4 spilled runs to test multi-pass merge, got %d", sorter.SpilledRuns())
		}
		reader, err := sorter.Finish(context.Background())
		if err != nil {
			t.Fatalf("Finish: %v", err)
		}
		defer reader.Close()

		out := make([]uint32, 0, totalRows)
		for {
			_, p, ok, err := reader.Next()
			if err != nil {
				t.Fatalf("Next: %v", err)
			}
			if !ok {
				break
			}
			out = append(out, binary.LittleEndian.Uint32(p))
		}
		if err := reader.Close(); err != nil {
			t.Fatalf("reader.Close: %v", err)
		}
		if store != nil {
			if used, _ := store.Usage(); used != 0 {
				t.Fatalf("leaked spill bytes: %d", used)
			}
		}
		if budget != nil && budget.Used() != 0 {
			t.Fatalf("leaked budget bytes: %d", budget.Used())
		}
		return out
	}

	memOrder := runSort(t, false)
	extOrder := runSort(t, true)
	if len(memOrder) != totalRows || len(extOrder) != totalRows {
		t.Fatalf("lengths mem=%d ext=%d want=%d", len(memOrder), len(extOrder), totalRows)
	}
	for i := range totalRows {
		if memOrder[i] != extOrder[i] {
			t.Fatalf("parity mismatch at row %d: mem=%d ext=%d", i, memOrder[i], extOrder[i])
		}
	}
}
