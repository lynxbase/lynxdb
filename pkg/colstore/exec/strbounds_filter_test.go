package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestIsNumericTextMatchesNumberText(t *testing.T) {
	t.Parallel()
	cases := []string{
		"", " ", "\t\r\n", "0", "-0", "+0", "42", " 42 ", "\t-123\r\n",
		"9223372036854775807", "-9223372036854775808", "9223372036854775808",
		"-9223372036854775809", "123456789012345678901234567890",
		"0.5", ".5", "5.", "-0.25", "+.5", "1e5", "1E+5", "1.5e-10",
		"1e308", "1e309", "-1e309", "1e-400", "0e9999",
		".", "-", "+", "+.", "-.", "1e", "1e+", "1e-", "e5", ".e5",
		"1.2.3", "1e2e3", "1e2.5", "1-2", "1+2", "--1", "++1",
		"2026-12-23", "2026-12-23T13:30:46Z", "192.168.1.1",
		"3lb0000100001", "did:plc:abc123", "NaN", "Inf", "+Inf", "-Inf",
		"nan", "inf", "0x10", "0X10", "1_000", "123abc", "1 2",
		"1234567890123456789012345678901234567890123456789012345678901234",
		"12345678901234567890123456789012345678901234567890123456789012345",
		"  1234567890123456789012345678901234567890123456789012345678901234  ",
	}
	rng := rand.New(rand.NewPCG(293, 99))
	const alphabet = "0123456789+-eE. \t\r\nabx_\x00"
	for range 500 {
		n := rng.IntN(20)
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[rng.IntN(len(alphabet))]
		}
		cases = append(cases, string(b))
	}
	for _, s := range cases {
		_, want := exec.NumberText([]byte(s))
		got := part.IsNumericText([]byte(s))
		if got != want {
			t.Errorf("IsNumericText(%q) = %v, exec.NumberText ok = %v", s, got, want)
		}
	}
}

func TestStringRangeFilterPruning(t *testing.T) {
	t.Parallel()
	const (
		numBlocks = 12
		rowsBlock = 256
	)
	type row struct {
		id     int64
		rkey   string
		short  string
		sparse string
		hasSp  bool
		mixed  string
	}
	var allRows []row
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{NoTokenFilter: true})
	var ts int64 = 1_700_000_000_000_000_000
	for blk := range numBlocks {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, rowsBlock)
		for r := range rowsBlock {
			id := int64(blk*rowsBlock + r)
			// Monotonic 13-byte rkeys: blocks 0..11 span "3lb00000..." .. "3lb00011..."
			// Blocks 4 and 5 share the same 8-byte prefix "3lb00004" to test
			// conservative handling when prefixes tie at tag 9.
			pfxBlk := blk
			if blk == 5 {
				pfxBlk = 4
			}
			rkey := fmt.Sprintf("3lb%05d%05d", pfxBlk, blk*1000+r)
			// Short strings (0..9 bytes) ordered by block.
			var short string
			switch blk {
			case 0:
				if r%2 == 0 {
					short = ""
				} else {
					short = "\x00"
				}
			case 1:
				if r%2 == 0 {
					short = "00"
				} else {
					short = "00\x00"
				}
			case 2:
				if r%2 == 0 {
					short = "12345678"
				} else {
					short = "12345678a"
				}
			default:
				short = fmt.Sprintf("k%02d_%03d", blk, r)
			}
			// Sparse string ordered by block (present on half the rows).
			hasSp := r%2 == 0
			var sp string
			if hasSp {
				sp = fmt.Sprintf("sp%02d_%03d", blk, r)
			}
			// Mixed column: blocks 0..9 non-numeric, blocks 10..11 contain numeric strings.
			var mixed string
			if blk >= 10 && r%4 == 0 {
				mixed = fmt.Sprintf("%d", 100+blk*10+r)
			} else {
				mixed = fmt.Sprintf("txt%02d_%03d", blk, r)
			}

			batch.Col("id", vec.KindInt).AppendInt(r, id)
			batch.Col("rkey", vec.KindString).AppendBytes(r, []byte(rkey))
			batch.Col("short", vec.KindString).AppendBytes(r, []byte(short))
			if hasSp {
				batch.Col("sparse", vec.KindString).AppendBytes(r, []byte(sp))
			}
			batch.Col("mixed", vec.KindString).AppendBytes(r, []byte(mixed))
			times[r] = ts
			ts += 1_000_000
			allRows = append(allRows, row{id: id, rkey: rkey, short: short, sparse: sp, hasSp: hasSp, mixed: mixed})
		}
		batch.AppendRows(times, 0)
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	runIDs := func(cond *exec.Expr) ([]int64, exec.Stats) {
		plan := &exec.Project{
			Input: &exec.Scan{Filter: cond},
			Exprs: []exec.Named{named("id", num("id"))},
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		ids := make([]int64, res.Rows)
		for i := 0; i < res.Rows; i++ {
			ids[i] = res.Value(i, 0).Int
		}
		slices.Sort(ids)
		return ids, res.Stats
	}

	filterExpected := func(fn func(r row) bool) []int64 {
		var out []int64
		for _, r := range allRows {
			if fn(r) {
				out = append(out, r.id)
			}
		}
		return out
	}

	// Range, equality, inequality, shared-prefix, short/null-byte, sparse, and numeric-vs-string cases.
	cases := []struct {
		name    string
		cond    *exec.Expr
		want    func(row) bool
		minSkip int64
	}{
		{"rkey_gt_high", exec.Gt(str("rkey"), exec.Str("3lb0001000000")), func(r row) bool { return r.rkey > "3lb0001000000" }, 9},
		{"rkey_ge_high", exec.Ge(str("rkey"), exec.Str("3lb0001000000")), func(r row) bool { return r.rkey >= "3lb0001000000" }, 9},
		{"rkey_lt_low", exec.Lt(str("rkey"), exec.Str("3lb0000200000")), func(r row) bool { return r.rkey < "3lb0000200000" }, 9},
		{"rkey_le_low", exec.Le(str("rkey"), exec.Str("3lb0000200000")), func(r row) bool { return r.rkey <= "3lb0000200000" }, 9},
		{"rkey_eq_mid", exec.Eq(str("rkey"), exec.Str("3lb0000707010")), func(r row) bool { return r.rkey == "3lb0000707010" }, 11},
		{"rkey_shared_pfx_gt", exec.Gt(str("rkey"), exec.Str("3lb0000405000")), func(r row) bool { return r.rkey > "3lb0000405000" }, 4},
		{"rkey_shared_pfx_lt", exec.Lt(str("rkey"), exec.Str("3lb0000404100")), func(r row) bool { return r.rkey < "3lb0000404100" }, 6},
		{"rkey_ne_out_of_range", exec.Ne(str("rkey"), exec.Str("zzz")), func(r row) bool { return r.rkey != "zzz" }, 0},
		{"short_gt_empty", exec.Gt(str("short"), exec.Str("")), func(r row) bool { return r.short > "" }, 0},
		{"short_le_null", exec.Le(str("short"), exec.Str("\x00")), func(r row) bool { return r.short <= "\x00" }, 11},
		{"short_eq_exact8", exec.Eq(str("short"), exec.Str("12345678")), func(r row) bool { return r.short == "12345678" }, 11},
		{"short_gt_exact8", exec.Gt(str("short"), exec.Str("12345678")), func(r row) bool { return r.short > "12345678" }, 2},
		{"short_lt_exact8", exec.Lt(str("short"), exec.Str("12345678")), func(r row) bool { return r.short < "12345678" }, 10},
		{"sparse_gt_mid", exec.Gt(str("sparse"), exec.Str("sp08_000")), func(r row) bool { return r.hasSp && r.sparse > "sp08_000" }, 8},
		{"sparse_ge_all_present", exec.Ge(str("sparse"), exec.Str("sp00_000")), func(r row) bool { return r.hasSp && r.sparse >= "sp00_000" }, 0},
		{"mixed_gt_num_skips_nonnum", exec.Gt(str("mixed"), exec.Int(200)), func(r row) bool {
			v, ok := exec.NumberText([]byte(r.mixed))
			return ok && v.Kind == vec.KindInt && v.Int > 200
		}, 10},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, st := runIDs(tc.cond)
			want := filterExpected(tc.want)
			if !slices.Equal(got, want) {
				t.Fatalf("%s: got %d rows, want %d rows", tc.name, len(got), len(want))
			}
			if st.SkippedByStats < tc.minSkip {
				t.Fatalf("%s: SkippedByStats=%d, want >= %d (stats=%+v)", tc.name, st.SkippedByStats, tc.minSkip, st)
			}
		})
	}
}
