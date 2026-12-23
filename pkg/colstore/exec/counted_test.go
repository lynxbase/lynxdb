package exec_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TestCountByAFieldOfFewValues requires the count of rows by a field of few
// values to be exact where blocks answer it from the rows their
// dictionaries hold and where they do not: with every row holding the
// field and with rows that lack it, over all rows, over a range of time
// that cuts through blocks, and with a second aggregate.
func TestCountByAFieldOfFewValues(t *testing.T) {
	t.Parallel()
	const rows = 7000
	rng := rand.New(rand.NewPCG(31, 32))
	type doc struct {
		level, zone string
		n           int
	}
	docs := make([]doc, rows)
	raw := make([][]byte, rows)
	for i := range docs {
		d := &docs[i]
		d.n = i
		d.level = []string{"debug", "info", "info", "info", "warn", "error"}[rng.IntN(6)]
		line := fmt.Sprintf(`{"n":%d,"ts":%d,"level":%q`, i, 1700000000000000+int64(i)*1000, d.level)
		if i%5 != 2 {
			d.zone = fmt.Sprintf("zone-%02d", rng.IntN(1+rng.IntN(40)))
			line += fmt.Sprintf(`,"zone":%q`, d.zone)
		}
		raw[i] = []byte(line + "}")
	}
	type want map[string]int64
	list := func(w want) []string {
		var out []string
		for k, v := range w {
			out = append(out, fmt.Sprintf("%s=%d", k, v))
		}
		slices.Sort(out)

		return out
	}
	for _, l := range layouts {
		t.Run(l.name, func(t *testing.T) {
			tbl := buildTable(t, raw, "ts", l)
			snap := tbl.Snapshot()
			defer snap.Release()
			for _, c := range []struct {
				name   string
				field  string
				get    func(*doc) string
				from   int
				to     int
				second bool
			}{
				{"level over all rows", "level", func(d *doc) string { return d.level }, 0, rows, false},
				{"zone over all rows", "zone", func(d *doc) string { return d.zone }, 0, rows, false},
				{"zone in a range of time", "zone", func(d *doc) string { return d.zone }, 333, 5111, false},
				{"level in a range of time", "level", func(d *doc) string { return d.level }, 1000, 1001, false},
				{"zone with a sum", "zone", func(d *doc) string { return d.zone }, 0, rows, true},
			} {
				expect, sums := want{}, want{}
				for i := c.from; i < c.to; i++ {
					k := c.get(&docs[i])
					expect[k]++
					sums[k] += int64(docs[i].n)
				}
				var filter *exec.Expr
				if c.from != 0 || c.to != rows {
					lo, hi := 1700000000000000+int64(c.from)*1000, 1700000000000000+int64(c.to)*1000
					filter = exec.And(exec.Ge(num("ts"), exec.Int(lo)), exec.Lt(num("ts"), exec.Int(hi)))
				}
				aggs := []exec.Agg{{Name: "rows", Func: exec.Count}}
				if c.second {
					aggs = append(aggs, exec.Agg{Name: "sum", Func: exec.Sum, Arg: num("n")})
				}
				plan := &exec.Aggregate{Input: &exec.Scan{Filter: filter}, Keys: []exec.Named{named("k", anyOf(c.field))}, Aggs: aggs}
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 3})
				if err != nil {
					t.Fatalf("%s: %v", c.name, err)
				}
				got, gotSums := want{}, want{}
				for i := 0; i < res.Rows; i++ {
					row := res.Row(i, nil)
					key := ""
					if row[0].Kind == vec.KindString {
						key = string(row[0].Bytes)
					}
					got[key] = row[1].Int
					if c.second {
						gotSums[key] = row[2].Int
					}
				}
				if !slices.Equal(list(got), list(expect)) {
					t.Fatalf("%s: counts %v, want %v", c.name, list(got), list(expect))
				}
				if c.second && !slices.Equal(list(gotSums), list(sums)) {
					t.Fatalf("%s: sums %v, want %v", c.name, list(gotSums), list(sums))
				}
			}
		})
	}
}

// TestUngroupedCountUsesDecodeCountsWithoutRowCodes proves that ungrouped
// stats count() over an unindexed counted encDict column sums Block.DecodeCounts
// without reading, advising, or unpacking row codes (both dense and sparse).
func TestUngroupedCountUsesDecodeCountsWithoutRowCodes(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for i := range blockRows {
		sev := []string{"debug", "info", "info", "warn", "error"}[i%5]
		var line string
		if i%4 == 0 {
			// sparse column absent on 25% of rows
			line = fmt.Sprintf(`{"ts":%d,"env":"prod","sev":"%s"}`, 1_700_000_000_000_000+int64(i)*1000, sev)
		} else {
			msg := fmt.Sprintf("tmpl %02d %s payload", i%12, []string{"ok", "ok", "error", "timeout"}[i%4])
			line = fmt.Sprintf(`{"ts":%d,"env":"prod","sev":"%s","msg":%q}`, 1_700_000_000_000_000+int64(i)*1000, sev, msg)
		}
		if err := batch.AddJSON([]byte(line), 0); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{NoWordIndex: true})
	if err := w.WriteBatch(batch); err != nil || w.Close() != nil {
		t.Fatal("write part failed")
	}
	raw := buf.Bytes()
	p, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	var b part.Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}

	spanOf := func(colName string) (headSpan, codesSpan [2]int) {
		t.Helper()
		id, ok := p.PathID(colName)
		if !ok {
			t.Fatalf("missing path %s", colName)
		}
		ref, ok := b.Column(id, vec.KindString)
		if !ok || !ref.Counted() {
			t.Fatalf("%s: expected counted encDict, got ok=%v counted=%v", colName, ok, ref.Counted())
		}
		var asked [][2]int
		p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
		p.ForgetReadAhead()
		b.Ahead([]part.Want{{ID: id, Use: part.UseCounts}})
		if len(asked) != 1 {
			t.Fatalf("%s UseCounts ahead = %v, want 1 head span", colName, asked)
		}
		headSpan = asked[0]
		asked = asked[:0]
		var codes vec.Column
		if _, ok, err := b.DecodeCodes(ref, &codes); err != nil || !ok {
			t.Fatalf("%s DecodeCodes: ok=%v err=%v", colName, ok, err)
		}
		if len(asked) != 1 {
			t.Fatalf("%s DecodeCodes ahead = %v, want 1 codes span", colName, asked)
		}
		codesSpan = asked[0]
		p.SetReadAhead(nil)

		return headSpan, codesSpan
	}

	sevHead, sevCodes := spanOf("sev")
	msgHead, msgCodes := spanOf("msg")

	// Corrupt BOTH sev and msg codes sections: DecodeCounts must ignore codes.
	badCodes := bytes.Clone(raw)
	badCodes[sevCodes[1]-1] ^= 0x40
	badCodes[msgCodes[1]-1] ^= 0x40

	openSnap := func(data []byte) (*colstore.Table, *colstore.Snapshot) {
		t.Helper()
		op, err := part.Open(data)
		if err != nil {
			t.Fatal(err)
		}
		tbl := colstore.NewTable()
		if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(op, nil)}, nil); err != nil {
			t.Fatal(err)
		}

		return tbl, tbl.Snapshot()
	}

	goodTbl, goodSnap := openSnap(raw)
	defer goodSnap.Release()
	defer goodTbl.Close()

	badTbl, badSnap := openSnap(badCodes)
	defer badSnap.Release()
	defer badTbl.Close()

	cases := []struct {
		name   string
		filter *exec.Expr
	}{
		{"dense match", exec.Match(anyOf("sev"), tokenfilter.Word("error").IgnoreCase())},
		{"dense eq", exec.Eq(anyOf("sev"), exec.Str("warn"))},
		{"dense ne", exec.Ne(anyOf("sev"), exec.Str("info"))},
		{"dense in", exec.In(anyOf("sev"), map[string]struct{}{"warn": {}, "error": {}})},
		{"dense not in", exec.Not(exec.In(anyOf("sev"), map[string]struct{}{"info": {}, "debug": {}}))},
		{"dense not match", exec.Not(exec.Match(anyOf("sev"), tokenfilter.Word("error").IgnoreCase()))},
		{"dense and const", exec.And(exec.Eq(anyOf("env"), exec.Str("prod")), exec.Match(anyOf("sev"), tokenfilter.Word("error").IgnoreCase()))},
		{"dense or ruled out", exec.Or(exec.Eq(anyOf("env"), exec.Str("staging")), exec.Match(anyOf("sev"), tokenfilter.Word("error").IgnoreCase()))},
		{"sparse match", exec.Match(anyOf("msg"), tokenfilter.Word("error").IgnoreCase())},
		{"sparse ne", exec.Ne(anyOf("msg"), exec.Str("tmpl 00 ok payload"))},
		{"sparse not match", exec.Not(exec.Match(anyOf("msg"), tokenfilter.Word("error").IgnoreCase()))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := &exec.Aggregate{
				Input: &exec.Scan{Filter: tc.filter},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			want, err := exec.Run(t.Context(), goodSnap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			got, err := exec.Run(t.Context(), badSnap, plan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatalf("unexpected error with corrupted codes (codes were read!): %v", err)
			}
			if got.Value(0, 0).Int != want.Value(0, 0).Int {
				t.Fatalf("count=%d, want %d", got.Value(0, 0).Int, want.Value(0, 0).Int)
			}
		})
	}

	// Corrupting head MUST be caught by DecodeCounts with ErrCorrupt.
	for _, tc := range []struct {
		name   string
		span   [2]int
		filter *exec.Expr
	}{
		{"sev head", sevHead, exec.Match(anyOf("sev"), tokenfilter.Word("error").IgnoreCase())},
		{"msg head", msgHead, exec.Match(anyOf("msg"), tokenfilter.Word("error").IgnoreCase())},
	} {
		badHead := bytes.Clone(raw)
		badHead[tc.span[1]-1] ^= 0x40
		htbl, hsnap := openSnap(badHead)
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: tc.filter},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		_, err := exec.Run(t.Context(), hsnap, plan, exec.Options{Workers: 1, Forgetful: true})
		hsnap.Release()
		htbl.Close()
		if !errors.Is(err, part.ErrCorrupt) {
			t.Fatalf("%s corrupted head: err=%v, want ErrCorrupt", tc.name, err)
		}
	}
}
