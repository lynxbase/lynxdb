package exec_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestOpByteLengthQueriesMatchReference(t *testing.T) {
	t.Parallel()
	baseDocs := [][]byte{
		[]byte(`{"ts":1,"host":"web-01","msg":"hello world","tag":"ok","n":10,"y":99,"z":1,"u":2,"v":3}`),
		[]byte(`{"ts":2,"host":"web-01","msg":"héllo 🚀","tag":"ok","n":-5,"y":1000,"z":0,"u":4,"v":5}`),
		[]byte(`{"ts":3,"host":"web-02","msg":"日本語テスト","tag":"ok","n":0,"y":-1,"z":2,"u":6,"v":7}`),
		[]byte(`{"ts":4,"host":"web-02","msg":"","tag":"ok","n":123456,"y":7,"z":-1,"u":8,"v":9}`),
		[]byte(`{"ts":5,"host":"web-03","msg":null,"tag":"ok","n":42,"y":10,"z":3,"u":10,"v":11}`),
		[]byte(`{"ts":6,"host":"web-03","tag":"ok","n":7,"y":999,"z":4,"u":12,"v":13}`),
		[]byte(`{"ts":7,"host":"db-01","msg":12345,"tag":"ok","n":8,"y":55,"z":5,"u":14,"v":15}`),
		[]byte(`{"ts":8,"host":"db-01","msg":2.0,"tag":"ok","n":9,"y":0,"z":6,"u":16,"v":17}`),
		[]byte(`{"ts":9,"host":"db-01","msg":true,"tag":"ok","n":10,"y":100,"z":7,"u":18,"v":19}`),
		[]byte(`{"ts":10,"host":"db-02","msg":["a","é"],"tag":"ok","n":11,"y":10000,"z":8,"u":20,"v":21}`),
		[]byte(`{"ts":11,"host":"db-02","msg":"🔥🎉✨","tag":"ok","n":12,"y":10001,"z":9,"u":22,"v":23}`),
	}
	allDocs := make([][]byte, 0, len(baseDocs)*8)
	for rep := 0; rep < 8; rep++ {
		allDocs = append(allDocs, baseDocs...)
	}
	tbl := buildTable(t, allDocs, "ts", layout{name: "multi", blockRows: 25, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	refRows := make([]refRow, len(allDocs))
	for i, doc := range allDocs {
		refRows[i] = flatten(t, doc, "ts")
	}

	now := time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)
	queries := []struct {
		ppl     string
		ordered bool
	}{
		{`source=logs | stats avg(octet_length(msg)) as a, max(octet_length(msg)) as mx, min(octet_length(msg)) as mn, sum(octet_length(msg)) as sm, count(octet_length(msg)) as cn`, false},
		{`source=logs | stats avg(byte_length(msg)) as a, max(char_length(msg)) as mx, sum(octet_length(tag)) as sm`, false},
		{`source=logs | where msg != '' | stats avg(octet_length(msg)) as l, count() as c by host`, false},
		{`source=logs | where msg != '' | stats avg(octet_length(msg)) as l, min(msg) as m, count() as c by host`, false},
		{`source=logs | where msg = '' | stats count() as c, sum(octet_length(msg)) as s`, false},
		{`source=logs | where host = 'web-01' and msg != '' | stats avg(octet_length(msg)) as a, count() as c`, false},
		{`source=logs | where host = 'web-02' and msg = '' | stats count() as c`, false},
		{`source=logs | where octet_length(msg) > 5 | stats count() as c, avg(octet_length(msg)) as a, max(octet_length(msg)) as mx`, false},
		{`source=logs | where byte_length(host) = 6 | stats count() as c by host`, false},
		{`source=logs | eval l = octet_length(msg) | stats count() as c by l | sort l`, true},
		{`source=logs | eval l = octet_length(tag) | stats count() as c by l`, false},
		{`source=logs | eval s = octet_length(msg) + octet_length(host) | stats sum(s) as total, max(s) as mx`, false},
		// CSE memoization of repeated OpByteLength.
		{`source=logs | eval s = octet_length(msg) + octet_length(msg) | stats sum(s) as total`, false},
		{`source=logs | eval d = octet_length(msg) - char_length(msg) | stats sum(d) as diff`, false},
		{`source=logs | eval ll = octet_length(tostring(octet_length(msg))) | stats sum(ll) as total`, false},
		{`source=logs | eval lm = octet_length(lower(msg)) | stats avg(lm) as a, max(lm) as mx`, false},
		{`source=logs | eval c = if(octet_length(msg) > 4, octet_length(msg), 0) | stats sum(c) as s`, false},
		// Nested evalInt depth-isolation.
		{`source=logs | eval r = n + octet_length(y + 1) | stats sum(r) as s, max(r) as mx`, false},
		{`source=logs | eval r = octet_length(if(z + 1 > 1, msg, host)) + (u + v) | stats sum(r) as s, max(r) as mx`, false},
		// Post-aggregation and having over OpByteLength.
		{`source=logs | stats count() as c by host | eval hl = octet_length(host) | where octet_length(host) >= 5 | sort host`, true},
		// Row projection and sort on OpByteLength.
		{`source=logs | eval l = octet_length(msg) | sort - l, host | head 12 | fields host, l`, true},
		// Late-projected column with empty-string filter + OpByteLength under sort head.
		{`source=logs | where msg != '' | eval l = octet_length(msg) | sort - ts | head 10 | fields host, msg, l`, true},
		// Stringified timestamp / duration through OpByteLength.
		{`source=logs | eval tl = octet_length(tostring(now())) | stats min(tl) as mn, max(tl) as mx`, false},
	}

	for _, tc := range queries {
		t.Run(tc.ppl, func(t *testing.T) {
			plan, err := pplPlan(tc.ppl, now)
			if err != nil {
				t.Fatalf("plan: %v", err)
			}
			for _, workers := range []int{1, 4} {
				check(t, snap, refRows, plan, tc.ordered, workers)
			}
		})
	}

	// Direct exec.Node plans exercising nested evalInt(OpByteLength(...)).
	directPlans := []struct {
		name string
		plan exec.Node
	}{
		{
			name: "nested_byte_length",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs: []exec.Agg{{
					Name: "total",
					Func: exec.Sum,
					Arg:  exec.ByteLength(exec.ByteLength(exec.Col("msg", exec.KindAny))),
				}},
			},
		},
		{
			name: "int_add_with_byte_length_of_int_add",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs: []exec.Agg{{
					Name: "total",
					Func: exec.Sum,
					Arg: exec.Add(
						exec.Col("n", vec.KindInt),
						exec.ByteLength(exec.Add(exec.Col("y", vec.KindInt), exec.Int(1))),
					),
				}},
			},
		},
	}
	for _, tc := range directPlans {
		t.Run(tc.name, func(t *testing.T) {
			for _, workers := range []int{1, 4} {
				check(t, snap, refRows, tc.plan, false, workers)
			}
		})
	}
}

func TestOpByteLengthAllEncodingsAndInvalidUTF8(t *testing.T) {
	t.Parallel()
	// Build a part using shred.Batch.PutString so we can include raw invalid
	// UTF-8 byte sequences alongside paged/unpaged Flat, Const, Dict (Codes8 &
	// Codes16, uniform & non-uniform), and Timed columns.
	const rows = 1024
	batch := shred.NewBatch(shred.Options{})
	fCID := batch.FieldOf([]byte("cid"))
	fConst := batch.FieldOf([]byte("c_const"))
	fConstEmpty := batch.FieldOf([]byte("c_empty"))
	fFlatPaged := batch.FieldOf([]byte("flat_paged"))
	fFlatSparse := batch.FieldOf([]byte("flat_sparse"))
	fDict8 := batch.FieldOf([]byte("dict8"))
	fDict16 := batch.FieldOf([]byte("dict16"))
	fDictUni := batch.FieldOf([]byte("dict_uni"))
	fTimed := batch.FieldOf([]byte("stamp"))

	dict8 := [][]byte{
		[]byte(""),
		[]byte("ascii-entry-" + strings.Repeat("a", 500)),
		[]byte("utf8-日本語-🚀-" + strings.Repeat("b", 520)),
		append([]byte("invalid-\xff\xfe-\xe0\xa0-"), bytes.Repeat([]byte("c"), 510)...),
	}
	dict16 := make([][]byte, 300)
	for i := range dict16 {
		if i == 0 {
			dict16[i] = []byte("")
		} else {
			dict16[i] = fmt.Appendf(nil, "d16-%03d-é-%s-%c%c", i, strings.Repeat("x", 180+i%50), byte(0x80+i%64), byte(0xfe))
		}
	}
	dictUni := make([][]byte, 16)
	for i := range dictUni {
		dictUni[i] = fmt.Appendf(nil, "u%02d-%s", i, strings.Repeat("z", 1200))
	}

	rawCols := map[string]struct {
		vals  [][]byte
		valid []bool
	}{
		"c_const":     {vals: make([][]byte, rows), valid: make([]bool, rows)},
		"c_empty":     {vals: make([][]byte, rows), valid: make([]bool, rows)},
		"flat_paged":  {vals: make([][]byte, rows), valid: make([]bool, rows)},
		"flat_sparse": {vals: make([][]byte, rows), valid: make([]bool, rows)},
		"dict8":       {vals: make([][]byte, rows), valid: make([]bool, rows)},
		"dict16":      {vals: make([][]byte, rows), valid: make([]bool, rows)},
		"dict_uni":    {vals: make([][]byte, rows), valid: make([]bool, rows)},
		"stamp":       {vals: make([][]byte, rows), valid: make([]bool, rows)},
	}
	times := make([]int64, rows)
	baseTime := time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)

	for r := 0; r < rows; r++ {
		times[r] = int64(r + 1)
		batch.NextRow()
		batch.PutInt(fCID, r, int64(r%5))

		constVal := []byte("const-\xff\xfe-🚀")
		batch.PutString(fConst, r, constVal)
		rawCols["c_const"].vals[r], rawCols["c_const"].valid[r] = constVal, true

		batch.PutString(fConstEmpty, r, []byte(""))
		rawCols["c_empty"].vals[r], rawCols["c_empty"].valid[r] = []byte(""), true

		var fp []byte
		switch r % 7 {
		case 0:
			fp = []byte("")
		case 1:
			fp = append([]byte("bad-\xff\xfe-\xf0\x90-"), bytes.Repeat([]byte("a"), 30+r%40)...)
		case 2:
			fp = fmt.Appendf(nil, "https://日本語.example/🚀/%04d/%s", r, strings.Repeat("q", 35+r%30))
		default:
			fp = fmt.Appendf(nil, "https://example.com/item/%04d/%s", r, strings.Repeat("p", 30+r%45))
		}
		batch.PutString(fFlatPaged, r, fp)
		rawCols["flat_paged"].vals[r], rawCols["flat_paged"].valid[r] = fp, true

		if r%3 != 0 {
			fs := fp
			batch.PutString(fFlatSparse, r, fs)
			rawCols["flat_sparse"].vals[r], rawCols["flat_sparse"].valid[r] = fs, true
		}

		d8 := dict8[r%len(dict8)]
		batch.PutString(fDict8, r, d8)
		rawCols["dict8"].vals[r], rawCols["dict8"].valid[r] = d8, true

		d16Idx := r % len(dict16)
		if r < 256 && r%2 == 0 {
			d16Idx = (r / 2) % 16
		}
		d16 := dict16[d16Idx]
		batch.PutString(fDict16, r, d16)
		rawCols["dict16"].vals[r], rawCols["dict16"].valid[r] = d16, true

		du := dictUni[r%len(dictUni)]
		batch.PutString(fDictUni, r, du)
		rawCols["dict_uni"].vals[r], rawCols["dict_uni"].valid[r] = du, true

		st := []byte(baseTime.Add(time.Duration(r) * time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
		batch.PutString(fTimed, r, st)
		rawCols["stamp"].vals[r], rawCols["stamp"].valid[r] = st, true
	}
	batch.AppendRows(times, rows)

	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	assertRef := func(name string, check func(*part.ColumnRef) bool, desc string) {
		t.Helper()
		id, ok := p.PathID(name)
		if !ok {
			t.Fatalf("missing path %q", name)
		}
		ref, ok := blk.Column(id, vec.KindString)
		if !ok {
			t.Fatalf("missing KindString column for %q", name)
		}
		if !check(ref) {
			t.Fatalf("column %q: failed %s", name, desc)
		}
	}
	assertRef("flat_paged", func(r *part.ColumnRef) bool { return r.Paged() && !r.Dict() }, "paged flat")
	assertRef("flat_sparse", func(r *part.ColumnRef) bool { return r.Paged() && !r.Dict() }, "paged sparse flat")
	assertRef("dict8", func(r *part.ColumnRef) bool { return r.Dict() }, "dict8")
	assertRef("dict16", func(r *part.ColumnRef) bool { return r.Dict() && r.Paged() }, "paged dict16")
	assertRef("dict_uni", func(r *part.ColumnRef) bool { return r.Dict() && r.Paged() }, "paged uniform dict")

	tbl := colstore.NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	for colName, rc := range rawCols {
		t.Run(colName, func(t *testing.T) {
			var wantNonEmptySum, wantNonEmptyCnt, wantEmptyCnt int64
			for r := 0; r < rows; r++ {
				if !rc.valid[r] {
					continue
				}
				if len(rc.vals[r]) == 0 {
					wantEmptyCnt++
				} else {
					wantNonEmptyCnt++
					wantNonEmptySum += int64(len(rc.vals[r]))
				}
			}
			for _, workers := range []int{1, 4} {
				// where col != '' | stats sum(octet_length(col)), count()
				nePlan := &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.Ne(exec.Col(colName, exec.KindAny), exec.Str(""))},
					Aggs: []exec.Agg{
						{Name: "s", Func: exec.Sum, Arg: exec.ByteLength(exec.Col(colName, exec.KindAny))},
						{Name: "c", Func: exec.Count},
					},
				}
				res, err := exec.Run(context.Background(), snap, nePlan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("nePlan workers=%d: %v", workers, err)
				}
				if res.Rows != 1 {
					t.Fatalf("nePlan rows=%d, want 1", res.Rows)
				}
				gotCnt := res.Value(0, 1).Int
				if gotCnt != wantNonEmptyCnt {
					t.Fatalf("nePlan count=%d, want %d", gotCnt, wantNonEmptyCnt)
				}
				if wantNonEmptyCnt == 0 {
					if !res.Value(0, 0).IsNull() {
						t.Fatalf("nePlan sum=%+v, want null", res.Value(0, 0))
					}
				} else if gotSum := res.Value(0, 0).Int; gotSum != wantNonEmptySum {
					t.Fatalf("nePlan sum=%d, want %d", gotSum, wantNonEmptySum)
				}

				// where col = '' | stats count()
				eqPlan := &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.Eq(exec.Col(colName, exec.KindAny), exec.Str(""))},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				}
				resEq, err := exec.Run(context.Background(), snap, eqPlan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("eqPlan workers=%d: %v", workers, err)
				}
				if got := resEq.Value(0, 0).Int; got != wantEmptyCnt {
					t.Fatalf("eqPlan count=%d, want %d", got, wantEmptyCnt)
				}

				// Sparse conjunctions: cid = 2 and col != '', cid = 2 and col = ''.
				var wantConjSum, wantConjEmpty int64
				for r := 0; r < rows; r++ {
					if r%5 == 2 && rc.valid[r] {
						if len(rc.vals[r]) == 0 {
							wantConjEmpty++
						} else {
							wantConjSum += int64(len(rc.vals[r]))
						}
					}
				}
				conjPlan := &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.And(
						exec.Eq(exec.Col("cid", exec.KindAny), exec.Int(2)),
						exec.Ne(exec.Col(colName, exec.KindAny), exec.Str("")),
					)},
					Aggs: []exec.Agg{{Name: "s", Func: exec.Sum, Arg: exec.ByteLength(exec.Col(colName, exec.KindAny))}},
				}
				resConj, err := exec.Run(context.Background(), snap, conjPlan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("conjPlan workers=%d: %v", workers, err)
				}
				if wantConjSum == 0 {
					if !resConj.Value(0, 0).IsNull() {
						t.Fatalf("conjPlan sum=%+v, want null", resConj.Value(0, 0))
					}
				} else if got := resConj.Value(0, 0).Int; got != wantConjSum {
					t.Fatalf("conjPlan sum=%d, want %d", got, wantConjSum)
				}

				conjEqPlan := &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.And(
						exec.Eq(exec.Col("cid", exec.KindAny), exec.Int(2)),
						exec.Eq(exec.Col(colName, exec.KindAny), exec.Str("")),
					)},
					Aggs: []exec.Agg{{Name: "c", Func: exec.Count}},
				}
				resConjEq, err := exec.Run(context.Background(), snap, conjEqPlan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("conjEqPlan workers=%d: %v", workers, err)
				}
				if got := resConjEq.Value(0, 0).Int; got != wantConjEmpty {
					t.Fatalf("conjEqPlan count=%d, want %d", got, wantConjEmpty)
				}
			}
		})
	}
}

func TestOpByteLengthRowExprAndLowering(t *testing.T) {
	t.Parallel()
	for _, fnName := range []string{"octet_length", "byte_length"} {
		fn := &ir.Func{Name: fnName, Kind: ir.ScalarFunc, Nulls: ir.NullStrict}
		e, err := irplan.Expr(&ir.Call{
			Func: fn,
			Args: []ir.Expr{&ir.FieldRef{Name: "msg", T: ir.String}},
			T:    ir.Int,
		}, irplan.Options{})
		if err != nil {
			t.Fatalf("irplan.Expr(%s): %v", fnName, err)
		}
		if e.Op != exec.OpByteLength {
			t.Fatalf("%s lowered to op %v, want OpByteLength", fnName, e.Op)
		}
	}

	// RowExpr evaluation + CSE deduplication on OpByteLength (valid & invalid UTF-8).
	expr := exec.Add(exec.ByteLength(exec.Col("msg", exec.KindAny)), exec.ByteLength(exec.Col("msg", exec.KindAny)))
	re := exec.NewRowExpr(expr)
	// "héllo🚀" is 1+2+1+1+1+4 = 10 bytes (6 runes).
	row := mapRow{"msg": {Kind: vec.KindString, Bytes: []byte("héllo🚀")}}
	if got := re.Value(row); got.Kind != vec.KindInt || got.Int != 20 {
		t.Fatalf("RowExpr(utf8) = %+v, want Int(20)", got)
	}
	// Invalid UTF-8 bytes count by exact byte length.
	badRow := mapRow{"msg": {Kind: vec.KindString, Bytes: []byte{0xff, 0xfe, 0xe0, 0xa0, 'a'}}}
	if got := re.Value(badRow); got.Kind != vec.KindInt || got.Int != 10 {
		t.Fatalf("RowExpr(invalid utf8) = %+v, want Int(10)", got)
	}
	if got := re.Value(mapRow{}); got.Kind != vec.KindNull {
		t.Fatalf("RowExpr(missing) = %+v, want KindNull", got)
	}
}

func TestOpByteLengthRejectsShreddedObject(t *testing.T) {
	t.Parallel()
	tbl := buildTable(t, [][]byte{[]byte(`{"ts":1,"http":{"path":"/a","status":200}}`)}, "ts", layout{name: "one", blockRows: 16, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{{Name: "l", Expr: exec.ByteLength(exec.Col("http", exec.KindAny))}},
	}
	if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1}); !errors.Is(err, exec.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for shredded object column, got %v", err)
	}
}

func TestOpByteLengthSharedDict(t *testing.T) {
	t.Parallel()
	const base32 = "abcdefghijklmnopqrstuvwxyz234567"
	makeAccount := func(n int) string {
		b := make([]byte, 24)
		x := uint64(n + 1)
		for i := range b {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			b[i] = base32[x%32]
		}

		return "did:plc:" + string(b)
	}

	buildSharedPart := func(t *testing.T, withOdd bool) (*part.Part, int64, int64, int64) {
		t.Helper()
		const total = 8000
		const blockRows = 2000
		batch := shred.NewBatch(shred.Options{})
		var wantSum, wantNonEmpty, wantConjSum int64
		for i := 0; i < total; i++ {
			var doc string
			if i%4 == 0 {
				doc = fmt.Sprintf(`{"seq":%d,"grp":%d}`, i, i%5)
			} else {
				id := makeAccount((i * 7) % 800)
				if withOdd && i%37 == 0 {
					id = fmt.Sprintf("did:web:host-%d-é.example", i%20)
				}
				doc = fmt.Sprintf(`{"seq":%d,"grp":%d,"did":%q}`, i, i%5, id)
				wantNonEmpty++
				wantSum += int64(len(id))
				if i%5 == 2 {
					wantConjSum += int64(len(id))
				}
			}
			if err := batch.AddJSON([]byte(doc), int64(1000+i)); err != nil {
				t.Fatal(err)
			}
		}

		var buf bytes.Buffer
		pw := part.NewWriter(&buf, part.Options{Dictionary: true, NoTokenFilter: true})
		pw.Share([]shred.Run{{Batch: batch, From: 0, To: batch.Rows}})
		block := shred.NewBatch(shred.Options{})
		for from := 0; from < batch.Rows; from += blockRows {
			block.Reset()
			batch.CopyRows(block, from, min(from+blockRows, batch.Rows))
			if err := pw.WriteBatch(block); err != nil {
				t.Fatal(err)
			}
		}
		if err := pw.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}

		var blk part.Block
		if err := p.OpenBlock(0, &blk); err != nil {
			t.Fatal(err)
		}
		didID, ok := p.PathID("did")
		if !ok {
			t.Fatal("missing did path")
		}
		ref, ok := blk.Column(didID, vec.KindString)
		if !ok || !ref.Shared() {
			t.Fatalf("did: expected encShared, got ok=%v shared=%v", ok, ok && ref.Shared())
		}
		d, ok := p.Dictionary(didID)
		if !ok {
			t.Fatal("missing shared dictionary for did")
		}
		if d.Odd() != withOdd {
			t.Fatalf("did dictionary Odd()=%v, want %v", d.Odd(), withOdd)
		}

		return p, wantSum, wantNonEmpty, wantConjSum
	}

	for _, tc := range []struct {
		name    string
		withOdd bool
	}{
		{"uniform", false},
		{"odd", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, wantSum, wantNonEmpty, wantConjSum := buildSharedPart(t, tc.withOdd)
			tbl := colstore.NewTable()
			defer tbl.Close()
			if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
				t.Fatal(err)
			}
			snap := tbl.Snapshot()
			defer snap.Release()

			for _, workers := range []int{1, 4} {
				nePlan := &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.Ne(exec.Col("did", exec.KindAny), exec.Str(""))},
					Aggs: []exec.Agg{
						{Name: "s", Func: exec.Sum, Arg: exec.ByteLength(exec.Col("did", exec.KindAny))},
						{Name: "c", Func: exec.Count},
					},
				}
				res, err := exec.Run(context.Background(), snap, nePlan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("nePlan workers=%d: %v", workers, err)
				}
				if got := res.Value(0, 0).Int; got != wantSum {
					t.Fatalf("nePlan sum=%d, want %d", got, wantSum)
				}
				if got := res.Value(0, 1).Int; got != wantNonEmpty {
					t.Fatalf("nePlan count=%d, want %d", got, wantNonEmpty)
				}

				eqPlan := &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.Eq(exec.Col("did", exec.KindAny), exec.Str(""))},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				}
				resEq, err := exec.Run(context.Background(), snap, eqPlan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("eqPlan workers=%d: %v", workers, err)
				}
				if got := resEq.Value(0, 0).Int; got != 0 {
					t.Fatalf("eqPlan count=%d, want 0", got)
				}

				conjPlan := &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.And(
						exec.Eq(exec.Col("grp", exec.KindAny), exec.Int(2)),
						exec.Ne(exec.Col("did", exec.KindAny), exec.Str("")),
					)},
					Aggs: []exec.Agg{{Name: "s", Func: exec.Sum, Arg: exec.ByteLength(exec.Col("did", exec.KindAny))}},
				}
				resConj, err := exec.Run(context.Background(), snap, conjPlan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("conjPlan workers=%d: %v", workers, err)
				}
				if got := resConj.Value(0, 0).Int; got != wantConjSum {
					t.Fatalf("conjPlan sum=%d, want %d", got, wantConjSum)
				}
			}
		})
	}
}
