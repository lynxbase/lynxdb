package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// callInFilter builds the legacy exec.Call filter equivalent to x IN list
// (or NOT IN) so differential tests can compare the new columnar plan directly
// against the row-by-row exec.Call path.
func callInFilter(path string, lits []ir.Expr, not bool) *exec.Expr {
	strs := map[string]struct{}{}
	nums := map[exec.NumberKey]struct{}{}
	texts := map[exec.NumberKey]struct{}{}
	var bools [2]bool
	var hasNull, hasText, hasNum, hasStr, hasBool bool
	for _, e := range lits {
		lit := e.(*ir.Literal)
		switch v := lit.V.(type) {
		case nil:
			hasNull = true
		case bool:
			if v {
				bools[1] = true
			} else {
				bools[0] = true
			}
			hasBool = true
		case int64:
			k, _ := exec.KeyOf(exec.Value{Kind: vec.KindInt, Int: v})
			nums[k] = struct{}{}
			hasNum = true
		case float64:
			if k, ok := exec.KeyOf(exec.Value{Kind: vec.KindFloat, Float: v}); ok {
				nums[k] = struct{}{}
			}
			hasNum = true
		case string:
			strs[v], hasStr = struct{}{}, true
			if n, ok := exec.NumberText([]byte(v)); ok {
				if k, ok := exec.KeyOf(n); ok {
					texts[k] = struct{}{}
				}
			} else {
				hasText = true
			}
		}
	}
	holds := func(v exec.Value) (bool, bool) {
		unknown := hasNull
		switch v.Kind {
		case vec.KindInt, vec.KindFloat:
			k, ok := exec.KeyOf(v)
			if !ok {
				return false, false
			}
			if _, hit := nums[k]; hit {
				return true, true
			}
			if _, hit := texts[k]; hit {
				return true, true
			}
			unknown = unknown || hasText || hasBool
		case vec.KindString:
			if _, hit := strs[string(v.Bytes)]; hit {
				return true, true
			}
			n, isNum := exec.NumberText(v.Bytes)
			if k, ok := exec.KeyOf(n); isNum && ok {
				if _, hit := nums[k]; hit {
					return true, true
				}
			}
			unknown = unknown || hasBool || (hasNum && !isNum)
		case vec.KindBool:
			b := 0
			if v.Bool {
				b = 1
			}
			if bools[b] {
				return true, true
			}
			unknown = unknown || hasNum || hasStr
		default:
			return false, false
		}

		return false, !unknown
	}

	return exec.Call(func() exec.Func {
		return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
			is, known := holds(args[0])
			if !known {
				return exec.Value{Kind: vec.KindNull}, buf
			}

			return exec.Value{Kind: vec.KindBool, Bool: is != not}, buf
		}
	}, exec.Col(path, exec.KindAny))
}

func quotePPL(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return fmt.Sprintf("%t", x)
	case int64:
		return fmt.Sprintf("%d", x)
	case float64:
		return fmt.Sprintf("%g", x)
	case string:
		return fmt.Sprintf("'%s'", strings.ReplaceAll(x, "'", "''"))
	}
	panic(fmt.Sprintf("unsupported literal %T", v))
}

func makePPLList(lits []ir.Expr) string {
	parts := make([]string, len(lits))
	for i, e := range lits {
		parts[i] = quotePPL(e.(*ir.Literal).V)
	}

	return "(" + strings.Join(parts, ", ") + ")"
}

// TestStringInColumnarKindsAndEdgeCases tests IN and NOT IN with numeric-looking
// strings, scientific notation, leading zeros, mixed kinds within and across
// blocks, 3-valued eval/if contexts, conjunct orderings, and skipped_as_empty.
func TestStringInColumnarKindsAndEdgeCases(t *testing.T) {
	t.Parallel()
	const blockRows = 128
	var docs [][]byte
	baseTS := int64(1_700_000_000_000_000)
	add := func(idx int, body, fieldJSON string) {
		if fieldJSON == "" {
			docs = append(docs, fmt.Appendf(nil, `{"ts":%d,"id":%d,"body":%q}`, baseTS+int64(idx)*1000, idx, body))
		} else {
			docs = append(docs, fmt.Appendf(nil, `{"ts":%d,"id":%d,"body":%q,"k":%s}`, baseTS+int64(idx)*1000, idx, body, fieldJSON))
		}
	}

	// Block 0: KindString only (including numeric strings, leading zeros, sci-notation, empty).
	strVals := []string{
		"123", "0123", "1000", "1e3", "1E3", "12e308", "1e308",
		"-42", "-0.0", "2.5", " 123 ", "", "abc", "plain-01",
		"12345678901234567890123456789012", "deadbeef0123456789abcdef01234567",
	}
	for i := range blockRows {
		body := "normal log line"
		if i%8 == 0 {
			body = "request failed upstream"
		}
		add(len(docs), body, fmt.Sprintf("%q", strVals[i%len(strVals)]))
	}

	// Block 1: KindInt only.
	intVals := []int64{0, 123, 1000, -42, 7, 999, 1, -1}
	for i := range blockRows {
		body := "normal log line"
		if i%8 == 0 {
			body = "request failed upstream"
		}
		add(len(docs), body, fmt.Sprintf("%d", intVals[i%len(intVals)]))
	}

	// Block 2: KindFloat only (including 123.0, 1000.0, -0.0, 2.5, 1e308, large hex-like float).
	floatVals := []string{"0.0", "-0.0", "123.0", "1000.0", "2.5", "-42.0", "1e308", "1.2345678901234568e+31", "3.14"}
	for i := range blockRows {
		body := "normal log line"
		if i%8 == 0 {
			body = "request failed upstream"
		}
		add(len(docs), body, floatVals[i%len(floatVals)])
	}

	// Block 3: Mixed kinds within a single block (string, int, float, bool, null, missing).
	mixedVals := []string{
		`"123"`, `"0123"`, `"1000"`, `"1e3"`, `"12e308"`, `"-42"`, `"2.5"`, `"plain-01"`,
		`123`, `1000`, `-42`, `555`,
		`123.0`, `1000.0`, `2.5`, `-0.0`, `1e308`,
		`true`, `false`, `null`, ``,
	}
	for i := range blockRows {
		body := "normal log line"
		if i%8 == 0 {
			body = "request failed upstream"
		}
		add(len(docs), body, mixedVals[i%len(mixedVals)])
	}

	// Block 4 & 5: Pure string blocks with NO matching TraceIds (for skipped_as_empty).
	for i := range 2 * blockRows {
		add(len(docs), "other message", fmt.Sprintf(`"unmatched-%04d"`, i))
	}

	snap := diffStore(t, docs, nil, "aaaa", false, blockRows)

	pad := func(base ...ir.Expr) []ir.Expr {
		out := append([]ir.Expr(nil), base...)
		for i := 0; len(out) < 20; i++ {
			out = append(out, ir.StringLit(fmt.Sprintf("pad-%02d", i)))
		}

		return out
	}

	lists := []struct {
		name string
		lits []ir.Expr
	}{
		{"small_5_numeric_strs", []ir.Expr{ir.StringLit("123"), ir.StringLit("1e3"), ir.StringLit("12e308"), ir.StringLit("0123"), ir.StringLit("abc")}},
		{"long_20_with_all_digit_trace", pad(ir.StringLit("12345678901234567890123456789012"), ir.StringLit("plain-01"))},
		{"long_20_sci_leading_neg_dec", pad(ir.StringLit("0123"), ir.StringLit("1e3"), ir.StringLit("12e308"), ir.StringLit("1e308"), ir.StringLit("-42"), ir.StringLit("-0.0"), ir.StringLit("2.5"))},
		{"long_20_all_numeric_strings", func() []ir.Expr {
			out := make([]ir.Expr, 20)
			out[0], out[1], out[2], out[3] = ir.StringLit("123"), ir.StringLit("1000"), ir.StringLit("-42"), ir.StringLit("2.5")
			for i := 4; i < 20; i++ {
				out[i] = ir.StringLit(fmt.Sprintf("%d", 5000+i))
			}

			return out
		}()},
		{"long_20_numeric_literals_vs_string_data", func() []ir.Expr {
			out := make([]ir.Expr, 20)
			out[0], out[1], out[2], out[3] = ir.IntLit(123), ir.FloatLit(1e3), ir.FloatLit(2.5), ir.IntLit(-42)
			for i := 4; i < 20; i++ {
				out[i] = ir.IntLit(int64(7000 + i))
			}

			return out
		}()},
		{"long_20_mixed_types", pad(ir.StringLit("123"), ir.IntLit(1000), ir.BoolLit(true), ir.NullLit(), ir.FloatLit(2.5))},
		{"long_300_with_numeric_strs", func() []ir.Expr {
			out := make([]ir.Expr, 300)
			out[0] = ir.StringLit("123")
			out[1] = ir.StringLit("1e3")
			out[2] = ir.StringLit("12e308")
			out[3] = ir.StringLit("plain-01")
			for i := 4; i < 300; i++ {
				out[i] = ir.StringLit(fmt.Sprintf("extra-%04d", i))
			}

			return out
		}()},
	}

	for _, tc := range lists {
		listSQL := makePPLList(tc.lits)
		for _, not := range []bool{false, true} {
			kw := "IN"
			if not {
				kw = "NOT IN"
			}
			for _, combo := range []struct {
				name  string
				where string
				extra *exec.Expr
			}{
				{"alone", fmt.Sprintf("k %s %s", kw, listSQL), nil},
				{"match_then_in", fmt.Sprintf("match(body, 'failed') AND k %s %s", kw, listSQL), exec.Match(exec.Col("body", exec.KindAny), tokenfilter.Word("failed").IgnoreCase())},
				{"in_then_match", fmt.Sprintf("k %s %s AND match(body, 'failed')", kw, listSQL), exec.Match(exec.Col("body", exec.KindAny), tokenfilter.Word("failed").IgnoreCase())},
				{"ne_empty_and_match_and_in", fmt.Sprintf("k != '' AND match(body, 'failed') AND k %s %s", kw, listSQL),
					exec.And(exec.Ne(exec.Col("k", exec.KindAny), exec.Str("")), exec.Match(exec.Col("body", exec.KindAny), tokenfilter.Word("failed").IgnoreCase()))},
			} {
				qText := fmt.Sprintf("source=x | where %s | fields id | sort id", combo.where)
				plan, err := pplPlan(qText, time.Time{})
				if err != nil {
					t.Fatalf("%s/%s/%s: pplPlan: %v", tc.name, kw, combo.name, err)
				}
				got, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
				if err != nil {
					t.Fatalf("%s/%s/%s: Run: %v", tc.name, kw, combo.name, err)
				}
				gotScanText, err := exec.Run(context.Background(), snap, plan, exec.Options{ScanText: true})
				if err != nil {
					t.Fatalf("%s/%s/%s: ScanText: %v", tc.name, kw, combo.name, err)
				}

				refFilter := callInFilter("k", tc.lits, not)
				if combo.extra != nil {
					refFilter = exec.And(combo.extra, refFilter)
				}
				refPlan := &exec.Sort{
					Input: &exec.Project{
						Input: &exec.Scan{Filter: refFilter},
						Exprs: []exec.Named{{Name: "id", Expr: exec.Col("id", exec.KindAny)}},
					},
					By: []exec.Order{{Column: "id"}},
				}
				want, err := exec.Run(context.Background(), snap, refPlan, exec.Options{Forgetful: true})
				if err != nil {
					t.Fatalf("%s/%s/%s: ref Run: %v", tc.name, kw, combo.name, err)
				}
				if g, w := resultRows(got), resultRows(want); !slices.Equal(g, w) {
					t.Fatalf("%s/%s/%s:\n got  (%d) %v\n want (%d) %v", tc.name, kw, combo.name, len(g), g[:min(len(g), 10)], len(w), w[:min(len(w), 10)])
				}
				if g, w := resultRows(gotScanText), resultRows(want); !slices.Equal(g, w) {
					t.Fatalf("%s/%s/%s (ScanText): mismatch", tc.name, kw, combo.name)
				}
			}
		}

		// Verify 3-valued scalar eval/if matches exact reference (must NOT change).
		for _, sc := range []struct {
			name string
			ppl  string
			ref  exec.Node
		}{
			{
				name: "eval_in",
				ppl:  fmt.Sprintf("source=x | eval r = k IN %s | stats count() as n by r | fields r, n", listSQL),
				ref: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "r", Expr: callInFilter("k", tc.lits, false)}},
					Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
				},
			},
			{
				name: "eval_not_in",
				ppl:  fmt.Sprintf("source=x | eval r = k NOT IN %s | stats count() as n by r | fields r, n", listSQL),
				ref: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "r", Expr: callInFilter("k", tc.lits, true)}},
					Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
				},
			},
			{
				name: "eval_if_in",
				ppl:  fmt.Sprintf("source=x | eval r = if(k IN %s, 1, 0) | stats sum(r) as s", listSQL),
				ref: &exec.Aggregate{
					Input: &exec.Scan{},
					Aggs:  []exec.Agg{{Name: "s", Func: exec.Sum, Arg: exec.If(callInFilter("k", tc.lits, false), exec.Int(1), exec.Int(0))}},
				},
			},
		} {
			plan, err := pplPlan(sc.ppl, time.Time{})
			if err != nil {
				t.Fatalf("%s/%s: %v", tc.name, sc.name, err)
			}
			got, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
			if err != nil {
				t.Fatalf("%s/%s run: %v", tc.name, sc.name, err)
			}
			want, err := exec.Run(context.Background(), snap, sc.ref, exec.Options{Forgetful: true})
			if err != nil {
				t.Fatalf("%s/%s ref run: %v", tc.name, sc.name, err)
			}
			g, w := resultRows(got), resultRows(want)
			slices.Sort(g)
			slices.Sort(w)
			if !slices.Equal(g, w) {
				t.Fatalf("%s/%s:\n got  %v\n want %v", tc.name, sc.name, g, w)
			}
		}
	}

	// Verify skipped_as_empty is restored for a 20-item IN list with an all-digit TraceId.
	trace20 := makePPLList(pad(ir.StringLit("12345678901234567890123456789012")))
	plan20, err := pplPlan("source=x | where k IN "+trace20+" | stats count() as n", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	r1, err := exec.Run(context.Background(), snap, plan20, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := exec.Run(context.Background(), snap, plan20, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(resultRows(r1), resultRows(r2)) {
		t.Fatalf("repeat mismatch: %v vs %v", resultRows(r1), resultRows(r2))
	}
	if r2.Stats.SkippedAsEmpty == 0 {
		t.Fatalf("expected SkippedAsEmpty > 0 on repeat of 20-item list with all-digit string, got %+v", r2.Stats)
	}
}

// TestNarrowedOpInAllEncodings verifies selected-row OpIn probing across every
// string column encoding: paged, shared, blobPacked (fixed and mixed with empty
// strings), dictionary (regular, paged, and packed), and const (dense and
// sparse), for both unpoisoned OpIn and numeric-poisoned Or(OpIn, OpInNum).
func TestNarrowedOpInAllEncodings(t *testing.T) {
	t.Parallel()
	const rows = 4096
	baseTS := int64(1_700_000_000_000_000)

	makeHex := func(r *rand.Rand) string {
		const hex = "0123456789abcdef"
		var b [32]byte
		for i := range b {
			b[i] = hex[r.Intn(16)]
		}

		return string(b[:])
	}

	makeBody := func(r *rand.Rand, i int, failed bool) string {
		noise := makeHex(r) + " " + makeHex(r)
		if failed {
			return fmt.Sprintf("failed upstream request %d %s", i, noise)
		}

		return fmt.Sprintf("normal log line %d %s", i, noise)
	}
	appendDoc := func(ts int64, id int, body string, rare bool, hasK bool, k string) []byte {
		tag := "common"
		if rare {
			tag = "rare"
		}
		if !hasK {
			return fmt.Appendf(nil, `{"ts":%d,"id":%d,"body":%q,"tag":%q}`, ts, id, body, tag)
		}

		return fmt.Appendf(nil, `{"ts":%d,"id":%d,"body":%q,"tag":%q,"k":%q}`, ts, id, body, tag, k)
	}

	type encCase struct {
		name      string
		blockRows int
		shared    bool
		docs      [][]byte
		targets   []string
		checkRef  func(t *testing.T, ref *part.ColumnRef)
	}

	var cases []encCase

	// 1. flagPaged (encFlat paged): >1 MiB raw text per block for k (multiple
	// pages) and incompressible text in body (>16 KiB encoded) so body builds a
	// WordIndex and "failed" is answered as a listed selection.
	{
		r := rand.New(rand.NewSource(67))
		docs := make([][]byte, rows)
		var targets []string
		for i := range rows {
			// Concentrate "failed" and tag='rare' in the first 800 rows so later pages of k are skipped.
			hit := i < 800 && i%10 == 0
			body := makeBody(r, i, hit)
			val := fmt.Sprintf("paged-val-%05d-%s", i, strings.Repeat("x", 360))
			if hit && len(targets) < 20 {
				targets = append(targets, val)
			}
			docs[i] = appendDoc(baseTS+int64(i)*1000, i, body, hit, i%31 != 0, val)
		}
		cases = append(cases, encCase{
			name:      "paged_flat",
			blockRows: rows,
			docs:      docs,
			targets:   targets,
			checkRef: func(t *testing.T, ref *part.ColumnRef) {
				if !ref.Paged() || ref.Dict() {
					t.Fatalf("expected paged flat column, got paged=%v dict=%v", ref.Paged(), ref.Dict())
				}
			},
		})
	}

	// 2. encShared (part dictionary across blocks in one part, dense and sparse).
	for _, sparse := range []bool{false, true} {
		r := rand.New(rand.NewSource(71))
		pool := make([]string, 700)
		for i := range pool {
			pool[i] = fmt.Sprintf("shared-%04d-%s", i, makeHex(r)[:12])
		}
		docs := make([][]byte, 2*rows)
		for i := range docs {
			hit := i%20 == 0
			body := makeBody(r, i, hit)
			hasK := !(sparse && i%9 == 0)
			val := ""
			if hasK {
				val = pool[r.Intn(len(pool))]
			}
			docs[i] = appendDoc(baseTS+int64(i)*1000, i, body, hit, hasK, val)
		}
		wantSparse := sparse
		cases = append(cases, encCase{
			name:      fmt.Sprintf("shared_sparse=%v", sparse),
			blockRows: 2048,
			shared:    true,
			docs:      docs,
			targets:   append([]string(nil), pool[:20]...),
			checkRef: func(t *testing.T, ref *part.ColumnRef) {
				if !ref.Shared() {
					t.Fatalf("expected encShared column")
				}
				if (ref.Count < 2048) != wantSparse {
					t.Fatalf("expected sparse=%v, got count=%d", wantSparse, ref.Count)
				}
			},
		})
	}

	// 3. blobPacked (encFlat packed: fixed-length and mixed with empty "").
	for _, withEmpty := range []bool{false, true} {
		for _, sparse := range []bool{false, true} {
			r := rand.New(rand.NewSource(83))
			docs := make([][]byte, rows)
			var targets []string
			for i := range rows {
				hit := i%16 == 0
				body := makeBody(r, i, hit)
				if sparse && i%13 == 0 {
					docs[i] = appendDoc(baseTS+int64(i)*1000, i, body, hit, false, "")

					continue
				}
				val := makeHex(r)
				if withEmpty && i%11 == 0 {
					val = ""
				}
				if hit && val != "" && len(targets) < 20 {
					targets = append(targets, val)
				}
				docs[i] = appendDoc(baseTS+int64(i)*1000, i, body, hit, true, val)
			}
			cases = append(cases, encCase{
				name:    fmt.Sprintf("blobPacked_empty=%v_sparse=%v", withEmpty, sparse),
				docs:    docs,
				targets: targets,
				checkRef: func(t *testing.T, ref *part.ColumnRef) {
					if ref.Dict() || ref.Shared() || ref.Const() || ref.Paged() {
						t.Fatalf("expected flat packed column")
					}
				},
			})
		}
	}

	// 4. encDict: regular, packed, and paged dictionaries.
	{
		// 4a. Regular encDict (variable-length strings, 200 distinct).
		r := rand.New(rand.NewSource(97))
		pool := make([]string, 200)
		for i := range pool {
			pool[i] = fmt.Sprintf("dict-entry-%d-%s", i, strings.Repeat("z", i%17))
		}
		docs := make([][]byte, rows)
		for i := range rows {
			hit := i%20 == 0
			body := makeBody(r, i, hit)
			hasK := i%17 != 0
			val := ""
			if hasK {
				val = pool[r.Intn(len(pool))]
			}
			docs[i] = appendDoc(baseTS+int64(i)*1000, i, body, hit, hasK, val)
		}
		cases = append(cases, encCase{
			name:    "dict_regular",
			docs:    docs,
			targets: append([]string(nil), pool[:20]...),
			checkRef: func(t *testing.T, ref *part.ColumnRef) {
				if !ref.Dict() || ref.Paged() {
					t.Fatalf("expected regular encDict, got dict=%v paged=%v", ref.Dict(), ref.Paged())
				}
			},
		})
	}
	{
		// 4b. Packed encDict (fixed-length 32-char hex with 400 distinct values).
		r := rand.New(rand.NewSource(101))
		pool := make([]string, 400)
		for i := range pool {
			pool[i] = makeHex(r)
		}
		docs := make([][]byte, rows)
		for i := range rows {
			hit := i%20 == 0
			body := makeBody(r, i, hit)
			docs[i] = appendDoc(baseTS+int64(i)*1000, i, body, hit, true, pool[r.Intn(len(pool))])
		}
		cases = append(cases, encCase{
			name:    "dict_packed",
			docs:    docs,
			targets: append([]string(nil), pool[:20]...),
			checkRef: func(t *testing.T, ref *part.ColumnRef) {
				if !ref.Dict() {
					t.Fatalf("expected packed encDict")
				}
			},
		})
	}
	{
		// 4c. Paged encDict (120 distinct long entries > 16 KiB raw dictionary).
		r := rand.New(rand.NewSource(107))
		pool := make([]string, 120)
		for i := range pool {
			pool[i] = fmt.Sprintf("paged-dict-%04d-%s", i, strings.Repeat("q", 240))
		}
		docs := make([][]byte, rows)
		for i := range rows {
			hit := i%20 == 0
			body := makeBody(r, i, hit)
			docs[i] = appendDoc(baseTS+int64(i)*1000, i, body, hit, true, pool[r.Intn(len(pool))])
		}
		cases = append(cases, encCase{
			name:      "dict_paged",
			blockRows: rows,
			docs:      docs,
			targets:   append([]string(nil), pool[:20]...),
			checkRef: func(t *testing.T, ref *part.ColumnRef) {
				if !ref.Dict() || !ref.Paged() {
					t.Fatalf("expected paged encDict, got dict=%v paged=%v", ref.Dict(), ref.Paged())
				}
			},
		})
	}

	// 5. encConst (dense and sparse).
	for _, sparse := range []bool{false, true} {
		r := rand.New(rand.NewSource(113))
		docs := make([][]byte, rows)
		for i := range rows {
			hit := i%20 == 0
			body := makeBody(r, i, hit)
			docs[i] = appendDoc(baseTS+int64(i)*1000, i, body, hit, !(sparse && i%5 == 0), "only-one-value")
		}
		targets := make([]string, 20)
		targets[0] = "only-one-value"
		for i := 1; i < 20; i++ {
			targets[i] = fmt.Sprintf("other-%02d", i)
		}
		cases = append(cases, encCase{
			name:    fmt.Sprintf("const_sparse=%v", sparse),
			docs:    docs,
			targets: targets,
			checkRef: func(t *testing.T, ref *part.ColumnRef) {
				if !ref.Const() {
					t.Fatalf("expected encConst")
				}
			},
		})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			blockRows := tc.blockRows
			if blockRows == 0 {
				blockRows = rows
			}
			tbl := buildTable(t, tc.docs, "ts", layout{name: tc.name, blockRows: blockRows, parts: 1, shared: tc.shared})
			snap := tbl.Snapshot()
			defer snap.Release()
			// Verify the block actually uses the intended encoding.
			p := snap.Parts()[0].Part
			var b part.Block
			if err := p.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			pid, ok := p.PathID("k")
			if !ok {
				t.Fatal("missing column k")
			}
			ref, ok := b.Column(pid, vec.KindString)
			if !ok {
				t.Fatal("missing KindString ref for k")
			}
			tc.checkRef(t, ref)

			for _, poisoned := range []bool{false, true} {
				lits := make([]ir.Expr, 0, len(tc.targets)+1)
				for _, s := range tc.targets {
					lits = append(lits, ir.StringLit(s))
				}
				if poisoned {
					lits = append(lits, ir.StringLit("12345678901234567890123456789012"))
				}
				listSQL := makePPLList(lits)
				// Test both listed selection (WordIndex match) and sparse mask
				// selection (tag = 'rare', predStrEq cost=1 < OpIn cost=2).
				for _, prefix := range []struct {
					name  string
					sql   string
					extra *exec.Expr
				}{
					{"listed_word", "match(body, 'failed')", exec.Match(exec.Col("body", exec.KindAny), tokenfilter.Word("failed").IgnoreCase())},
					{"sparse_mask", "tag = 'rare'", exec.Eq(exec.Col("tag", exec.KindAny), exec.Str("rare"))},
					{"listed_word_and_ne_empty", "k != '' AND match(body, 'failed')", exec.And(exec.Ne(exec.Col("k", exec.KindAny), exec.Str("")), exec.Match(exec.Col("body", exec.KindAny), tokenfilter.Word("failed").IgnoreCase()))},
				} {
					qText := fmt.Sprintf("source=x | where %s AND k IN %s | fields id | sort id", prefix.sql, listSQL)
					plan, err := pplPlan(qText, time.Time{})
					if err != nil {
						t.Fatalf("poisoned=%v/%s: %v", poisoned, prefix.name, err)
					}
					got, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
					if err != nil {
						t.Fatalf("poisoned=%v/%s: Run: %v", poisoned, prefix.name, err)
					}
					refPlan := &exec.Sort{
						Input: &exec.Project{
							Input: &exec.Scan{Filter: exec.And(prefix.extra, callInFilter("k", lits, false))},
							Exprs: []exec.Named{{Name: "id", Expr: exec.Col("id", exec.KindAny)}},
						},
						By: []exec.Order{{Column: "id"}},
					}
					want, err := exec.Run(context.Background(), snap, refPlan, exec.Options{Forgetful: true})
					if err != nil {
						t.Fatalf("poisoned=%v/%s: ref Run: %v", poisoned, prefix.name, err)
					}
					if g, w := resultRows(got), resultRows(want); !slices.Equal(g, w) {
						t.Fatalf("poisoned=%v/%s:\n got  %d rows\n want %d rows", poisoned, prefix.name, len(g), len(w))
					}
					if tc.name == "paged_flat" && (prefix.name == "listed_word" || prefix.name == "sparse_mask") && got.Stats.TextPagesSkipped == 0 {
						t.Fatalf("poisoned=%v/%s: expected paged flat column to skip pages, got %+v", poisoned, prefix.name, got.Stats)
					}
					if prefix.name == "listed_word" && got.Stats.WordsByList == 0 {
						t.Fatalf("poisoned=%v/%s: expected body word index lookup, got %+v", poisoned, prefix.name, got.Stats)
					}
				}
			}
		})
	}
}

// TestSortKeyInPushdownOver256Literals verifies that ServiceName IN (...)
// with more than 256 literals keeps opts.Key.In binary-search pruning, while
// large OpIn lists on non-sort-key columns do not populate opts.Key.In.
func TestSortKeyInPushdownOver256Literals(t *testing.T) {
	t.Parallel()
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		SortKey:       []string{"ServiceName"},
		BlockRows:     128,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 600 distinct services, 32 rows each => 19,200 rows across 150 ordered blocks.
	var buf bytes.Buffer
	baseTS := int64(1_700_000_000_000_000)
	row := 0
	for svc := range 600 {
		for rep := range 32 {
			fmt.Fprintf(&buf, `{"ts":%d,"ServiceName":"svc-%04d","TraceId":"t-%06d","v":%d}`+"\n",
				baseTS+int64(row)*1000, svc, row, rep)
			row++
		}
	}
	if _, err := s.Append(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	snap := s.Table().Snapshot()
	defer snap.Release()

	// Helper: build IN list with 5 real services plus filler absent services.
	makeList := func(total int) string {
		parts := make([]string, 0, total)
		for i := range 5 {
			parts = append(parts, fmt.Sprintf("'svc-%04d'", i*100))
		}
		for len(parts) < total {
			parts = append(parts, fmt.Sprintf("'absent-%05d'", len(parts)))
		}

		return "(" + strings.Join(parts, ", ") + ")"
	}

	run := func(qText string) *exec.Result {
		t.Helper()
		plan, err := pplPlan(qText, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}

		return res
	}

	res256 := run("source=x | where ServiceName IN " + makeList(256) + " | stats count() as n")
	res300 := run("source=x | where ServiceName IN " + makeList(300) + " | stats count() as n")
	res2000 := run("source=x | where ServiceName IN " + makeList(2000) + " | stats count() as n")

	for name, r := range map[string]*exec.Result{"256": res256, "300": res300, "2000": res2000} {
		if got := resultRows(r); !slices.Equal(got, []string{"160"}) {
			t.Fatalf("%s: got %v, want [160]", name, got)
		}
	}
	if res300.Stats.SkippedByKey == 0 || res300.Stats.SkippedByKey != res256.Stats.SkippedByKey {
		t.Fatalf("300 literals: SkippedByKey=%d, want %d (> 0)", res300.Stats.SkippedByKey, res256.Stats.SkippedByKey)
	}
	if res2000.Stats.SkippedByKey != res256.Stats.SkippedByKey {
		t.Fatalf("2000 literals: SkippedByKey=%d, want %d", res2000.Stats.SkippedByKey, res256.Stats.SkippedByKey)
	}

	// Verify Pushdown keeps opts.Key.In for >256 on sort key, keeps opts.Either
	// capped at 256, and skips non-sort-key OpIn completely.
	set400 := make(map[string]struct{}, 400)
	for i := range 400 {
		set400[fmt.Sprintf("svc-%04d", i)] = struct{}{}
	}
	optsKey := exec.Pushdown(snap, exec.In(exec.Col("ServiceName", exec.KindAny), set400))
	if optsKey.Key.InPath != "ServiceName" || len(optsKey.Key.In) != 400 {
		t.Fatalf("Pushdown(ServiceName, 400): got Key=%+v", optsKey.Key)
	}
	if len(optsKey.Either) != 0 {
		t.Fatalf("Pushdown(ServiceName, 400): expected Either empty above 256, got %d", len(optsKey.Either))
	}
	optsNonKey := exec.Pushdown(snap, exec.In(exec.Col("TraceId", exec.KindAny), set400))
	if len(optsNonKey.Key.In) != 0 || optsNonKey.Key.InPath != "" {
		t.Fatalf("Pushdown(TraceId, 400): expected empty Key, got %+v", optsNonKey.Key)
	}
}

// TestStringInDifferentialRandomized compares the new columnar plans against
// the legacy exec.Call path over randomized multi-kind data, encodings, list
// sizes, literal mixtures, and conjunct orders.
func TestStringInDifferentialRandomized(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(20261206))

	strPool := []string{
		"alpha", "beta", "gamma", "delta", "",
		"0", "1", "7", "123", "0123", "0000", "-42",
		"1000", "1e3", "1E3", "2.5", "-0.0", "12e308", "1e308", " 7 ",
		"12345678901234567890123456789012",
		"0123456789abcdef0123456789abcdef",
	}
	intPool := []int64{0, 1, 7, 123, -42, 1000, 999}
	floatPool := []float64{0, math.Copysign(0, -1), 1.0, 2.5, 123.0, 1000.0, -42.0, 1e308, 1.2345678901234568e+31}
	words := []string{"ok", "ok", "ok", "ok", "failed", "timeout", "retry"}

	const totalRows = 1536
	docs := make([][]byte, totalRows)
	baseTS := int64(1_700_000_000_000_000)
	for i := range totalRows {
		w := words[rng.Intn(len(words))]
		svc := fmt.Sprintf("svc-%02d", rng.Intn(20))
		// Mix homogeneous and heterogeneous blocks across block boundaries (256 rows/block).
		block := i / 256
		var valJSON string
		switch block {
		case 0, 1:
			valJSON = fmt.Sprintf("%q", strPool[rng.Intn(len(strPool))])
		case 2:
			valJSON = fmt.Sprintf("%d", intPool[rng.Intn(len(intPool))])
		case 3:
			f := floatPool[rng.Intn(len(floatPool))]
			if math.Signbit(f) && f == 0 {
				valJSON = "-0.0"
			} else {
				valJSON = fmt.Sprintf("%g", f)
			}
		default:
			switch rng.Intn(7) {
			case 0, 1, 2:
				valJSON = fmt.Sprintf("%q", strPool[rng.Intn(len(strPool))])
			case 3:
				valJSON = fmt.Sprintf("%d", intPool[rng.Intn(len(intPool))])
			case 4:
				valJSON = fmt.Sprintf("%g", floatPool[rng.Intn(len(floatPool))])
			case 5:
				if rng.Intn(2) == 0 {
					valJSON = "true"
				} else {
					valJSON = "null"
				}
			case 6:
				valJSON = ""
			}
		}
		if valJSON == "" {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"id":%d,"svc":%q,"body":"event %s here"}`, baseTS+int64(i)*1000, i, svc, w)
		} else {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"id":%d,"svc":%q,"body":"event %s here","x":%s}`, baseTS+int64(i)*1000, i, svc, w, valJSON)
		}
	}

	stores := []struct {
		name string
		snap *colstore.Snapshot
	}{
		{"unsorted", diffStore(t, docs, nil, "aaa", false, 256)},
		{"shared", diffStore(t, docs, nil, "aaa", true, 256)},
		{"ordered", diffStore(t, docs, []string{"svc"}, "aaa", false, 256)},
	}

	for trial := range 35 {
		size := []int{5, 16, 17, 24, 40, 270, 2000}[trial%7]
		mode := trial % 5
		lits := make([]ir.Expr, size)
		for i := range size {
			switch mode {
			case 0: // pure strings including numeric-looking strings
				if i < 6 {
					lits[i] = ir.StringLit(strPool[rng.Intn(len(strPool))])
				} else {
					lits[i] = ir.StringLit(fmt.Sprintf("gen-%04d", rng.Intn(500)))
				}
			case 1: // all numeric-looking strings
				pick := []string{"0", "1", "7", "123", "0123", "-42", "1000", "1e3", "2.5", "12e308", "1e308", "12345678901234567890123456789012"}
				lits[i] = ir.StringLit(pick[rng.Intn(len(pick))])
			case 2: // mixed strings + ints + floats
				switch rng.Intn(3) {
				case 0:
					lits[i] = ir.StringLit(strPool[rng.Intn(len(strPool))])
				case 1:
					lits[i] = ir.IntLit(intPool[rng.Intn(len(intPool))])
				default:
					lits[i] = ir.FloatLit(floatPool[rng.Intn(len(floatPool))])
				}
			case 3: // mixed with bool/null (null only above listedComparisons where inList handles it)
				switch rng.Intn(5) {
				case 0, 1:
					lits[i] = ir.StringLit(strPool[rng.Intn(len(strPool))])
				case 2:
					lits[i] = ir.IntLit(intPool[rng.Intn(len(intPool))])
				case 3:
					lits[i] = ir.BoolLit(rng.Intn(2) == 0)
				default:
					if size > 16 {
						lits[i] = ir.NullLit()
					} else {
						lits[i] = ir.StringLit(strPool[rng.Intn(len(strPool))])
					}
				}
			default: // plain non-numeric strings
				lits[i] = ir.StringLit(fmt.Sprintf("gen-%04d", rng.Intn(50)))
			}
		}
		not := trial%3 == 2
		withMatch := trial%2 == 1
		var cond ir.Expr = &ir.InList{X: &ir.FieldRef{Name: "x", T: ir.Any}, List: lits, Not: not}
		refFilter := callInFilter("x", lits, not)
		if withMatch {
			matchIR := &ir.Search{Field: "body", Mode: ir.SearchWord, Pattern: "failed"}
			matchExec := exec.Match(exec.Col("body", exec.KindAny), tokenfilter.Word("failed").IgnoreCase())
			if trial%4 == 1 {
				cond = &ir.Binary{Op: ir.OpAnd, L: matchIR, R: cond, T: ir.Bool}
			} else {
				cond = &ir.Binary{Op: ir.OpAnd, L: cond, R: matchIR, T: ir.Bool}
			}
			refFilter = exec.And(matchExec, refFilter)
		}
		irPlan := &ir.Plan{
			Root: &ir.Sort{
				Input: &ir.Project{
					Input: &ir.Filter{
						Input: &ir.Scan{Sources: []ir.Source{{Name: "t"}}},
						Cond:  cond,
					},
					Names: []string{"id"},
				},
				Keys: []ir.SortKey{{Expr: &ir.FieldRef{Name: "id", T: ir.Any}}},
			},
		}
		newPlan, err := irplan.Plan(irPlan, irplan.Options{})
		if err != nil {
			t.Fatalf("trial %d: irplan.Plan: %v", trial, err)
		}
		refPlan := &exec.Sort{
			Input: &exec.Project{
				Input: &exec.Scan{Filter: refFilter},
				Exprs: []exec.Named{{Name: "id", Expr: exec.Col("id", exec.KindAny)}},
			},
			By: []exec.Order{{Column: "id"}},
		}

		for _, st := range stores {
			got, err := exec.Run(context.Background(), st.snap, newPlan, exec.Options{Forgetful: true})
			if err != nil {
				t.Fatalf("trial %d (%s): Run: %v", trial, st.name, err)
			}
			want, err := exec.Run(context.Background(), st.snap, refPlan, exec.Options{Forgetful: true})
			if err != nil {
				t.Fatalf("trial %d (%s): ref Run: %v", trial, st.name, err)
			}
			if g, w := resultRows(got), resultRows(want); !slices.Equal(g, w) {
				t.Fatalf("trial %d (%s, size=%d mode=%d not=%v match=%v): got %d rows, want %d rows",
					trial, st.name, size, mode, not, withMatch, len(g), len(w))
			}
		}
	}
}
