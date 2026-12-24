package encode_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// legacyRowsOf mirrors columnar.rowsOfChecked so differential tests and
// benchmarks compare directly against the pre-change Maps() pipeline.
func legacyRowsOf(res *exec.Result, schema ir.Schema) []map[string]event.Value {
	if res == nil {
		return []map[string]event.Value{}
	}
	rows := make([]map[string]event.Value, res.Rows)
	for i := range rows {
		rows[i] = make(map[string]event.Value, len(res.Columns))
	}
	for c := range res.Columns {
		name := res.Columns[c].Name
		kind := ir.KindAny
		if name == ir.TimeColumn {
			kind = ir.KindTimestamp
		} else if col, ok := schema.Lookup(name); ok {
			kind = col.Type.Kind
		}
		for i := range rows {
			if v := res.Value(i, c); v.Kind != exec.KindAny || !res.Columns[c].Field {
				rows[i][name] = pipeline.RowValue(v, kind)
			}
		}
	}

	return rows
}

func legacyAppendAggregateJSON(dst []byte, table *exec.Result, opts encode.AggregateOptions) []byte {
	rows := legacyRowsOf(table, opts.Schema)
	start := min(max(opts.Start, 0), len(rows))
	end := min(max(opts.End, start), len(rows))
	page := rows[start:end]

	listed := make(map[string]struct{}, len(opts.Columns))
	for _, c := range opts.Columns {
		listed[c] = struct{}{}
	}
	others := map[string]struct{}{}
	for _, row := range page {
		for k := range row {
			if _, ok := listed[k]; !ok {
				others[k] = struct{}{}
			}
		}
	}
	extra := make([]string, 0, len(others))
	for k := range others {
		extra = append(extra, k)
	}
	encode.OrderColumns(extra)
	cols := append(append([]string{}, opts.Columns...), extra...)

	dst = append(dst, `{"type":"aggregate","columns":[`...)
	for i, c := range cols {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = variant.AppendJSONString(dst, []byte(c))
	}
	dst = append(dst, `],"rows":[`...)
	for i, row := range page {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '[')
		for j, c := range cols {
			if j > 0 {
				dst = append(dst, ',')
			}
			v, ok := row[c]
			if !ok {
				dst = append(dst, "null"...)

				continue
			}
			dst = legacyAppendValue(dst, v)
		}
		dst = append(dst, ']')
	}
	dst = append(dst, `],"total_rows":`...)
	dst = strconv.AppendInt(dst, int64(opts.Total), 10)
	dst = append(dst, `,"has_more":`...)
	dst = strconv.AppendBool(dst, opts.HasMore)

	return append(dst, '}')
}

func legacyAppendValue(dst []byte, v event.Value) []byte {
	switch v.Type() {
	case event.FieldTypeBool:
		return strconv.AppendBool(dst, v.AsBool())
	case event.FieldTypeInt:
		return strconv.AppendInt(dst, v.AsInt(), 10)
	case event.FieldTypeFloat:
		return variant.AppendJSONFloat(dst, v.AsFloat())
	case event.FieldTypeString:
		return variant.AppendJSONString(dst, []byte(v.AsString()))
	case event.FieldTypeTimestamp:
		dst = append(dst, '"')
		dst = v.AsTimestamp().UTC().AppendFormat(dst, time.RFC3339Nano)

		return append(dst, '"')
	case event.FieldTypeDuration:
		return strconv.AppendInt(dst, int64(v.AsDuration()), 10)
	case event.FieldTypeArray:
		dst = append(dst, '[')
		for i, e := range v.AsArray() {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = legacyAppendValue(dst, e)
		}

		return append(dst, ']')
	case event.FieldTypeObject:
		fields := v.AsObject()
		names := make([]string, 0, len(fields))
		for name := range fields {
			names = append(names, name)
		}
		sort.Strings(names)
		dst = append(dst, '{')
		for i, name := range names {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(variant.AppendJSONString(dst, []byte(name)), ':')
			dst = legacyAppendValue(dst, fields[name])
		}

		return append(dst, '}')
	}

	return append(dst, "null"...)
}

func legacyHistogramJSON(table *exec.Result, schema ir.Schema, opts encode.HistogramOptions) []byte {
	counts := map[int64]int64{}
	sum := int64(0)
	for _, row := range legacyRowsOf(table, schema) {
		t, ok := row["_time"]
		c, okc := row["count"]
		if !ok || !okc {
			continue
		}
		cnt, _ := c.TryAsInt()
		if ts, ok := t.TryAsTimestamp(); ok {
			counts[ts.UnixNano()] += cnt
		}
		sum += cnt
	}
	first := opts.Earliest.UnixNano()
	first -= first % int64(opts.Interval)
	if first > opts.Earliest.UnixNano() {
		first -= int64(opts.Interval)
	}
	buckets := make([]map[string]any, 0, 64)
	for t := time.Unix(0, first); t.Before(opts.Latest); t = t.Add(opts.Interval) {
		buckets = append(buckets, map[string]any{
			"time":  t.UTC().Format(time.RFC3339),
			"count": counts[t.UnixNano()],
		})
	}
	out, _ := json.Marshal(map[string]any{
		"interval": opts.Interval.String(),
		"buckets":  buckets,
		"total":    sum,
	})

	return out
}

func legacyFieldValuesJSON(fieldName string, table *exec.Result, schema ir.Schema) []byte {
	rows := legacyRowsOf(table, schema)
	values := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		var value any
		if v, ok := row[fieldName]; ok {
			value = v.Interface()
		}
		var count any
		if v, ok := row["count"]; ok {
			count = v.Interface()
		}
		values = append(values, map[string]any{"value": value, "count": count})
	}
	out, _ := json.Marshal(map[string]any{
		"field":  fieldName,
		"values": values,
	})

	return out
}

func makeVariantObject(pairs ...any) []byte {
	var b []byte
	var mark int
	b, mark = variant.BeginObject(b)
	for i := 0; i < len(pairs); i += 2 {
		b = variant.AppendKeyStr(b, pairs[i].(string))
		switch v := pairs[i+1].(type) {
		case nil:
			b = variant.AppendNull(b)
		case bool:
			b = variant.AppendBool(b, v)
		case int64:
			b = variant.AppendInt(b, v)
		case float64:
			b = variant.AppendFloat(b, v)
		case string:
			b = variant.AppendStr(b, v)
		case []byte:
			b = append(b, v...)
		}
	}

	return variant.End(b, mark)
}

func makeVariantArray(elems ...any) []byte {
	var b []byte
	var mark int
	b, mark = variant.BeginArray(b)
	for _, e := range elems {
		switch v := e.(type) {
		case nil:
			b = variant.AppendNull(b)
		case bool:
			b = variant.AppendBool(b, v)
		case int64:
			b = variant.AppendInt(b, v)
		case float64:
			b = variant.AppendFloat(b, v)
		case string:
			b = variant.AppendStr(b, v)
		case []byte:
			b = append(b, v...)
		}
	}

	return variant.End(b, mark)
}

func TestBufferPool(t *testing.T) {
	t.Parallel()
	b := encode.GetBuffer()
	if len(b.B) != 0 {
		t.Fatalf("expected empty buffer, got len=%d", len(b.B))
	}
	if cap(b.B) < 256<<10 {
		t.Fatalf("expected cap >= 256 KiB, got %d", cap(b.B))
	}
	b.B = append(b.B, "hello"...)
	encode.PutBuffer(b)

	// Nil put must be a safe no-op.
	encode.PutBuffer(nil)

	// Buffers exceeding 4 MiB must be discarded rather than pinned in the pool.
	big := &encode.Buffer{B: make([]byte, 0, (4<<20)+1)}
	encode.PutBuffer(big)
}

func TestOrderColumns(t *testing.T) {
	t.Parallel()
	cols := []string{"zeta", "host", "alpha", "_time", "_raw", "source", "index", "_source", "sourcetype", "_sourcetype", "beta"}
	encode.OrderColumns(cols)
	want := []string{"_time", "_raw", "index", "_source", "_sourcetype", "source", "sourcetype", "host", "alpha", "beta", "zeta"}
	for i := range want {
		if cols[i] != want[i] {
			t.Fatalf("cols[%d] = %q, want %q (full=%v)", i, cols[i], want[i], cols)
		}
	}
}

func TestAppendAggregateJSON_EdgeCases(t *testing.T) {
	t.Parallel()

	nestedObj := makeVariantObject(
		"a", int64(42),
		"b", makeVariantArray("x", true, nil, 1.5),
		"c", makeVariantObject("k", "v"),
	)
	emptyObj := makeVariantObject()
	emptyArr := makeVariantArray()

	schema := ir.ClosedSchema(
		ir.Column{Name: "_time", Type: ir.Timestamp},
		ir.Column{Name: "custom_ts", Type: ir.Timestamp},
		ir.Column{Name: "dur", Type: ir.Duration},
		ir.Column{Name: "cnt", Type: ir.Int},
		ir.Column{Name: "avg", Type: ir.Float},
		ir.Column{Name: "ok", Type: ir.Bool},
		ir.Column{Name: "msg", Type: ir.String},
		ir.Column{Name: "var_col", Type: ir.Any},
		ir.Column{Name: "mix", Type: ir.Any},
		ir.Column{Name: "all_null", Type: ir.Any},
	)

	table := &exec.Result{
		Rows: 6,
		Columns: []exec.Column{
			exec.NewColumn("_time", false, []exec.Value{
				{Kind: vec.KindInt, Int: 0},
				{Kind: vec.KindInt, Int: -1},
				{Kind: vec.KindInt, Int: 1_732_320_000_123_456_789},
				{Kind: vec.KindInt, Int: -62_135_596_800},
				{Kind: vec.KindInt, Int: math.MaxInt64},
				{Kind: vec.KindInt, Int: math.MinInt64},
			}),
			exec.NewColumn("custom_ts", false, []exec.Value{
				{Kind: vec.KindInt, Int: 1_700_000_000_000_000_000},
				{}, // null
				{Kind: vec.KindInt, Int: -1_000_000_001},
				{Kind: vec.KindInt, Int: 1},
				{},
				{Kind: vec.KindInt, Int: 500_000_000},
			}),
			exec.NewColumn("dur", false, []exec.Value{
				{Kind: vec.KindInt, Int: int64(5 * time.Second)},
				{Kind: vec.KindInt, Int: 0},
				{},
				{Kind: vec.KindInt, Int: -42},
				{Kind: vec.KindInt, Int: 123456789},
				{Kind: vec.KindInt, Int: 1},
			}),
			exec.NewColumn("cnt", false, []exec.Value{
				{Kind: vec.KindInt, Int: 0},
				{Kind: vec.KindInt, Int: -9999999999999},
				{Kind: vec.KindInt, Int: 42},
				{Kind: vec.KindInt, Int: math.MaxInt64},
				{Kind: vec.KindInt, Int: math.MinInt64},
				{Kind: vec.KindInt, Int: 7},
			}),
			exec.NewColumn("avg", false, []exec.Value{
				{Kind: vec.KindFloat, Float: 0},
				{Kind: vec.KindFloat, Float: math.Copysign(0, -1)},
				{Kind: vec.KindFloat, Float: math.NaN()},
				{Kind: vec.KindFloat, Float: math.Inf(1)},
				{Kind: vec.KindFloat, Float: math.Inf(-1)},
				{Kind: vec.KindFloat, Float: 1e-7},
			}),
			exec.NewColumn("ok", false, []exec.Value{
				{Kind: vec.KindBool, Bool: true},
				{Kind: vec.KindBool, Bool: false},
				{},
				{Kind: vec.KindBool, Bool: true},
				{Kind: vec.KindBool, Bool: false},
				{Kind: vec.KindBool, Bool: true},
			}),
			exec.NewColumn("msg", false, []exec.Value{
				{Kind: vec.KindString, Bytes: []byte("")},
				{Kind: vec.KindString, Bytes: []byte("plain ascii")},
				{Kind: vec.KindString, Bytes: []byte("quote\"slash\\nl\ncr\rtab\tctrl\x00\x01\x1f")},
				{Kind: vec.KindString, Bytes: []byte("utf8: 日本語 🚀")},
				{Kind: vec.KindString, Bytes: []byte{'b', 'a', 'd', 0xff, 0xfe, '!'}},
				{},
			}),
			exec.NewColumn("var_col", false, []exec.Value{
				{Kind: vec.KindVariant, Bytes: nestedObj},
				{Kind: vec.KindVariant, Bytes: emptyObj},
				{Kind: vec.KindVariant, Bytes: emptyArr},
				{},
				{Kind: vec.KindVariant, Bytes: []byte{0xff}}, // corrupt -> null
				{Kind: vec.KindVariant, Bytes: nestedObj},
			}),
			exec.NewColumn("mix", false, []exec.Value{
				{Kind: vec.KindBool, Bool: true},
				{Kind: vec.KindInt, Int: -7},
				{Kind: vec.KindFloat, Float: 3.14159},
				{Kind: vec.KindString, Bytes: []byte("mixed\nstr")},
				{Kind: vec.KindVariant, Bytes: nestedObj},
				{Kind: vec.KindNull},
			}),
			exec.NewColumn("all_null", false, []exec.Value{
				{}, {}, {}, {}, {}, {},
			}),
			exec.NewColumn("sparse_field", true, []exec.Value{
				{}, {}, {},
				{Kind: vec.KindString, Bytes: []byte("only-in-second-half")},
				{}, {},
			}),
			exec.NewColumn("host", false, []exec.Value{
				{Kind: vec.KindString, Bytes: []byte("h1")},
				{Kind: vec.KindString, Bytes: []byte("h2")},
				{Kind: vec.KindString, Bytes: []byte("h3")},
				{Kind: vec.KindString, Bytes: []byte("h4")},
				{Kind: vec.KindString, Bytes: []byte("h5")},
				{Kind: vec.KindString, Bytes: []byte("h6")},
			}),
		},
	}

	cases := []struct {
		name string
		opts encode.AggregateOptions
	}{
		{
			name: "full_closed_with_missing_fixed",
			opts: encode.AggregateOptions{
				Columns: []string{"cnt", "msg", "absent_col", "_time", "custom_ts", "dur", "avg", "ok", "var_col", "mix", "all_null"},
				Schema:  schema,
				Start:   0, End: 6, Total: 6, HasMore: false,
			},
		},
		{
			name: "open_first_half_excludes_sparse_field",
			opts: encode.AggregateOptions{
				Columns: []string{"cnt"},
				Schema:  schema,
				Start:   0, End: 3, Total: 6, HasMore: true,
			},
		},
		{
			name: "open_second_half_includes_sparse_field",
			opts: encode.AggregateOptions{
				Columns: []string{"cnt"},
				Schema:  schema,
				Start:   3, End: 6, Total: 6, HasMore: false,
			},
		},
		{
			name: "empty_page_offset_past_end",
			opts: encode.AggregateOptions{
				Columns: []string{"cnt", "msg"},
				Schema:  schema,
				Start:   6, End: 6, Total: 6, HasMore: false,
			},
		},
		{
			name: "clamped_bounds",
			opts: encode.AggregateOptions{
				Columns: nil,
				Schema:  schema,
				Start:   -5, End: 100, Total: 6, HasMore: false,
			},
		},
	}

	rows := legacyRowsOf(table, schema)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := legacyAppendAggregateJSON(nil, table, tc.opts)
			gotCol := encode.AppendAggregateJSON(nil, table, tc.opts)
			if !bytes.Equal(gotCol, want) {
				t.Fatalf("columnar mismatch:\ngot:  %s\nwant: %s", gotCol, want)
			}
			gotRows := encode.AppendAggregateRowsJSON(nil, rows, tc.opts)
			if !bytes.Equal(gotRows, want) {
				t.Fatalf("rows fallback mismatch:\ngot:  %s\nwant: %s", gotRows, want)
			}
			var decoded map[string]any
			if err := json.Unmarshal(gotCol, &decoded); err != nil {
				t.Fatalf("invalid JSON: %v\n%s", err, gotCol)
			}
		})
	}
}

func TestAppendAggregateJSON_WideSchemaAndNilTable(t *testing.T) {
	t.Parallel()
	const numCols = 48
	cols := make([]exec.Column, numCols)
	fixed := make([]string, 0, numCols)
	for c := range numCols {
		name := fmt.Sprintf("col_%02d", c)
		if c < 40 {
			fixed = append(fixed, name)
		}
		vals := make([]exec.Value, 5)
		for r := range vals {
			if c%2 == 0 {
				vals[r] = exec.Value{Kind: vec.KindInt, Int: int64(r*100 + c)}
			} else {
				vals[r] = exec.Value{Kind: vec.KindString, Bytes: fmt.Appendf(nil, "v_%d_%d", r, c)}
			}
		}
		cols[c] = exec.NewColumn(name, false, vals)
	}
	table := &exec.Result{Columns: cols, Rows: 5}
	opts := encode.AggregateOptions{
		Columns: fixed,
		Start:   1,
		End:     4,
		Total:   5,
		HasMore: true,
	}
	want := legacyAppendAggregateJSON(nil, table, opts)
	got := encode.AppendAggregateJSON(nil, table, opts)
	if !bytes.Equal(got, want) {
		t.Fatalf("wide schema mismatch:\ngot:  %s\nwant: %s", got, want)
	}

	nilGot := encode.AppendAggregateJSON(nil, nil, encode.AggregateOptions{Columns: []string{"a"}, Total: 0})
	nilWant := `{"type":"aggregate","columns":["a"],"rows":[],"total_rows":0,"has_more":false}`
	if string(nilGot) != nilWant {
		t.Fatalf("nil table = %s, want %s", nilGot, nilWant)
	}
}

func TestAppendHistogramJSON_Parity(t *testing.T) {
	t.Parallel()
	schema := ir.ClosedSchema(
		ir.Column{Name: "_time", Type: ir.Timestamp},
		ir.Column{Name: "count", Type: ir.Int},
	)

	cases := []struct {
		name  string
		opts  encode.HistogramOptions
		table *exec.Result
	}{
		{
			name: "standard_aligned",
			opts: encode.HistogramOptions{
				Interval: 5 * time.Minute,
				Earliest: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC),
				Latest:   time.Date(2026, 5, 1, 13, 0, 0, 0, time.UTC),
			},
			table: &exec.Result{
				Rows: 3,
				Columns: []exec.Column{
					exec.NewColumn("_time", false, []exec.Value{
						{Kind: vec.KindInt, Int: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano()},
						{Kind: vec.KindInt, Int: time.Date(2026, 5, 1, 12, 15, 0, 0, time.UTC).UnixNano()},
						{Kind: vec.KindInt, Int: time.Date(2026, 5, 1, 12, 15, 0, 0, time.UTC).UnixNano()}, // duplicate bucket
					}),
					exec.NewColumn("count", false, []exec.Value{
						{Kind: vec.KindInt, Int: 10},
						{Kind: vec.KindInt, Int: 25},
						{Kind: vec.KindInt, Int: 5},
					}),
				},
			},
		},
		{
			name: "pre_epoch_unaligned_and_out_of_range",
			opts: encode.HistogramOptions{
				Interval: time.Minute,
				Earliest: time.Unix(-90, 0).UTC(),
				Latest:   time.Unix(90, 0).UTC(),
			},
			table: &exec.Result{
				Rows: 3,
				Columns: []exec.Column{
					exec.NewColumn("_time", false, []exec.Value{
						{Kind: vec.KindInt, Int: time.Unix(-120, 0).UTC().UnixNano()},
						{Kind: vec.KindInt, Int: time.Unix(0, 0).UTC().UnixNano()},
						{Kind: vec.KindInt, Int: time.Unix(600, 0).UTC().UnixNano()}, // outside range, still in total
					}),
					exec.NewColumn("count", false, []exec.Value{
						{Kind: vec.KindInt, Int: 4},
						{Kind: vec.KindInt, Int: 7},
						{Kind: vec.KindInt, Int: 3},
					}),
				},
			},
		},
		{
			name: "many_buckets_over_stack_cap_and_nullable",
			opts: encode.HistogramOptions{
				Interval: time.Second,
				Earliest: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
				Latest:   time.Date(2026, 1, 1, 0, 3, 20, 0, time.UTC), // 200 buckets
			},
			table: &exec.Result{
				Rows: 3,
				Columns: []exec.Column{
					exec.NewColumn("_time", false, []exec.Value{
						{Kind: vec.KindInt, Int: time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC).UnixNano()},
						{}, // null
						{Kind: vec.KindInt, Int: time.Date(2026, 1, 1, 0, 3, 19, 0, time.UTC).UnixNano()},
					}),
					exec.NewColumn("count", false, []exec.Value{
						{Kind: vec.KindInt, Int: 2},
						{Kind: vec.KindInt, Int: 9},
						{Kind: vec.KindInt, Int: 11},
					}),
				},
			},
		},
		{
			name: "empty_result",
			opts: encode.HistogramOptions{
				Interval: time.Minute,
				Earliest: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
				Latest:   time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC),
			},
			table: &exec.Result{Rows: 0},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := legacyHistogramJSON(tc.table, schema, tc.opts)
			gotCol := encode.AppendHistogramJSON(nil, tc.table, tc.opts)
			if !bytes.Equal(gotCol, want) {
				t.Fatalf("columnar mismatch:\ngot:  %s\nwant: %s", gotCol, want)
			}
			gotRows := encode.AppendHistogramRowsJSON(nil, legacyRowsOf(tc.table, schema), tc.opts)
			if !bytes.Equal(gotRows, want) {
				t.Fatalf("rows mismatch:\ngot:  %s\nwant: %s", gotRows, want)
			}
		})
	}
}

func TestAppendFieldValuesJSON_Parity(t *testing.T) {
	t.Parallel()
	nested := makeVariantObject("parent", makeVariantObject("uri", "at://1"))
	cases := []struct {
		name      string
		fieldName string
		schema    ir.Schema
		table     *exec.Result
	}{
		{
			name:      "string_values",
			fieldName: "host",
			schema:    ir.ClosedSchema(ir.Column{Name: "host", Type: ir.String}, ir.Column{Name: "count", Type: ir.Int}),
			table: &exec.Result{
				Rows: 2,
				Columns: []exec.Column{
					exec.NewColumn("host", false, []exec.Value{
						{Kind: vec.KindString, Bytes: []byte("web-1")},
						{Kind: vec.KindString, Bytes: []byte("web-2")},
					}),
					exec.NewColumn("count", false, []exec.Value{
						{Kind: vec.KindInt, Int: 42},
						{Kind: vec.KindInt, Int: 17},
					}),
				},
			},
		},
		{
			name:      "timestamp_values",
			fieldName: "_time",
			schema:    ir.ClosedSchema(ir.Column{Name: "_time", Type: ir.Timestamp}, ir.Column{Name: "count", Type: ir.Int}),
			table: &exec.Result{
				Rows: 2,
				Columns: []exec.Column{
					exec.NewColumn("_time", false, []exec.Value{
						{Kind: vec.KindInt, Int: 1_700_000_000_500_000_000},
						{Kind: vec.KindInt, Int: 0},
					}),
					exec.NewColumn("count", false, []exec.Value{
						{Kind: vec.KindInt, Int: 5},
						{Kind: vec.KindInt, Int: 1},
					}),
				},
			},
		},
		{
			name:      "nested_variant_values",
			fieldName: "reply",
			schema:    ir.ClosedSchema(ir.Column{Name: "reply", Type: ir.Any}, ir.Column{Name: "count", Type: ir.Int}),
			table: &exec.Result{
				Rows: 2,
				Columns: []exec.Column{
					exec.NewColumn("reply", false, []exec.Value{
						{Kind: vec.KindVariant, Bytes: nested},
						{Kind: vec.KindVariant, Bytes: makeVariantObject()},
					}),
					exec.NewColumn("count", false, []exec.Value{
						{Kind: vec.KindInt, Int: 2},
						{Kind: vec.KindInt, Int: 1},
					}),
				},
			},
		},
		{
			name:      "field_named_count",
			fieldName: "count",
			schema:    ir.ClosedSchema(ir.Column{Name: "count", Type: ir.Int}),
			table: &exec.Result{
				Rows: 2,
				Columns: []exec.Column{
					exec.NewColumn("count", false, []exec.Value{
						{Kind: vec.KindInt, Int: 10},
						{Kind: vec.KindInt, Int: 20},
					}),
				},
			},
		},
		{
			name:      "empty_values",
			fieldName: "missing",
			schema:    ir.ClosedSchema(),
			table:     &exec.Result{Rows: 0},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := legacyFieldValuesJSON(tc.fieldName, tc.table, tc.schema)
			gotCol := encode.AppendFieldValuesJSON(nil, tc.fieldName, tc.table, tc.schema)
			if !bytes.Equal(gotCol, want) {
				t.Fatalf("columnar mismatch:\ngot:  %s\nwant: %s", gotCol, want)
			}
			gotRows := encode.AppendFieldValuesRowsJSON(nil, tc.fieldName, legacyRowsOf(tc.table, tc.schema))
			if !bytes.Equal(gotRows, want) {
				t.Fatalf("rows mismatch:\ngot:  %s\nwant: %s", gotRows, want)
			}
		})
	}
}

// FuzzAppendAggregateJSON generates arbitrary typed, nullable, KindAny,
// KindVariant, timestamp, edge-float, and control-char string tables and
// verifies byte-for-byte parity against the legacy Maps() serializer across
// arbitrary page slices.
func FuzzAppendAggregateJSON(f *testing.F) {
	f.Add(uint64(1), uint8(12), uint8(6), 0, 12)
	f.Add(uint64(42), uint8(25), uint8(8), 5, 15)
	f.Add(uint64(99), uint8(10), uint8(10), 10, 10)
	f.Add(uint64(12345), uint8(40), uint8(35), 3, 20)

	f.Fuzz(func(t *testing.T, seed uint64, rawRows, rawCols uint8, start, end int) {
		rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
		numRows := int(rawRows % 32)
		numCols := 1 + int(rawCols%12)

		var schemaCols []ir.Column
		var fixed []string
		execCols := make([]exec.Column, numCols)

		edgeFloats := []float64{0, math.Copysign(0, -1), math.NaN(), math.Inf(1), math.Inf(-1), 1e-7, 1e21, -3.5, 42.125}
		edgeStrings := [][]byte{
			{},
			[]byte("simple"),
			[]byte(`a"b\c`),
			[]byte("ctrl:\x00\x07\n\r\t\x1f"),
			[]byte("utf8: Ω≈ç√∫˜µ≤≥÷ 🚀"),
			{'b', 'a', 'd', 0xff, 'x'},
		}
		edgeTimes := []int64{0, -1, 1, -1_000_000_000, 1_732_320_000_123_456_789, math.MinInt64, math.MaxInt64}

		for c := range numCols {
			var name string
			switch c {
			case 0:
				name = "_time"
			case 1:
				name = "host"
			default:
				name = fmt.Sprintf("c%d", c)
			}
			colKindChoice := rng.IntN(8)
			field := rng.IntN(4) == 0
			var irType ir.Type
			switch {
			case name == "_time" || colKindChoice == 0:
				irType = ir.Timestamp
			case colKindChoice == 1:
				irType = ir.Duration
			case colKindChoice == 2:
				irType = ir.Int
			case colKindChoice == 3:
				irType = ir.Float
			case colKindChoice == 4:
				irType = ir.Bool
			case colKindChoice == 5:
				irType = ir.String
			default:
				irType = ir.Any
			}
			schemaCols = append(schemaCols, ir.Column{Name: name, Type: irType})
			if rng.IntN(2) == 0 {
				fixed = append(fixed, name)
			}

			vals := make([]exec.Value, numRows)
			for r := range numRows {
				if rng.IntN(5) == 0 {
					vals[r] = exec.Value{} // KindAny missing/null

					continue
				}
				valKind := colKindChoice
				if colKindChoice >= 6 { // KindAny mixed column
					valKind = rng.IntN(8)
				}
				switch valKind {
				case 0: // timestamp int
					vals[r] = exec.Value{Kind: vec.KindInt, Int: edgeTimes[rng.IntN(len(edgeTimes))]}
				case 1, 2: // int / duration
					vals[r] = exec.Value{Kind: vec.KindInt, Int: int64(rng.IntN(2000)) - 1000}
				case 3: // float
					vals[r] = exec.Value{Kind: vec.KindFloat, Float: edgeFloats[rng.IntN(len(edgeFloats))]}
				case 4: // bool
					vals[r] = exec.Value{Kind: vec.KindBool, Bool: rng.IntN(2) == 1}
				case 5: // string
					vals[r] = exec.Value{Kind: vec.KindString, Bytes: edgeStrings[rng.IntN(len(edgeStrings))]}
				case 6: // variant with sorted keys
					obj := makeVariantObject(
						"a", int64(rng.IntN(100)),
						"b", makeVariantArray(rng.IntN(2) == 1, nil, "s"),
					)
					vals[r] = exec.Value{Kind: vec.KindVariant, Bytes: obj}
				default:
					vals[r] = exec.Value{Kind: vec.KindNull}
				}
			}
			execCols[c] = exec.NewColumn(name, field, vals)
		}

		table := &exec.Result{Columns: execCols, Rows: numRows}
		schema := ir.OpenSchema(schemaCols...)
		s := 0
		if numRows > 0 {
			s = ((start % (numRows + 2)) + (numRows + 2)) % (numRows + 2)
		}
		e := s
		if numRows > 0 {
			e = s + (((end % (numRows + 2)) + (numRows + 2)) % (numRows + 2))
		}
		if e > numRows {
			e = numRows
		}
		opts := encode.AggregateOptions{
			Columns: fixed,
			Schema:  schema,
			Start:   s,
			End:     e,
			Total:   numRows,
			HasMore: e < numRows,
		}

		want := legacyAppendAggregateJSON(nil, table, opts)
		gotCol := encode.AppendAggregateJSON(nil, table, opts)
		if !bytes.Equal(gotCol, want) {
			t.Fatalf("seed=%d start=%d end=%d columnar mismatch:\ngot:  %s\nwant: %s", seed, s, e, gotCol, want)
		}
		gotRows := encode.AppendAggregateRowsJSON(nil, legacyRowsOf(table, schema), opts)
		if !bytes.Equal(gotRows, want) {
			t.Fatalf("seed=%d start=%d end=%d rows mismatch:\ngot:  %s\nwant: %s", seed, s, e, gotRows, want)
		}
	})
}

func TestZeroAllocsInSteadyState(t *testing.T) {
	table, schema, fixed := buildMixedTable(1000)
	opts := encode.AggregateOptions{
		Columns: fixed,
		Schema:  schema,
		Start:   0,
		End:     1000,
		Total:   1000,
		HasMore: false,
	}
	buf := make([]byte, 0, 512<<10)
	allocs := testing.AllocsPerRun(50, func() {
		buf = encode.AppendAggregateJSON(buf[:0], table, opts)
	})
	if allocs != 0 {
		t.Fatalf("AppendAggregateJSON allocs = %v, want 0", allocs)
	}

	histTable := &exec.Result{
		Rows: 60,
		Columns: []exec.Column{
			exec.NewColumn("_time", false, func() []exec.Value {
				base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
				vs := make([]exec.Value, 60)
				for i := range vs {
					vs[i] = exec.Value{Kind: vec.KindInt, Int: base.Add(time.Duration(i) * time.Minute).UnixNano()}
				}

				return vs
			}()),
			exec.NewColumn("count", false, func() []exec.Value {
				vs := make([]exec.Value, 60)
				for i := range vs {
					vs[i] = exec.Value{Kind: vec.KindInt, Int: int64(i + 1)}
				}

				return vs
			}()),
		},
	}
	hOpts := encode.HistogramOptions{
		Interval: time.Minute,
		Earliest: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC),
		Latest:   time.Date(2026, 5, 1, 13, 0, 0, 0, time.UTC),
	}
	hAllocs := testing.AllocsPerRun(50, func() {
		buf = encode.AppendHistogramJSON(buf[:0], histTable, hOpts)
	})
	if hAllocs > 1 {
		// interval.String() may allocate 1 tiny string; verify zero map/slice allocs.
		t.Fatalf("AppendHistogramJSON allocs = %v, want <= 1", hAllocs)
	}

	fvTable, fvSchema := buildFieldValuesTable(100)
	fvAllocs := testing.AllocsPerRun(50, func() {
		buf = encode.AppendFieldValuesJSON(buf[:0], "did", fvTable, fvSchema)
	})
	if fvAllocs != 0 {
		t.Fatalf("AppendFieldValuesJSON allocs = %v, want 0", fvAllocs)
	}
}

func buildMixedTable(rows int) (*exec.Result, ir.Schema, []string) {
	baseTS := time.Date(2024, 11, 23, 0, 0, 0, 0, time.UTC).UnixNano()
	times := make([]exec.Value, rows)
	dids := make([]exec.Value, rows)
	hosts := make([]exec.Value, rows)
	cnts := make([]exec.Value, rows)
	avgs := make([]exec.Value, rows)
	oks := make([]exec.Value, rows)
	tags := make([]exec.Value, rows)
	mixed := make([]exec.Value, rows)

	tagA := makeVariantArray("prod", "eu-north-1")
	tagB := makeVariantObject("env", "prod", "tier", int64(1))

	for i := range rows {
		times[i] = exec.Value{Kind: vec.KindInt, Int: baseTS + int64(i)*int64(time.Millisecond)}
		dids[i] = exec.Value{Kind: vec.KindString, Bytes: fmt.Appendf(nil, "did:plc:%024x", i)}
		hosts[i] = exec.Value{Kind: vec.KindString, Bytes: fmt.Appendf(nil, "node-%04d.lynxdb.internal", i%512)}
		cnts[i] = exec.Value{Kind: vec.KindInt, Int: int64(1000000 - i)}
		avgs[i] = exec.Value{Kind: vec.KindFloat, Float: float64(i%1000) * 0.125}
		oks[i] = exec.Value{Kind: vec.KindBool, Bool: i%3 != 0}
		if i%2 == 0 {
			tags[i] = exec.Value{Kind: vec.KindVariant, Bytes: tagA}
		} else {
			tags[i] = exec.Value{Kind: vec.KindVariant, Bytes: tagB}
		}
		switch i % 4 {
		case 0:
			mixed[i] = exec.Value{Kind: vec.KindInt, Int: int64(i)}
		case 1:
			mixed[i] = exec.Value{Kind: vec.KindString, Bytes: []byte("status-ok")}
		case 2:
			mixed[i] = exec.Value{Kind: vec.KindFloat, Float: 2.5}
		default:
			mixed[i] = exec.Value{}
		}
	}

	cols := []exec.Column{
		exec.NewColumn("_time", false, times),
		exec.NewColumn("did", false, dids),
		exec.NewColumn("host", false, hosts),
		exec.NewColumn("cnt", false, cnts),
		exec.NewColumn("avg_latency", false, avgs),
		exec.NewColumn("ok", false, oks),
		exec.NewColumn("tags", false, tags),
		exec.NewColumn("mixed", false, mixed),
	}
	fixed := []string{"_time", "did", "host", "cnt", "avg_latency", "ok", "tags", "mixed"}
	schema := ir.ClosedSchema(
		ir.Column{Name: "_time", Type: ir.Timestamp},
		ir.Column{Name: "did", Type: ir.String},
		ir.Column{Name: "host", Type: ir.String},
		ir.Column{Name: "cnt", Type: ir.Int},
		ir.Column{Name: "avg_latency", Type: ir.Float},
		ir.Column{Name: "ok", Type: ir.Bool},
		ir.Column{Name: "tags", Type: ir.Any},
		ir.Column{Name: "mixed", Type: ir.Any},
	)

	return &exec.Result{Columns: cols, Rows: rows}, schema, fixed
}

func buildBlueskyDidCountTable(rows int) (*exec.Result, ir.Schema, []string) {
	dids := make([]exec.Value, rows)
	cnts := make([]exec.Value, rows)
	for i := range rows {
		dids[i] = exec.Value{Kind: vec.KindString, Bytes: fmt.Appendf(nil, "did:plc:%024x", i)}
		cnts[i] = exec.Value{Kind: vec.KindInt, Int: int64(rows - i)}
	}
	cols := []exec.Column{
		exec.NewColumn("did", false, dids),
		exec.NewColumn("cnt", false, cnts),
	}
	fixed := []string{"did", "cnt"}
	schema := ir.ClosedSchema(
		ir.Column{Name: "did", Type: ir.String},
		ir.Column{Name: "cnt", Type: ir.Int},
	)

	return &exec.Result{Columns: cols, Rows: rows}, schema, fixed
}

func buildFieldValuesTable(rows int) (*exec.Result, ir.Schema) {
	dids := make([]exec.Value, rows)
	cnts := make([]exec.Value, rows)
	for i := range rows {
		dids[i] = exec.Value{Kind: vec.KindString, Bytes: fmt.Appendf(nil, "did:plc:%024x", i)}
		cnts[i] = exec.Value{Kind: vec.KindInt, Int: int64(rows - i)}
	}
	schema := ir.ClosedSchema(
		ir.Column{Name: "did", Type: ir.String},
		ir.Column{Name: "count", Type: ir.Int},
	)

	return &exec.Result{
		Rows: rows,
		Columns: []exec.Column{
			exec.NewColumn("did", false, dids),
			exec.NewColumn("count", false, cnts),
		},
	}, schema
}

func BenchmarkAggregateJSON_ZeroMap(b *testing.B) {
	cases := []struct {
		name  string
		rows  int
		start int
		end   int
		two   bool
	}{
		{"10K_x_8cols_full", 10_000, 0, 10_000, false},
		{"100K_x_8cols_full", 100_000, 0, 100_000, false},
		{"100K_x_8cols_page1000", 100_000, 0, 1_000, false},
		{"100K_did_cnt_page1000", 100_000, 0, 1_000, true},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var table *exec.Result
			var schema ir.Schema
			var fixed []string
			if tc.two {
				table, schema, fixed = buildBlueskyDidCountTable(tc.rows)
			} else {
				table, schema, fixed = buildMixedTable(tc.rows)
			}
			opts := encode.AggregateOptions{
				Columns: fixed,
				Schema:  schema,
				Start:   tc.start,
				End:     tc.end,
				Total:   tc.rows,
				HasMore: tc.end < tc.rows,
			}
			sample := encode.AppendAggregateJSON(nil, table, opts)
			b.SetBytes(int64(len(sample)))
			b.ReportAllocs()

			for b.Loop() {
				buf := encode.GetBuffer()
				buf.B = encode.AppendAggregateJSON(buf.B, table, opts)
				encode.PutBuffer(buf)
			}
		})
	}
}

func BenchmarkAggregateJSON_LegacyMaps(b *testing.B) {
	cases := []struct {
		name  string
		rows  int
		start int
		end   int
		two   bool
	}{
		{"10K_x_8cols_full", 10_000, 0, 10_000, false},
		{"100K_x_8cols_full", 100_000, 0, 100_000, false},
		{"100K_x_8cols_page1000", 100_000, 0, 1_000, false},
		{"100K_did_cnt_page1000", 100_000, 0, 1_000, true},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var table *exec.Result
			var schema ir.Schema
			var fixed []string
			if tc.two {
				table, schema, fixed = buildBlueskyDidCountTable(tc.rows)
			} else {
				table, schema, fixed = buildMixedTable(tc.rows)
			}
			opts := encode.AggregateOptions{
				Columns: fixed,
				Schema:  schema,
				Start:   tc.start,
				End:     tc.end,
				Total:   tc.rows,
				HasMore: tc.end < tc.rows,
			}
			sample := legacyAppendAggregateJSON(nil, table, opts)
			b.SetBytes(int64(len(sample)))
			b.ReportAllocs()

			for b.Loop() {
				_ = legacyAppendAggregateJSON(nil, table, opts)
			}
		})
	}
}

func BenchmarkHistogramJSON_ZeroMap(b *testing.B) {
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	const buckets = 60
	times := make([]exec.Value, buckets)
	cnts := make([]exec.Value, buckets)
	for i := range buckets {
		times[i] = exec.Value{Kind: vec.KindInt, Int: base.Add(time.Duration(i) * time.Minute).UnixNano()}
		cnts[i] = exec.Value{Kind: vec.KindInt, Int: int64(1000 + i*17)}
	}
	table := &exec.Result{
		Rows: buckets,
		Columns: []exec.Column{
			exec.NewColumn("_time", false, times),
			exec.NewColumn("count", false, cnts),
		},
	}
	opts := encode.HistogramOptions{
		Interval: time.Minute,
		Earliest: base,
		Latest:   base.Add(time.Hour),
	}
	sample := encode.AppendHistogramJSON(nil, table, opts)
	b.SetBytes(int64(len(sample)))
	b.ReportAllocs()
	for b.Loop() {
		buf := encode.GetBuffer()
		buf.B = encode.AppendHistogramJSON(buf.B, table, opts)
		encode.PutBuffer(buf)
	}
}

func BenchmarkHistogramJSON_LegacyMaps(b *testing.B) {
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	const buckets = 60
	times := make([]exec.Value, buckets)
	cnts := make([]exec.Value, buckets)
	for i := range buckets {
		times[i] = exec.Value{Kind: vec.KindInt, Int: base.Add(time.Duration(i) * time.Minute).UnixNano()}
		cnts[i] = exec.Value{Kind: vec.KindInt, Int: int64(1000 + i*17)}
	}
	table := &exec.Result{
		Rows: buckets,
		Columns: []exec.Column{
			exec.NewColumn("_time", false, times),
			exec.NewColumn("count", false, cnts),
		},
	}
	schema := ir.ClosedSchema(
		ir.Column{Name: "_time", Type: ir.Timestamp},
		ir.Column{Name: "count", Type: ir.Int},
	)
	opts := encode.HistogramOptions{
		Interval: time.Minute,
		Earliest: base,
		Latest:   base.Add(time.Hour),
	}
	sample := legacyHistogramJSON(table, schema, opts)
	b.SetBytes(int64(len(sample)))
	b.ReportAllocs()
	for b.Loop() {
		_ = legacyHistogramJSON(table, schema, opts)
	}
}

func BenchmarkFieldValuesJSON_ZeroMap(b *testing.B) {
	table, schema := buildFieldValuesTable(100)
	sample := encode.AppendFieldValuesJSON(nil, "did", table, schema)
	b.SetBytes(int64(len(sample)))
	b.ReportAllocs()
	for b.Loop() {
		buf := encode.GetBuffer()
		buf.B = encode.AppendFieldValuesJSON(buf.B, "did", table, schema)
		encode.PutBuffer(buf)
	}
}

func BenchmarkFieldValuesJSON_LegacyMaps(b *testing.B) {
	table, schema := buildFieldValuesTable(100)
	sample := legacyFieldValuesJSON("did", table, schema)
	b.SetBytes(int64(len(sample)))
	b.ReportAllocs()
	for b.Loop() {
		_ = legacyFieldValuesJSON("did", table, schema)
	}
}
