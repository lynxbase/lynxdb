package columnar

import (
	"context"
	"slices"
	"sort"
	"strconv"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// NewTableResult wraps an exec.Result table and schema as a columnar Result
// without materializing row maps. Used by catalog probes such as SHOW TABLES.
func NewTableResult(table *exec.Result, schema ir.Schema, columns []string) *Result {
	total := 0
	if table != nil {
		total = table.Rows
	}
	return &Result{
		Columns:  columns,
		Columnar: true,
		total:    total,
		table:    table,
		schema:   schema,
	}
}

// Len returns the number of rows.
func (r *Result) Len() int {
	if r.table != nil {
		return r.table.Rows
	}

	return len(r.rows)
}

// Table returns the columnar executor table and plan schema without
// materializing row maps. The returned table is nil when the result came from
// the row pipeline.
func (r *Result) Table() (*exec.Result, ir.Schema) {
	return r.table, r.schema
}

// PageBatch returns a columnar view of a page, transposing only the requested
// rows when the plan used the row pipeline.
func (r *Result) PageBatch(start, end int) (*exec.Result, ir.Schema) {
	if r.table != nil {
		return r.table.Slice(start, end), r.schema
	}
	var scratch []byte
	return pipelineBatchToResult(pipeline.BatchFromRows(r.rows[start:end]), r.schema, &scratch)
}

// RowsSlice returns the row-pipeline slice without triggering lazy row-map
// materialization from a columnar table.
func (r *Result) RowsSlice() []map[string]event.Value {
	return r.rows
}

// RetainedBytes returns the approximate heap bytes held by the result's
// columns and materialized row maps.
func (r *Result) RetainedBytes() int64 {
	if r == nil {
		return 0
	}
	var n int64
	if r.table != nil {
		n += r.table.RetainedBytes()
	}
	if r.rowBytes > 0 {
		n += r.rowBytes
	} else if r.rows != nil {
		n += pipeline.RowsBytes(r.rows)
	}

	return n
}

// Stats reports what the columnar executor read to produce the rows; ok is
// true when the columnar executor ran the plan's scans.
func (r *Result) Stats() (stats exec.Stats, ok bool) {
	if r.table != nil {
		return r.table.Stats, true
	}
	if r.stats != nil {
		return *r.stats, true
	}

	return exec.Stats{}, false
}

// Maps returns the rows as maps of their fields; a row has no entry for a
// field it does not hold.
func (r *Result) Maps() []map[string]event.Value {
	rows, _ := r.MapsContext(context.Background())
	return rows
}

// MapsContext materializes rows like Maps but discards partial work on cancellation.
func (r *Result) MapsContext(ctx context.Context) ([]map[string]event.Value, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.rows == nil && r.table != nil {
		rows, err := rowsOfChecked(ctx, r.table, r.schema, nil)
		if err != nil {
			return nil, err
		}
		r.rows = rows
	}
	if r.rows == nil {
		r.rows = []map[string]event.Value{}
	}

	return r.rows, nil
}

// Values returns the values of the field name in the order of the rows,
// the zero value where a row does not hold it, as the rows of Maps hold
// them, without a map for each row.
func (r *Result) Values(name string) []event.Value {
	values, _ := r.values(context.Background(), name)
	return values
}

func (r *Result) values(ctx context.Context, name string) ([]event.Value, error) {
	t := r.table
	if r.rows != nil || t == nil {
		rows := r.Maps()
		out := make([]event.Value, len(rows))
		for i, row := range rows {
			if i&4095 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			out[i] = row[name]
		}

		return out, nil
	}
	out := make([]event.Value, t.Rows)
	kind := kindOf(r.schema, name)
	for c := range t.Columns {
		if t.Columns[c].Name != name {
			continue
		}
		for i := range out {
			if i&4095 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if v := t.Value(i, c); v.Kind != exec.KindAny || !t.Columns[c].Field {
				out[i] = pipeline.RowValue(v, kind)
			}
		}
	}

	return out, nil
}

// AppendJSON appends row i as a JSON object: the columns the plan fixes in
// their order, any others in the order of their names, a time as text in
// the layout of RFC 3339, and no member for a field the row does not hold.
func (r *Result) AppendJSON(dst []byte, i int) []byte {
	dst = append(dst, '{')
	first := len(dst)
	if r.table != nil {
		for c := range r.table.Columns {
			name := r.table.Columns[c].Name
			col, listed := r.schema.Lookup(name)
			v := r.table.Value(i, c)
			if v.Kind == exec.KindAny && r.table.Columns[c].Field {
				continue
			}
			if len(dst) > first {
				dst = append(dst, ',')
			}
			dst = append(variant.AppendJSONString(dst, []byte(name)), ':')
			switch at := name == ir.TimeColumn || (listed && col.Type.Kind == ir.KindTimestamp); {
			case v.IsNull():
				dst = append(dst, "null"...)
			case at && v.Kind == vec.KindInt:
				dst = appendTime(dst, v.Int)
			case v.Kind == vec.KindBool:
				dst = strconv.AppendBool(dst, v.Bool)
			case v.Kind == vec.KindInt:
				dst = strconv.AppendInt(dst, v.Int, 10)
			case v.Kind == vec.KindFloat:
				dst = variant.AppendJSONFloat(dst, v.Float)
			case v.Kind == vec.KindString:
				dst = variant.AppendJSONString(dst, v.Bytes)
			default:
				if text, err := variant.AppendJSON(dst, v.Bytes); err == nil {
					dst = text
				} else {
					dst = append(dst, "null"...)
				}
			}
		}

		return append(dst, '}')
	}
	row := r.rows[i]
	member := func(name string) {
		if len(dst) > first {
			dst = append(dst, ',')
		}
		dst = appendValue(append(variant.AppendJSONString(dst, []byte(name)), ':'), row[name])
	}
	listed := 0
	for _, name := range r.Columns {
		if _, ok := row[name]; ok {
			member(name)
			listed++
		}
	}
	if listed == len(row) {
		return append(dst, '}')
	}
	others := make([]string, 0, len(row)-listed)
	for name := range row {
		if !slices.Contains(r.Columns, name) {
			others = append(others, name)
		}
	}
	sort.Strings(others)
	for _, name := range others {
		member(name)
	}

	return append(dst, '}')
}

// appendTime appends a time as quoted text in the layout of RFC 3339 with
// the fraction of its second, in UTC.
func appendTime(dst []byte, nanos int64) []byte {
	return append(timestamp.AppendRFC3339(append(dst, '"'), nanos), '"')
}

// appendValue appends a value of a row as JSON; a duration is its
// nanoseconds.
func appendValue(dst []byte, v event.Value) []byte {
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
		return appendTime(dst, v.AsTimestamp().UnixNano())
	case event.FieldTypeDuration:
		return strconv.AppendInt(dst, int64(v.AsDuration()), 10)
	case event.FieldTypeArray:
		dst = append(dst, '[')
		for i, e := range v.AsArray() {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendValue(dst, e)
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
			dst = appendValue(append(variant.AppendJSONString(dst, []byte(name)), ':'), fields[name])
		}

		return append(dst, '}')
	}

	return append(dst, "null"...)
}
