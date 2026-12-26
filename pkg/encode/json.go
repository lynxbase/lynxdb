package encode

import (
	"slices"
	"strconv"
	"time"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// AggregateOptions controls paging and schema resolution for aggregate JSON
// output.
type AggregateOptions struct {
	Columns []string
	Schema  ir.Schema
	Start   int
	End     int
	Total   int
	HasMore bool
}

// HistogramOptions defines the time window and bucket width for histogram JSON
// output.
type HistogramOptions struct {
	Interval time.Duration
	Earliest time.Time
	Latest   time.Time
}

// cellMode encodes the fast-path dispatch state of one resolved output column
// so the row loop branches once per cell without inspecting schema or nullability
// metadata repeatedly.
type cellMode uint8

const (
	modeNull cellMode = iota
	modeInt
	modeIntNullable
	modeTime
	modeTimeNullable
	modeFloat
	modeFloatNullable
	modeBool
	modeBoolNullable
	modeStringFlat
	modeStringFlatNull
	modeStringWrap
	modeVariant
	modeAny
)

// colSpec caches the resolved backing slices and dispatch mode for one output
// column before entering the row loop.
type colSpec struct {
	col         *exec.Column
	ints        []int64
	floats      []float64
	strEnds     []uint32
	strData     []byte
	valid       vec.Bitmap
	bools       vec.Bitmap
	tableCol    int
	mode        cellMode
	isTimestamp bool
}

type extraCol struct {
	name string
	tc   int
}

const stackColLimit = 16

// AppendAggregateJSON appends
// {"type":"aggregate","columns":[...],"rows":[[...]],"total_rows":N,"has_more":b}
// directly from table's typed columns over [opts.Start, opts.End) with zero
// row-map allocations.
func AppendAggregateJSON(dst []byte, table *exec.Result, opts AggregateOptions) []byte {
	n := 0
	if table != nil {
		n = table.Rows
	}
	start := max(opts.Start, 0)
	if start > n {
		start = n
	}
	end := max(opts.End, start)
	if end > n {
		end = n
	}

	var stackNames [stackColLimit]string
	var stackSpecs [stackColLimit]colSpec
	names, specs := resolveTableColumns(table, opts.Columns, start, end, stackNames[:0], stackSpecs[:0])

	for j := range specs {
		initColSpec(&specs[j], names[j], table, opts.Schema, end)
	}

	// Pre-grow dst once for the whole response so large pages (> 256 KiB) avoid
	// repeated slice-doubling reallocations and copies.
	dst = slices.Grow(dst, estimateAggregateBytes(names, specs, start, end))

	dst = append(dst, `{"type":"aggregate","columns":[`...)
	for j, name := range names {
		if j > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONStr(dst, name)
	}
	dst = append(dst, `],"rows":[`...)

	for i := start; i < end; i++ {
		if i > start {
			dst = append(dst, ',')
		}
		dst = append(dst, '[')
		for j := range specs {
			if j > 0 {
				dst = append(dst, ',')
			}
			s := &specs[j]
			switch s.mode {
			case modeInt:
				dst = strconv.AppendInt(dst, s.ints[i], 10)
			case modeStringFlat:
				dst = variant.AppendJSONString(dst, s.strData[s.strEnds[i]:s.strEnds[i+1]])
			case modeFloat:
				dst = variant.AppendJSONFloat(dst, s.floats[i])
			case modeTime:
				dst = appendTime(dst, s.ints[i])
			case modeBool:
				dst = strconv.AppendBool(dst, s.bools.Get(i))
			default:
				dst = appendCellSlow(dst, s, i)
			}
		}
		dst = append(dst, ']')
	}

	dst = append(dst, `],"total_rows":`...)
	dst = strconv.AppendInt(dst, int64(opts.Total), 10)
	dst = append(dst, `,"has_more":`...)
	dst = strconv.AppendBool(dst, opts.HasMore)

	return append(dst, '}')
}

// estimateAggregateBytes estimates the JSON byte size of [start, end) in O(C)
// using exact string-column offset spans so dst grows at most once.
func estimateAggregateBytes(names []string, specs []colSpec, start, end int) int {
	est := 96
	for _, name := range names {
		est += len(name) + 3
	}
	rows := end - start
	if rows <= 0 {
		return est
	}
	perRow := 2 + len(specs)
	strBytes := 0
	for j := range specs {
		s := &specs[j]
		switch s.mode {
		case modeStringFlat, modeStringFlatNull:
			strBytes += int(s.strEnds[end]-s.strEnds[start]) + 2*rows
		case modeTime, modeTimeNullable:
			perRow += 26
		case modeInt, modeIntNullable:
			perRow += 10
		case modeFloat, modeFloatNullable:
			perRow += 12
		case modeBool, modeBoolNullable:
			perRow += 5
		case modeNull:
			perRow += 4
		default:
			perRow += 24
		}
	}

	return est + rows*perRow + strBytes
}

// resolveTableColumns resolves the final output column order and maps each
// column to its index in table.Columns (-1 when absent), keeping small schemas
// entirely on the caller's stack.
func resolveTableColumns(
	table *exec.Result,
	fixed []string,
	start, end int,
	namesBuf []string,
	specsBuf []colSpec,
) ([]string, []colSpec) {
	names := append(namesBuf, fixed...)
	if cap(specsBuf) >= len(names) {
		specsBuf = specsBuf[:len(names)]
	} else {
		specsBuf = make([]colSpec, len(names))
	}
	specs := specsBuf
	for j := range specs {
		specs[j].tableCol = -1
	}
	if table == nil || len(table.Columns) == 0 {
		return names, specs
	}

	var stackExtra [stackColLimit]extraCol
	extra := stackExtra[:0]

	if len(fixed) <= stackColLimit {
		for tc := range table.Columns {
			name := table.Columns[tc].Name
			matched := false
			for j, f := range fixed {
				if f == name {
					specs[j].tableCol = tc
					matched = true
				}
			}
			if matched || start >= end {
				continue
			}
			if table.Columns[tc].Field && !table.Columns[tc].HasValueInRange(start, end) {
				continue
			}
			updated := false
			for k := range extra {
				if extra[k].name == name {
					extra[k].tc = tc
					updated = true

					break
				}
			}
			if !updated {
				extra = append(extra, extraCol{name: name, tc: tc})
			}
		}
	} else {
		listed := make(map[string]struct{}, len(fixed))
		for _, f := range fixed {
			listed[f] = struct{}{}
		}
		colByName := make(map[string]int, len(table.Columns))
		extraIdx := make(map[string]int)
		for tc := range table.Columns {
			name := table.Columns[tc].Name
			colByName[name] = tc
			if _, ok := listed[name]; ok || start >= end {
				continue
			}
			if table.Columns[tc].Field && !table.Columns[tc].HasValueInRange(start, end) {
				continue
			}
			if k, ok := extraIdx[name]; ok {
				extra[k].tc = tc
			} else {
				extraIdx[name] = len(extra)
				extra = append(extra, extraCol{name: name, tc: tc})
			}
		}
		for j, f := range fixed {
			if tc, ok := colByName[f]; ok {
				specs[j].tableCol = tc
			}
		}
	}

	if len(extra) > 1 {
		slices.SortFunc(extra, func(a, b extraCol) int {
			return compareColumnNames(a.name, b.name)
		})
	}
	for _, e := range extra {
		names = append(names, e.name)
		specs = append(specs, colSpec{tableCol: e.tc})
	}

	return names, specs
}

func isTimestampColumn(name string, schema ir.Schema) bool {
	if name == ir.TimeColumn {
		return true
	}
	col, ok := schema.Lookup(name)

	return ok && col.Type.Kind == ir.KindTimestamp
}

func initColSpec(s *colSpec, name string, table *exec.Result, schema ir.Schema, end int) {
	s.isTimestamp = isTimestampColumn(name, schema)
	if table == nil || s.tableCol < 0 {
		s.mode = modeNull

		return
	}
	col := &table.Columns[s.tableCol]
	s.col = col
	s.valid = col.Valid()

	if col.Kinds != nil || col.Kind == exec.KindAny {
		s.mode = modeAny

		return
	}

	hasNulls := s.valid != nil
	switch col.Kind {
	case vec.KindNull:
		s.mode = modeNull
	case vec.KindInt:
		ints := col.Ints()
		if len(ints) < end {
			s.mode = modeAny

			return
		}
		s.ints = ints[:end]
		switch {
		case s.isTimestamp && !hasNulls:
			s.mode = modeTime
		case s.isTimestamp:
			s.mode = modeTimeNullable
		case !hasNulls:
			s.mode = modeInt
		default:
			s.mode = modeIntNullable
		}
	case vec.KindFloat:
		floats := col.Floats()
		if len(floats) < end {
			s.mode = modeAny

			return
		}
		s.floats = floats[:end]
		if !hasNulls {
			s.mode = modeFloat
		} else {
			s.mode = modeFloatNullable
		}
	case vec.KindBool:
		s.bools = col.Bools()
		if !hasNulls {
			s.mode = modeBool
		} else {
			s.mode = modeBoolNullable
		}
	case vec.KindString:
		ends, data, ok := col.StringParts()
		if ok && (end == 0 || len(ends) > end) {
			if end > 0 {
				s.strEnds = ends[:end+1]
			}
			s.strData = data
			if !hasNulls {
				s.mode = modeStringFlat
			} else {
				s.mode = modeStringFlatNull
			}
		} else {
			s.mode = modeStringWrap
		}
	case vec.KindVariant:
		s.mode = modeVariant
	default:
		s.mode = modeAny
	}
}

func appendCell(dst []byte, s *colSpec, row int) []byte {
	switch s.mode {
	case modeInt:
		return strconv.AppendInt(dst, s.ints[row], 10)
	case modeStringFlat:
		return variant.AppendJSONString(dst, s.strData[s.strEnds[row]:s.strEnds[row+1]])
	case modeFloat:
		return variant.AppendJSONFloat(dst, s.floats[row])
	case modeTime:
		return appendTime(dst, s.ints[row])
	case modeBool:
		return strconv.AppendBool(dst, s.bools.Get(row))
	default:
		return appendCellSlow(dst, s, row)
	}
}

func appendCellSlow(dst []byte, s *colSpec, row int) []byte {
	switch s.mode {
	case modeIntNullable:
		if !s.valid.Get(row) {
			return append(dst, "null"...)
		}

		return strconv.AppendInt(dst, s.ints[row], 10)
	case modeStringFlatNull:
		if !s.valid.Get(row) {
			return append(dst, "null"...)
		}

		return variant.AppendJSONString(dst, s.strData[s.strEnds[row]:s.strEnds[row+1]])
	case modeFloatNullable:
		if !s.valid.Get(row) {
			return append(dst, "null"...)
		}

		return variant.AppendJSONFloat(dst, s.floats[row])
	case modeTimeNullable:
		if !s.valid.Get(row) {
			return append(dst, "null"...)
		}

		return appendTime(dst, s.ints[row])
	case modeBoolNullable:
		if !s.valid.Get(row) {
			return append(dst, "null"...)
		}

		return strconv.AppendBool(dst, s.bools.Get(row))
	case modeStringWrap:
		if s.valid != nil && !s.valid.Get(row) {
			return append(dst, "null"...)
		}

		return variant.AppendJSONString(dst, s.col.Bytes(row))
	case modeVariant:
		if s.valid != nil && !s.valid.Get(row) {
			return append(dst, "null"...)
		}
		if text, err := variant.AppendJSON(dst, s.col.Bytes(row)); err == nil {
			return text
		}

		return append(dst, "null"...)
	case modeNull:
		return append(dst, "null"...)
	default:
		return appendAnyCell(dst, s.col, row, s.isTimestamp)
	}
}

func appendAnyCell(dst []byte, col *exec.Column, row int, isTimestamp bool) []byte {
	if valid := col.Valid(); valid != nil && !valid.Get(row) {
		return append(dst, "null"...)
	}
	kind := col.Kind
	if col.Kinds != nil {
		kind = col.Kinds[row]
	}
	switch kind {
	case vec.KindBool:
		return strconv.AppendBool(dst, col.Bools().Get(row))
	case vec.KindInt:
		if isTimestamp {
			return appendTime(dst, col.Ints()[row])
		}

		return strconv.AppendInt(dst, col.Ints()[row], 10)
	case vec.KindFloat:
		return variant.AppendJSONFloat(dst, col.Floats()[row])
	case vec.KindString:
		return variant.AppendJSONString(dst, col.Bytes(row))
	case vec.KindVariant:
		if text, err := variant.AppendJSON(dst, col.Bytes(row)); err == nil {
			return text
		}

		return append(dst, "null"...)
	default:
		return append(dst, "null"...)
	}
}

// AppendAggregateRowsJSON appends the aggregate JSON payload from a
// row-pipeline slice over [opts.Start, opts.End) without copying rows.
func AppendAggregateRowsJSON(dst []byte, rows []map[string]event.Value, opts AggregateOptions) []byte {
	n := len(rows)
	start := max(opts.Start, 0)
	if start > n {
		start = n
	}
	end := max(opts.End, start)
	if end > n {
		end = n
	}
	page := rows[start:end]

	var stackCols [stackColLimit]string
	cols := resolveRowColumns(opts.Columns, page, stackCols[:0])

	dst = append(dst, `{"type":"aggregate","columns":[`...)
	for i, c := range cols {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONStr(dst, c)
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
			dst = AppendValue(dst, v)
		}
		dst = append(dst, ']')
	}
	dst = append(dst, `],"total_rows":`...)
	dst = strconv.AppendInt(dst, int64(opts.Total), 10)
	dst = append(dst, `,"has_more":`...)
	dst = strconv.AppendBool(dst, opts.HasMore)

	return append(dst, '}')
}

func resolveRowColumns(fixed []string, page []map[string]event.Value, buf []string) []string {
	cols := append(buf, fixed...)
	if len(page) == 0 {
		return cols
	}
	var listed map[string]struct{}
	if len(fixed) > stackColLimit {
		listed = make(map[string]struct{}, len(fixed))
		for _, c := range fixed {
			listed[c] = struct{}{}
		}
	}
	var extras []string
	var seen map[string]struct{}
	for _, row := range page {
		for k := range row {
			if listed != nil {
				if _, ok := listed[k]; ok {
					continue
				}
			} else if slices.Contains(fixed, k) {
				continue
			}
			if seen == nil {
				seen = make(map[string]struct{})
			}
			if _, ok := seen[k]; !ok {
				seen[k] = struct{}{}
				extras = append(extras, k)
			}
		}
	}
	if len(extras) > 1 {
		OrderColumns(extras)
	}

	return append(cols, extras...)
}

// AppendHistogramJSON appends {"buckets":[...],"interval":"...","total":N}
// directly from table's _time and count columns without materializing row maps.
func AppendHistogramJSON(dst []byte, table *exec.Result, opts HistogramOptions) []byte {
	first, numBuckets := histogramGrid(opts)
	var stackCounts [128]int64
	var counts []int64
	if numBuckets <= len(stackCounts) {
		counts = stackCounts[:numBuckets]
	} else {
		counts = make([]int64, numBuckets)
	}

	var sum int64
	if table != nil && table.Rows > 0 && opts.Interval > 0 {
		colTime, colCount := -1, -1
		for c := range table.Columns {
			switch table.Columns[c].Name {
			case ir.TimeColumn:
				colTime = c
			case "count":
				colCount = c
			}
		}
		if colTime >= 0 && colCount >= 0 {
			tc := &table.Columns[colTime]
			cc := &table.Columns[colCount]
			uiv := uint64(opts.Interval)
			uBuckets := uint64(numBuckets)
			n := table.Rows
			if tc.Kinds == nil && tc.Kind == vec.KindInt && tc.Valid() == nil &&
				cc.Kinds == nil && cc.Kind == vec.KindInt && cc.Valid() == nil &&
				len(tc.Ints()) >= n && len(cc.Ints()) >= n {
				times := tc.Ints()[:n]
				cnts := cc.Ints()[:n]
				for i := 0; i < n; i++ {
					c := cnts[i]
					sum += c
					tNano := times[i]
					if tNano >= first {
						uDelta := uint64(tNano) - uint64(first)
						if uDelta%uiv == 0 {
							if idx := uDelta / uiv; idx < uBuckets {
								counts[idx] += c
							}
						}
					}
				}
			} else {
				for i := 0; i < n; i++ {
					tv := table.Value(i, colTime)
					cv := table.Value(i, colCount)
					if (tv.Kind == exec.KindAny && tc.Field) || (cv.Kind == exec.KindAny && cc.Field) {
						continue
					}
					var c int64
					if cv.Kind == vec.KindInt {
						c = cv.Int
					}
					sum += c
					if tv.Kind == vec.KindInt && tv.Int >= first {
						uDelta := uint64(tv.Int) - uint64(first)
						if uDelta%uiv == 0 {
							if idx := uDelta / uiv; idx < uBuckets {
								counts[idx] += c
							}
						}
					}
				}
			}
		}
	}

	return appendHistogramPayload(dst, counts, sum, first, opts.Interval)
}

// AppendHistogramRowsJSON appends the histogram JSON payload from a
// row-pipeline slice without allocating per-bucket Go maps.
func AppendHistogramRowsJSON(dst []byte, rows []map[string]event.Value, opts HistogramOptions) []byte {
	first, numBuckets := histogramGrid(opts)
	var stackCounts [128]int64
	var counts []int64
	if numBuckets <= len(stackCounts) {
		counts = stackCounts[:numBuckets]
	} else {
		counts = make([]int64, numBuckets)
	}

	var sum int64
	if opts.Interval > 0 {
		uiv := uint64(opts.Interval)
		uBuckets := uint64(numBuckets)
		for _, row := range rows {
			t, ok := row[ir.TimeColumn]
			c, okc := row["count"]
			if !ok || !okc {
				continue
			}
			cnt, _ := c.TryAsInt()
			sum += cnt
			if ts, ok := t.TryAsTimestamp(); ok {
				tNano := ts.UnixNano()
				if tNano >= first {
					uDelta := uint64(tNano) - uint64(first)
					if uDelta%uiv == 0 {
						if idx := uDelta / uiv; idx < uBuckets {
							counts[idx] += cnt
						}
					}
				}
			}
		}
	}

	return appendHistogramPayload(dst, counts, sum, first, opts.Interval)
}

func histogramGrid(opts HistogramOptions) (first int64, numBuckets int) {
	if opts.Interval <= 0 {
		return 0, 0
	}
	iv := int64(opts.Interval)
	earliestNano := opts.Earliest.UnixNano()
	first = earliestNano - earliestNano%iv
	if first > earliestNano {
		first -= iv
	}
	latestNano := opts.Latest.UnixNano()
	if latestNano > first {
		spanNanos := uint64(latestNano) - uint64(first)
		numBuckets = int((spanNanos-1)/uint64(iv) + 1)
	}

	return first, numBuckets
}

func appendHistogramPayload(dst []byte, counts []int64, sum, first int64, interval time.Duration) []byte {
	dst = append(dst, `{"buckets":[`...)
	uiv := uint64(interval)
	for k, c := range counts {
		if k > 0 {
			dst = append(dst, ',')
		}
		tNano := first + int64(uint64(k)*uiv)
		secs := tNano / 1e9
		if tNano%1e9 < 0 {
			secs--
		}
		dst = append(dst, `{"count":`...)
		dst = strconv.AppendInt(dst, c, 10)
		dst = append(dst, `,"time":"`...)
		dst = timestamp.AppendUnixRFC3339(dst, secs, 0)
		dst = append(dst, `"}`...)
	}
	dst = append(dst, `],"interval":`...)
	dst = appendJSONStr(dst, interval.String())
	dst = append(dst, `,"total":`...)
	dst = strconv.AppendInt(dst, sum, 10)

	return append(dst, '}')
}

// AppendFieldValuesJSON appends {"field":"...","values":[{"count":...,"value":...},...]}
// directly from table's typed columns without materializing row maps.
func AppendFieldValuesJSON(dst []byte, fieldName string, table *exec.Result, schema ir.Schema) []byte {
	dst = append(dst, `{"field":`...)
	dst = appendJSONStr(dst, fieldName)
	dst = append(dst, `,"values":[`...)

	if table != nil && table.Rows > 0 {
		valSpec := colSpec{tableCol: -1}
		cntSpec := colSpec{tableCol: -1}
		for c := range table.Columns {
			name := table.Columns[c].Name
			if name == fieldName {
				valSpec.tableCol = c
			}
			if name == "count" {
				cntSpec.tableCol = c
			}
		}
		initColSpec(&valSpec, fieldName, table, schema, table.Rows)
		initColSpec(&cntSpec, "count", table, schema, table.Rows)

		for i := 0; i < table.Rows; i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, `{"count":`...)
			dst = appendCell(dst, &cntSpec, i)
			dst = append(dst, `,"value":`...)
			dst = appendCell(dst, &valSpec, i)
			dst = append(dst, '}')
		}
	}

	return append(dst, "]}"...)
}

// AppendFieldValuesRowsJSON appends the field-values JSON payload from a
// row-pipeline slice without allocating intermediate interface maps.
func AppendFieldValuesRowsJSON(dst []byte, fieldName string, rows []map[string]event.Value) []byte {
	dst = append(dst, `{"field":`...)
	dst = appendJSONStr(dst, fieldName)
	dst = append(dst, `,"values":[`...)

	for i, row := range rows {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, `{"count":`...)
		if c, ok := row["count"]; ok {
			dst = AppendValue(dst, c)
		} else {
			dst = append(dst, "null"...)
		}
		dst = append(dst, `,"value":`...)
		if v, ok := row[fieldName]; ok {
			dst = AppendValue(dst, v)
		} else {
			dst = append(dst, "null"...)
		}
		dst = append(dst, '}')
	}

	return append(dst, "]}"...)
}

// AppendValue appends an event.Value as JSON: timestamps as RFC3339Nano UTC
// strings, durations as nanosecond integers, and object keys sorted
// alphabetically.
func AppendValue(dst []byte, v event.Value) []byte {
	switch v.Type() {
	case event.FieldTypeBool:
		return strconv.AppendBool(dst, v.AsBool())
	case event.FieldTypeInt:
		return strconv.AppendInt(dst, v.AsInt(), 10)
	case event.FieldTypeFloat:
		return variant.AppendJSONFloat(dst, v.AsFloat())
	case event.FieldTypeString:
		return appendJSONStr(dst, v.AsString())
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
			dst = AppendValue(dst, e)
		}

		return append(dst, ']')
	case event.FieldTypeObject:
		fields := v.AsObject()
		var stackNames [16]string
		var names []string
		if len(fields) <= len(stackNames) {
			names = stackNames[:0]
		} else {
			names = make([]string, 0, len(fields))
		}
		for name := range fields {
			names = append(names, name)
		}
		slices.Sort(names)
		dst = append(dst, '{')
		for i, name := range names {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(appendJSONStr(dst, name), ':')
			dst = AppendValue(dst, fields[name])
		}

		return append(dst, '}')
	}

	return append(dst, "null"...)
}

func appendTime(dst []byte, nanos int64) []byte {
	return append(timestamp.AppendRFC3339(append(dst, '"'), nanos), '"')
}

func appendJSONStr(dst []byte, s string) []byte {
	return variant.AppendJSONString(dst, unsafe.Slice(unsafe.StringData(s), len(s)))
}

// AppendEventRows appends comma-separated event objects in physical column
// order, matching columnar.Result.AppendJSON. Cache escaped names and typed
// slices once per page instead of resolving them again for every cell.
func AppendEventRows(dst []byte, table *exec.Result, schema ir.Schema, start, end int) []byte {
	if start >= end {
		return dst
	}
	var local [stackColLimit]colSpec
	specs := local[:0]
	var localKeys [512]byte
	keys := localKeys[:0]
	var localEnds [stackColLimit + 1]int
	ends := localEnds[:1]
	for i := range table.Columns {
		specs = append(specs, colSpec{tableCol: i})
		name := table.Columns[i].Name
		initColSpec(&specs[i], name, table, schema, end)
		keys = append(appendJSONStr(keys, name), ':')
		ends = append(ends, len(keys))
	}
	// Bound the reservation for wide, sparse schemas whose keys rarely occur.
	if end-start > 1024 {
		size := estimateAggregateBytes(nil, specs, start, end) + len(keys)*(end-start)
		if size > 0 {
			dst = slices.Grow(dst, min(size, 8<<20))
		}
	}
	for row := start; row < end; row++ {
		if row > start {
			dst = append(dst, ',')
		}
		dst = append(dst, '{')
		first := len(dst)
		for j := range specs {
			spec := &specs[j]
			if isMissingFieldCell(spec, row) {
				continue
			}
			if len(dst) > first {
				dst = append(dst, ',')
			}
			dst = append(dst, keys[ends[j]:ends[j+1]]...)
			dst = appendCell(dst, spec, row)
		}
		dst = append(dst, '}')
	}
	return dst
}
