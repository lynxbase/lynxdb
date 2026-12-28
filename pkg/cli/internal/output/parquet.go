package output

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"time"
	"unsafe"

	"github.com/lynxbase/parquet-go"
)

const (
	// parquetRowGroupRows bounds the rows of a row group, so that a reader
	// can split a large file between cores.
	parquetRowGroupRows = 128 << 10
	// parquetBatchRows is the number of rows converted before they are
	// handed to the writer.
	parquetBatchRows = 1024
)

// timeField names the field that holds the time of an event; the server
// sends it as RFC 3339 text.
const timeField = "_time"

// ParquetFormatter handles legacy JSON responses, job results and clipboard
// output. Native exports use the shared columnar writer in pkg/export/parquet.
// It writes rows as one Parquet file compressed with zstd, a
// column for each field in the order of the CSV header.
//
// A field whose values share one type gets an optional column of that type:
// INT64, DOUBLE for integers mixed with floats, BOOLEAN, STRING, and
// TIMESTAMP(NANOS) for times and for a _time field whose every value is RFC
// 3339 text. A field whose values are arrays of one scalar type gets a LIST
// of that type. Any other field, with values of different types, objects or
// other arrays, gets a STRING column: strings as they are, numbers and
// booleans as their text, objects and arrays as JSON. A missing or null
// value is a null.
type ParquetFormatter struct {
	// StringFields names, once Format returns, the fields that Format wrote
	// as strings although their values were not all strings.
	StringFields []string
}

func (f *ParquetFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	names := collectColumns(rows)
	if len(names) == 0 {
		// A file needs a column for readers to open it; results without
		// one have no rows, and the time column is the one events share.
		names = []string{timeField}
	}
	cols := make([]parquetColumn, len(names))
	group := make(parquet.Group, len(names))
	position := make(map[string]int, len(names))
	f.StringFields = nil
	for i, name := range names {
		cols[i] = newParquetColumn(name, i, rows)
		group[name] = cols[i].node()
		position[name] = i
		if cols[i].typ == parquetText {
			f.StringFields = append(f.StringFields, name)
		}
	}
	fields := make([]parquet.Field, len(names))
	for _, field := range group.Fields() {
		fields[position[field.Name()]] = field
	}
	schema := parquet.NewSchema("results", orderedGroup{Group: group, fields: fields})
	pw := parquet.NewWriter(w, schema,
		parquet.Compression(&parquet.Zstd),
		parquet.MaxRowsPerRowGroup(parquetRowGroupRows))

	batch := make([]parquet.Row, min(parquetBatchRows, len(rows)))
	for start := 0; start < len(rows); start += parquetBatchRows {
		n := min(parquetBatchRows, len(rows)-start)
		for i, row := range rows[start : start+n] {
			values := batch[i][:0]
			for c := range cols {
				var err error
				if values, err = cols[c].appendValues(values, row[cols[c].name]); err != nil {
					return fmt.Errorf("field %q: %w", cols[c].name, err)
				}
			}
			batch[i] = values
		}
		if _, err := pw.WriteRows(batch[:n]); err != nil {
			return err
		}
	}

	return pw.Close()
}

// orderedGroup is a Parquet group whose columns keep the order of fields;
// a parquet.Group orders its columns by name.
type orderedGroup struct {
	parquet.Group
	fields []parquet.Field
}

func (g orderedGroup) Fields() []parquet.Field { return g.fields }

// parquetType is the type of the values of a Parquet column.
type parquetType uint8

const (
	parquetString parquetType = iota
	parquetBool
	parquetInt
	parquetDouble
	parquetTimestamp
	// parquetList is a list of values of the column's element type.
	parquetList
	// parquetText is a string column for values that are not all strings.
	parquetText
)

// valueKind has a bit for each kind of value in a field.
type valueKind uint8

const (
	kindBool valueKind = 1 << iota
	kindInt
	kindFloat
	kindString
	kindTime
	kindArray
	// kindObject is an object, or a value of a Go type the JSON of a query
	// result does not hold.
	kindObject
)

type parquetColumn struct {
	name  string
	index int
	typ   parquetType
	// elem is the type of the elements of a list.
	elem parquetType
	// rfc3339 reads RFC 3339 text as a timestamp.
	rfc3339 bool
}

// newParquetColumn chooses the type of column index from the values of
// field name in rows.
func newParquetColumn(name string, index int, rows []map[string]interface{}) parquetColumn {
	c := parquetColumn{name: name, index: index, rfc3339: name == timeField}
	var kinds, elems valueKind
	for _, row := range rows {
		v := row[name]
		kinds |= kindOf(v, c.rfc3339)
		if arr, ok := v.([]interface{}); ok {
			for _, e := range arr {
				elems |= kindOf(e, false)
			}
		}
	}
	if kinds == kindArray {
		if elem, ok := scalarType(elems); ok {
			c.typ, c.elem = parquetList, elem
			return c
		}
	}
	if typ, ok := scalarType(kinds); ok {
		c.typ = typ
		return c
	}
	c.typ = parquetText

	return c
}

// kindOf returns the kind of v, or 0 for nil. With rfc3339, RFC 3339 text
// is a time.
func kindOf(v interface{}, rfc3339 bool) valueKind {
	switch v := v.(type) {
	case nil:
		return 0
	case bool:
		return kindBool
	case int, int64, time.Duration:
		return kindInt
	case float64:
		return kindFloat
	case json.Number:
		if _, err := strconv.ParseInt(string(v), 10, 64); err == nil {
			return kindInt
		}
		return kindFloat
	case string:
		if rfc3339 {
			if _, err := time.Parse(time.RFC3339, v); err == nil {
				return kindTime
			}
		}
		return kindString
	case time.Time:
		return kindTime
	case []interface{}:
		return kindArray
	default:
		return kindObject
	}
}

// scalarType returns the type of a column whose values are of the kinds k,
// and false when no scalar type holds them all.
func scalarType(k valueKind) (parquetType, bool) {
	switch k {
	case 0, kindString:
		return parquetString, true
	case kindBool:
		return parquetBool, true
	case kindInt:
		return parquetInt, true
	case kindFloat, kindInt | kindFloat:
		return parquetDouble, true
	case kindTime:
		return parquetTimestamp, true
	default:
		return parquetText, false
	}
}

func (c *parquetColumn) node() parquet.Node {
	if c.typ == parquetList {
		return parquet.Optional(parquet.List(parquet.Optional(leafNode(c.elem))))
	}

	return parquet.Optional(leafNode(c.typ))
}

func leafNode(t parquetType) parquet.Node {
	switch t {
	case parquetBool:
		return parquet.Leaf(parquet.BooleanType)
	case parquetInt:
		return parquet.Leaf(parquet.Int64Type)
	case parquetDouble:
		return parquet.Leaf(parquet.DoubleType)
	case parquetTimestamp:
		return parquet.Timestamp(parquet.Nanosecond)
	default:
		return parquet.String()
	}
}

// Definition levels of an optional column, and of a list column: an
// optional list of a repeated group of optional elements.
const (
	defNull         = 0 // a null, or a list that is null
	defValue        = 1 // a value, or a list that is empty
	defListElemNull = 2
	defListElem     = 3
)

// appendValues appends the values of v, the value of c in a row, to dst.
func (c *parquetColumn) appendValues(dst parquet.Row, v interface{}) (parquet.Row, error) {
	if v == nil {
		return append(dst, parquet.Value{}.Level(0, defNull, c.index)), nil
	}
	switch c.typ {
	case parquetList:
		arr := v.([]interface{})
		if len(arr) == 0 {
			// An empty list has a defined list and no element.
			return append(dst, parquet.Value{}.Level(0, defValue, c.index)), nil
		}
		for i, e := range arr {
			rep := min(i, 1)
			if e == nil {
				dst = append(dst, parquet.Value{}.Level(rep, defListElemNull, c.index))
				continue
			}
			dst = append(dst, scalarValue(c.elem, e, false).Level(rep, defListElem, c.index))
		}
		return dst, nil
	case parquetText:
		text, err := valueText(v)
		if err != nil {
			return dst, err
		}
		return append(dst, parquet.ByteArrayValue(text).Level(0, defValue, c.index)), nil
	default:
		return append(dst, scalarValue(c.typ, v, c.rfc3339).Level(0, defValue, c.index)), nil
	}
}

// scalarValue converts v to a value of type t; kindOf has put v in a kind
// that t holds.
func scalarValue(t parquetType, v interface{}, rfc3339 bool) parquet.Value {
	switch t {
	case parquetBool:
		return parquet.BooleanValue(v.(bool))
	case parquetInt:
		return parquet.Int64Value(intOf(v))
	case parquetDouble:
		return parquet.DoubleValue(floatOf(v))
	case parquetTimestamp:
		if s, ok := v.(string); ok && rfc3339 {
			ts, _ := time.Parse(time.RFC3339, s)
			return parquet.Int64Value(ts.UnixNano())
		}
		return parquet.Int64Value(v.(time.Time).UnixNano())
	default:
		return parquet.ByteArrayValue(stringBytes(v.(string)))
	}
}

func intOf(v interface{}) int64 {
	switch v := v.(type) {
	case int:
		return int64(v)
	case time.Duration:
		return int64(v)
	case json.Number:
		n, _ := strconv.ParseInt(string(v), 10, 64)
		return n
	default:
		return v.(int64)
	}
}

func floatOf(v interface{}) float64 {
	switch v := v.(type) {
	case float64:
		return v
	case json.Number:
		f, _ := strconv.ParseFloat(string(v), 64)
		return f
	default:
		return float64(intOf(v))
	}
}

// stringBytes returns the bytes of s without copying them: the writer
// copies the bytes of a value and never writes to them.
func stringBytes(s string) []byte { return unsafe.Slice(unsafe.StringData(s), len(s)) }

// valueText returns the text of v in a string column: a string as it is, a
// number or boolean as its text, a time in RFC 3339, and an object or array
// as JSON.
func valueText(v interface{}) ([]byte, error) {
	switch v := v.(type) {
	case string:
		return stringBytes(v), nil
	case bool:
		return strconv.AppendBool(nil, v), nil
	case int:
		return strconv.AppendInt(nil, int64(v), 10), nil
	case int64:
		return strconv.AppendInt(nil, v, 10), nil
	case time.Duration:
		return strconv.AppendInt(nil, int64(v), 10), nil
	case float64:
		return appendFloatText(nil, v), nil
	case json.Number:
		return []byte(v), nil
	case time.Time:
		return v.UTC().AppendFormat(nil, time.RFC3339Nano), nil
	default:
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(sanitizeJSONValue(v)); err != nil {
			return nil, err
		}
		return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
	}
}

// appendFloatText appends f as the server writes a float in JSON.
func appendFloatText(dst []byte, f float64) []byte {
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}

	return strconv.AppendFloat(dst, f, format, -1, 64)
}
